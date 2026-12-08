{{
  config(
    materialized='incremental',
    unique_key='arrival_id',
    incremental_strategy=upsert_strategy()
  )
}}

-- For each arrival: what TransLink predicted 5 and 10 minutes before the bus got there,
-- and how far off it was (actual - predicted; positive = the bus came later than shown).
-- Same question the arrival writer asks Redis, but over every prediction ever published.
with arrivals as (
    select
        arrival_id,
        trip_id,
        route_id,
        stop_id,
        stop_seq,
        service_date,
        actual_ts,
        actual_local,
        delay_s,
        method,
        loaded_at
    from {{ ref('fct_arrivals') }}
    {% if is_incremental() %}
        where loaded_at > {{ incremental_since() }}
    {% endif %}
),

leads as (
    select 300 as lead_s
    union all
    select 600 as lead_s
),

preds as (
    select
        trip_id,
        stop_seq,
        service_date,
        feed_ts,
        predicted_arrival_ts
    from {{ ref('stg_predictions') }}
    {% if is_incremental() %}
        -- only predictions that can pass the one-hour age limit below
        where feed_ts >= (select min(a.actual_ts) - 7200 from arrivals as a)
    {% endif %}
),

latest as (
    select
        a.arrival_id,
        l.lead_s,
        a.actual_ts - p.predicted_arrival_ts as error_s,
        a.actual_ts - l.lead_s - p.feed_ts as prediction_age_s
    from arrivals as a
    cross join leads as l
    inner join preds as p
        on
            a.trip_id = p.trip_id
            and a.stop_seq = p.stop_seq
            and a.service_date = p.service_date
            and p.feed_ts <= a.actual_ts - l.lead_s
            -- an hour-old prediction isn't what the app showed; leave the error empty
            and p.feed_ts >= a.actual_ts - l.lead_s - 3600
    qualify row_number() over (partition by a.arrival_id, l.lead_s order by p.feed_ts desc) = 1
)

select
    a.arrival_id,
    a.trip_id,
    a.route_id,
    a.stop_id,
    a.stop_seq,
    a.service_date,
    a.actual_ts,
    a.actual_local,
    a.delay_s,
    a.method,
    p5.error_s as error_5m_s,
    p10.error_s as error_10m_s,
    p5.prediction_age_s as prediction_age_5m_s,
    a.loaded_at
from arrivals as a
left join latest as p5 on a.arrival_id = p5.arrival_id and p5.lead_s = 300
left join latest as p10 on a.arrival_id = p10.arrival_id and p10.lead_s = 600

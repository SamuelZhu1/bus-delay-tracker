-- Along one trip, a later stop can't be reached before an earlier one.
with ordered as (
    select
        arrival_id,
        actual_ts,
        lag(actual_ts) over (partition by trip_id, service_date order by stop_seq) as prev_ts
    from {{ ref('fct_arrivals') }}
)

select
    arrival_id,
    actual_ts,
    prev_ts
from ordered
where actual_ts < prev_ts

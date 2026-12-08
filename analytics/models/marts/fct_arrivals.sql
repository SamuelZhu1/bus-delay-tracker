{{
  config(
    materialized='incremental',
    unique_key='arrival_id',
    incremental_strategy=upsert_strategy(),
    on_schema_change='append_new_columns'
  )
}}

-- One row per arrival. The detector re-sends arrivals after a crash (at-least-once), so the
-- same arrival_id can arrive more than once; keep the latest copy. Incremental runs only
-- read records loaded in the last few hours, which covers arrivals that land late.
with src as (
    select *
    from {{ ref('stg_arrivals') }}
    {% if is_incremental() %}
        where loaded_at > {{ incremental_since() }}
    {% endif %}
)

select
    arrival_id,
    trip_id,
    route_id,
    stop_id,
    stop_seq,
    service_date,
    scheduled_ts,
    actual_ts,
    delay_s,
    actual_local,
    method,
    loaded_at
from src
qualify row_number() over (partition by arrival_id order by loaded_at desc, kafka_offset desc) = 1

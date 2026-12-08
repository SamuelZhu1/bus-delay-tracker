-- Typed arrivals, one row per Kafka record. Re-sent arrivals are still here; fct_arrivals keeps one.
select
    arrival_id,
    trip_id,
    route_id,
    stop_id,
    stop_seq,
    cast(service_date as date) as service_date,
    scheduled_ts,
    actual_ts,
    actual_ts - scheduled_ts as delay_s,
    {{ to_local('actual_ts') }} as actual_local,
    method,
    kafka_partition,
    kafka_offset,
    loaded_at
from {{ source('raw', 'arrivals') }}

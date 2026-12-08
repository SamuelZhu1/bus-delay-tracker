-- Scheduled stops of each trip, latest snapshot. GTFS times can pass 24:00 (a 25:10 departure).
with snap as (
    select
        trip_id,
        stop_id,
        cast(stop_sequence as int) as stop_seq,
        arrival_time,
        cast(regexp_extract(filename, 'dt=([0-9-]+)', 1) as date) as snapshot_date
    from {{ source('raw', 'gtfs_stop_times') }}
)

select
    trip_id,
    stop_id,
    stop_seq,
    cast(split_part(arrival_time, ':', 1) as int) * 3600
    + cast(split_part(arrival_time, ':', 2) as int) * 60
    + cast(split_part(arrival_time, ':', 3) as int) as sched_s
from snap
qualify row_number() over (partition by trip_id, stop_seq order by snapshot_date desc) = 1

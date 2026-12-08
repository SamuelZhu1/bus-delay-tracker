-- Latest static GTFS snapshot of each stop.
with snap as (
    select
        stop_id,
        stop_name,
        cast(stop_lat as double) as stop_lat,
        cast(stop_lon as double) as stop_lon,
        cast(regexp_extract(filename, 'dt=([0-9-]+)', 1) as date) as snapshot_date
    from {{ source('raw', 'gtfs_stops') }}
)

select
    stop_id,
    stop_name,
    stop_lat,
    stop_lon,
    snapshot_date
from snap
qualify row_number() over (partition by stop_id order by snapshot_date desc) = 1

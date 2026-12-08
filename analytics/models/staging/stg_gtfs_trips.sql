-- Latest static GTFS snapshot of each trip.
with snap as (
    select
        trip_id,
        route_id,
        service_id,
        cast(regexp_extract(filename, 'dt=([0-9-]+)', 1) as date) as snapshot_date
    from {{ source('raw', 'gtfs_trips') }}
)

select
    trip_id,
    route_id,
    service_id,
    snapshot_date
from snap
qualify row_number() over (partition by trip_id order by snapshot_date desc) = 1

-- GPS fixes with a trip. Fixes with no trip id (a bus between trips) go to the dead letter
-- topic in the pipeline, so they are left out here too.
select
    vehicle_id,
    trip_id,
    route_id,
    lat,
    lon,
    ts,
    {{ to_local('ts') }} as ts_local,
    {{ service_date('ts') }} as service_date,
    loaded_at
from {{ source('raw', 'positions') }}
where trip_id is not null and trip_id <> ''

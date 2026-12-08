-- Where and when each trip was first and last seen. The arrival tests check arrivals against this.
select
    trip_id,
    service_date,
    min(ts) as first_ts,
    max(ts) as last_ts,
    min_by(lat, ts) as first_lat,
    min_by(lon, ts) as first_lon,
    count(*) as fixes
from {{ ref('stg_positions') }}
group by trip_id, service_date

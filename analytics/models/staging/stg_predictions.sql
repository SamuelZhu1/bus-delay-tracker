-- Every prediction TransLink published, with the trip's service date taken from when it was published.
select
    trip_id,
    route_id,
    stop_id,
    stop_seq,
    predicted_arrival_ts,
    feed_ts,
    {{ service_date('feed_ts') }} as service_date,
    loaded_at
from {{ source('raw', 'predictions') }}

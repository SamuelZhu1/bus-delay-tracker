-- The fake mid-trip arrival (docs/bugs.md, bug 1): a bus first seen part way along its trip
-- got an "interpolated" arrival at the stop it had already passed. If a trip's first arrival
-- is interpolated and the bus's first fix was already closer to the next stop than that stop
-- is, the bus was past it when we first saw it, so the arrival was invented.
with first_arrival as (
    select *
    from {{ ref('fct_arrivals') }}
    qualify row_number() over (partition by trip_id, service_date order by stop_seq) = 1
),

next_stop as (
    select
        trip_id,
        stop_seq,
        lead(stop_id) over (partition by trip_id order by stop_seq) as next_stop_id
    from {{ ref('stg_gtfs_stop_times') }}
)

select f.arrival_id
from first_arrival as f
inner join {{ ref('int_trip_position_bounds') }} as b
    on f.trip_id = b.trip_id and f.service_date = b.service_date
inner join next_stop as n on f.trip_id = n.trip_id and f.stop_seq = n.stop_seq
inner join {{ ref('stg_gtfs_stops') }} as s on f.stop_id = s.stop_id
inner join {{ ref('stg_gtfs_stops') }} as s2 on n.next_stop_id = s2.stop_id
where
    f.method = 'interpolated'
    and {{ haversine_m('b.first_lat', 'b.first_lon', 's2.stop_lat', 's2.stop_lon') }}
    < {{ haversine_m('s.stop_lat', 's.stop_lon', 's2.stop_lat', 's2.stop_lon') }}

-- Every arrival time comes from between two GPS fixes of that trip, so it can't fall before
-- the trip's first fix or after its last (one minute of slack). Catches a skewed clock or an
-- arrival filed under the wrong trip or service date.
select
    a.arrival_id,
    a.actual_ts,
    b.first_ts,
    b.last_ts
from {{ ref('fct_arrivals') }} as a
inner join {{ ref('int_trip_position_bounds') }} as b
    on a.trip_id = b.trip_id and a.service_date = b.service_date
where a.actual_ts < b.first_ts - 60 or a.actual_ts > b.last_ts + 60

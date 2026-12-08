-- TransLink drops a stop from the trip update once the bus has passed it. A prediction
-- published more than two minutes after we recorded the bus at that stop means our arrival
-- is too early or the prediction feed is out of step.
select
    a.arrival_id,
    a.actual_ts,
    p.feed_ts
from {{ ref('fct_arrivals') }} as a
inner join {{ ref('stg_predictions') }} as p
    on
        a.trip_id = p.trip_id
        and a.stop_seq = p.stop_seq
        and a.service_date = p.service_date
where p.feed_ts > a.actual_ts + 120

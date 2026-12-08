-- Which stops a route drifts late at, by hour of day.
select
    route_id,
    stop_id,
    cast(extract(hour from actual_local) as int) as local_hour,
    count(*) as arrivals,
    {{ percentile('delay_s', 0.5) }} as median_delay_s,
    {{ percentile('delay_s', 0.9) }} as p90_delay_s,
    avg(case when delay_s > 180 then 1.0 else 0.0 end) as share_over_3min_late
from {{ ref('fct_arrivals') }}
group by route_id, stop_id, cast(extract(hour from actual_local) as int)

-- If a route had buses reporting all hour (more than 20 fixes) but not one arrival, arrivals
-- were lost between the detector and the lake.
with fixes as (
    select
        route_id,
        service_date,
        cast(extract(hour from ts_local) as int) as local_hour,
        count(*) as n
    from {{ ref('stg_positions') }}
    group by route_id, service_date, cast(extract(hour from ts_local) as int)
),

arrivals as (
    select
        route_id,
        service_date,
        cast(extract(hour from actual_local) as int) as local_hour,
        count(*) as n
    from {{ ref('fct_arrivals') }}
    group by route_id, service_date, cast(extract(hour from actual_local) as int)
)

select
    f.route_id,
    f.service_date,
    f.local_hour,
    f.n as fixes
from fixes as f
left join arrivals as a
    on f.route_id = a.route_id and f.service_date = a.service_date and f.local_hour = a.local_hour
where f.n > 20 and a.n is null

-- How late each route runs and how far off TransLink's predictions are, per service day and hour.
select
    route_id,
    service_date,
    cast(extract(hour from actual_local) as int) as local_hour,
    {{ accuracy_columns() }}
from {{ ref('fct_prediction_error') }}
group by route_id, service_date, cast(extract(hour from actual_local) as int)

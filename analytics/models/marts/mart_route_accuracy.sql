-- What the API serves: accuracy per route and hour of day over the most recent service days.
-- export_route_stats copies this into DynamoDB route_stats after a green build.
with recent as (
    select *
    from {{ ref('fct_prediction_error') }}
    where service_date > (
        select {{ dbt.dateadd('day', -var('api_window_days'), 'max(service_date)') }}
        from {{ ref('fct_prediction_error') }}
    )
)

select
    route_id,
    cast(extract(hour from actual_local) as int) as local_hour,
    count(distinct service_date) as service_days,
    {{ accuracy_columns() }}
from recent
group by route_id, cast(extract(hour from actual_local) as int)

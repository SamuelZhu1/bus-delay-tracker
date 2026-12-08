{#- Unix seconds -> local wall-clock timestamp in Vancouver. The two engines spell it differently. -#}
{% macro to_local(epoch_s) -%}
  {{ return(adapter.dispatch('to_local', 'bus_delay')(epoch_s)) }}
{%- endmacro %}

{% macro default__to_local(epoch_s) -%}
  from_utc_timestamp(timestamp_seconds({{ epoch_s }}), 'America/Vancouver')
{%- endmacro %}

{% macro duckdb__to_local(epoch_s) -%}
  (to_timestamp({{ epoch_s }}) at time zone 'America/Vancouver')
{%- endmacro %}

{#- Service date of a moment: the local date, counting anything before 4 AM as the day before. -#}
{% macro service_date(epoch_s) -%}
  cast({{ to_local(epoch_s) }} - interval {{ var('service_day_start_hour') }} hour as date)
{%- endmacro %}

{#- Continuous percentile, 0 < p < 1. -#}
{% macro percentile(expr, p) -%}
  {{ return(adapter.dispatch('percentile', 'bus_delay')(expr, p)) }}
{%- endmacro %}

{% macro default__percentile(expr, p) -%}
  percentile({{ expr }}, {{ p }})
{%- endmacro %}

{% macro duckdb__percentile(expr, p) -%}
  quantile_cont({{ expr }}, {{ p }})
{%- endmacro %}

{#- Great-circle distance in metres; same formula as busdelay/geo.py. -#}
{% macro haversine_m(lat1, lon1, lat2, lon2) -%}
  (2 * 6371000 * asin(sqrt(
      power(sin(radians({{ lat2 }} - {{ lat1 }}) / 2), 2)
      + cos(radians({{ lat1 }})) * cos(radians({{ lat2 }})) * power(sin(radians({{ lon2 }} - {{ lon1 }}) / 2), 2)
  )))
{%- endmacro %}

{#- Lower bound for an incremental model: newest loaded_at already in the table, minus the lookback. -#}
{% macro incremental_since(column='loaded_at') -%}
  (select max({{ column }}) - interval {{ var('lookback_hours') }} hour from {{ this }})
{%- endmacro %}

{#- Incremental strategy per engine: merge on Databricks (Delta), delete+insert on DuckDB. -#}
{% macro upsert_strategy() -%}
  {{ return('merge' if target.type == 'databricks' else 'delete+insert') }}
{%- endmacro %}

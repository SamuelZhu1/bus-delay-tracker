{#- The accuracy columns shared by the daily and the API marts. -#}
{% macro accuracy_columns() -%}
    count(*) as arrivals,
    {{ percentile('delay_s', 0.5) }} as median_delay_s,
    count(error_5m_s) as n_5m,
    {{ percentile('abs(error_5m_s)', 0.5) }} as median_abs_err_5m_s,
    {{ percentile('abs(error_5m_s)', 0.9) }} as p90_abs_err_5m_s,
    avg(case when abs(error_5m_s) <= 60 then 1.0 when error_5m_s is not null then 0.0 end) as share_within_60s_5m,
    {{ percentile('abs(error_10m_s)', 0.5) }} as median_abs_err_10m_s
{%- endmacro %}

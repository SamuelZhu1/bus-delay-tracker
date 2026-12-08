{#-
  Databricks side of ELT: raw Parquet files sit in a Unity Catalog volume
  (/Volumes/<catalog>/raw/lake/<table>/...). COPY INTO loads each file once, so running it
  again after more files arrive only adds the new ones.

    dbt run-operation create_lake_volume --target databricks
    databricks fs cp -r <lake folder> dbfs:/Volumes/<catalog>/raw/lake --overwrite
    dbt run-operation load_raw --target databricks
-#}

{% macro create_lake_volume() %}
  {% do run_query('create schema if not exists ' ~ target.catalog ~ '.raw') %}
  {% do run_query('create volume if not exists ' ~ target.catalog ~ '.raw.lake') %}
  {{ log('volume ready: /Volumes/' ~ target.catalog ~ '/raw/lake', info=true) }}
{% endmacro %}

{% macro load_raw() %}
  {% set tables = ['positions', 'predictions', 'arrivals', 'gtfs_stops', 'gtfs_trips', 'gtfs_stop_times'] %}
  {% for t in tables %}
    {% set fq = target.catalog ~ '.raw.' ~ t %}
    {% do run_query('create table if not exists ' ~ fq) %}
    {% set sql %}
      copy into {{ fq }}
      from (
        select *, _metadata.file_path as filename
        from '/Volumes/{{ target.catalog }}/raw/lake/{{ t }}'
      )
      fileformat = parquet
      pattern = '**/*.parquet'
      copy_options ('mergeSchema' = 'true')
    {% endset %}
    {% set res = run_query(sql) %}
    {{ log(t ~ ': ' ~ (res.columns[0].values() | first if res and res.columns else 'loaded'), info=true) }}
  {% endfor %}
{% endmacro %}

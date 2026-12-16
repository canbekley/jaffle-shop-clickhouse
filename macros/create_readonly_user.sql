{#- Creates a passwordless readonly=1 user on a local ClickHouse, for scripts/compare_engines.py.
    Usage: dbt run-operation create_readonly_user -#}
{% macro create_readonly_user(user='mf_readonly') %}
  {% do run_query("CREATE USER IF NOT EXISTS " ~ user ~ " NOT IDENTIFIED SETTINGS readonly = 1") %}
  {% do run_query("GRANT SELECT ON " ~ target.schema ~ ".* TO " ~ user) %}
  {{ log("Created readonly user " ~ user, info=true) }}
{% endmacro %}

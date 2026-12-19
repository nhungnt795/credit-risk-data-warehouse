{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ custom_schema_name | trim if custom_schema_name else target.schema }}
{%- endmacro %}

{% macro num(column) -%}
  nullif(nullif(trim({{ column }}), ''), 'nan')::double precision
{%- endmacro %}

{% macro date_col(column) -%}
  nullif(trim({{ column }}), '')::date
{%- endmacro %}

{% macro literal(value) -%}
  '{{ value | replace("'", "''") }}'
{%- endmacro %}

{% macro availability(column) -%}
  nullif(trim({{ column }}), '')::timestamptz
{%- endmacro %}

{% macro decision_cutoff(alias) -%}
  ({{ alias }}.date_decision::timestamp at time zone {{ literal(var('cutoff_timezone')) }})
{%- endmacro %}

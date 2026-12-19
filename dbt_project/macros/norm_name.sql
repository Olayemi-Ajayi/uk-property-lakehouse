{% macro norm_name(col) %}
trim(regexp_replace(regexp_replace(upper(trim({{ col }})), '[^A-Z0-9 ]', ''), '^THE ', ''))
{% endmacro %}
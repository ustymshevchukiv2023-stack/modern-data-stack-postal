{#
  Очищення грошових сум: NULL і від'ємні значення замінюються на 0,
  результат округлюється до копійок.
  Використання: {{ non_negative_amount('declared_value') }}
#}
{% macro non_negative_amount(column_name, precision=2) -%}
    round(greatest(coalesce({{ column_name }}, 0), 0)::numeric, {{ precision }})
{%- endmacro %}

{% macro safe_divide(numerator, denominator) %}

    ({{ numerator }})::double precision
    / NULLIF(({{ denominator }}), 0)

{% endmacro %}

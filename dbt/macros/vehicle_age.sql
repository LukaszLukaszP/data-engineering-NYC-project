{% macro vehicle_age(crash_date, vehicle_year) %}

    CASE
        WHEN {{ vehicle_year }} = EXTRACT(YEAR FROM {{ crash_date }}) + 1
            THEN 0
        WHEN {{ vehicle_year }} > EXTRACT(YEAR FROM {{ crash_date }}) + 1
            THEN NULL
        ELSE EXTRACT(YEAR FROM {{ crash_date }}) - {{ vehicle_year }}
    END

{% endmacro %}
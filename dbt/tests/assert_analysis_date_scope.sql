SELECT
    'fct_crashes' AS model_name,
    crash_date
FROM {{ ref('fct_crashes') }}
WHERE crash_date < DATE '{{ var("analysis_start_date") }}'
    OR crash_date IS NULL

UNION ALL

SELECT
    'fct_vehicles',
    crash_date
FROM {{ ref('fct_vehicles') }}
WHERE crash_date < DATE '{{ var("analysis_start_date") }}'
    OR crash_date IS NULL

UNION ALL

SELECT
    'fct_person',
    crash_date
FROM {{ ref('fct_person') }}
WHERE crash_date < DATE '{{ var("analysis_start_date") }}'
    OR crash_date IS NULL
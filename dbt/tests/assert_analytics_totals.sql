WITH checks AS (

    SELECT
        'agg_daily_crashes' AS model_name,
        SUM(total_crashes) AS actual,
        (SELECT SUM(crash_count) FROM {{ ref('fct_crashes') }}) AS expected
    FROM {{ ref('agg_daily_crashes') }}

    UNION ALL

    SELECT
        'agg_hourly_crashes',
        SUM(total_crashes),
        (SELECT SUM(crash_count) FROM {{ ref('fct_crashes') }})
    FROM {{ ref('agg_hourly_crashes') }}

    UNION ALL

    SELECT
        'agg_vehicle_safety',
        SUM(total_vehicles),
        (SELECT SUM(vehicle_count) FROM {{ ref('fct_vehicles') }})
    FROM {{ ref('agg_vehicle_safety') }}

    UNION ALL

    SELECT
        'agg_person_injuries',
        SUM(total_persons),
        (SELECT SUM(person_count) FROM {{ ref('fct_person') }})
    FROM {{ ref('agg_person_injuries') }}

)

SELECT *
FROM checks
WHERE actual IS DISTINCT FROM expected
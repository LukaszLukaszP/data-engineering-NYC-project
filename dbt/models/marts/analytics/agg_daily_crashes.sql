WITH crashes AS (

    SELECT * FROM {{ ref('fct_crashes') }}

),

locations AS (

    SELECT * FROM {{ ref('dim_location') }}

),

aggregated AS (

    SELECT
        c.crash_date,
        l.borough,

        -- Crash statistics
        SUM(c.crash_count) AS total_crashes,
        SUM(c.persons_injured) AS total_persons_injured,
        SUM(c.persons_killed) AS total_persons_killed,

        COUNTIF(c.persons_injured > 0) AS injury_crashes,
        COUNTIF(c.persons_killed > 0) AS fatal_crashes,

        -- Known casualty information
        COUNT(c.persons_injured) AS known_injury_count,
        COUNT(c.persons_killed) AS known_fatality_count,

        -- Vehicle and person statistics
        SUM(c.vehicle_count) AS total_vehicles,
        SUM(c.person_count) AS total_persons,

        -- Age statistics
        SUM(c.total_vehicle_age) AS total_vehicle_age,
        SUM(c.known_vehicle_age_count) AS known_vehicle_age_count,

        SUM(c.total_person_age) AS total_person_age,
        SUM(c.known_person_age_count) AS known_person_age_count,

        -- Data availability
        COUNTIF(c.has_vehicle_data) AS crashes_with_vehicle_data,
        COUNTIF(c.has_person_data) AS crashes_with_person_data

    FROM crashes c

    LEFT JOIN locations l
        ON c.location_id = l.location_id

    GROUP BY
        c.crash_date,
        l.borough

),

final AS (

    SELECT
        *,

        -- Average age
        SAFE_DIVIDE(
            total_vehicle_age,
            known_vehicle_age_count
        ) AS avg_vehicle_age,

        SAFE_DIVIDE(
            total_person_age,
            known_person_age_count
        ) AS avg_person_age,

        -- Severity indicators
        100 * SAFE_DIVIDE(
            injury_crashes,
            known_injury_count
        ) AS injury_crash_pct,

        100 * SAFE_DIVIDE(
            fatal_crashes,
            known_fatality_count
        ) AS fatal_crash_pct,

        -- Data coverage indicators
        100 * SAFE_DIVIDE(
            crashes_with_vehicle_data,
            total_crashes
        ) AS vehicle_data_coverage_pct,

        100 * SAFE_DIVIDE(
            crashes_with_person_data,
            total_crashes
        ) AS person_data_coverage_pct

    FROM aggregated

)

SELECT * FROM final
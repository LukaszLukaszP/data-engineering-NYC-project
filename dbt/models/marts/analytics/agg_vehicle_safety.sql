WITH vehicles AS (

    SELECT * FROM {{ ref('fct_vehicles') }}

),

crashes AS (

    SELECT * FROM {{ ref('fct_crashes') }}

),

vehicle_profiles AS (

    SELECT * FROM {{ ref('dim_vehicle') }}

),

locations AS (

    SELECT * FROM {{ ref('dim_location') }}

),

aggregated AS (

    SELECT
        v.crash_date,
        l.borough,

        v.vehicle_profile_id,
        vp.vehicle_make,
        vp.vehicle_model,
        vp.vehicle_type,
        vp.vehicle_year,

        -- Vehicle statistics
        SUM(v.vehicle_count) AS total_vehicles,
        SUM(v.vehicle_occupants) AS total_occupants,
        COUNT(v.vehicle_occupants) AS known_occupants_count,

        -- Age statistics
        SUM(v.vehicle_age) AS total_vehicle_age,
        COUNT(v.vehicle_age) AS known_vehicle_age_count,

        -- Crash severity
        COUNTIF(c.persons_injured > 0) AS vehicles_in_injury_crashes,
        COUNTIF(c.persons_killed > 0) AS vehicles_in_fatal_crashes,

        COUNT(c.persons_injured) AS known_injury_count,
        COUNT(c.persons_killed) AS known_fatality_count,

        -- Data availability
        COUNTIF(v.has_crash_data) AS vehicles_with_crash_data

    FROM vehicles v

    LEFT JOIN crashes c
        ON v.collision_id = c.collision_id

    LEFT JOIN vehicle_profiles vp
        ON v.vehicle_profile_id = vp.vehicle_profile_id

    LEFT JOIN locations l
        ON v.location_id = l.location_id

    GROUP BY
        v.crash_date,
        l.borough,
        v.vehicle_profile_id,
        vp.vehicle_make,
        vp.vehicle_model,
        vp.vehicle_type,
        vp.vehicle_year

),

final AS (

    SELECT
        *,

        SAFE_DIVIDE(
            total_vehicle_age,
            known_vehicle_age_count
        ) AS avg_vehicle_age,

        SAFE_DIVIDE(
            total_occupants,
            known_occupants_count
        ) AS avg_vehicle_occupants,

        100 * SAFE_DIVIDE(
            vehicles_in_injury_crashes,
            known_injury_count
        ) AS injury_crash_involvement_pct,

        100 * SAFE_DIVIDE(
            vehicles_in_fatal_crashes,
            known_fatality_count
        ) AS fatal_crash_involvement_pct,

        100 * SAFE_DIVIDE(
            vehicles_with_crash_data,
            total_vehicles
        ) AS crash_data_coverage_pct

    FROM aggregated

)

SELECT * FROM final
WITH vehicles AS (

    SELECT
        collision_id,
        vehicle_occupants,

        {{ vehicle_age('crash_date', 'vehicle_year') }} AS vehicle_age

    FROM {{ ref('stg_vehicles') }}

    WHERE collision_id IS NOT NULL

),

aggregated AS (

    SELECT
        collision_id,
        COUNT(*) AS vehicle_count,
        SUM(vehicle_occupants) AS total_vehicle_occupants,
        AVG(vehicle_age) AS avg_vehicle_age,
        SUM(vehicle_age) AS total_vehicle_age,
        COUNT(vehicle_age) AS known_vehicle_age_count

    FROM vehicles

    GROUP BY collision_id

)

SELECT * FROM aggregated
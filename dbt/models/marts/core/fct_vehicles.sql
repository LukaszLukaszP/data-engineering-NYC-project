{{ config(
    materialized='table',
    partition_by={
        "field": "crash_date",
        "data_type": "date",
        "granularity": "day"
    },
    cluster_by=["collision_id"]
) }}

WITH vehicles AS (

    SELECT * FROM {{ ref('stg_vehicles') }}

),

crashes AS (

    SELECT * FROM {{ ref('stg_crashes') }}

),

final AS (

    SELECT
        -- Identifiers
        v.vehicle_record_id,
        v.collision_id,
        v.vehicle_id,

        -- Dimension keys
        {{ dbt_utils.generate_surrogate_key([
            'v.vehicle_make',
            'v.vehicle_model',
            'v.vehicle_type',
            'v.vehicle_year'
        ]) }} AS vehicle_profile_id,

        CAST(
            FORMAT_DATE('%Y%m%d', v.crash_date) AS INT64
        ) AS date_id,

        CASE
            WHEN c.collision_id IS NOT NULL
            THEN {{ dbt_utils.generate_surrogate_key([
                'c.borough',
                'c.zip_code'
            ]) }}
        END AS location_id,

        -- Event time
        v.crash_date,
        v.crash_datetime,

        -- Measures
        1 AS vehicle_count,
        v.vehicle_occupants,

        CASE
            WHEN v.vehicle_year = EXTRACT(YEAR FROM v.crash_date) + 1
                THEN 0
            WHEN v.vehicle_year > EXTRACT(YEAR FROM v.crash_date) + 1
                THEN NULL
            ELSE EXTRACT(YEAR FROM v.crash_date) - v.vehicle_year
        END AS vehicle_age,

        -- Registration
        v.registration_state,

        -- Driver characteristics
        v.driver_sex,
        v.driver_license_status,
        v.driver_license_jurisdiction,

        -- Collision circumstances
        v.travel_direction,
        v.pre_crash_action,
        v.point_of_impact,

        -- Damage
        v.vehicle_damage,
        v.vehicle_damage_1,
        v.vehicle_damage_2,
        v.vehicle_damage_3,
        v.public_property_damage,
        v.public_property_damage_type,

        -- Contributing factors
        v.contributing_factor_1,
        v.contributing_factor_2,

        -- Data availability
        c.collision_id IS NOT NULL AS has_crash_data,

        -- Metadata
        v.source_updated_at

    FROM vehicles v

    LEFT JOIN crashes c
        ON v.collision_id = c.collision_id

)

SELECT * FROM final
{{ config(
    materialized='table',
    partition_by={
        "field": "crash_date",
        "data_type": "date",
        "granularity": "day"
    },
    cluster_by=["collision_id"]
) }}

WITH persons AS (

    SELECT * FROM {{ ref('stg_person') }}

),

crashes AS (

    SELECT * FROM {{ ref('stg_crashes') }}
    WHERE crash_date >= DATE '{{ var("analysis_start_date") }}'

),

vehicles AS (

    SELECT * FROM {{ ref('stg_vehicles') }}

),

final AS (

    SELECT
        -- Identifiers
        p.person_record_id,
        p.person_id,
        p.collision_id,
        p.vehicle_record_id,

        -- Dimension keys
        CAST(
            FORMAT_DATE('%Y%m%d', p.crash_date) AS INT64
        ) AS date_id,

        CASE
            WHEN c.collision_id IS NOT NULL
            THEN {{ dbt_utils.generate_surrogate_key([
                'c.borough',
                'c.zip_code'
            ]) }}
        END AS location_id,

        CASE
            WHEN v.vehicle_record_id IS NOT NULL
            THEN {{ dbt_utils.generate_surrogate_key([
                'v.vehicle_make',
                'v.vehicle_model',
                'v.vehicle_type',
                'v.vehicle_year'
            ]) }}
        END AS vehicle_profile_id,

        -- Event time
        p.crash_date,
        p.crash_datetime,

        -- Measures
        1 AS person_count,
        p.person_age,

        -- Person characteristics
        p.person_type,
        p.person_sex,

        -- Injury characteristics
        p.person_injury,
        p.bodily_injury,
        p.emotional_status,
        p.complaint,

        -- Vehicle occupant characteristics
        p.ejection,
        p.position_in_vehicle,
        p.safety_equipment,

        -- Pedestrian characteristics
        p.pedestrian_role,
        p.pedestrian_location,
        p.pedestrian_action,

        -- Contributing factors
        p.contributing_factor_1,
        p.contributing_factor_2,

        -- Data availability
        c.collision_id IS NOT NULL AS has_crash_data,
        v.vehicle_record_id IS NOT NULL AS has_vehicle_data,

        -- Metadata
        p.source_updated_at

    FROM persons p

    LEFT JOIN crashes c
        ON p.collision_id = c.collision_id

    LEFT JOIN vehicles v
        ON p.collision_id = v.collision_id
        AND p.vehicle_record_id = v.vehicle_record_id

)

SELECT * FROM final
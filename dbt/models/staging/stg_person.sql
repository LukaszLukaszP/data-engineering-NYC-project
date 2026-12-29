WITH source AS (

    SELECT *
    FROM {{ source('silver', 'person') }}

),

renamed AS (

    SELECT
        -- Identifiers
        unique_id AS person_record_id,
        collision_id,
        person_id,
        vehicle_id AS vehicle_record_id,

        -- Date and time
        crash_date,
        SAFE_CAST(crash_time AS TIME) AS crash_time,
        crash_datetime,

        -- Person characteristics
        person_type,
        person_age,
        person_sex,

        -- Injury details
        person_injury,
        bodily_injury,
        emotional_status,
        complaint,

        -- Vehicle occupant details
        ejection,
        position_in_vehicle,
        safety_equipment,

        -- Pedestrian details
        ped_role AS pedestrian_role,
        ped_location AS pedestrian_location,
        ped_action AS pedestrian_action,

        -- Contributing factors
        contributing_factor_1,
        contributing_factor_2,

        -- Metadata
        source_updated_at

    FROM source

)

SELECT * FROM renamed
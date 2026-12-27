WITH source AS (

    SELECT *
    FROM {{ source('silver', 'vehicles') }}

),

renamed AS (

    SELECT
        -- Identifiers
        unique_id AS vehicle_record_id,
        collision_id,
        vehicle_id,

        -- Date and time
        crash_date,
        SAFE_CAST(crash_time AS TIME) AS crash_time,
        crash_datetime,

        -- Vehicle characteristics
        vehicle_type,
        vehicle_make,
        vehicle_model,
        vehicle_year,
        state_registration AS registration_state,
        vehicle_occupants,

        -- Driver characteristics
        driver_sex,
        driver_license_status,
        driver_license_jurisdiction,

        -- Collision circumstances
        travel_direction,
        pre_crash AS pre_crash_action,
        point_of_impact,

        -- Damage details
        vehicle_damage,
        vehicle_damage_1,
        vehicle_damage_2,
        vehicle_damage_3,
        public_property_damage,
        public_property_damage_type,

        -- Contributing factors
        contributing_factor_1,
        contributing_factor_2,

        -- Metadata
        source_updated_at

    FROM source

)

SELECT * FROM renamed
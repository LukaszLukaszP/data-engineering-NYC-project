WITH source AS (

    SELECT *
    FROM {{ source('silver', 'crashes') }}

),

renamed AS (

    SELECT
        -- Identifiers
        collision_id,

        -- Date and time
        crash_date,
        SAFE_CAST(crash_time AS TIME) AS crash_time,
        crash_datetime,

        -- Location
        borough,
        zip_code,

        COALESCE(
            latitude,
            SAFE_CAST(location.latitude AS FLOAT64)
        ) AS latitude,

        COALESCE(
            longitude,
            SAFE_CAST(location.longitude AS FLOAT64)
        ) AS longitude,

        on_street_name,
        off_street_name,
        cross_street_name,

        NULLIF(TRIM(JSON_VALUE(location.human_address, '$.address')), '') AS address_street,
        NULLIF(TRIM(JSON_VALUE(location.human_address, '$.city')), '') AS address_city,
        NULLIF(TRIM(JSON_VALUE(location.human_address, '$.state')), '') AS address_state,
        NULLIF(TRIM(JSON_VALUE(location.human_address, '$.zip')), '') AS address_zip_code,

        -- Casualties
        number_of_persons_injured AS persons_injured,
        number_of_persons_killed AS persons_killed,
        number_of_pedestrians_injured AS pedestrians_injured,
        number_of_pedestrians_killed AS pedestrians_killed,
        number_of_cyclist_injured AS cyclists_injured,
        number_of_cyclist_killed AS cyclists_killed,
        number_of_motorist_injured AS motorists_injured,
        number_of_motorist_killed AS motorists_killed,

        -- Contributing factors
        contributing_factor_vehicle_1,
        contributing_factor_vehicle_2,
        contributing_factor_vehicle_3,
        contributing_factor_vehicle_4,
        contributing_factor_vehicle_5,

        -- Vehicle types
        vehicle_type_code1 AS vehicle_type_code_1,
        vehicle_type_code2 AS vehicle_type_code_2,
        vehicle_type_code_3,
        vehicle_type_code_4,
        vehicle_type_code_5,

        -- Metadata
        source_updated_at

    FROM source

)

SELECT * FROM renamed
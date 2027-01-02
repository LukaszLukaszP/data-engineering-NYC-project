{{ config(
    materialized='table',
    partition_by={
        "field": "crash_date",
        "data_type": "date",
        "granularity": "day"
    },
    cluster_by=["location_id"]
) }}

WITH crashes AS (

    SELECT * FROM {{ ref('stg_crashes') }}
    WHERE crash_date >= DATE '{{ var("analysis_start_date") }}'

),

vehicles AS (

    SELECT * FROM {{ ref('int_vehicles_by_crash') }}

),

persons AS (

    SELECT * FROM {{ ref('int_persons_by_crash') }}

),

final AS (

    SELECT
        -- Primary key
        c.collision_id,

        -- Dimension keys
        CAST(FORMAT_DATE('%Y%m%d', c.crash_date) AS INT64) AS date_id,

        {{ dbt_utils.generate_surrogate_key([
            'borough',
            'zip_code'
        ]) }} AS location_id,

        -- Event time
        c.crash_date,
        c.crash_datetime,

        -- Detailed location
        c.latitude,
        c.longitude,
        c.on_street_name,
        c.off_street_name,
        c.cross_street_name,
        c.address_street,
        c.address_city,
        c.address_state,
        c.address_zip_code,

        -- Crash measures
        1 AS crash_count,
        c.persons_injured,
        c.persons_killed,
        c.pedestrians_injured,
        c.pedestrians_killed,
        c.cyclists_injured,
        c.cyclists_killed,
        c.motorists_injured,
        c.motorists_killed,

        -- Vehicle measures
        v.vehicle_count,
        v.total_vehicle_occupants,
        v.total_vehicle_age,
        v.known_vehicle_age_count,

        -- Person measures
        p.person_count,
        p.total_person_age,
        p.known_person_age_count,

        -- Person types
        p.occupant_count,
        p.bicyclist_count,
        p.pedestrian_count,
        p.other_motorized_count,
        p.unknown_person_type_count,

        -- Person-level injury measures
        p.injured_person_count,
        p.killed_person_count,
        p.unspecified_injury_count,
        p.unknown_injury_count,

        -- Data availability
        v.collision_id IS NOT NULL AS has_vehicle_data,
        p.collision_id IS NOT NULL AS has_person_data,

        -- Metadata
        c.source_updated_at

    FROM crashes c

    LEFT JOIN vehicles v
        ON c.collision_id = v.collision_id

    LEFT JOIN persons p
        ON c.collision_id = p.collision_id

)

SELECT * FROM final
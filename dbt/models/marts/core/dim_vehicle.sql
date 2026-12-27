WITH vehicles AS (

    SELECT DISTINCT
        vehicle_make,
        vehicle_model,
        vehicle_type,
        vehicle_year

    FROM {{ ref('stg_vehicles') }}

)

SELECT
    {{ dbt_utils.generate_surrogate_key([
        'vehicle_make',
        'vehicle_model',
        'vehicle_type',
        'vehicle_year'
    ]) }} AS vehicle_profile_id,

    vehicle_make,
    vehicle_model,
    vehicle_type,
    vehicle_year

FROM vehicles
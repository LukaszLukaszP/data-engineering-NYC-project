WITH locations AS (

    SELECT DISTINCT
        borough,
        zip_code

    FROM {{ ref('stg_crashes') }}

)

SELECT
    {{ dbt_utils.generate_surrogate_key([
        'borough',
        'zip_code'
    ]) }} AS location_id,

    borough,
    zip_code

FROM locations
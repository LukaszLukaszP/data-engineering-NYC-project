WITH crashes AS (

    SELECT * FROM {{ ref('fct_crashes') }}

),

dates AS (

    SELECT * FROM {{ ref('dim_date') }}

),

locations AS (

    SELECT * FROM {{ ref('dim_location') }}

),

final AS (

    SELECT
        c.crash_date,
        d.day_of_week,
        d.day_name,
        d.is_weekend,
        EXTRACT(HOUR FROM c.crash_datetime) AS crash_hour,
        l.borough,

        SUM(c.crash_count) AS total_crashes,
        SUM(c.persons_injured) AS total_persons_injured,
        SUM(c.persons_killed) AS total_persons_killed,

        COUNTIF(c.persons_injured > 0) AS injury_crashes,
        COUNTIF(c.persons_killed > 0) AS fatal_crashes,

        COUNT(c.persons_injured) AS known_injury_count,
        COUNT(c.persons_killed) AS known_fatality_count

    FROM crashes c

    LEFT JOIN dates d
        ON c.date_id = d.date_id

    LEFT JOIN locations l
        ON c.location_id = l.location_id

    GROUP BY
        c.crash_date,
        d.day_of_week,
        d.day_name,
        d.is_weekend,
        crash_hour,
        l.borough

)

SELECT * FROM final
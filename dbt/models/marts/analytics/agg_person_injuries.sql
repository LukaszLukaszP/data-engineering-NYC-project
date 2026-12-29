WITH persons AS (

    SELECT * FROM {{ ref('fct_person') }}

),

locations AS (

    SELECT * FROM {{ ref('dim_location') }}

),

categorized AS (

    SELECT
        p.crash_date,
        l.borough,
        p.person_type,
        p.person_sex,
        p.person_count,
        p.person_age,
        p.person_injury,
        p.has_crash_data,

        CASE
            WHEN p.person_age IS NULL THEN 'Unknown'
            WHEN p.person_age < 18 THEN '0-17'
            WHEN p.person_age < 25 THEN '18-24'
            WHEN p.person_age < 35 THEN '25-34'
            WHEN p.person_age < 45 THEN '35-44'
            WHEN p.person_age < 55 THEN '45-54'
            WHEN p.person_age < 65 THEN '55-64'
            ELSE '65+'
        END AS age_group

    FROM persons p

    LEFT JOIN locations l
        ON p.location_id = l.location_id

),

aggregated AS (

    SELECT
        crash_date,
        borough,
        person_type,
        person_sex,
        age_group,

        -- Person statistics
        SUM(person_count) AS total_persons,
        SUM(person_age) AS total_person_age,
        COUNT(person_age) AS known_person_age_count,

        -- Injury statistics
        COUNTIF(person_injury = 'Injured') AS injured_persons,
        COUNTIF(person_injury = 'Killed') AS killed_persons,
        COUNTIF(person_injury = 'Unspecified') AS unspecified_injury_count,

        COUNTIF(
            person_injury IS NULL
            OR person_injury NOT IN (
                'Injured',
                'Killed',
                'Unspecified'
            )
        ) AS unknown_injury_count,

        -- Data availability
        COUNTIF(has_crash_data) AS persons_with_crash_data

    FROM categorized

    GROUP BY
        crash_date,
        borough,
        person_type,
        person_sex,
        age_group

),

final AS (

    SELECT
        *,

        SAFE_DIVIDE(
            total_person_age,
            known_person_age_count
        ) AS avg_person_age,

        100 * SAFE_DIVIDE(
            injured_persons,
            total_persons
        ) AS recorded_injured_person_pct,

        100 * SAFE_DIVIDE(
            killed_persons,
            total_persons
        ) AS recorded_killed_person_pct

    FROM aggregated

)

SELECT * FROM final
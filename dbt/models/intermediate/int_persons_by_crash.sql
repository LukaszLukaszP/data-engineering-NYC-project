WITH persons AS (

    SELECT
        collision_id,
        person_age,
        person_type,
        person_injury

    FROM {{ ref('stg_person') }}

    WHERE collision_id IS NOT NULL

),

aggregated AS (

    SELECT
        collision_id,

        -- General statistics
        COUNT(*) AS person_count,
        AVG(person_age) AS avg_person_age,
        SUM(person_age) AS total_person_age,
        COUNT(person_age) AS known_person_age_count,

        -- Person types
        COUNTIF(person_type = 'Occupant') AS occupant_count,
        COUNTIF(person_type = 'Bicyclist') AS bicyclist_count,
        COUNTIF(person_type = 'Pedestrian') AS pedestrian_count,
        COUNTIF(person_type = 'Other Motorized') AS other_motorized_count,

        COUNTIF(
            person_type IS NULL
            OR person_type NOT IN (
                'Occupant',
                'Bicyclist',
                'Pedestrian',
                'Other Motorized'
            )
        ) AS unknown_person_type_count,

        -- Injury statistics
        COUNTIF(person_injury = 'Injured') AS injured_person_count,
        COUNTIF(person_injury = 'Killed') AS killed_person_count,
        COUNTIF(person_injury = 'Unspecified') AS unspecified_injury_count,

        COUNTIF(
            person_injury IS NULL
            OR person_injury NOT IN (
                'Injured',
                'Killed',
                'Unspecified'
            )
        ) AS unknown_injury_count

    FROM persons

    GROUP BY collision_id

)

SELECT * FROM aggregated
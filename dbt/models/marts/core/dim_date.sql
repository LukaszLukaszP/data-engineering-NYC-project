WITH dates AS (

    SELECT date_day

    FROM UNNEST(
        GENERATE_DATE_ARRAY(
            DATE '2012-01-01',
            DATE '2035-12-31',
            INTERVAL 1 DAY
        )
    ) AS date_day

)

SELECT
    CAST(FORMAT_DATE('%Y%m%d', date_day) AS INT64) AS date_id,
    date_day,

    EXTRACT(YEAR FROM date_day) AS year,
    EXTRACT(QUARTER FROM date_day) AS quarter,
    EXTRACT(MONTH FROM date_day) AS month,
    EXTRACT(DAY FROM date_day) AS day_of_month,

    FORMAT_DATE('%B', date_day) AS month_name,
    FORMAT_DATE('%A', date_day) AS day_name,
    FORMAT_DATE('%Y-%m', date_day) AS year_month,

    EXTRACT(ISOYEAR FROM date_day) AS iso_year,
    EXTRACT(ISOWEEK FROM date_day) AS iso_week,
    MOD(EXTRACT(DAYOFWEEK FROM date_day) + 5, 7) + 1 AS day_of_week,

    EXTRACT(DAYOFWEEK FROM date_day) IN (1, 7) AS is_weekend,

    DATE_TRUNC(date_day, MONTH) AS month_start_date,
    LAST_DAY(date_day, MONTH) AS month_end_date,
    DATE_TRUNC(date_day, ISOWEEK) AS week_start_date

FROM dates
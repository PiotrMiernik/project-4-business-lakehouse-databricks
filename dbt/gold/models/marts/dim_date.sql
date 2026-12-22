WITH calendar AS (

    SELECT EXPLODE(
        SEQUENCE(
            DATE '2026-01-01',
            DATE '2030-12-31',
            INTERVAL 1 DAY
        )
    ) AS date

),

dates AS (

    SELECT
        CAST(DATE_FORMAT(date, 'yyyyMMdd') AS INT) AS date_key,
        date,

        -- Year and quarter
        YEAR(date) AS year,
        QUARTER(date) AS quarter,

        -- Month
        MONTH(date) AS month,
        DATE_FORMAT(date, 'MMMM') AS month_name,

        -- Week
        WEEKOFYEAR(date) AS week_of_year,
        EXTRACT(YEAROFWEEK FROM date) AS iso_week_year,

        -- Day
        DAYOFMONTH(date) AS day_of_month,
        DAYOFYEAR(date) AS day_of_year,
        WEEKDAY(date) + 1 AS day_of_week,
        DATE_FORMAT(date, 'EEEE') AS day_name,

        -- Calendar flags
        WEEKDAY(date) IN (5, 6) AS is_weekend

    FROM calendar

),

unknown_member AS (

    SELECT
        -1 AS date_key,
        CAST(NULL AS DATE) AS date,
        CAST(NULL AS INT) AS year,
        CAST(NULL AS INT) AS quarter,
        CAST(NULL AS INT) AS month,
        'Unknown' AS month_name,
        CAST(NULL AS INT) AS week_of_year,
        CAST(NULL AS INT) AS iso_week_year,
        CAST(NULL AS INT) AS day_of_month,
        CAST(NULL AS INT) AS day_of_year,
        CAST(NULL AS INT) AS day_of_week,
        'Unknown' AS day_name,
        CAST(NULL AS BOOLEAN) AS is_weekend

)

SELECT * FROM dates

UNION ALL

SELECT * FROM unknown_member
-- Validate silver users transformations results

SELECT 'bronze_users' AS table_name, SUM(SIZE(users)) AS row_count
FROM business_lakehouse.bronze.users_streaming

UNION ALL

SELECT 'users_cleaned', COUNT(*)
FROM business_lakehouse.silver.users_cleaned

UNION ALL

SELECT 'users_changes', COUNT(*)
FROM business_lakehouse.silver.users_changes

UNION ALL

SELECT 'users_quarantine', COUNT(*)
FROM business_lakehouse.silver.users_quarantine

UNION ALL

SELECT 'users', COUNT(*)
FROM business_lakehouse.silver.users;

-- Data Quality
SELECT
    COUNT_IF(user_id IS NULL OR user_id <= 0)
        AS invalid_user_ids,

    COUNT_IF(birth_date > CAST(_ingested_at AS DATE))
        AS invalid_birth_dates,

    COUNT_IF(_ingested_at IS NULL)
        AS missing_ingestion_timestamps,

    COUNT_IF(__START_AT IS NULL)
        AS missing_start_timestamps

FROM business_lakehouse.silver.users;

-- Composite Key Uniqueness
SELECT
    user_id,
    __START_AT,
    COUNT(*) AS record_count

FROM business_lakehouse.silver.users

GROUP BY user_id, __START_AT

HAVING COUNT(*) > 1;

-- Active Version Uniqueness
SELECT
    user_id,
    COUNT(*) AS active_versions

FROM business_lakehouse.silver.users

WHERE __END_AT IS NULL

GROUP BY user_id

HAVING COUNT(*) > 1;

-- Temporal Vlidity
SELECT
    user_id,
    __START_AT,
    __END_AT

FROM business_lakehouse.silver.users

WHERE __END_AT IS NOT NULL
  AND __END_AT <= __START_AT;

-- Overlapping Historical Versions
WITH user_versions AS (

    SELECT
        user_id,
        __START_AT,
        __END_AT,

        LEAD(__START_AT) OVER (
            PARTITION BY user_id
            ORDER BY __START_AT
        ) AS next_start_at

    FROM business_lakehouse.silver.users
)

SELECT *

FROM user_versions

WHERE next_start_at IS NOT NULL
  AND (
      __END_AT IS NULL
      OR __END_AT > next_start_at
  );

  -- Busieness Key Completeness
SELECT DISTINCT c.user_id

FROM business_lakehouse.silver.users_changes AS c

LEFT ANTI JOIN business_lakehouse.silver.users AS u
    ON c.user_id = u.user_id;
USE CATALOG business_lakehouse;
USE SCHEMA silver;

-- 1. Record count monitoring

SELECT 'bronze_users' AS table_name, SUM(SIZE(users)) AS row_count
FROM business_lakehouse.bronze.users_streaming

UNION ALL

SELECT 'users_cleaned', COUNT(*)
FROM users_cleaned

UNION ALL

SELECT 'users_changes', COUNT(*)
FROM users_changes

UNION ALL

SELECT 'users_quarantine', COUNT(*)
FROM users_quarantine

UNION ALL

SELECT 'users', COUNT(*)
FROM users;


-- 2. Target table data quality

SELECT ASSERT_TRUE(
    COUNT_IF(
        user_id IS NULL
        OR user_id <= 0
        OR birth_date > CAST(_ingested_at AS DATE)
        OR _ingested_at IS NULL
        OR __START_AT IS NULL
    ) = 0,
    'Users validation failed: invalid target records'
)
FROM users;


-- 3. Composite key uniqueness

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Users validation failed: duplicate historical versions'
)
FROM (
    SELECT user_id, __START_AT
    FROM users
    GROUP BY user_id, __START_AT
    HAVING COUNT(*) > 1
);


-- 4. Active version uniqueness

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Users validation failed: multiple active versions'
)
FROM (
    SELECT user_id
    FROM users
    WHERE __END_AT IS NULL
    GROUP BY user_id
    HAVING COUNT(*) > 1
);


-- 5. Temporal validity

SELECT ASSERT_TRUE(
    COUNT_IF(
        __END_AT IS NOT NULL
        AND __END_AT <= __START_AT
    ) = 0,
    'Users validation failed: invalid validity periods'
)
FROM users;


-- 6. Overlapping historical versions

WITH user_versions AS (
    SELECT
        user_id,
        __START_AT,
        __END_AT,
        LEAD(__START_AT) OVER (
            PARTITION BY user_id
            ORDER BY __START_AT
        ) AS next_start_at
    FROM users
)

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Users validation failed: overlapping historical versions'
)
FROM user_versions
WHERE next_start_at IS NOT NULL
  AND (
      __END_AT IS NULL
      OR __END_AT > next_start_at
  );


-- 7. Business key completeness

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Users validation failed: missing business keys'
)
FROM users_changes AS c
LEFT ANTI JOIN users AS u
    ON c.user_id = u.user_id;


-- 8. SCD Type 2 monitoring

SELECT
    COUNT(*) AS total_versions,
    COUNT(DISTINCT user_id) AS unique_users,
    COUNT_IF(__END_AT IS NULL) AS active_versions,
    COUNT_IF(__END_AT IS NOT NULL) AS historical_versions
FROM users;
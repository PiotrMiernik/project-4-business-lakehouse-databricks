USE CATALOG business_lakehouse;
USE SCHEMA silver;

-- 1. Record count monitoring

SELECT 'exchange_rates_cleaned' AS table_name, COUNT(*) AS row_count
FROM exchange_rates_cleaned

UNION ALL

SELECT 'exchange_rates', COUNT(*)
FROM exchange_rates

UNION ALL

SELECT 'exchange_rates_quarantine', COUNT(*)
FROM exchange_rates_quarantine;


-- 2. Business key uniqueness

SELECT ASSERT_TRUE(
    COUNT(*) = COUNT(DISTINCT date, currency),
    'Exchange rates validation failed: duplicate or null business keys'
)
FROM exchange_rates;


-- 3. Target table data quality

SELECT ASSERT_TRUE(
    COUNT_IF(
        date IS NULL
        OR date < DATE '1999-01-01'
        OR date > CURRENT_DATE()
        OR currency IS NULL
        OR NOT (currency RLIKE '^[A-Z]{3}$')
        OR rate IS NULL
        OR rate <= 0
        OR _ingested_at IS NULL
        OR _source_file IS NULL
        OR LENGTH(TRIM(_source_file)) = 0
    ) = 0,
    'Exchange rates validation failed: invalid target records'
)
FROM exchange_rates;


-- 4. Business key completeness

WITH valid_source_keys AS (
    SELECT DISTINCT
        date,
        currency
    FROM exchange_rates_cleaned
    WHERE date IS NOT NULL
      AND date BETWEEN DATE '1999-01-01' AND CURRENT_DATE()
      AND currency IS NOT NULL
      AND currency RLIKE '^[A-Z]{3}$'
      AND rate IS NOT NULL
      AND rate > 0
      AND _ingested_at IS NOT NULL
      AND _source_file IS NOT NULL
      AND LENGTH(TRIM(_source_file)) > 0
      AND _rescued_data IS NULL
)

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Exchange rates validation failed: missing business keys'
)
FROM valid_source_keys AS s
LEFT ANTI JOIN exchange_rates AS t
    ON s.date = t.date
    AND s.currency = t.currency;


-- 5. Historical currency coverage monitoring

SELECT
    currency,
    COUNT(*) AS row_count,
    MIN(date) AS first_available_date,
    MAX(date) AS last_available_date,
    MIN(rate) AS min_rate,
    MAX(rate) AS max_rate
FROM exchange_rates
GROUP BY currency
ORDER BY currency;


-- 6. Quarantine monitoring

SELECT
    failed_rule,
    COUNT(*) AS failed_record_count
FROM (
    SELECT EXPLODE(_failed_rules) AS failed_rule
    FROM exchange_rates_quarantine
)
GROUP BY failed_rule
ORDER BY failed_record_count DESC;
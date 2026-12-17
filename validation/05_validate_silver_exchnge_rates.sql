USE CATALOG business_lakehouse;
USE SCHEMA silver;

-- 1. Row count monitoring
-- Initial expected results:
-- exchange_rates_cleaned:    221122
-- exchange_rates:            221122
-- exchange_rates_quarantine:      0
-- Row counts may differ after subsequent incremental updates
-- because the target table uses AUTO CDC SCD Type 1.

SELECT
    'exchange_rates_cleaned' AS table_name,
    COUNT(*) AS row_count
FROM exchange_rates_cleaned

UNION ALL

SELECT
    'exchange_rates' AS table_name,
    COUNT(*) AS row_count
FROM exchange_rates

UNION ALL

SELECT
    'exchange_rates_quarantine' AS table_name,
    COUNT(*) AS row_count
FROM exchange_rates_quarantine;

-- 2. Business key uniqueness
-- Expected result: 0 rows

SELECT
    date,
    currency,
    COUNT(*) AS duplicate_count
FROM exchange_rates
GROUP BY date, currency
HAVING COUNT(*) > 1;

-- 3. Mandatory column completeness
-- Expected result: all counts = 0

SELECT
    COUNT_IF(date IS NULL) AS null_dates,
    COUNT_IF(currency IS NULL) AS null_currencies,
    COUNT_IF(rate IS NULL) AS null_rates,
    COUNT_IF(_ingested_at IS NULL) AS null_ingestion_timestamps,
    COUNT_IF(_source_file IS NULL) AS null_source_files
FROM exchange_rates;

-- 4. Currency code validation
-- Expected result: 0 rows

SELECT *
FROM exchange_rates
WHERE currency IS NULL
   OR NOT (currency RLIKE '^[A-Z]{3}$');

-- 5. Exchange rate validation
-- Expected result: 0 rows

SELECT *
FROM exchange_rates
WHERE rate IS NULL
   OR rate <= 0;

-- 6. Date range validation
-- Expected result: 0 rows

SELECT *
FROM exchange_rates
WHERE date IS NULL
   OR date < DATE '1999-01-01'
   OR date > CURRENT_DATE();

-- 7. Technical metadata validation
-- Expected result: 0 rows

SELECT *
FROM exchange_rates
WHERE _ingested_at IS NULL
   OR _source_file IS NULL
   OR LENGTH(TRIM(_source_file)) = 0;

-- 8. Business key completeness
-- Every valid business key from the cleaned table
-- should exist in the target Silver table.
-- Expected result: 0 rows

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

SELECT
    source.date,
    source.currency
FROM valid_source_keys AS source
LEFT ANTI JOIN exchange_rates AS target
    ON source.date = target.date
    AND source.currency = target.currency;

-- 9. Business data profiling
-- Initial expected results:
-- total_rows:        221122
-- unique_dates:      7106
-- unique_currencies: 41
-- min_date:          1999-01-04
-- max_date:          2026-10-02
-- min_rate:          0.3883
-- max_rate:          1912400

SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT date) AS unique_dates,
    COUNT(DISTINCT currency) AS unique_currencies,
    MIN(date) AS min_date,
    MAX(date) AS max_date,
    MIN(rate) AS min_rate,
    MAX(rate) AS max_rate
FROM exchange_rates;

-- 10. Historical currency coverage
-- Monitoring only.
-- Different historical coverage across currencies is expected.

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

-- 11. Quarantine monitoring
-- Initial expected result: 0 rows

SELECT
    failed_rule,
    COUNT(*) AS failed_record_count
FROM (
    SELECT
        EXPLODE(_failed_rules) AS failed_rule
    FROM exchange_rates_quarantine
)
GROUP BY failed_rule
ORDER BY failed_record_count DESC;

-- 12. Quarantined records inspection
-- Initial expected result: 0 rows

SELECT *
FROM exchange_rates_quarantine
ORDER BY _quarantined_at DESC
LIMIT 100;
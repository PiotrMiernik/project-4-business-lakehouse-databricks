USE CATALOG business_lakehouse;
USE SCHEMA bronze;

-- 1. Ingestion monitoring

CREATE OR REPLACE TEMP VIEW bronze_validation_metrics AS

SELECT
    'products' AS table_name,
    COUNT(*) AS row_count,
    SUM(SIZE(products)) AS source_records,
    COUNT_IF(_source_file IS NULL) AS missing_source_file,
    COUNT_IF(_ingested_at IS NULL) AS missing_ingestion_time,
    COUNT_IF(_rescued_data IS NOT NULL) AS rescued_records
FROM products_streaming

UNION ALL

SELECT
    'users',
    COUNT(*),
    SUM(SIZE(users)),
    COUNT_IF(_source_file IS NULL),
    COUNT_IF(_ingested_at IS NULL),
    COUNT_IF(_rescued_data IS NOT NULL)
FROM users_streaming

UNION ALL

SELECT
    'orders',
    COUNT(*),
    SUM(SIZE(orders)),
    COUNT_IF(_source_file IS NULL),
    COUNT_IF(_ingested_at IS NULL),
    COUNT_IF(_rescued_data IS NOT NULL)
FROM orders_streaming

UNION ALL

SELECT
    'exchange_rates',
    COUNT(*),
    SUM(SIZE(Cube)),
    COUNT_IF(_source_file IS NULL),
    COUNT_IF(_ingested_at IS NULL),
    COUNT_IF(_rescued_data IS NOT NULL)
FROM exchange_rates_streaming;


-- 2. Display ingestion metrics

SELECT *
FROM bronze_validation_metrics;


-- 3. Critical data quality checks

SELECT ASSERT_TRUE(
    COUNT_IF(row_count = 0) = 0,
    'Bronze validation failed: empty tables'
)
FROM bronze_validation_metrics;


SELECT ASSERT_TRUE(
    SUM(missing_source_file) = 0,
    'Bronze validation failed: missing source files'
)
FROM bronze_validation_metrics;


SELECT ASSERT_TRUE(
    SUM(missing_ingestion_time) = 0,
    'Bronze validation failed: missing ingestion timestamps'
)
FROM bronze_validation_metrics;
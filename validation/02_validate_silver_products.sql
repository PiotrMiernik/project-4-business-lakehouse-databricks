-- Validate silver products transformations results
-- Test 1: Record reconciliation
-- Expected results: 199, 196, 3, 194

SELECT 'products_cleaned' AS table_name, COUNT(*) AS row_count
FROM business_lakehouse.silver.products_cleaned

UNION ALL

SELECT 'products_changes', COUNT(*)
FROM business_lakehouse.silver.products_changes

UNION ALL

SELECT 'products_quarantine', COUNT(*)
FROM business_lakehouse.silver.products_quarantine

UNION ALL

SELECT 'products', COUNT(*)
FROM business_lakehouse.silver.products;


-- Test 2: Target table schema

DESCRIBE TABLE business_lakehouse.silver.products;


-- Test 3: Business key uniqueness
-- Expected result: 0 rows

SELECT
    product_id,
    COUNT(*) AS record_count
FROM business_lakehouse.silver.products
GROUP BY product_id
HAVING COUNT(*) > 1;


-- Test 4: Business key validity
-- Expected result: 0 rows

SELECT *
FROM business_lakehouse.silver.products
WHERE product_id IS NULL
   OR product_id <= 0;


-- Test 5: Price validity
-- Expected result: 0 rows

SELECT *
FROM business_lakehouse.silver.products
WHERE price IS NULL
   OR price < 0;


-- Test 6: CDC sequencing column completeness
-- Expected result: 0 rows

SELECT *
FROM business_lakehouse.silver.products
WHERE updated_at IS NULL
   OR _ingested_at IS NULL;


-- Test 7: Brand completeness monitoring

SELECT
    COUNT(*) AS total_products,
    SUM(CASE WHEN brand IS NULL THEN 1 ELSE 0 END) AS missing_brand
FROM business_lakehouse.silver.products_changes;


-- Test 8: Quarantine inspection
-- Expected result: 3 rows

SELECT *
FROM business_lakehouse.silver.products_quarantine;


-- Test 9: Business key completeness
-- Expected result: 0 rows

SELECT DISTINCT c.product_id
FROM business_lakehouse.silver.products_changes AS c
LEFT ANTI JOIN business_lakehouse.silver.products AS p
    ON c.product_id = p.product_id;


-- Test 10: SCD Type 1 latest version validation
-- Expected result: 0 rows

WITH ranked_products AS (
    SELECT
        product_id,
        updated_at,
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY product_id
            ORDER BY updated_at DESC, _ingested_at DESC
        ) AS rn
    FROM business_lakehouse.silver.products_changes
)

SELECT
    p.product_id,
    p.updated_at AS actual_updated_at,
    r.updated_at AS expected_updated_at,
    p._ingested_at AS actual_ingested_at,
    r._ingested_at AS expected_ingested_at
FROM business_lakehouse.silver.products AS p
INNER JOIN ranked_products AS r
    ON p.product_id = r.product_id
WHERE r.rn = 1
  AND (
      NOT (p.updated_at <=> r.updated_at)
      OR NOT (p._ingested_at <=> r._ingested_at)
  );


-- Test 11: Updated product inspection

SELECT
    product_id,
    sku,
    price,
    updated_at,
    brand
FROM business_lakehouse.silver.products
ORDER BY product_id
LIMIT 10;


-- Test 12: Idempotency
-- Run the pipeline again without new source data.
-- Expected results: 194 total records, 194 unique products.

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT product_id) AS unique_products
FROM business_lakehouse.silver.products;
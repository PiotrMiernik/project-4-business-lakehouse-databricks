USE CATALOG business_lakehouse;
USE SCHEMA silver;

-- 1. Record count monitoring

SELECT 'products_cleaned' AS table_name, COUNT(*) AS row_count
FROM products_cleaned

UNION ALL

SELECT 'products_changes', COUNT(*)
FROM products_changes

UNION ALL

SELECT 'products_quarantine', COUNT(*)
FROM products_quarantine

UNION ALL

SELECT 'products', COUNT(*)
FROM products;


-- 2. Record reconciliation

SELECT ASSERT_TRUE(
    (SELECT COUNT(*) FROM products_cleaned) =
    (SELECT COUNT(*) FROM products_changes) +
    (SELECT COUNT(*) FROM products_quarantine),
    'Products validation failed: record reconciliation'
);


-- 3. Business key uniqueness

SELECT ASSERT_TRUE(
    COUNT(*) = COUNT(DISTINCT product_id),
    'Products validation failed: duplicate or null product IDs'
)
FROM products;


-- 4. Target table data quality

SELECT ASSERT_TRUE(
    COUNT_IF(
        product_id IS NULL
        OR product_id <= 0
        OR price IS NULL
        OR price < 0
        OR updated_at IS NULL
        OR _ingested_at IS NULL
    ) = 0,
    'Products validation failed: invalid target records'
)
FROM products;


-- 5. Business key completeness

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Products validation failed: missing business keys'
)
FROM products_changes AS c
LEFT ANTI JOIN products AS p
    ON c.product_id = p.product_id;


-- 6. SCD Type 1 latest version validation

WITH ranked_products AS (
    SELECT
        product_id,
        updated_at,
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY product_id
            ORDER BY updated_at DESC, _ingested_at DESC
        ) AS rn
    FROM products_changes
)

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Products validation failed: incorrect SCD Type 1 version'
)
FROM products AS p
INNER JOIN ranked_products AS r
    ON p.product_id = r.product_id
WHERE r.rn = 1
  AND (
      NOT (p.updated_at <=> r.updated_at)
      OR NOT (p._ingested_at <=> r._ingested_at)
  );


-- 7. Brand completeness monitoring

SELECT
    COUNT(*) AS total_products,
    COUNT_IF(brand IS NULL) AS missing_brand
FROM products;
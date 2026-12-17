-- Validate silver orders transformations results

-- 1. RECORD COUNTS
SELECT 'bronze_monthly_records' AS dataset, COUNT(*) AS record_count
FROM business_lakehouse.bronze.orders_streaming

UNION ALL

SELECT 'bronze_declared_orders', SUM(total)
FROM business_lakehouse.bronze.orders_streaming

UNION ALL

SELECT 'bronze_actual_orders', SUM(SIZE(orders))
FROM business_lakehouse.bronze.orders_streaming

UNION ALL

SELECT 'orders_cleaned', COUNT(*)
FROM business_lakehouse.silver.orders_cleaned

UNION ALL

SELECT 'orders_quarantine', COUNT(*)
FROM business_lakehouse.silver.orders_quarantine

UNION ALL

SELECT 'orders', COUNT(*)
FROM business_lakehouse.silver.orders

UNION ALL

SELECT 'order_items', COUNT(*)
FROM business_lakehouse.silver.order_items;

-- 2. MONTHLY DATA COMPLETENESS
-- Expected: difference = 0 for each monthly record.
SELECT
    year,
    month,
    total AS declared_orders,
    SIZE(orders) AS actual_orders,
    total - SIZE(orders) AS difference,
    _source_file
FROM business_lakehouse.bronze.orders_streaming
ORDER BY year, month;


-- Check missing or empty order arrays.
-- Expected: 0.

SELECT
    COUNT(*) AS invalid_monthly_records
FROM business_lakehouse.bronze.orders_streaming
WHERE orders IS NULL
   OR SIZE(orders) = 0
   OR total IS NULL;


-- Check rescued data.
-- Expected: 0.

SELECT
    COUNT(*) AS records_with_rescued_data
FROM business_lakehouse.bronze.orders_streaming
WHERE _rescued_data IS NOT NULL;


-- 3. RECORD RECONCILIATION
-- Expected:
-- Bronze actual orders = cleaned orders
-- Cleaned orders = valid orders + quarantined orders
WITH counts AS (
    SELECT
        (SELECT SUM(SIZE(orders))
         FROM business_lakehouse.bronze.orders_streaming)
            AS bronze_count,

        (SELECT COUNT(*)
         FROM business_lakehouse.silver.orders_cleaned)
            AS cleaned_count,

        (SELECT COUNT(*)
         FROM business_lakehouse.silver.orders)
            AS valid_count,

        (SELECT COUNT(*)
         FROM business_lakehouse.silver.orders_quarantine)
            AS quarantine_count
)

SELECT
    *,
    bronze_count - cleaned_count
        AS bronze_silver_difference,

    cleaned_count - valid_count - quarantine_count
        AS classification_difference,

    bronze_count = cleaned_count
        AS bronze_silver_reconciliation_passed,

    cleaned_count = valid_count + quarantine_count
        AS classification_reconciliation_passed
FROM counts;


-- 4. QUARANTINE ANALYSIS
-- Inspect quarantined orders.
SELECT *
FROM business_lakehouse.silver.orders_quarantine
LIMIT 20;


-- Count violations by data quality rule.

SELECT
    quality_error,
    COUNT(*) AS violation_count
FROM business_lakehouse.silver.orders_quarantine
LATERAL VIEW EXPLODE(_quality_errors) errors AS quality_error
GROUP BY quality_error
ORDER BY violation_count DESC;


-- Calculate quarantine rate.

WITH counts AS (
    SELECT
        (SELECT COUNT(*)
         FROM business_lakehouse.silver.orders_cleaned)
            AS total_orders,

        (SELECT COUNT(*)
         FROM business_lakehouse.silver.orders_quarantine)
            AS quarantined_orders
)

SELECT
    total_orders,
    quarantined_orders,
    ROUND(
        TRY_DIVIDE(quarantined_orders, total_orders) * 100,
        4
    ) AS quarantine_rate_pct
FROM counts;


-- 5. BUSINESS KEY UNIQUENESS
-- Expected: no records returned.
-- Duplicate order IDs.
SELECT
    order_id,
    COUNT(*) AS record_count
FROM business_lakehouse.silver.orders
GROUP BY order_id
HAVING COUNT(*) > 1;


-- Duplicate composite keys in order_items.

SELECT
    order_id,
    item_position,
    COUNT(*) AS record_count
FROM business_lakehouse.silver.order_items
GROUP BY order_id, item_position
HAVING COUNT(*) > 1;


-- 6. ORDER AND ITEM REFERENTIAL INTEGRITY
-- Expected: all counters = 0.
-- Order items without corresponding order headers.
SELECT
    COUNT(*) AS orphan_order_items
FROM business_lakehouse.silver.order_items AS i
LEFT ANTI JOIN business_lakehouse.silver.orders AS o
    ON i.order_id = o.order_id;


-- Orders without corresponding order items.

SELECT
    COUNT(*) AS orders_without_items
FROM business_lakehouse.silver.orders AS o
LEFT ANTI JOIN business_lakehouse.silver.order_items AS i
    ON o.order_id = i.order_id;


-- 7. BUSINESS AND FINANCIAL CONSISTENCY
-- Expected: all mismatch counters = 0.
-- Financial comparison tolerance: 0.01 currency units.
WITH item_aggregations AS (
    SELECT
        order_id,
        COUNT(*) AS calculated_total_products,
        SUM(quantity) AS calculated_total_quantity,
        SUM(total) AS calculated_total,
        SUM(discounted_total) AS calculated_discounted_total
    FROM business_lakehouse.silver.order_items
    GROUP BY order_id
)

SELECT
    COUNT(*) AS checked_orders,

    COUNT_IF(
        o.total_products <> i.calculated_total_products
    ) AS product_count_mismatches,

    COUNT_IF(
        o.total_quantity <> i.calculated_total_quantity
    ) AS quantity_mismatches,

    COUNT_IF(
        ABS(o.total - i.calculated_total) > 0.01
    ) AS total_mismatches,

    COUNT_IF(
        ABS(
            o.discounted_total - i.calculated_discounted_total
        ) > 0.01
    ) AS discounted_total_mismatches

FROM business_lakehouse.silver.orders AS o
INNER JOIN item_aggregations AS i
    ON o.order_id = i.order_id;


-- Validate total item count against order headers.

WITH counts AS (
    SELECT
        (SELECT SUM(total_products)
         FROM business_lakehouse.silver.orders)
            AS declared_items,

        (SELECT COUNT(*)
         FROM business_lakehouse.silver.order_items)
            AS actual_items
)

SELECT
    *,
    declared_items - actual_items AS difference,
    declared_items = actual_items AS validation_passed
FROM counts;


-- 8. CROSS-ENTITY REFERENTIAL INTEGRITY
-- Expected: all counters = 0.
-- Orders referencing unknown customers.
-- DISTINCT is required to account for historical SCD Type 2
-- versions in the users table.
SELECT
    COUNT(*) AS orders_with_unknown_customers
FROM business_lakehouse.silver.orders AS o
LEFT ANTI JOIN (
    SELECT DISTINCT user_id
    FROM business_lakehouse.silver.users
) AS u
    ON o.customer_id = u.user_id;


-- Order items referencing unknown products.

SELECT
    COUNT(*) AS items_with_unknown_products
FROM business_lakehouse.silver.order_items AS i
LEFT ANTI JOIN business_lakehouse.silver.products AS p
    ON i.product_id = p.product_id;


-- 9. BUSINESS DATA PROFILING
-- Order status distribution.
SELECT
    status,
    COUNT(*) AS order_count
FROM business_lakehouse.silver.orders
GROUP BY status
ORDER BY order_count DESC;


-- Currency distribution.
-- Monetary values must not be aggregated across currencies
-- without exchange rate conversion.

SELECT
    currency,
    COUNT(*) AS order_count,
    SUM(total) AS gross_order_value,
    SUM(discounted_total) AS discounted_order_value
FROM business_lakehouse.silver.orders
GROUP BY currency
ORDER BY order_count DESC;


-- Order timestamp range.

SELECT
    MIN(order_timestamp) AS earliest_order,
    MAX(order_timestamp) AS latest_order
FROM business_lakehouse.silver.orders;


-- Monthly order distribution.

SELECT
    DATE_TRUNC('MONTH', order_timestamp) AS order_month,
    COUNT(*) AS order_count,
    SUM(total_quantity) AS total_quantity
FROM business_lakehouse.silver.orders
GROUP BY DATE_TRUNC('MONTH', order_timestamp)
ORDER BY order_month;


-- Order size statistics.

SELECT
    MIN(total_products) AS min_products,
    MAX(total_products) AS max_products,
    ROUND(AVG(total_products), 2) AS avg_products,
    MIN(total_quantity) AS min_quantity,
    MAX(total_quantity) AS max_quantity,
    ROUND(AVG(total_quantity), 2) AS avg_quantity
FROM business_lakehouse.silver.orders;
USE CATALOG business_lakehouse;
USE SCHEMA silver;

-- 1. Record count monitoring

SELECT 'bronze_orders' AS table_name, SUM(SIZE(orders)) AS row_count
FROM business_lakehouse.bronze.orders_streaming

UNION ALL

SELECT 'orders_cleaned', COUNT(*)
FROM orders_cleaned

UNION ALL

SELECT 'orders_quarantine', COUNT(*)
FROM orders_quarantine

UNION ALL

SELECT 'orders', COUNT(*)
FROM orders

UNION ALL

SELECT 'order_items', COUNT(*)
FROM order_items;


-- 2. Monthly data completeness

SELECT ASSERT_TRUE(
    COUNT_IF(
        orders IS NULL
        OR SIZE(orders) = 0
        OR total IS NULL
        OR total <> SIZE(orders)
    ) = 0,
    'Orders validation failed: incomplete monthly source data'
)
FROM business_lakehouse.bronze.orders_streaming;


-- 3. Record reconciliation

SELECT ASSERT_TRUE(
    (SELECT SUM(SIZE(orders))
     FROM business_lakehouse.bronze.orders_streaming) =
    (SELECT COUNT(*) FROM orders_cleaned),
    'Orders validation failed: Bronze-Silver reconciliation'
);

SELECT ASSERT_TRUE(
    (SELECT COUNT(*) FROM orders_cleaned) =
    (SELECT COUNT(*) FROM orders) +
    (SELECT COUNT(*) FROM orders_quarantine),
    'Orders validation failed: classification reconciliation'
);


-- 4. Business key uniqueness

SELECT ASSERT_TRUE(
    COUNT(*) = COUNT(DISTINCT order_id),
    'Orders validation failed: duplicate or null order IDs'
)
FROM orders;

SELECT ASSERT_TRUE(
    COUNT(*) = COUNT(DISTINCT order_id, item_position),
    'Orders validation failed: duplicate or null order item keys'
)
FROM order_items;


-- 5. Order and item referential integrity

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Orders validation failed: orphan order items'
)
FROM order_items AS i
LEFT ANTI JOIN orders AS o
    ON i.order_id = o.order_id;

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Orders validation failed: orders without items'
)
FROM orders AS o
LEFT ANTI JOIN order_items AS i
    ON o.order_id = i.order_id;


-- 6. Business and financial consistency

WITH item_aggregations AS (
    SELECT
        order_id,
        COUNT(*) AS calculated_total_products,
        SUM(quantity) AS calculated_total_quantity,
        SUM(total) AS calculated_total,
        SUM(discounted_total) AS calculated_discounted_total
    FROM order_items
    GROUP BY order_id
)

SELECT ASSERT_TRUE(
    COUNT_IF(
        NOT (o.total_products <=> i.calculated_total_products)
        OR NOT (o.total_quantity <=> i.calculated_total_quantity)
        OR o.total IS NULL
        OR i.calculated_total IS NULL
        OR o.discounted_total IS NULL
        OR i.calculated_discounted_total IS NULL
        OR ABS(o.total - i.calculated_total) > 0.01
        OR ABS(o.discounted_total - i.calculated_discounted_total) > 0.01
    ) = 0,
    'Orders validation failed: financial or quantity inconsistency'
)
FROM orders AS o
INNER JOIN item_aggregations AS i
    ON o.order_id = i.order_id;


-- 7. Cross-entity referential integrity

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Orders validation failed: unknown customers'
)
FROM orders AS o
LEFT ANTI JOIN users AS u
    ON o.customer_id = u.user_id;

SELECT ASSERT_TRUE(
    COUNT(*) = 0,
    'Orders validation failed: unknown products'
)
FROM order_items AS i
LEFT ANTI JOIN products AS p
    ON i.product_id = p.product_id;


-- 8. Quarantine monitoring

SELECT
    quality_error,
    COUNT(*) AS violation_count
FROM orders_quarantine
LATERAL VIEW EXPLODE(_quality_errors) errors AS quality_error
GROUP BY quality_error
ORDER BY violation_count DESC;


-- 9. Quarantine rate monitoring

SELECT
    (SELECT COUNT(*) FROM orders_cleaned) AS total_orders,
    (SELECT COUNT(*) FROM orders_quarantine) AS quarantined_orders,
    ROUND(
        TRY_DIVIDE(
            (SELECT COUNT(*) FROM orders_quarantine),
            (SELECT COUNT(*) FROM orders_cleaned)
        ) * 100,
        4
    ) AS quarantine_rate_pct;
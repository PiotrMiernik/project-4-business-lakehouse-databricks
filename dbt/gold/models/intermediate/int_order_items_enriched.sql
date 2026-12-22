WITH order_items AS (

    SELECT *
    FROM {{ ref('stg_order_items') }}

),

orders AS (

    SELECT *
    FROM {{ ref('int_orders_enriched') }}

)

SELECT
    -- Business keys
    i.order_id,
    i.item_position,
    i.product_id,
    o.customer_id,

    -- Order context
    o.order_timestamp,
    o.order_date,
    o.currency,
    o.status,

    -- Customer matching
    o.customer_key,
    o.customer_valid_from,
    o.customer_match_type,

    -- Exchange rate matching
    o.exchange_rate,
    o.exchange_rate_date,
    o.exchange_rate_age_days,
    o.exchange_rate_match_type,

    -- Transaction metrics
    i.quantity,
    i.unit_price,
    i.discount_percentage,
    i.total,
    i.discounted_total,

    -- Reporting currency amounts
    CAST(
        i.unit_price / NULLIF(o.exchange_rate, 0)
        AS DECIMAL(18,2)
    ) AS unit_price_eur,

    CAST(
        i.total / NULLIF(o.exchange_rate, 0)
        AS DECIMAL(18,2)
    ) AS total_eur,

    CAST(
        i.discounted_total / NULLIF(o.exchange_rate, 0)
        AS DECIMAL(18,2)
    ) AS discounted_total_eur,

    -- Technical metadata
    i._ingested_at,
    i._source_file

FROM order_items AS i

LEFT JOIN orders AS o
    ON i.order_id = o.order_id
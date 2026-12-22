WITH orders AS (

    SELECT *
    FROM {{ ref('stg_orders') }}

),

customer_matching AS (

    SELECT *
    FROM {{ ref('int_orders_customer_matching') }}

),

exchange_rates AS (

    SELECT *
    FROM {{ ref('int_orders_exchange_rates') }}

)

SELECT
    o.order_id,
    o.customer_id,
    o.order_timestamp,
    o.order_date,
    o.currency,
    o.status,

    -- Customer matching
    c.customer_key,
    c.customer_valid_from,
    c.customer_match_type,

    -- Exchange rate matching
    r.exchange_rate,
    r.exchange_rate_date,
    r.exchange_rate_age_days,
    r.exchange_rate_match_type,

    -- Original transaction amounts
    o.total,
    o.discounted_total,

    -- Reporting currency amounts
    CAST(
        o.total / NULLIF(r.exchange_rate, 0)
        AS DECIMAL(18,2)
    ) AS total_eur,

    CAST(
        o.discounted_total / NULLIF(r.exchange_rate, 0)
        AS DECIMAL(18,2)
    ) AS discounted_total_eur,

    -- Order metrics
    o.total_products,
    o.total_quantity,

    -- Technical metadata
    o._ingested_at,
    o._source_file

FROM orders AS o

LEFT JOIN customer_matching AS c
    ON o.order_id = c.order_id

LEFT JOIN exchange_rates AS r
    ON o.order_id = r.order_id
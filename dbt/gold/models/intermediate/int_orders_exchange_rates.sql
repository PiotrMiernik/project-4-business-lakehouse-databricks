WITH orders AS (

    SELECT
        order_id,
        order_date,
        currency
    FROM {{ ref('stg_orders') }}

),

exchange_rates AS (

    SELECT
        rate_date,
        currency,
        rate
    FROM {{ ref('stg_exchange_rates') }}

),

matched_rates AS (

    SELECT
        o.order_id,
        o.order_date,
        o.currency,
        r.rate_date,
        r.rate

    FROM orders AS o

    LEFT JOIN exchange_rates AS r
        ON o.currency = r.currency
        AND o.currency <> 'EUR'
        AND r.rate_date <= o.order_date
        AND r.rate_date >= DATE_SUB(
            o.order_date,
            {{ var('max_exchange_rate_age_days') }}
        )

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY o.order_id
        ORDER BY r.rate_date DESC NULLS LAST
    ) = 1

)

SELECT
    order_id,
    order_date,
    currency,

    CASE
        WHEN currency = 'EUR' THEN CAST(1 AS DECIMAL(20,8))
        ELSE rate
    END AS exchange_rate,

    CASE
        WHEN currency = 'EUR' THEN order_date
        ELSE rate_date
    END AS exchange_rate_date,

    CASE
        WHEN currency = 'EUR' THEN 0
        ELSE DATEDIFF(order_date, rate_date)
    END AS exchange_rate_age_days,

    CASE
        WHEN currency = 'EUR' THEN 'base_currency'
        WHEN rate IS NULL THEN 'missing'
        WHEN rate_date = order_date THEN 'exact'
        ELSE 'fallback'
    END AS exchange_rate_match_type

FROM matched_rates
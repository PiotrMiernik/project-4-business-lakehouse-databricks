WITH orders AS (

    SELECT *
    FROM {{ ref('int_orders_enriched') }}

),

customers AS (

    SELECT customer_key
    FROM {{ ref('dim_customers') }}

),

dates AS (

    SELECT
        date_key,
        date
    FROM {{ ref('dim_date') }}

),

currencies AS (

    SELECT
        currency_key,
        currency_code
    FROM {{ ref('dim_currency') }}
    WHERE currency_key <> 'UNKNOWN'

),

statuses AS (

    SELECT
        order_status_key,
        status
    FROM {{ ref('dim_order_status') }}
    WHERE order_status_key <> 'UNKNOWN'

)

SELECT
    -- Fact surrogate key
    {{ generate_surrogate_key(['o.order_id']) }} AS order_key,

    -- Dimension foreign keys
    COALESCE(c.customer_key, 'UNKNOWN') AS customer_key,
    COALESCE(d.date_key, -1) AS date_key,
    COALESCE(cr.currency_key, 'UNKNOWN') AS currency_key,
    COALESCE(s.order_status_key, 'UNKNOWN') AS order_status_key,

    -- Business identifiers
    o.order_id,
    o.customer_id,

    -- Transaction context
    o.order_timestamp,
    o.currency,

    -- Original transaction amounts
    o.total,
    o.discounted_total,

    -- Reporting currency amounts
    o.total_eur,
    o.discounted_total_eur,

    -- Order metrics
    o.total_products,
    o.total_quantity,

    -- Data quality metadata
    o.customer_match_type,
    o.exchange_rate,
    o.exchange_rate_date,
    o.exchange_rate_age_days,
    o.exchange_rate_match_type,

    -- Technical metadata
    o._ingested_at,
    o._source_file

FROM orders AS o

LEFT JOIN customers AS c
    ON o.customer_key = c.customer_key

LEFT JOIN dates AS d
    ON o.order_date = d.date

LEFT JOIN currencies AS cr
    ON o.currency = cr.currency_code

LEFT JOIN statuses AS s
    ON o.status = s.status
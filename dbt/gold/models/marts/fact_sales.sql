WITH order_items AS (

    SELECT *
    FROM {{ ref('int_order_items_enriched') }}

),

products AS (

    SELECT
        product_key,
        product_id
    FROM {{ ref('dim_products') }}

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
    {{ generate_surrogate_key([
        'i.order_id',
        'i.item_position'
    ]) }} AS sales_key,

    -- Dimension foreign keys
    COALESCE(p.product_key, 'UNKNOWN') AS product_key,
    COALESCE(c.customer_key, 'UNKNOWN') AS customer_key,
    COALESCE(d.date_key, -1) AS date_key,
    COALESCE(cr.currency_key, 'UNKNOWN') AS currency_key,
    COALESCE(s.order_status_key, 'UNKNOWN') AS order_status_key,

    -- Business identifiers
    i.order_id,
    i.item_position,
    i.product_id,
    i.customer_id,

    -- Transaction context
    i.order_timestamp,
    i.currency,

    -- Transaction measures
    i.quantity,
    i.unit_price,
    i.discount_percentage,
    i.total,
    i.discounted_total,

    -- Reporting currency amounts
    i.unit_price_eur,
    i.total_eur,
    i.discounted_total_eur,

    -- Data quality metadata
    i.customer_match_type,
    i.exchange_rate,
    i.exchange_rate_date,
    i.exchange_rate_age_days,
    i.exchange_rate_match_type,

    -- Technical metadata
    i._ingested_at,
    i._source_file

FROM order_items AS i

LEFT JOIN products AS p
    ON i.product_id = p.product_id

LEFT JOIN customers AS c
    ON i.customer_key = c.customer_key

LEFT JOIN dates AS d
    ON i.order_date = d.date

LEFT JOIN currencies AS cr
    ON i.currency = cr.currency_code

LEFT JOIN statuses AS s
    ON i.status = s.status
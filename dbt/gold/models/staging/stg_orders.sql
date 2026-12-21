SELECT
    order_id,
    customer_id,
    order_timestamp,
    CAST(order_timestamp AS DATE) AS order_date,
    currency,
    status,
    total,
    discounted_total,
    total_products,
    total_quantity,
    _ingested_at,
    _source_file
FROM {{ source('silver', 'orders') }}
SELECT
    order_id,
    item_position,
    product_id,
    quantity,
    unit_price,
    discount_percentage,
    total,
    discounted_total,
    _ingested_at,
    _source_file
FROM {{ source('silver', 'order_items') }}
SELECT
    product_id,
    sku,
    brand,
    price,
    updated_at
FROM {{ source('silver', 'products') }}
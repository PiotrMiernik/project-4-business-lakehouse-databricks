WITH products AS (

    SELECT
        {{ generate_surrogate_key(['product_id']) }} AS product_key,
        product_id,
        sku,
        title,
        description,
        category,
        brand,
        current_price,
        discount_percentage,
        rating,
        stock,
        availability_status,
        minimum_order_quantity,
        width,
        height,
        depth,
        barcode,
        created_at,
        updated_at,
        _ingested_at

    FROM {{ ref('stg_products') }}

),

unknown_member AS (

    SELECT
        'UNKNOWN' AS product_key,
        CAST(NULL AS BIGINT) AS product_id,
        'UNKNOWN' AS sku,
        'Unknown product' AS title,
        CAST(NULL AS STRING) AS description,
        'Unknown' AS category,
        'Unknown' AS brand,
        CAST(NULL AS DECIMAL(12,2)) AS current_price,
        CAST(NULL AS DOUBLE) AS discount_percentage,
        CAST(NULL AS DOUBLE) AS rating,
        CAST(NULL AS BIGINT) AS stock,
        'Unknown' AS availability_status,
        CAST(NULL AS BIGINT) AS minimum_order_quantity,
        CAST(NULL AS DOUBLE) AS width,
        CAST(NULL AS DOUBLE) AS height,
        CAST(NULL AS DOUBLE) AS depth,
        CAST(NULL AS STRING) AS barcode,
        CAST(NULL AS TIMESTAMP) AS created_at,
        CAST(NULL AS TIMESTAMP) AS updated_at,
        CAST(NULL AS TIMESTAMP) AS _ingested_at

)

SELECT * FROM products

UNION ALL

SELECT * FROM unknown_member
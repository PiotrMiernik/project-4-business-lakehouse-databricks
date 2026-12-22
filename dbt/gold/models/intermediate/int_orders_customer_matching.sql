WITH orders AS (

    SELECT
        order_id,
        customer_id,
        order_timestamp
    FROM {{ ref('stg_orders') }}

),

customers AS (

    SELECT
        user_id AS customer_id,
        valid_from,
        valid_to,
        {{ generate_surrogate_key([
            'user_id',
            "UNIX_MICROS(valid_from)"
        ]) }} AS customer_key
    FROM {{ ref('stg_users') }}

),

first_customer_version AS (

    SELECT
        customer_id,
        valid_from,
        customer_key
    FROM customers
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY customer_id
        ORDER BY valid_from ASC
    ) = 1

),

matched_orders AS (

    SELECT
        o.order_id,
        o.customer_id,
        o.order_timestamp,

        COALESCE(
            c.customer_key,
            f.customer_key,
            'UNKNOWN'
        ) AS customer_key,

        CASE
            WHEN c.customer_key IS NOT NULL THEN 'exact'
            WHEN f.customer_key IS NOT NULL THEN 'fallback'
            ELSE 'unknown'
        END AS customer_match_type,

        COALESCE(
            c.valid_from,
            f.valid_from
        ) AS customer_valid_from

    FROM orders AS o

    LEFT JOIN customers AS c
        ON o.customer_id = c.customer_id
        AND o.order_timestamp >= c.valid_from
        AND (
            o.order_timestamp < c.valid_to
            OR c.valid_to IS NULL
        )

    LEFT JOIN first_customer_version AS f
        ON o.customer_id = f.customer_id
        AND o.order_timestamp < f.valid_from
        AND c.customer_key IS NULL

)

SELECT *
FROM matched_orders
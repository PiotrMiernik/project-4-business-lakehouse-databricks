WITH statuses AS (

    SELECT DISTINCT
        status
    FROM {{ ref('stg_orders') }}
    WHERE status IS NOT NULL

),

status_dimension AS (

    SELECT
        {{ generate_surrogate_key(['status']) }} AS order_status_key,
        status
    FROM statuses

),

unknown_member AS (

    SELECT
        'UNKNOWN' AS order_status_key,
        'UNKNOWN' AS status

)

SELECT * FROM status_dimension

UNION ALL

SELECT * FROM unknown_member
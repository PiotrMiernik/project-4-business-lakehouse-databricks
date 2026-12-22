WITH currencies AS (

    SELECT currency AS currency_code
    FROM {{ ref('stg_orders') }}

    UNION

    SELECT currency AS currency_code
    FROM {{ ref('stg_exchange_rates') }}

    UNION

    SELECT 'EUR' AS currency_code

),

currency_dimension AS (

    SELECT
        {{ generate_surrogate_key(['currency_code']) }} AS currency_key,
        currency_code,
        currency_code = 'EUR' AS is_reporting_currency

    FROM currencies
    WHERE currency_code IS NOT NULL

),

unknown_member AS (

    SELECT
        'UNKNOWN' AS currency_key,
        'UNKNOWN' AS currency_code,
        FALSE AS is_reporting_currency

)

SELECT * FROM currency_dimension

UNION ALL

SELECT * FROM unknown_member
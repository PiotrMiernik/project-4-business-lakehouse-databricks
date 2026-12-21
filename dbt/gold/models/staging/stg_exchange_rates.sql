SELECT
    date AS rate_date,
    currency,
    rate,
    _ingested_at,
    _source_file
FROM {{ source('silver', 'exchange_rates') }}
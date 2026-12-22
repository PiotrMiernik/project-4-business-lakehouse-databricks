WITH customers AS (

    SELECT
        {{ generate_surrogate_key([
            'user_id',
            'UNIX_MICROS(valid_from)'
        ]) }} AS customer_key,

        user_id AS customer_id,
        first_name,
        last_name,
        gender,
        birth_date,
        city,
        state,
        state_code,
        country,
        postal_code,
        company_name,
        company_department,
        company_title,
        role,

        -- SCD Type 2 attributes
        valid_from,
        valid_to,
        is_current,

        -- Technical metadata
        _ingested_at,
        _source_file

    FROM {{ ref('stg_users') }}

),

unknown_member AS (

    SELECT
        'UNKNOWN' AS customer_key,
        CAST(NULL AS BIGINT) AS customer_id,
        'Unknown' AS first_name,
        'Unknown' AS last_name,
        'Unknown' AS gender,
        CAST(NULL AS DATE) AS birth_date,
        'Unknown' AS city,
        'Unknown' AS state,
        CAST(NULL AS STRING) AS state_code,
        'Unknown' AS country,
        CAST(NULL AS STRING) AS postal_code,
        'Unknown' AS company_name,
        'Unknown' AS company_department,
        'Unknown' AS company_title,
        'Unknown' AS role,

        CAST(NULL AS TIMESTAMP) AS valid_from,
        CAST(NULL AS TIMESTAMP) AS valid_to,
        TRUE AS is_current,

        CAST(NULL AS TIMESTAMP) AS _ingested_at,
        CAST(NULL AS STRING) AS _source_file

)

SELECT * FROM customers

UNION ALL

SELECT * FROM unknown_member
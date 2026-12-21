SELECT
    user_id,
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
    _ingested_at,
    _source_file,
    __START_AT AS valid_from,
    __END_AT AS valid_to,
    CASE
        WHEN __END_AT IS NULL THEN TRUE
        ELSE FALSE
    END AS is_current
FROM {{ source('silver', 'users') }}
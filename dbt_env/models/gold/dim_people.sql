SELECT
    person_hash,
    TRIM(state) AS state,
    TRIM(district) AS district,
    CAST(signup_date AS DATE) AS signup_date,
    (CURRENT_DATE - CAST(signup_date AS DATE)) AS tenure_days
FROM {{ source('silver', 'people_anonymized') }}
WHERE person_hash IS NOT NULL
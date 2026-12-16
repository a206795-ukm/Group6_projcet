SELECT
    CAST(MD5(CAST(CAST(date AS DATE) AS TEXT) || '|' || TRIM(pollutant)) AS TEXT) AS pollution_key,
    CAST(date AS DATE) AS date,
    CAST(year AS INTEGER) AS year,
    CAST(month AS INTEGER) AS month,
    CAST(TRIM(pollutant) AS TEXT) AS pollutant,
    CAST(concentration AS DOUBLE PRECISION) AS concentration
FROM {{ source('silver', 'air_pollution_clean') }}
WHERE date IS NOT NULL
  AND pollutant IS NOT NULL
  AND concentration IS NOT NULL
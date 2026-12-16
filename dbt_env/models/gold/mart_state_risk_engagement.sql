WITH people_by_state AS (
    SELECT
        TRIM(state) AS state,
        COUNT(DISTINCT person_hash) AS total_citizens
    FROM {{ ref('dim_people') }}
    GROUP BY 1
),
interactions_by_state AS (
    SELECT
        TRIM(state) AS state,
        COUNT(DISTINCT interaction_id) AS total_interactions,
        COALESCE(SUM(amount_myr), 0) AS total_amount_myr,
        ROUND(AVG(amount_myr)::NUMERIC, 2) AS avg_amount_myr
    FROM {{ source('silver', 'interactions_clean') }}
    GROUP BY 1
),
alerts_by_state AS (
    SELECT
        p.state,
        COUNT(DISTINCT w.warning_key) AS active_alert_count,
        STRING_AGG(DISTINCT w.warning_title_en, '; ') AS alert_titles_en
    FROM people_by_state p
    LEFT JOIN {{ ref('fct_weather_alerts') }} w
        ON (COALESCE(w.heading_en, '') || ' ' || COALESCE(w.text_en, '')) ILIKE ('%' || p.state || '%')
    GROUP BY 1
)
SELECT
    p.state,
    p.total_citizens,
    COALESCE(i.total_interactions, 0) AS total_interactions,
    COALESCE(i.total_amount_myr, 0) AS total_amount_myr,
    COALESCE(i.avg_amount_myr, 0) AS avg_amount_myr,
    COALESCE(a.active_alert_count, 0) AS active_alert_count,
    COALESCE(a.alert_titles_en, 'No Active Warning') AS alert_titles_en
FROM people_by_state p
LEFT JOIN interactions_by_state i ON p.state = i.state
LEFT JOIN alerts_by_state a ON p.state = a.state
ORDER BY active_alert_count DESC, total_interactions DESC
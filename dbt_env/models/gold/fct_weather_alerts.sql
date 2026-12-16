SELECT
    MD5(
        COALESCE(CAST(issued_at AS TEXT), '') || '|' ||
        COALESCE(heading_en, '') || '|' ||
        COALESCE(CAST(valid_from AS TEXT), '')
    ) AS warning_key,
    issued_at,
    valid_from,
    valid_to,
    warning_title_en,
    heading_en,
    text_en,
    instruction_en,
    warning_title_bm,
    heading_bm,
    text_bm,
    instruction_bm
FROM {{ source('silver', 'weather_warning') }}
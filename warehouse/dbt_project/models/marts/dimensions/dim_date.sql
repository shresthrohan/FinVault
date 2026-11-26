WITH date_spine AS (
    SELECT generate_series(
        DATE '2010-01-01',
        DATE '2032-12-31',
        INTERVAL '1 day'
    )::date AS full_date
)
SELECT
    CAST(TO_CHAR(full_date, 'YYYYMMDD') AS INTEGER) AS date_key,
    full_date,
    EXTRACT(DAY FROM full_date)::INTEGER AS day,
    EXTRACT(MONTH FROM full_date)::INTEGER AS month,
    TRIM(TO_CHAR(full_date, 'Month')) AS month_name,
    EXTRACT(QUARTER FROM full_date)::INTEGER AS quarter,
    EXTRACT(YEAR FROM full_date)::INTEGER AS year,
    TRIM(TO_CHAR(full_date, 'Day')) AS weekday,
    (EXTRACT(ISODOW FROM full_date) IN (6, 7)) AS is_weekend
FROM date_spine

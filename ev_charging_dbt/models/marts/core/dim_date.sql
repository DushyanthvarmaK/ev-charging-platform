{{ config(materialized='table') }}

WITH date_bounds AS (

    SELECT
        MIN(connection_date)::timestamp AS first_date,
        MAX(connection_date)::timestamp AS last_date
    FROM {{ ref('int_charging_sessions') }}

),

calendar_dates AS (

    SELECT generated_date::date AS date_day
    FROM date_bounds
    CROSS JOIN LATERAL generate_series(
        first_date,
        last_date,
        INTERVAL '1 day'
    ) AS dates(generated_date)

)

SELECT
    date_day,
    EXTRACT(YEAR FROM date_day)::integer AS year,
    EXTRACT(QUARTER FROM date_day)::integer AS quarter,
    EXTRACT(MONTH FROM date_day)::integer AS month,
    TO_CHAR(date_day, 'FMMonth') AS month_name,
    EXTRACT(DAY FROM date_day)::integer AS day_of_month,
    EXTRACT(ISODOW FROM date_day)::integer AS day_of_week,
    TO_CHAR(date_day, 'FMDay') AS day_name,
    EXTRACT(WEEK FROM date_day)::integer AS week_of_year,
    EXTRACT(ISOYEAR FROM date_day)::integer AS iso_year,
    CASE
        WHEN EXTRACT(ISODOW FROM date_day) IN (6, 7) THEN 'weekend'
        ELSE 'weekday'
    END AS day_type,
    EXTRACT(ISODOW FROM date_day) IN (6, 7) AS is_weekend,
    DATE_TRUNC('month', date_day)::date AS month_start
FROM calendar_dates

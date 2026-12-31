{{ config(materialized='table') }}

WITH statuses AS (

    SELECT *
    FROM (
        VALUES
            ('valid'::text),
            ('missing'::text),
            ('invalid'::text)
    ) AS status_values(charging_time_status)

),

quality_metrics AS (

    SELECT
        charging_time_status,
        COUNT(*) AS session_count,
        SUM(energy_kwh) AS total_energy_kwh,
        SUM(duration_minutes) AS total_connection_minutes,
        SUM(idle_duration_minutes) AS total_idle_minutes
    FROM {{ ref('fct_charging_sessions') }}
    GROUP BY charging_time_status

),

total_sessions AS (

    SELECT COUNT(*) AS all_session_count
    FROM {{ ref('fct_charging_sessions') }}

)

SELECT
    statuses.charging_time_status,
    COALESCE(quality_metrics.session_count, 0) AS session_count,
    COALESCE(quality_metrics.total_energy_kwh, 0) AS total_energy_kwh,
    COALESCE(quality_metrics.total_connection_minutes, 0)
        AS total_connection_minutes,
    COALESCE(quality_metrics.total_idle_minutes, 0) AS total_idle_minutes,
    {{ safe_divide(
        'COALESCE(quality_metrics.session_count, 0) * 100.0',
        'total_sessions.all_session_count'
    ) }} AS session_percentage
FROM statuses
LEFT JOIN quality_metrics
    ON statuses.charging_time_status = quality_metrics.charging_time_status
CROSS JOIN total_sessions

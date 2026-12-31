{{ config(materialized='table') }}

WITH hours AS (

    SELECT generate_series(0, 23)::integer AS connection_hour

),

hourly_metrics AS (

    SELECT
        connection_hour,
        COUNT(*) AS session_count,
        SUM(energy_kwh) AS total_energy_kwh,
        SUM(duration_minutes) AS occupied_station_minutes
    FROM {{ ref('fct_charging_sessions') }}
    GROUP BY connection_hour

)

SELECT
    hours.connection_hour,
    COALESCE(hourly_metrics.session_count, 0) AS session_count,
    COALESCE(hourly_metrics.total_energy_kwh, 0) AS total_energy_kwh,
    COALESCE(hourly_metrics.occupied_station_minutes, 0)
        AS occupied_station_minutes,
    {{ safe_divide(
        'hourly_metrics.total_energy_kwh',
        'hourly_metrics.occupied_station_minutes / 60.0'
    ) }}
        AS weighted_avg_connection_power_kw
FROM hours
LEFT JOIN hourly_metrics
    ON hours.connection_hour = hourly_metrics.connection_hour

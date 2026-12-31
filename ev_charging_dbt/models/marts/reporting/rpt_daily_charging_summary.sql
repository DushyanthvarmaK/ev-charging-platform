{{ config(materialized='table') }}

WITH daily_metrics AS (

    SELECT
        connection_date,
        COUNT(*) AS session_count,
        COUNT(*) FILTER (WHERE charging_time_status = 'valid')
            AS completed_session_count,
        SUM(energy_kwh) AS total_energy_kwh,
        SUM(duration_minutes) AS occupied_station_minutes,
        SUM(energy_kwh) FILTER (WHERE charging_time_status = 'valid')
            AS energy_with_valid_completion_kwh,
        SUM(time_to_charge_completion_minutes)
            AS total_time_to_completion_minutes,
        SUM(idle_duration_minutes) AS total_idle_minutes,
        SUM(duration_minutes) FILTER (WHERE charging_time_status = 'valid')
            AS valid_completion_connection_minutes
    FROM {{ ref('fct_charging_sessions') }}
    GROUP BY connection_date

)

SELECT
    date_dim.date_day AS connection_date,
    date_dim.year,
    date_dim.quarter,
    date_dim.month,
    date_dim.day_type,
    date_dim.is_weekend,
    daily_metrics.session_count,
    daily_metrics.completed_session_count,
    daily_metrics.total_energy_kwh,
    daily_metrics.occupied_station_minutes,
    {{ safe_divide(
        'daily_metrics.total_energy_kwh',
        'daily_metrics.session_count'
    ) }}
        AS avg_energy_per_session_kwh,
    {{ safe_divide(
        'daily_metrics.total_energy_kwh',
        'daily_metrics.occupied_station_minutes / 60.0'
    ) }}
        AS weighted_avg_connection_power_kw,
    {{ safe_divide(
        'daily_metrics.energy_with_valid_completion_kwh',
        'daily_metrics.total_time_to_completion_minutes / 60.0'
    ) }}
        AS weighted_avg_power_until_completion_kw,
    daily_metrics.total_idle_minutes,
    {{ safe_divide(
        'daily_metrics.total_idle_minutes * 100.0',
        'daily_metrics.valid_completion_connection_minutes'
    ) }}
        AS idle_percentage
FROM daily_metrics
INNER JOIN {{ ref('dim_date') }} AS date_dim
    ON daily_metrics.connection_date = date_dim.date_day

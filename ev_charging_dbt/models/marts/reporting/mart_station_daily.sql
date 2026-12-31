{{ config(materialized='table') }}

WITH station_daily_metrics AS (

    SELECT
        station_id,
        connection_date AS date_day,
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
    GROUP BY station_id, connection_date

)

SELECT
    metrics.station_id,
    stations.space_id,
    stations.site_id,
    stations.cluster_id,
    stations.timezone,
    dates.date_day,
    dates.year,
    dates.quarter,
    dates.month,
    dates.month_name,
    dates.day_of_month,
    dates.day_of_week,
    dates.day_name,
    dates.day_type,
    dates.is_weekend,
    dates.month_start,
    metrics.session_count,
    metrics.completed_session_count,
    metrics.total_energy_kwh,
    metrics.occupied_station_minutes,
    {{ safe_divide('metrics.total_energy_kwh', 'metrics.session_count') }}
        AS avg_energy_per_session_kwh,
    {{ safe_divide(
        'metrics.total_energy_kwh',
        'metrics.occupied_station_minutes / 60.0'
    ) }}
        AS weighted_avg_connection_power_kw,
    {{ safe_divide(
        'metrics.energy_with_valid_completion_kwh',
        'metrics.total_time_to_completion_minutes / 60.0'
    ) }}
        AS weighted_avg_power_until_completion_kw,
    metrics.total_idle_minutes,
    {{ safe_divide(
        'metrics.total_idle_minutes * 100.0',
        'metrics.valid_completion_connection_minutes'
    ) }}
        AS idle_percentage
FROM station_daily_metrics AS metrics
INNER JOIN {{ ref('dim_stations') }} AS stations
    ON metrics.station_id = stations.station_id
INNER JOIN {{ ref('dim_date') }} AS dates
    ON metrics.date_day = dates.date_day

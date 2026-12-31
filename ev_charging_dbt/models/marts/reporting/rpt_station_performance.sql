{{ config(materialized='table') }}

WITH station_metrics AS (

    SELECT
        station_id,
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
            AS valid_completion_connection_minutes,
        MAX(connection_date) AS last_session_date
    FROM {{ ref('fct_charging_sessions') }}
    GROUP BY station_id

)

SELECT
    stations.station_id,
    stations.space_id,
    stations.site_id,
    stations.cluster_id,
    stations.timezone,
    station_metrics.last_session_date,
    station_metrics.session_count,
    station_metrics.completed_session_count,
    station_metrics.total_energy_kwh,
    station_metrics.occupied_station_minutes,
    {{ safe_divide(
        'station_metrics.total_energy_kwh',
        'station_metrics.session_count'
    ) }}
        AS avg_energy_per_session_kwh,
    {{ safe_divide(
        'station_metrics.total_energy_kwh',
        'station_metrics.occupied_station_minutes / 60.0'
    ) }}
        AS weighted_avg_connection_power_kw,
    {{ safe_divide(
        'station_metrics.energy_with_valid_completion_kwh',
        'station_metrics.total_time_to_completion_minutes / 60.0'
    ) }}
        AS weighted_avg_power_until_completion_kw,
    station_metrics.total_idle_minutes,
    {{ safe_divide(
        'station_metrics.total_idle_minutes * 100.0',
        'station_metrics.valid_completion_connection_minutes'
    ) }}
        AS idle_percentage
FROM station_metrics
INNER JOIN {{ ref('dim_stations') }} AS stations
    ON station_metrics.station_id = stations.station_id

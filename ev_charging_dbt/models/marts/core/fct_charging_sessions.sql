{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='session_id'
    )
}}

WITH source_sessions AS (

    SELECT
        sessions.session_id,
        sessions.station_id,
        sessions.connection_date,
        sessions.connection_time,
        sessions.disconnect_time,
        sessions.done_charging_time,
        sessions.connection_hour,
        sessions.energy_kwh,
        sessions.duration_minutes,
        sessions.avg_connection_power_kw,
        sessions.time_to_charge_completion_minutes,
        sessions.idle_duration_minutes,
        sessions.avg_power_until_completion_kw,
        sessions.idle_percentage,
        sessions.charging_time_status,
        sessions.loaded_at
    FROM {{ ref('int_charging_sessions') }} AS sessions
    {% if is_incremental() %}
    CROSS JOIN (
        SELECT MAX(loaded_at) AS max_loaded_at
        FROM {{ this }}
    ) AS watermark
    WHERE watermark.max_loaded_at IS NULL
        OR sessions.loaded_at IS NULL
        OR sessions.loaded_at >= watermark.max_loaded_at - INTERVAL '1 day'
    {% endif %}

)

SELECT
    session_id,
    station_id,
    connection_date,
    connection_time,
    disconnect_time,
    done_charging_time,
    connection_hour,
    energy_kwh,
    duration_minutes,
    avg_connection_power_kw,
    time_to_charge_completion_minutes,
    idle_duration_minutes,
    avg_power_until_completion_kw,
    idle_percentage,
    charging_time_status,
    loaded_at
FROM source_sessions

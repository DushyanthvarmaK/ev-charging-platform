SELECT
    session_id,
    duration_minutes,
    EXTRACT(EPOCH FROM (disconnect_time - connection_time)) / 60.0
        AS expected_duration_minutes
FROM {{ ref('stg_charging_sessions') }}
WHERE ABS(
    duration_minutes
    - EXTRACT(EPOCH FROM (disconnect_time - connection_time)) / 60.0
) > 0.000001

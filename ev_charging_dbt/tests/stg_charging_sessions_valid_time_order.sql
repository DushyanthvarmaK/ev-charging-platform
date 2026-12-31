SELECT
    session_id,
    connection_time,
    disconnect_time
FROM {{ ref('stg_charging_sessions') }}
WHERE disconnect_time < connection_time

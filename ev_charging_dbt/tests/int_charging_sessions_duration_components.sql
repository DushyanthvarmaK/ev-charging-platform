SELECT
    session_id,
    charging_time_status,
    time_to_charge_completion_minutes,
    idle_duration_minutes,
    duration_minutes
FROM {{ ref('int_charging_sessions') }}
WHERE (
    charging_time_status = 'valid'
    AND (
        time_to_charge_completion_minutes IS NULL
        OR idle_duration_minutes IS NULL
        OR time_to_charge_completion_minutes < 0
        OR idle_duration_minutes < 0
        OR ABS(
            time_to_charge_completion_minutes
            + idle_duration_minutes
            - duration_minutes
        ) > 0.000001
    )
)
OR (
    charging_time_status <> 'valid'
    AND (
        time_to_charge_completion_minutes IS NOT NULL
        OR idle_duration_minutes IS NOT NULL
        OR avg_power_until_completion_kw IS NOT NULL
        OR idle_percentage IS NOT NULL
    )
)

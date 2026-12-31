SELECT
    session_id,
    connection_hour,
    day_of_week,
    day_type,
    avg_connection_power_kw,
    time_to_charge_completion_minutes,
    idle_duration_minutes,
    avg_power_until_completion_kw,
    idle_percentage
FROM {{ ref('int_charging_sessions') }}
WHERE energy_kwh < 0
   OR connection_hour NOT BETWEEN 0 AND 23
   OR day_of_week NOT BETWEEN 1 AND 7
   OR (
       day_of_week BETWEEN 1 AND 5
       AND day_type <> 'Weekday'
   )
   OR (
       day_of_week IN (6, 7)
       AND day_type <> 'Weekend'
   )
   OR (
       avg_connection_power_kw IS NOT NULL
       AND avg_connection_power_kw < 0
   )
   OR (
       time_to_charge_completion_minutes IS NOT NULL
       AND time_to_charge_completion_minutes < 0
   )
   OR (
       idle_duration_minutes IS NOT NULL
       AND idle_duration_minutes < 0
   )
   OR (
       avg_power_until_completion_kw IS NOT NULL
       AND avg_power_until_completion_kw < 0
   )
   OR (
       idle_percentage IS NOT NULL
       AND idle_percentage NOT BETWEEN 0 AND 100
   )

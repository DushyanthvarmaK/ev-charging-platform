SELECT
    session_id,
    energy_kwh
FROM {{ ref('stg_charging_sessions') }}
WHERE energy_kwh < 0

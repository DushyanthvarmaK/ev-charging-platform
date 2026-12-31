{{ config(materialized='view') }}

WITH staging AS (

    SELECT *
    FROM {{ ref('stg_charging_sessions') }}

),

localized AS (

    SELECT
        *,
        connection_time AT TIME ZONE timezone AS connection_time_local,
        disconnect_time AT TIME ZONE timezone AS disconnect_time_local
    FROM staging

),

classified AS (

    SELECT
        *,
        CASE
            WHEN done_charging_time IS NULL THEN 'missing'
            WHEN done_charging_time < connection_time
                OR done_charging_time > disconnect_time THEN 'invalid'
            ELSE 'valid'
        END AS charging_time_status,
        CASE
            WHEN done_charging_time IS NULL THEN 'not_recorded'
            WHEN done_charging_time < connection_time THEN 'before_connection'
            WHEN done_charging_time > disconnect_time THEN 'after_disconnect'
            ELSE 'within_session'
        END AS done_charging_time_status
    FROM localized

),

calculated AS (

    SELECT
        record_id,
        session_id,
        station_id,
        space_id,
        site_id,
        cluster_id,
        connection_time,
        disconnect_time,
        done_charging_time,
        energy_kwh,
        timezone,
        user_id,
        user_inputs,
        duration_minutes,
        loaded_at,
        connection_time_local,
        disconnect_time_local,
        connection_time_local::date AS connection_date,
        EXTRACT(HOUR FROM connection_time_local)::integer AS connection_hour,
        EXTRACT(ISODOW FROM connection_time_local)::integer AS day_of_week,
        CASE
            WHEN EXTRACT(ISODOW FROM connection_time_local) IN (6, 7)
                THEN 'Weekend'
            ELSE 'Weekday'
        END AS day_type,
        charging_time_status,
        done_charging_time_status,
        CASE
            WHEN duration_minutes > 0
                THEN {{ safe_divide('energy_kwh', 'duration_minutes / 60.0') }}
        END AS avg_connection_power_kw,
        CASE
            WHEN charging_time_status = 'valid'
                THEN {{ safe_divide(
                    'EXTRACT(EPOCH FROM (done_charging_time - connection_time))',
                    '60.0'
                ) }}
        END AS time_to_charge_completion_minutes,
        CASE
            WHEN charging_time_status = 'valid'
                THEN {{ safe_divide(
                    'EXTRACT(EPOCH FROM (disconnect_time - done_charging_time))',
                    '60.0'
                ) }}
        END AS idle_duration_minutes,
        CASE
            WHEN charging_time_status = 'valid'
                THEN {{ safe_divide(
                    'EXTRACT(EPOCH FROM (done_charging_time - connection_time))',
                    '60.0'
                ) }}
        END AS charging_duration_minutes,
        CASE
            WHEN charging_time_status = 'valid'
                THEN {{ safe_divide(
                    'EXTRACT(EPOCH FROM (disconnect_time - done_charging_time))',
                    '60.0'
                ) }}
        END AS post_charge_minutes,
        NULLIF(BTRIM(user_id), '') IS NOT NULL AS is_user_claimed
    FROM classified

),

featured AS (

    SELECT
        *,
        CASE
            WHEN charging_time_status = 'valid'
                AND time_to_charge_completion_minutes > 0
                THEN {{ safe_divide(
                    'energy_kwh',
                    'time_to_charge_completion_minutes / 60.0'
                ) }}
        END AS avg_power_until_completion_kw,
        CASE
            WHEN charging_time_status = 'valid'
                AND duration_minutes > 0
                THEN {{ safe_divide(
                    'idle_duration_minutes',
                    'duration_minutes'
                ) }} * 100.0
        END AS idle_percentage
    FROM calculated

)

SELECT *
FROM featured

{{ config(materialized='view') }}

WITH source_data AS (

    SELECT *
    FROM {{ source('landing', 'charging_sessions') }}

),

renamed AS (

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
        kwh_delivered AS energy_kwh,
        timezone,
        user_id,
        user_inputs,
        session_duration_minutes AS duration_minutes,
        loaded_at
    FROM source_data

)

SELECT * FROM renamed
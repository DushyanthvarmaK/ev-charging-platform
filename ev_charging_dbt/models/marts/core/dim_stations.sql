{{ config(materialized='table') }}

WITH station_observations AS (

    SELECT
        station_id,
        space_id,
        site_id,
        cluster_id,
        timezone,
        connection_time,
        session_id,
        ROW_NUMBER() OVER (
            PARTITION BY station_id
            ORDER BY connection_time DESC, session_id DESC
        ) AS observation_rank
    FROM {{ ref('int_charging_sessions') }}

)

SELECT
    station_id,
    space_id,
    site_id,
    cluster_id,
    timezone
FROM station_observations
WHERE observation_rank = 1

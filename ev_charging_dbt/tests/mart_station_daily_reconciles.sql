WITH fact_totals AS (

    SELECT
        station_id,
        connection_date AS date_day,
        COUNT(*) AS session_count,
        SUM(energy_kwh) AS total_energy_kwh,
        SUM(duration_minutes) AS occupied_station_minutes
    FROM {{ ref('fct_charging_sessions') }}
    GROUP BY station_id, connection_date

),

report_totals AS (

    SELECT
        station_id,
        date_day,
        session_count,
        total_energy_kwh,
        occupied_station_minutes
    FROM {{ ref('mart_station_daily') }}

)

SELECT
    COALESCE(fact_totals.station_id, report_totals.station_id) AS station_id,
    COALESCE(fact_totals.date_day, report_totals.date_day) AS date_day
FROM fact_totals
FULL OUTER JOIN report_totals
    ON fact_totals.station_id = report_totals.station_id
    AND fact_totals.date_day = report_totals.date_day
WHERE fact_totals.session_count IS DISTINCT FROM report_totals.session_count
    OR ABS(COALESCE(fact_totals.total_energy_kwh, 0)
        - COALESCE(report_totals.total_energy_kwh, 0)) > 0.000001
    OR ABS(COALESCE(fact_totals.occupied_station_minutes, 0)
        - COALESCE(report_totals.occupied_station_minutes, 0)) > 0.000001

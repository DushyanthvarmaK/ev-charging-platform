WITH fact_totals AS (

    SELECT
        station_id,
        COUNT(*) AS session_count,
        SUM(energy_kwh) AS total_energy_kwh,
        SUM(duration_minutes) AS occupied_station_minutes
    FROM {{ ref('fct_charging_sessions') }}
    GROUP BY station_id

),

report_totals AS (

    SELECT
        station_id,
        session_count,
        total_energy_kwh,
        occupied_station_minutes
    FROM {{ ref('rpt_station_performance') }}

)

SELECT
    COALESCE(fact_totals.station_id, report_totals.station_id) AS station_id
FROM fact_totals
FULL OUTER JOIN report_totals
    ON fact_totals.station_id = report_totals.station_id
WHERE fact_totals.session_count IS DISTINCT FROM report_totals.session_count
    OR ABS(COALESCE(fact_totals.total_energy_kwh, 0)
        - COALESCE(report_totals.total_energy_kwh, 0)) > 0.000001
    OR ABS(COALESCE(fact_totals.occupied_station_minutes, 0)
        - COALESCE(report_totals.occupied_station_minutes, 0)) > 0.000001

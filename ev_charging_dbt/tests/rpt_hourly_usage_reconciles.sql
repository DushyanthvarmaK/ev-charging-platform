WITH fact_totals AS (

    SELECT
        connection_hour,
        COUNT(*) AS session_count,
        SUM(energy_kwh) AS total_energy_kwh,
        SUM(duration_minutes) AS occupied_station_minutes
    FROM {{ ref('fct_charging_sessions') }}
    GROUP BY connection_hour

),

report_totals AS (

    SELECT
        connection_hour,
        session_count,
        total_energy_kwh,
        occupied_station_minutes
    FROM {{ ref('rpt_hourly_usage') }}

)

SELECT
    COALESCE(fact_totals.connection_hour, report_totals.connection_hour)
        AS connection_hour
FROM fact_totals
FULL OUTER JOIN report_totals
    ON fact_totals.connection_hour = report_totals.connection_hour
WHERE fact_totals.session_count IS DISTINCT FROM report_totals.session_count
    OR ABS(COALESCE(fact_totals.total_energy_kwh, 0)
        - COALESCE(report_totals.total_energy_kwh, 0)) > 0.000001
    OR ABS(COALESCE(fact_totals.occupied_station_minutes, 0)
        - COALESCE(report_totals.occupied_station_minutes, 0)) > 0.000001

WITH fact_totals AS (

    SELECT
        charging_time_status,
        COUNT(*) AS session_count,
        SUM(energy_kwh) AS total_energy_kwh,
        SUM(duration_minutes) AS total_connection_minutes
    FROM {{ ref('fct_charging_sessions') }}
    GROUP BY charging_time_status

),

report_totals AS (

    SELECT
        charging_time_status,
        session_count,
        total_energy_kwh,
        total_connection_minutes
    FROM {{ ref('rpt_charging_data_quality') }}

)

SELECT
    COALESCE(fact_totals.charging_time_status, report_totals.charging_time_status)
        AS charging_time_status
FROM fact_totals
FULL OUTER JOIN report_totals
    ON fact_totals.charging_time_status = report_totals.charging_time_status
WHERE fact_totals.session_count IS DISTINCT FROM report_totals.session_count
    OR ABS(COALESCE(fact_totals.total_energy_kwh, 0)
        - COALESCE(report_totals.total_energy_kwh, 0)) > 0.000001
    OR ABS(COALESCE(fact_totals.total_connection_minutes, 0)
        - COALESCE(report_totals.total_connection_minutes, 0)) > 0.000001

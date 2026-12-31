WITH expected_statuses AS (

    SELECT status
    FROM (
        VALUES
            ('valid'::text),
            ('invalid'::text),
            ('missing'::text)
    ) AS expected(status)

),

actual_statuses AS (

    SELECT charging_time_status AS status
    FROM {{ ref('charging_status_lookup') }}

)

SELECT
    COALESCE(expected_statuses.status, actual_statuses.status) AS unexpected_or_missing_status
FROM expected_statuses
FULL OUTER JOIN actual_statuses
    ON expected_statuses.status = actual_statuses.status
WHERE expected_statuses.status IS NULL
    OR actual_statuses.status IS NULL

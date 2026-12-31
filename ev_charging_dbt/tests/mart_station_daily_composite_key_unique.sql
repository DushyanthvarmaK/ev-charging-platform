SELECT
    station_id,
    date_day,
    COUNT(*) AS row_count
FROM {{ ref('mart_station_daily') }}
GROUP BY station_id, date_day
HAVING COUNT(*) > 1

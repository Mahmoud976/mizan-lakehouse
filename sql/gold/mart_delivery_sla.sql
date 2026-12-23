SELECT
    carrier,
    service_level,
    COUNT(*) AS shipments,
    SUM(CASE WHEN is_on_time = 1 THEN 1 ELSE 0 END) AS on_time,
    ROUND(100.0 * SUM(CASE WHEN is_on_time = 1 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS on_time_pct,
    ROUND(AVG(CAST(days_in_transit AS DOUBLE)), 2) AS avg_days_in_transit,
    SUM(CASE WHEN days_late >= 3 THEN 1 ELSE 0 END) AS late_3plus,
    ROUND(AVG(CAST(days_late AS DOUBLE)), 2) AS avg_days_late
FROM fact_fulfilment
WHERE delivered_ts IS NOT NULL
GROUP BY 1, 2
ORDER BY 1, 2

SELECT
    CAST(DATE_TRUNC('month', date_key) AS DATE) AS month,
    COUNT(*) AS shipments,
    ROUND(100.0 * SUM(CASE WHEN is_on_time = 1 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS on_time_pct,
    ROUND(AVG(CAST(days_in_transit AS DOUBLE)), 2) AS avg_days_in_transit
FROM fact_fulfilment
WHERE delivered_ts IS NOT NULL
GROUP BY 1
ORDER BY 1

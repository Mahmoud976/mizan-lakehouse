SELECT
    CAST(DATE_TRUNC('month', f.date_key) AS DATE) AS month,
    c.channel,
    ROUND(SUM(f.revenue_usd), 2) AS revenue_usd,
    COUNT(DISTINCT f.order_id)   AS orders,
    ROUND(SUM(f.revenue_usd) / NULLIF(COUNT(DISTINCT f.order_id), 0), 2) AS aov_usd
FROM fact_sales f
JOIN dim_channel c ON c.channel_key = f.channel_key
WHERE f.is_revenue = 1
GROUP BY 1, 2
ORDER BY 1, 3 DESC

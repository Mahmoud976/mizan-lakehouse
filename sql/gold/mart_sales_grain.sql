-- Month x channel x category: the cube the dashboard filters against.
SELECT
    CAST(DATE_TRUNC('month', f.date_key) AS DATE) AS month,
    ch.channel,
    f.category,
    ROUND(SUM(f.revenue_usd), 2) AS revenue_usd,
    ROUND(SUM(f.margin_usd), 2)  AS margin_usd,
    COUNT(DISTINCT f.order_id)   AS orders,
    SUM(f.quantity)              AS units
FROM fact_sales f
JOIN dim_channel ch ON ch.channel_key = f.channel_key
WHERE f.is_revenue = 1
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3

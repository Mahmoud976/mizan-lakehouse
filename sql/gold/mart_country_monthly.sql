SELECT
    CAST(DATE_TRUNC('month', f.date_key) AS DATE) AS month,
    co.country_code,
    ROUND(SUM(f.revenue_usd), 2) AS revenue_usd,
    COUNT(DISTINCT f.order_id)   AS orders,
    COUNT(DISTINCT f.customer_key) AS customers
FROM fact_sales f
JOIN dim_country co ON co.country_key = f.country_key
WHERE f.is_revenue = 1
GROUP BY 1, 2
ORDER BY 1, 3 DESC

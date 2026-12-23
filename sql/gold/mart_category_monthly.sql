SELECT
    CAST(DATE_TRUNC('month', date_key) AS DATE) AS month,
    category,
    ROUND(SUM(revenue_usd), 2) AS revenue_usd,
    SUM(quantity)              AS units,
    ROUND(SUM(margin_usd), 2)  AS margin_usd,
    ROUND(100.0 * SUM(margin_usd) / NULLIF(SUM(revenue_usd), 0), 2) AS margin_pct
FROM fact_sales
WHERE is_revenue = 1
GROUP BY 1, 2
ORDER BY 1, 3 DESC

SELECT
    MIN(date_key) AS period_start,
    MAX(date_key) AS period_end,
    COUNT(*) AS sales_rows,
    COUNT(DISTINCT order_id) AS orders,
    COUNT(DISTINCT customer_key) AS customers,
    ROUND(SUM(revenue_usd), 2) AS revenue_usd,
    ROUND(SUM(revenue_egp), 2) AS revenue_egp,
    ROUND(SUM(margin_usd), 2) AS margin_usd,
    ROUND(100.0 * SUM(margin_usd) / NULLIF(SUM(revenue_usd), 0), 2) AS margin_pct,
    ROUND(SUM(revenue_usd) / NULLIF(COUNT(DISTINCT order_id), 0), 2) AS aov_usd,
    ROUND(SUM(revenue_usd) / NULLIF(COUNT(DISTINCT customer_key), 0), 2) AS revenue_per_customer_usd,
    (SELECT ROUND(100.0 * SUM(CASE WHEN is_on_time = 1 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2)
       FROM fact_fulfilment WHERE delivered_ts IS NOT NULL) AS on_time_pct,
    (SELECT ROUND(100.0 * COUNT(*) / NULLIF((SELECT COUNT(*) FROM fact_sales WHERE is_revenue = 1), 0), 3)
       FROM fact_returns) AS return_rate_pct,
    (SELECT ROUND(SUM(refund_usd), 2) FROM fact_returns) AS refunds_usd
FROM fact_sales
WHERE is_revenue = 1

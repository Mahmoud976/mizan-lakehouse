WITH monthly AS (
    SELECT
        CAST(DATE_TRUNC('month', date_key) AS DATE) AS month,
        SUM(revenue_usd)  AS revenue_usd,
        SUM(revenue_egp)  AS revenue_egp,
        SUM(margin_usd)   AS margin_usd,
        COUNT(DISTINCT order_id) AS orders,
        COUNT(DISTINCT customer_key) AS active_customers,
        SUM(quantity)     AS units
    FROM fact_sales
    WHERE is_revenue = 1
    GROUP BY 1
)
SELECT
    month,
    ROUND(revenue_usd, 2)   AS revenue_usd,
    ROUND(revenue_egp, 2)   AS revenue_egp,
    ROUND(margin_usd, 2)    AS margin_usd,
    ROUND(100.0 * margin_usd / NULLIF(revenue_usd, 0), 2) AS margin_pct,
    orders,
    active_customers,
    units,
    ROUND(revenue_usd / NULLIF(orders, 0), 2) AS aov_usd,
    ROUND(revenue_usd / NULLIF(active_customers, 0), 2) AS revenue_per_customer_usd
FROM monthly
ORDER BY month

WITH sales AS (
    SELECT
        dp.product_id,
        MAX(dp.product_name) AS product_name,
        MAX(dp.category)     AS category,
        SUM(f.revenue_usd)   AS revenue_usd,
        SUM(f.quantity)      AS units,
        ROUND(100.0 * SUM(f.margin_usd) / NULLIF(SUM(f.revenue_usd), 0), 2) AS margin_pct,
        COUNT(DISTINCT f.order_id) AS orders
    FROM fact_sales f
    JOIN dim_product dp ON dp.product_key = f.product_key
    WHERE f.is_revenue = 1
    GROUP BY 1
),
returns AS (
    SELECT dp.product_id, SUM(r.quantity) AS returned_units
    FROM fact_returns r
    JOIN dim_product dp ON dp.product_key = r.product_key
    GROUP BY 1
)
SELECT
    s.product_id,
    s.product_name,
    s.category,
    ROUND(s.revenue_usd, 2) AS revenue_usd,
    s.units,
    s.orders,
    s.margin_pct,
    COALESCE(r.returned_units, 0) AS returned_units,
    ROUND(100.0 * COALESCE(r.returned_units, 0) / NULLIF(s.units, 0), 2) AS return_rate_pct,
    ROW_NUMBER() OVER (ORDER BY s.revenue_usd DESC) AS revenue_rank
FROM sales s
LEFT JOIN returns r ON r.product_id = s.product_id
ORDER BY revenue_usd DESC

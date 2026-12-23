-- Recency / frequency / monetary scoring on a 1-5 scale, then named segments.
WITH base AS (
    SELECT
        customer_key,
        MAX(date_key)               AS last_order_date,
        COUNT(DISTINCT order_id)    AS orders,
        SUM(revenue_usd)            AS revenue_usd
    FROM fact_sales
    WHERE is_revenue = 1
    GROUP BY 1
),
bounds AS (
    SELECT MAX(date_key) AS as_of FROM fact_sales WHERE is_revenue = 1
),
scored AS (
    SELECT
        b.customer_key,
        b.last_order_date,
        b.orders,
        b.revenue_usd,
        days_between(b.last_order_date, bo.as_of) AS recency_days,
        NTILE(5) OVER (ORDER BY b.last_order_date ASC)  AS r_score,
        NTILE(5) OVER (ORDER BY b.orders ASC)           AS f_score,
        NTILE(5) OVER (ORDER BY b.revenue_usd ASC)      AS m_score
    FROM base b CROSS JOIN bounds bo
)
SELECT
    s.customer_key,
    dc.customer_id,
    dc.country_code,
    dc.segment AS customer_segment,
    s.last_order_date,
    s.recency_days,
    s.orders,
    ROUND(s.revenue_usd, 2) AS revenue_usd,
    s.r_score,
    s.f_score,
    s.m_score,
    CASE
        WHEN s.r_score >= 4 AND s.f_score >= 4 THEN 'Champion'
        WHEN s.r_score >= 4 AND s.f_score = 3  THEN 'Loyal'
        WHEN s.r_score >= 4 AND s.f_score <= 2 THEN 'New / promising'
        WHEN s.r_score = 3 AND s.f_score >= 3  THEN 'Needs attention'
        WHEN s.r_score <= 2 AND s.m_score >= 4 THEN 'At risk (high value)'
        WHEN s.r_score <= 2                    THEN 'Hibernating'
        ELSE 'Occasional'
    END AS rfm_segment
FROM scored s
LEFT JOIN dim_customer dc ON dc.customer_key = s.customer_key

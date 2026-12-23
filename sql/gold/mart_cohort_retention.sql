-- Monthly acquisition cohorts and how much of each cohort is still buying.
WITH firsts AS (
    SELECT customer_key, MIN(date_key) AS first_date
    FROM fact_sales
    WHERE is_revenue = 1
    GROUP BY 1
),
activity AS (
    SELECT DISTINCT
        f.customer_key,
        CAST(DATE_TRUNC('month', ff.first_date) AS DATE) AS cohort_month,
        CAST(DATE_TRUNC('month', f.date_key) AS DATE)    AS activity_month
    FROM fact_sales f
    JOIN firsts ff ON ff.customer_key = f.customer_key
    WHERE f.is_revenue = 1
),
per_cohort AS (
    SELECT cohort_month, activity_month, COUNT(*) AS customers
    FROM activity
    GROUP BY 1, 2
),
sizes AS (
    SELECT CAST(DATE_TRUNC('month', first_date) AS DATE) AS cohort_month, COUNT(*) AS cohort_size
    FROM firsts
    GROUP BY 1
)
SELECT
    p.cohort_month,
    p.activity_month,
    (EXTRACT(YEAR FROM p.activity_month) - EXTRACT(YEAR FROM p.cohort_month)) * 12
      + (EXTRACT(MONTH FROM p.activity_month) - EXTRACT(MONTH FROM p.cohort_month)) AS months_since,
    p.customers,
    s.cohort_size,
    ROUND(100.0 * p.customers / NULLIF(s.cohort_size, 0), 2) AS retention_pct
FROM per_cohort p
JOIN sizes s ON s.cohort_month = p.cohort_month
ORDER BY 1, 3

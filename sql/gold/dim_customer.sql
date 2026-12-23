SELECT
    ROW_NUMBER() OVER (ORDER BY customer_id) AS customer_key,
    customer_id,
    email,
    full_name,
    city,
    country_code,
    segment,
    marketing_opt_in,
    signup_ts,
    CAST(signup_ts AS DATE) AS signup_date,
    is_deleted
FROM silver_customers

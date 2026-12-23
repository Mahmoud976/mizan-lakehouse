SELECT
    ROW_NUMBER() OVER (ORDER BY country_code) AS country_key,
    country_code
FROM (SELECT DISTINCT country_code FROM silver_orders) countries

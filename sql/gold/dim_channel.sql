SELECT
    ROW_NUMBER() OVER (ORDER BY channel) AS channel_key,
    channel
FROM (SELECT DISTINCT channel FROM silver_orders) channels

-- Grain: one row per returned order line, landed from the scheduled files.
WITH base AS (
    SELECT
        r.return_id,
        r.order_id,
        r.order_item_id,
        r.returned_ts,
        r.return_date,
        r.quantity,
        r.reason,
        r.refund_amount,
        oi.product_id,
        oi.line_revenue,
        o.customer_id
    FROM silver_returns r
    LEFT JOIN silver_order_items oi ON oi.order_item_id = r.order_item_id
    LEFT JOIN silver_orders o       ON o.order_id = r.order_id
)
SELECT
    ROW_NUMBER() OVER (ORDER BY b.return_id) AS return_key,
    b.return_id,
    b.order_id,
    b.order_item_id,
    b.return_date AS date_key,
    dc.customer_key,
    dp.product_key,
    b.reason,
    b.quantity,
    b.refund_amount,
    b.line_revenue,
    ROUND(b.refund_amount * COALESCE(fx.rate, 0), 2) AS refund_usd,
    b.returned_ts
FROM base b
LEFT JOIN dim_customer dc ON dc.customer_id = b.customer_id
LEFT JOIN dim_product  dp ON dp.product_id = b.product_id AND dp.version_no = 1
LEFT JOIN dim_fx       fx ON fx.date_key = b.return_date AND fx.quote = 'USD'

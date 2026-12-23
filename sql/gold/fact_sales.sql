-- Grain: one row per order line, priced in the product version valid on the order date.
WITH lines AS (
    SELECT
        oi.order_item_id,
        oi.order_id,
        oi.product_id,
        oi.quantity,
        oi.unit_price,
        oi.unit_cost,
        oi.discount_pct,
        oi.line_revenue,
        o.order_ts,
        o.order_date,
        o.customer_id,
        o.channel,
        o.country_code,
        o.status AS order_status
    FROM silver_order_items oi
    JOIN silver_orders o ON o.order_id = oi.order_id
),
priced AS (
    SELECT
        l.*,
        dp.product_key,
        dp.category,
        dp.subcategory,
        dp.valid_from,
        dp.valid_to
    FROM lines l
    LEFT JOIN dim_product dp
        ON dp.product_id = l.product_id
       AND l.order_date >= dp.valid_from_date
       AND l.order_date < dp.valid_to_date
)
SELECT
    ROW_NUMBER() OVER (ORDER BY p.order_item_id) AS sales_key,
    p.order_item_id,
    p.order_id,
    CAST(p.order_date AS DATE) AS date_key,
    dc.customer_key,
    p.product_key,
    dch.channel_key,
    dco.country_key,
    p.category,
    p.subcategory,
    p.quantity,
    p.unit_price,
    p.unit_cost,
    p.discount_pct,
    p.line_revenue AS revenue_egp,
    ROUND(p.unit_cost * p.quantity, 2) AS cost_egp,
    ROUND(p.line_revenue - (p.unit_cost * p.quantity), 2) AS margin_egp,
    ROUND(p.line_revenue * COALESCE(fx.rate, 0), 2) AS revenue_usd,
    ROUND((p.line_revenue - (p.unit_cost * p.quantity)) * COALESCE(fx.rate, 0), 2) AS margin_usd,
    p.order_status,
    CASE WHEN p.order_status = 'cancelled' THEN 0 ELSE 1 END AS is_revenue
FROM priced p
LEFT JOIN dim_customer dc  ON dc.customer_id = p.customer_id
LEFT JOIN dim_channel  dch ON dch.channel = p.channel
LEFT JOIN dim_country  dco ON dco.country_code = p.country_code
LEFT JOIN dim_fx       fx  ON fx.date_key = CAST(p.order_date AS DATE) AND fx.quote = 'USD'

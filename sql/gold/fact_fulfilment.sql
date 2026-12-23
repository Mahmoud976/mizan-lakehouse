-- Grain: one row per shipment, with the on-time verdict the SLA marts are built from.
WITH base AS (
    SELECT
        s.shipment_id,
        s.order_id,
        s.carrier,
        s.service_level,
        s.shipped_ts,
        s.promised_ts,
        s.delivered_ts,
        s.status,
        o.order_date,
        o.customer_id
    FROM silver_shipments s
    JOIN silver_orders o ON o.order_id = s.order_id
)
SELECT
    ROW_NUMBER() OVER (ORDER BY b.shipment_id) AS fulfilment_key,
    b.shipment_id,
    b.order_id,
    CAST(b.order_date AS DATE) AS date_key,
    dc.customer_key,
    dca.carrier_key,
    b.carrier,
    b.service_level,
    b.shipped_ts,
    b.promised_ts,
    b.delivered_ts,
    b.status,
    CASE WHEN b.delivered_ts IS NULL THEN NULL
         ELSE days_between(b.shipped_ts, b.delivered_ts) END AS days_in_transit,
    CASE WHEN b.delivered_ts IS NULL THEN NULL
         WHEN b.delivered_ts <= b.promised_ts THEN 1 ELSE 0 END AS is_on_time,
    CASE WHEN b.delivered_ts IS NULL THEN NULL
         WHEN b.delivered_ts <= b.promised_ts THEN 0
         ELSE days_between(b.promised_ts, b.delivered_ts) END AS days_late
FROM base b
LEFT JOIN dim_customer dc ON dc.customer_id = b.customer_id
LEFT JOIN dim_carrier dca ON dca.carrier = b.carrier

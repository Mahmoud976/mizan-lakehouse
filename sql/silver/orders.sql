-- One row per order: status transitions arrive as updates, so keep the newest.
WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingest_ts DESC
        ) AS rn
    FROM bronze_orders
)
SELECT
    order_id,
    customer_id,
    CAST(order_ts AS TIMESTAMP)   AS order_ts,
    CAST(order_ts AS DATE)        AS order_date,
    LOWER(channel)                AS channel,
    country_code,
    currency,
    CAST(order_total AS DOUBLE)   AS order_total,
    LOWER(status)                 AS status,
    CAST(updated_at AS TIMESTAMP) AS updated_at,
    COALESCE(is_deleted, FALSE)   AS is_deleted
FROM ranked
WHERE rn = 1

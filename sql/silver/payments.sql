WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY payment_id
            ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingest_ts DESC
        ) AS rn
    FROM bronze_payments
)
SELECT
    payment_id,
    order_id,
    LOWER(method)                 AS method,
    CAST(amount AS DOUBLE)        AS amount,
    CAST(paid_ts AS TIMESTAMP)    AS paid_ts,
    LOWER(status)                 AS status,
    CAST(updated_at AS TIMESTAMP) AS updated_at,
    COALESCE(is_deleted, FALSE)   AS is_deleted
FROM ranked
WHERE rn = 1

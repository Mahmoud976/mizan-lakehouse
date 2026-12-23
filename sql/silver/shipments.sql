WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY shipment_id
            ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingest_ts DESC
        ) AS rn
    FROM bronze_shipments
)
SELECT
    shipment_id,
    order_id,
    carrier,
    LOWER(service_level)            AS service_level,
    CAST(shipped_ts AS TIMESTAMP)   AS shipped_ts,
    CAST(promised_ts AS TIMESTAMP)  AS promised_ts,
    CAST(delivered_ts AS TIMESTAMP) AS delivered_ts,
    LOWER(status)                   AS status,
    CAST(updated_at AS TIMESTAMP)   AS updated_at,
    COALESCE(is_deleted, FALSE)     AS is_deleted
FROM ranked
WHERE rn = 1

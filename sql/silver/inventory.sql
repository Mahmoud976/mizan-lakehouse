WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY product_id, warehouse, snapshot_date
            ORDER BY _ingest_ts DESC
        ) AS rn
    FROM bronze_inventory
)
SELECT
    CAST(snapshot_date AS DATE)    AS snapshot_date,
    product_id,
    warehouse,
    CAST(on_hand AS INTEGER)       AS on_hand,
    CAST(reorder_point AS INTEGER) AS reorder_point
FROM ranked
WHERE rn = 1

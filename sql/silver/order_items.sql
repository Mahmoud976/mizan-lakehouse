WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_item_id
            ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingest_ts DESC
        ) AS rn
    FROM bronze_order_items
)
SELECT
    order_item_id,
    order_id,
    product_id,
    CAST(quantity AS INTEGER)     AS quantity,
    CAST(unit_price AS DOUBLE)    AS unit_price,
    CAST(unit_cost AS DOUBLE)     AS unit_cost,
    CAST(discount_pct AS DOUBLE)  AS discount_pct,
    CAST(line_revenue AS DOUBLE)  AS line_revenue,
    CAST(updated_at AS TIMESTAMP) AS updated_at,
    COALESCE(is_deleted, FALSE)   AS is_deleted
FROM ranked
WHERE rn = 1

-- Slowly changing dimension type 2: one row per version of a product.
WITH dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY product_id, CAST(updated_at AS TIMESTAMP)
            ORDER BY _ingest_ts DESC
        ) AS rn
    FROM bronze_products
),
versions AS (
    SELECT
        product_id,
        sku,
        product_name,
        category,
        subcategory,
        CAST(list_price AS DOUBLE) AS list_price,
        CAST(unit_cost AS DOUBLE)  AS unit_cost,
        CAST(launched_ts AS TIMESTAMP) AS launched_ts,
        CAST(updated_at AS TIMESTAMP)  AS valid_from,
        LEAD(CAST(updated_at AS TIMESTAMP)) OVER (
            PARTITION BY product_id ORDER BY CAST(updated_at AS TIMESTAMP)
        ) AS valid_to,
        COALESCE(is_deleted, FALSE) AS is_deleted
    FROM dedup
    WHERE rn = 1
)
SELECT
    product_id,
    sku,
    product_name,
    category,
    subcategory,
    list_price,
    unit_cost,
    launched_ts,
    valid_from,
    COALESCE(valid_to, TIMESTAMP '9999-12-31 00:00:00') AS valid_to,
    ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY valid_from) AS version_no,
    is_deleted
FROM versions

WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY return_id
            ORDER BY _ingest_ts DESC
        ) AS rn
    FROM bronze_returns
)
SELECT
    return_id,
    order_id,
    order_item_id,
    CAST(returned_ts AS TIMESTAMP) AS returned_ts,
    CAST(returned_ts AS DATE)      AS return_date,
    CAST(quantity AS INTEGER)      AS quantity,
    LOWER(reason)                  AS reason,
    CAST(refund_amount AS DOUBLE)  AS refund_amount,
    _source_file
FROM ranked
WHERE rn = 1

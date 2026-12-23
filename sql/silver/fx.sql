WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY rate_date, base, quote
            ORDER BY _ingest_ts DESC
        ) AS rn
    FROM bronze_fx
)
SELECT
    CAST(rate_date AS DATE) AS rate_date,
    base,
    quote,
    CAST(rate AS DOUBLE)    AS rate
FROM ranked
WHERE rn = 1

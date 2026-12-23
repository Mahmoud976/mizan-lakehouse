WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY carrier, service_level, effective_from
            ORDER BY _ingest_ts DESC
        ) AS rn
    FROM bronze_carriers
)
SELECT
    carrier,
    LOWER(service_level)           AS service_level,
    CAST(promised_days AS INTEGER) AS promised_days,
    CAST(effective_from AS DATE)   AS effective_from
FROM ranked
WHERE rn = 1

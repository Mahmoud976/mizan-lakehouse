-- Latest version of every customer; tombstones are kept and flagged, not dropped.
WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingest_ts DESC
        ) AS rn
    FROM bronze_customers
)
SELECT
    customer_id,
    email,
    full_name,
    city,
    country_code,
    LOWER(segment)                              AS segment,
    COALESCE(marketing_opt_in, FALSE)           AS marketing_opt_in,
    CAST(signup_ts AS TIMESTAMP)                AS signup_ts,
    CAST(updated_at AS TIMESTAMP)               AS updated_at,
    COALESCE(is_deleted, FALSE)                 AS is_deleted
FROM ranked
WHERE rn = 1

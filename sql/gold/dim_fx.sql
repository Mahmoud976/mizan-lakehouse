-- EGP -> quote currency, one row per day and currency, from the vendor API feed.
SELECT
    ROW_NUMBER() OVER (ORDER BY rate_date, quote) AS fx_key,
    rate_date,
    CAST(rate_date AS DATE) AS date_key,
    base,
    quote,
    rate
FROM silver_fx

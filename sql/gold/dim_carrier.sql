SELECT
    ROW_NUMBER() OVER (ORDER BY carrier) AS carrier_key,
    carrier
FROM (SELECT DISTINCT carrier FROM silver_shipments) carriers

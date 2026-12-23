SELECT
    ROW_NUMBER() OVER (ORDER BY product_id, version_no) AS product_key,
    product_id,
    sku,
    product_name,
    category,
    subcategory,
    list_price,
    unit_cost,
    ROUND((list_price - unit_cost) / NULLIF(list_price, 0), 4) AS gross_margin_pct,
    version_no,
    valid_from,
    valid_to,
    CAST(valid_from AS DATE) AS valid_from_date,
    CAST(valid_to AS DATE)   AS valid_to_date,
    is_deleted
FROM silver_products

SELECT
    f.sales_id,
    f.visit_id,
    d.full_date AS sale_date,
    s.store_id,
    s.location AS store_location,
    p.product_id,
    p.product_name,
    p.main_ingredient,
    f.quantity AS units,
    f.revenue,
    f.last_batch_id AS source_batch
FROM dw.fact_sales AS f
JOIN dw.dim_date AS d ON d.date_key = f.date_key
JOIN dw.dim_store AS s ON s.store_key = f.store_key
JOIN dw.dim_product AS p ON p.product_key = f.product_key

-- After B001-B003, before simulations. First 3 queries return reference metrics.
-- Expected 64741 | 21646 | 129270 | 8028706.30
SELECT COUNT(*), COUNT(DISTINCT sales_id), SUM(quantity), SUM(revenue) FROM dw.fact_sales;
-- Expected 30889 | 4320 | 131520
SELECT (SELECT COUNT(*) FROM dw.fact_customer_visit) AS visits,
       (SELECT COUNT(*) FROM dw.fact_event_performance) AS events,
       (SELECT COUNT(*) FROM dw.fact_weather_impact) AS weather_days;
-- Expected one row, 66.00
SELECT w.avg_visit_duration_minutes FROM dw.fact_weather_impact w
JOIN dw.dim_store s ON s.store_key=w.store_key WHERE s.store_id=38 AND w.date_key=20220419;
-- Expected 2023 -> 389, 2024 -> 388
SELECT d.calendar_year, SUM(f.new_customer_count) FROM dw.fact_event_performance f
JOIN dw.dim_date d ON d.date_key=f.start_date_key
WHERE d.calendar_year IN (2023,2024) GROUP BY 1 ORDER BY 1;
-- All remaining checks expect zero rows.
SELECT sales_id,product_id FROM dw.fact_sales GROUP BY 1,2 HAVING COUNT(*)>1;
SELECT visit_id FROM dw.fact_customer_visit GROUP BY 1 HAVING COUNT(*)>1;
SELECT event_key,store_key FROM dw.fact_event_performance GROUP BY 1,2 HAVING COUNT(*)>1;
SELECT store_key,date_key FROM dw.fact_weather_impact GROUP BY 1,2 HAVING COUNT(*)>1;
SELECT batch_id FROM audit.batch_commit GROUP BY 1 HAVING COUNT(*)>1;
SELECT sequence_no FROM audit.batch_commit GROUP BY 1 HAVING COUNT(*)>1;
SELECT sales_id,product_id FROM dw.fact_sales WHERE quantity<=0 OR unit_price<=0 OR revenue<>quantity*unit_price;
SELECT f.sales_id,f.product_id FROM dw.fact_sales f
LEFT JOIN dw.fact_customer_visit v ON f.visit_id=v.visit_id
LEFT JOIN dw.dim_date d ON d.date_key=f.date_key
LEFT JOIN dw.dim_product p ON p.product_key=f.product_key
WHERE v.visit_id IS NULL OR v.customer_key<>f.customer_key OR v.date_key<>f.date_key
OR v.store_key<>f.store_key OR d.date_key IS NULL OR p.product_key IS NULL
OR p.product_id<>f.product_id OR d.full_date<p.valid_from OR d.full_date>=p.valid_to OR f.unit_price<>p.price;
SELECT customer_id FROM dw.dim_customer GROUP BY 1
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END)<>1;
SELECT * FROM (
 SELECT customer_id,valid_from,valid_to,is_current,
 LEAD(valid_from) OVER(PARTITION BY customer_id ORDER BY valid_from,customer_key) AS next_start
 FROM dw.dim_customer
) versions WHERE valid_from>=valid_to OR (next_start IS NOT NULL AND (valid_to<>next_start OR is_current))
 OR (next_start IS NULL AND (NOT is_current OR valid_to<>'9999-12-31'));
SELECT employee_id FROM dw.dim_employee GROUP BY 1
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END)<>1;
SELECT * FROM (
 SELECT employee_id,valid_from,valid_to,is_current,
 LEAD(valid_from) OVER(PARTITION BY employee_id ORDER BY valid_from,employee_key) AS next_start
 FROM dw.dim_employee
) versions WHERE valid_from>=valid_to OR (next_start IS NOT NULL AND (valid_to<>next_start OR is_current))
 OR (next_start IS NULL AND (NOT is_current OR valid_to<>'9999-12-31'));
SELECT product_id FROM dw.dim_product GROUP BY 1
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END)<>1;
SELECT * FROM (
 SELECT product_id,valid_from,valid_to,is_current,
 LEAD(valid_from) OVER(PARTITION BY product_id ORDER BY valid_from,product_key) AS next_start
 FROM dw.dim_product
) versions WHERE valid_from>=valid_to OR (next_start IS NOT NULL AND (valid_to<>next_start OR is_current))
 OR (next_start IS NULL AND (NOT is_current OR valid_to<>'9999-12-31'));

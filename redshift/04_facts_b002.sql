INSERT INTO dw.fact_customer_visit
(visit_id,date_key,customer_key,store_key,entry_time_key,exit_time_key,visit_duration_minutes,last_batch_id,updated_at)
SELECT v.visit_id,d.date_key,c.customer_key,s.store_key,ti.time_key,tx.time_key,
       (tx.hour_no-ti.hour_no)*60+tx.minute_no-ti.minute_no,'B002',GETDATE()
FROM stg.customer_visit v
JOIN dw.dim_date d ON d.full_date=v.visit_date
JOIN dw.dim_customer c ON c.customer_id=v.customer_id
 AND v.visit_date>=c.valid_from AND v.visit_date<c.valid_to
JOIN dw.dim_store s ON s.store_id=v.store_id
JOIN dw.dim_time ti ON ti.full_time=CAST(v.entry_time AS TIME)
JOIN dw.dim_time tx ON tx.full_time=CAST(v.exit_time AS TIME)
WHERE v.batch_id='B002';

INSERT INTO dw.fact_sales
(sales_id,product_id,visit_id,date_key,customer_key,product_key,store_key,employee_key,
 payment_method_key,quantity,unit_price,revenue,last_batch_id,updated_at)
SELECT h.sales_id,l.product_id,h.visit_id,v.date_key,v.customer_key,p.product_key,
       v.store_key,e.employee_key,m.payment_method_key,l.quantity,p.price,l.quantity*p.price,'B002',GETDATE()
FROM stg.sales h
JOIN stg.sales_detail l ON l.sales_id=h.sales_id AND l.batch_id=h.batch_id
JOIN dw.fact_customer_visit v ON v.visit_id=h.visit_id
JOIN dw.dim_date d ON d.date_key=v.date_key
JOIN dw.dim_product p ON p.product_id=l.product_id AND d.full_date>=p.valid_from AND d.full_date<p.valid_to
JOIN dw.dim_employee e ON e.employee_id=h.employee_id AND d.full_date>=e.valid_from AND d.full_date<e.valid_to
JOIN dw.dim_payment_method m ON m.payment_method_id=h.payment_method_id
WHERE h.batch_id='B002';

CREATE TEMP TABLE ws_visit_metrics AS
SELECT v.visit_id,v.store_key,v.date_key,v.visit_duration_minutes,c.customer_id,
       COALESCE(a.bills,0) AS bills,COALESCE(a.units,0) AS units,COALESCE(a.amount,0) AS amount,
       MIN(CASE WHEN a.bills>0 THEN v.date_key END)
           OVER (PARTITION BY v.store_key,c.customer_id) AS first_purchase_key
FROM dw.fact_customer_visit v
JOIN dw.dim_customer c ON c.customer_key=v.customer_key
LEFT JOIN (
    SELECT visit_id,COUNT(DISTINCT sales_id) AS bills,SUM(quantity) AS units,
           CAST(SUM(revenue) AS DECIMAL(18,2)) AS amount
    FROM dw.fact_sales GROUP BY visit_id
) a ON a.visit_id=v.visit_id;

INSERT INTO dw.fact_event_performance
(event_key,store_key,start_date_key,finish_date_key,total_visits,total_transactions,total_quantity,
 total_revenue,new_customer_count,last_batch_id,updated_at)
SELECT e.event_key,s.store_key,ds.date_key,df.date_key,COUNT(v.visit_id),
       COALESCE(SUM(v.bills),0),COALESCE(SUM(v.units),0),COALESCE(SUM(v.amount),0),
       COUNT(DISTINCT CASE WHEN v.bills>0 AND v.first_purchase_key=v.date_key THEN v.customer_id END),
       'B002',GETDATE()
FROM dw.dim_event e
JOIN dw.dim_store s ON s.store_id=e.store_id
JOIN dw.dim_date ds ON ds.full_date=e.start_date
JOIN dw.dim_date df ON df.full_date=e.finish_date
LEFT JOIN ws_visit_metrics v ON v.store_key=s.store_key AND v.date_key BETWEEN ds.date_key AND df.date_key
WHERE e.last_batch_id='B002'
GROUP BY e.event_key,s.store_key,ds.date_key,df.date_key;

INSERT INTO dw.fact_weather_impact
(weather_id,weather_key,store_key,date_key,total_visits,total_transactions,total_quantity,
 total_revenue,avg_visit_duration_minutes,last_batch_id,updated_at)
SELECT w.weather_id,k.weather_key,s.store_key,d.date_key,COUNT(v.visit_id),
       COALESCE(SUM(v.bills),0),COALESCE(SUM(v.units),0),COALESCE(SUM(v.amount),0),
       CAST(AVG(CAST(v.visit_duration_minutes AS DECIMAL(12,2))) AS DECIMAL(12,2)),
       'B002',GETDATE()
FROM stg.weather_store w
JOIN dw.dim_weather k ON k.weather_condition=TRIM(w.weather_condition)
JOIN dw.dim_date d ON d.full_date=w.weather_date
JOIN dw.dim_store s ON s.store_id=w.store_id
LEFT JOIN ws_visit_metrics v ON v.store_key=s.store_key AND v.date_key=d.date_key
WHERE w.batch_id='B002'
GROUP BY w.weather_id,k.weather_key,s.store_key,d.date_key;

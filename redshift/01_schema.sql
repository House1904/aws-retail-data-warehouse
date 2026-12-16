-- WS10 v1 | Empty database or matching schema only. No migrations.
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS stg.customer (
    customer_id INTEGER NOT NULL,
    full_name VARCHAR(256) NOT NULL,
    age INTEGER NOT NULL,
    gender VARCHAR(256) NOT NULL,
    location VARCHAR(256) NOT NULL,
    customer_membership VARCHAR(256) NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.customer_visit (
    visit_id INTEGER NOT NULL,
    customer_id INTEGER NOT NULL,
    store_id INTEGER NOT NULL,
    visit_date DATE NOT NULL,
    entry_time VARCHAR(5) NOT NULL,
    exit_time VARCHAR(5) NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.employee (
    employee_id INTEGER NOT NULL,
    employee_name VARCHAR(256) NOT NULL,
    age INTEGER NOT NULL,
    gender VARCHAR(256) NOT NULL,
    schedule_id INTEGER NOT NULL,
    store_id INTEGER NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.event (
    event_id INTEGER NOT NULL,
    store_id INTEGER NOT NULL,
    event_name VARCHAR(256) NOT NULL,
    start_date DATE NOT NULL,
    finish_date DATE NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.payment_method (
    payment_method_id INTEGER NOT NULL,
    method_name VARCHAR(256) NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.product (
    product_id INTEGER NOT NULL,
    product_name VARCHAR(256) NOT NULL,
    price DECIMAL(12,2) NOT NULL,
    main_ingredient VARCHAR(256) NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.sales (
    sales_id INTEGER NOT NULL,
    visit_id INTEGER NOT NULL,
    employee_id INTEGER NOT NULL,
    payment_method_id INTEGER NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.sales_detail (
    sales_id INTEGER NOT NULL,
    product_id INTEGER NOT NULL,
    quantity INTEGER NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.schedule (
    schedule_id INTEGER NOT NULL,
    work_day_1 VARCHAR(256) NOT NULL,
    work_day_2 VARCHAR(256) NOT NULL,
    work_day_3 VARCHAR(256) NOT NULL,
    work_day_4 VARCHAR(256) NOT NULL,
    work_day_5 VARCHAR(256) NOT NULL,
    entry_hour VARCHAR(5) NOT NULL,
    exit_hour VARCHAR(5) NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.store (
    store_id INTEGER NOT NULL,
    location VARCHAR(256) NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS stg.weather_store (
    weather_id INTEGER NOT NULL,
    store_id INTEGER NOT NULL,
    weather_condition VARCHAR(256) NOT NULL,
    weather_date DATE NOT NULL,
    batch_id VARCHAR(64) NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key INTEGER NOT NULL,
    full_date DATE NOT NULL,
    calendar_year INTEGER NOT NULL,
    quarter_no INTEGER NOT NULL,
    quarter_name VARCHAR(256) NOT NULL,
    month_no INTEGER NOT NULL,
    month_name VARCHAR(256) NOT NULL,
    month_year VARCHAR(256) NOT NULL,
    iso_week INTEGER NOT NULL,
    iso_year INTEGER NOT NULL,
    day_of_month INTEGER NOT NULL,
    iso_weekday INTEGER NOT NULL,
    day_name VARCHAR(256) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_time (
    time_key INTEGER NOT NULL,
    full_time TIME NOT NULL,
    hour_no INTEGER NOT NULL,
    minute_no INTEGER NOT NULL,
    time_period VARCHAR(256) NOT NULL,
    is_peak_time BOOLEAN NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_store (
    store_key BIGINT IDENTITY(1,1) NOT NULL,
    store_id INTEGER NOT NULL,
    location VARCHAR(256) NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_schedule (
    schedule_key BIGINT IDENTITY(1,1) NOT NULL,
    schedule_id INTEGER NOT NULL,
    work_day_1 VARCHAR(256) NOT NULL,
    work_day_2 VARCHAR(256) NOT NULL,
    work_day_3 VARCHAR(256) NOT NULL,
    work_day_4 VARCHAR(256) NOT NULL,
    work_day_5 VARCHAR(256) NOT NULL,
    entry_hour TIME NOT NULL,
    exit_hour TIME NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_payment_method (
    payment_method_key BIGINT IDENTITY(1,1) NOT NULL,
    payment_method_id INTEGER NOT NULL,
    method_name VARCHAR(256) NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_weather (
    weather_key BIGINT IDENTITY(1,1) NOT NULL,
    weather_condition VARCHAR(256) NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_event (
    event_key BIGINT IDENTITY(1,1) NOT NULL,
    event_id INTEGER NOT NULL,
    store_id INTEGER NOT NULL,
    event_name VARCHAR(256) NOT NULL,
    start_date DATE NOT NULL,
    finish_date DATE NOT NULL,
    event_duration_days INTEGER NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key BIGINT IDENTITY(1,1) NOT NULL,
    customer_id INTEGER NOT NULL,
    full_name VARCHAR(256) NOT NULL,
    age INTEGER NOT NULL,
    gender VARCHAR(256) NOT NULL,
    location VARCHAR(256) NOT NULL,
    customer_membership VARCHAR(256) NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL,
    is_current BOOLEAN NOT NULL,
    change_reason VARCHAR(256) NOT NULL,
    version_batch_id VARCHAR(64) NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_employee (
    employee_key BIGINT IDENTITY(1,1) NOT NULL,
    employee_id INTEGER NOT NULL,
    employee_name VARCHAR(256) NOT NULL,
    age INTEGER NOT NULL,
    gender VARCHAR(256) NOT NULL,
    schedule_key BIGINT NOT NULL,
    store_key BIGINT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL,
    is_current BOOLEAN NOT NULL,
    change_reason VARCHAR(256) NOT NULL,
    version_batch_id VARCHAR(64) NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key BIGINT IDENTITY(1,1) NOT NULL,
    product_id INTEGER NOT NULL,
    product_name VARCHAR(256) NOT NULL,
    price DECIMAL(12,2) NOT NULL,
    main_ingredient VARCHAR(256) NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL,
    is_current BOOLEAN NOT NULL,
    change_reason VARCHAR(256) NOT NULL,
    version_batch_id VARCHAR(64) NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.fact_customer_visit (
    visit_id INTEGER NOT NULL,
    date_key INTEGER NOT NULL,
    customer_key BIGINT NOT NULL,
    store_key BIGINT NOT NULL,
    entry_time_key INTEGER NOT NULL,
    exit_time_key INTEGER NOT NULL,
    visit_duration_minutes INTEGER NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.fact_sales (
    sales_id INTEGER NOT NULL,
    product_id INTEGER NOT NULL,
    visit_id INTEGER NOT NULL,
    date_key INTEGER NOT NULL,
    customer_key BIGINT NOT NULL,
    product_key BIGINT NOT NULL,
    store_key BIGINT NOT NULL,
    employee_key BIGINT NOT NULL,
    payment_method_key BIGINT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price DECIMAL(12,2) NOT NULL,
    revenue DECIMAL(18,2) NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.fact_event_performance (
    event_key BIGINT NOT NULL,
    store_key BIGINT NOT NULL,
    start_date_key INTEGER NOT NULL,
    finish_date_key INTEGER NOT NULL,
    total_visits BIGINT NOT NULL,
    total_transactions BIGINT NOT NULL,
    total_quantity BIGINT NOT NULL,
    total_revenue DECIMAL(18,2) NOT NULL,
    new_customer_count BIGINT NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS dw.fact_weather_impact (
    weather_id INTEGER NOT NULL,
    weather_key BIGINT NOT NULL,
    store_key BIGINT NOT NULL,
    date_key INTEGER NOT NULL,
    total_visits BIGINT NOT NULL,
    total_transactions BIGINT NOT NULL,
    total_quantity BIGINT NOT NULL,
    total_revenue DECIMAL(18,2) NOT NULL,
    avg_visit_duration_minutes DECIMAL(12,2),
    last_batch_id VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS audit.batch_commit (
    batch_id VARCHAR(64) NOT NULL,
    manifest_sha256 VARCHAR(64) NOT NULL,
    sequence_no INTEGER NOT NULL,
    effective_date DATE NOT NULL,
    source_rows BIGINT NOT NULL,
    committed_at TIMESTAMP NOT NULL
) DISTSTYLE AUTO;

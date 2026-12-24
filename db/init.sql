-- Tabel mentah (bronze) di PostgreSQL
SELECT 'CREATE DATABASE airflow_db'
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = 'airflow_db'
)\gexec

CREATE TABLE IF NOT EXISTS raw_factories (
    factory VARCHAR(100) PRIMARY KEY,
    latitude NUMERIC,
    longitude NUMERIC
);

CREATE TABLE IF NOT EXISTS raw_products (
    product_id VARCHAR(20) PRIMARY KEY,
    division VARCHAR(50),
    product_name VARCHAR(100),
    factory VARCHAR(100),
    unit_price NUMERIC,
    unit_cost NUMERIC
);

CREATE TABLE IF NOT EXISTS raw_sales (
    row_id INTEGER PRIMARY KEY,
    order_id VARCHAR(50),
    order_date DATE,
    ship_date DATE,
    ship_mode VARCHAR(50),
    customer_id INTEGER,
    country_region VARCHAR(50),
    city VARCHAR(100),
    state_province VARCHAR(50),
    postal_code VARCHAR(10),
    division VARCHAR(50),
    region VARCHAR(50),
    product_id VARCHAR(20),
    product_name VARCHAR(100),
    sales NUMERIC,
    units INTEGER,
    gross_profit NUMERIC,
    cost NUMERIC
);

CREATE TABLE IF NOT EXISTS raw_targets (
    division VARCHAR(50) PRIMARY KEY,
    target INTEGER
);

CREATE TABLE IF NOT EXISTS raw_uszips (
    zip INTEGER PRIMARY KEY,
    lat NUMERIC,
    lng NUMERIC,
    city VARCHAR(100),
    state_id VARCHAR(10),
    state_name VARCHAR(100),
    population NUMERIC
);
-- 1. Create Database
CREATE DATABASE IF NOT EXISTS ecommerce_db;

-- 2. Create External Table for Processed Data
CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_db.transactions (
    transaction_id STRING,
    customer_id INT,
    product_id STRING,
    amount DOUBLE,
    currency STRING,
    device_type STRING,
    shipping_address STRING,
    event_time TIMESTAMP,
    processing_time TIMESTAMP
)
PARTITIONED BY (event_date DATE, category STRING)
STORED AS PARQUET
LOCATION 's3://my-ecommerce-bucket/data/processed/'
TBLPROPERTIES ("parquet.compress"="SNAPPY");

-- 3. Load Partitions (Required for Hive-style partitioning)
MSCK REPAIR TABLE ecommerce_db.transactions;

-- 4. Sample Analysis Queries

-- Q1: Total Sales by Category per Day
SELECT 
    event_date,
    category,
    SUM(amount) as total_sales,
    COUNT(*) as transaction_count
FROM ecommerce_db.transactions
GROUP BY event_date, category
ORDER BY event_date DESC, total_sales DESC;

-- Q2: Top 10 Spending Customers
SELECT 
    customer_id,
    SUM(amount) as total_spend
FROM ecommerce_db.transactions
GROUP BY customer_id
ORDER BY total_spend DESC
LIMIT 10;

-- Q3: Sales Distribution by Device Type
SELECT 
    device_type,
    AVG(amount) as avg_order_value,
    COUNT(*) as orders
FROM ecommerce_db.transactions
GROUP BY device_type;

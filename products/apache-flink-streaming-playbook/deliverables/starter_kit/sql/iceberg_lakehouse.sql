-- Production Apache Flink SQL Lakehouse Pipeline Setup

-- 1. Create Kafka Streaming Source
CREATE TABLE IF NOT EXISTS source_transactions (
    transaction_id STRING,
    user_id STRING,
    merchant_id STRING,
    currency STRING,
    amount DOUBLE,
    status STRING,
    event_timestamp STRING,
    ts AS TO_TIMESTAMP(event_timestamp, 'yyyy-MM-dd HH:mm:ss.SSS'),
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'financial_transactions',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'properties.group.id' = 'flink-sql-lakehouse-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false'
);

-- 2. Define Iceberg REST Catalog
CREATE CATALOG iceberg_catalog WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = 'http://iceberg-rest:8181',
    'warehouse' = 's3a://warehouse/',
    's3.endpoint' = 'http://minio:9000',
    's3.path-style-access' = 'true',
    's3.access-key-id' = 'admin',
    's3.secret-access-key' = 'password123'
);

-- 3. Switch to Lakehouse Catalog Database
CREATE DATABASE IF NOT EXISTS iceberg_catalog.lakehouse;

-- 4. Target Iceberg V2 Table with Partitioning and Upsert Support
CREATE TABLE IF NOT EXISTS iceberg_catalog.lakehouse.transactions_sink (
    transaction_id STRING,
    user_id STRING,
    merchant_id STRING,
    currency STRING,
    amount DOUBLE,
    status STRING,
    window_start TIMESTAMP(3),
    event_hour STRING,
    PRIMARY KEY (transaction_id, event_hour) NOT ENFORCED
) PARTITIONED BY (status, event_hour) WITH (
    'format-version' = '2',
    'write.format.default' = 'parquet',
    'write.upsert.enabled' = 'true'
);

-- 5. Execute Streaming Ingestion
INSERT INTO iceberg_catalog.lakehouse.transactions_sink
SELECT
    transaction_id,
    user_id,
    merchant_id,
    currency,
    amount,
    status,
    TUMBLE_START(ts, INTERVAL '1' MINUTE) as window_start,
    DATE_FORMAT(ts, 'yyyy-MM-dd-HH') as event_hour
FROM source_transactions
GROUP BY
    transaction_id,
    user_id,
    merchant_id,
    currency,
    amount,
    status,
    TUMBLE(ts, INTERVAL '1' MINUTE),
    DATE_FORMAT(ts, 'yyyy-MM-dd-HH');

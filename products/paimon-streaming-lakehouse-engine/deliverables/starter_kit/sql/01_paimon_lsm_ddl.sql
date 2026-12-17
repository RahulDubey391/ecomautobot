-- Production Apache Paimon Streaming Lakehouse Schema
-- Demonstrates LSM-tree configuration, primary key upsert, and partial-update merge engines

CREATE CATALOG paimon_catalog WITH (
    'type' = 'paimon',
    'warehouse' = 's3://lakehouse/paimon',
    's3.endpoint' = 'http://minio:9000',
    's3.access-key' = 'admin',
    's3.secret-key' = 'adminpassword',
    's3.path.style.access' = 'true'
);

USE CATALOG paimon_catalog;

CREATE DATABASE IF NOT EXISTS ecomm_lakehouse;
USE ecomm_lakehouse;

-- 1. Real-time Orders Table using LSM-tree with Lookup Changelog Producer
CREATE TABLE IF NOT EXISTS orders_lsm (
    order_id BIGINT,
    customer_id BIGINT,
    order_status VARCHAR(32),
    total_amount DECIMAL(10, 2),
    payment_method VARCHAR(32),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'bucket' = '2',
    'bucket-key' = 'order_id',
    'changelog-producer' = 'lookup',
    'sequence.field' = 'updated_at',
    'compaction.min.file-num' = '3',
    'compaction.max.file-num' = '8',
    'write-buffer-size' = '64 mb',
    'file.format' = 'parquet'
);

-- 2. Partial Update Customer Profile (Consolidates CDC events from multiple sources)
CREATE TABLE IF NOT EXISTS customer_realtime_profile (
    customer_id BIGINT,
    tier VARCHAR(16),
    last_login_ts TIMESTAMP(3),
    lifetime_spend DECIMAL(12, 2),
    shipping_city VARCHAR(64),
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'bucket' = '2',
    'merge-engine' = 'partial-update',
    'partial-update.ignore-delete' = 'true',
    'file.format' = 'orc'
);

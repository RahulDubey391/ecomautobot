-- Production Unity Catalog Enterprise DDL & Governance Framework
-- Medallion architecture with Liquid Clustering, Row-Level Security (RLS), and Column Masking.

-- 1. Three-Level Namespace Initialization
CREATE CATALOG IF NOT EXISTS enterprise_prod
    COMMENT 'Root production catalog managed under Unity Catalog';

USE CATALOG enterprise_prod;

CREATE SCHEMA IF NOT EXISTS bronze_layer
    COMMENT 'Raw, immutable append-only ingestion events';

CREATE SCHEMA IF NOT EXISTS silver_layer
    COMMENT 'Cleansed, validated, Liquid-clustered domain tables';

CREATE SCHEMA IF NOT EXISTS gold_layer
    COMMENT 'Curated reporting marts and analytics aggregates';

-- 2. Silver Table with Native Liquid Clustering
CREATE OR REPLACE TABLE silver_layer.dim_customers (
    customer_id STRING NOT NULL,
    email STRING NOT NULL,
    region STRING NOT NULL,
    credit_score INT,
    ssn_last_four STRING,
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    CONSTRAINT valid_email CHECK (email LIKE '%@%')
)
USING DELTA
CLUSTER BY (region, customer_id)
COMMENT 'Customer Dimension table with Liquid Clustering on region & customer_id'
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.autoOptimize.autoCompact' = 'true',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
);

-- 3. Dynamic Column Masking Function (PII Protection)
CREATE OR REPLACE FUNCTION silver_layer.mask_pii(val STRING)
RETURNS STRING
RETURN IF(IS_ACCOUNT_GROUP_MEMBER('compliance_officers'), val, '****-REDACTED');

ALTER TABLE silver_layer.dim_customers 
ALTER COLUMN ssn_last_four SET MASK silver_layer.mask_pii;

-- 4. Row-Level Security (RLS) Filter Function (Regional Tenancy)
CREATE OR REPLACE FUNCTION silver_layer.region_filter(region STRING)
RETURNS BOOLEAN
RETURN (
    IS_ACCOUNT_GROUP_MEMBER('global_admins') 
    OR (IS_ACCOUNT_GROUP_MEMBER('emea_analysts') AND region = 'EMEA')
    OR (IS_ACCOUNT_GROUP_MEMBER('apac_analysts') AND region = 'APAC')
    OR (IS_ACCOUNT_GROUP_MEMBER('amer_analysts') AND region = 'AMER')
);

ALTER TABLE silver_layer.dim_customers
SET ROW FILTER silver_layer.region_filter ON (region);

-- 5. Role-Based Access Control (RBAC) & Governance Grants
GRANT USAGE ON CATALOG enterprise_prod TO `data_engineers`, `bi_analysts`;
GRANT USAGE ON SCHEMA silver_layer TO `data_engineers`, `bi_analysts`;
GRANT SELECT ON TABLE silver_layer.dim_customers TO `bi_analysts`;
GRANT ALL PRIVILEGES ON TABLE silver_layer.dim_customers TO `data_engineers`;

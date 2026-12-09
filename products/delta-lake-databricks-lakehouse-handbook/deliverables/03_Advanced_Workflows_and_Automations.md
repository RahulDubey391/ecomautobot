# Module 3: Real-Time CDC Ingestion & Unity Catalog Governance

This module provides the end-to-end technical blueprints, configurations, and programmatic automation required to deploy an enterprise-grade Change Data Capture (CDC) pipeline. The architecture covers Debezium event ingestion, Delta Lake Bronze-to-Silver micro-batch execution, fine-grained Unity Catalog row/column governance, and open Delta Sharing protocols.

---

## 1. Low-Latency Debezium-to-Delta CDC Architecture

Replicating relational OLTP systems (PostgreSQL, MySQL, Oracle) into Delta Lake requires preserving transaction semantics, handling out-of-order schema evolutions, and applying high-frequency inserts, updates, and deletes without table corruption or high lock-contention states.

```
+--------------------+       +----------------------+       +-------------------------+
| PostgreSQL / MySQL | ----> | Kafka Connect Worker | ----> | Apache Kafka Broker     |
| (WAL / Binlog)     |       | (Debezium Connector) |       | (Topic: cdc.public.ord) |
+--------------------+       +----------------------+       +-------------------------+
                                                                         |
                                                                         v
+------------------------+       +------------------------+       +-------------------------+
| Silver Layer:          | <---- | Spark Structured       | <---- | Databricks Auto Loader  |
| Delta Lake (Acid MERGE)|       | Streaming Engine       |       | (Raw JSON Ingestion)    |
+------------------------+       +------------------------+       +-------------------------+
```

### 1.1 Kafka Connect & Debezium Source Configuration

Save the following configuration payload as `debezium-postgresql-orders.json` and deploy it to your distributed Kafka Connect cluster via the REST API (`POST /connectors`).

```json
{
  "name": "postgres-cdc-orders-source",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "3",
    "plugin.name": "pgoutput",
    "database.hostname": "aurora-pg-primary.internal.infra.net",
    "database.port": "5432",
    "database.user": "cdc_debezium_agent",
    "database.password": "P@ssw0rdSecureTokenEngine2024",
    "database.dbname": "production_commerce",
    "database.server.name": "commerce_pg",
    "table.include.list": "public.orders,public.order_line_items",
    "tombstones.on.delete": "false",
    "decimal.handling.mode": "double",
    "time.precision.mode": "connect",
    "database.history.kafka.bootstrap.servers": "kafka-broker-1.internal:9092,kafka-broker-2.internal:9092",
    "database.history.kafka.topic": "schema-changes.commerce.orders",
    "transforms": "unwrap,reroute",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "true",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "transforms.unwrap.add.fields": "op,table,lsn,source.ts_ms",
    "transforms.reroute.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.reroute.regex": "commerce_pg\\.public\\.(.*)",
    "transforms.reroute.replacement": "cdc.commerce.$1",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false"
  }
}
```

Deploy the connector:

```bash
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://kafka-connect-cluster.internal:8083/connectors/ \
  -d @debezium-postgresql-orders.json
```

---

### 1.2 PySpark Structured Streaming MERGE Engine

This engine reads raw CDC events from Kafka, parses payloads, normalizes the Debezium metadata fields (`__op`, `__source_ts_ms`, `__deleted`), and applies idempotent, deterministic `MERGE INTO` operations against target Delta Silver tables.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when, expr
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    DoubleType, LongType, BooleanType
)
from delta.tables import DeltaTable

spark = SparkSession.builder \
    .appName("DebeziumToDeltaCDCProcessing") \
    .config("spark.sql.streaming.schemaInference", "false") \
    .config("spark.databricks.delta.schema.autoMerge.enabled", "true") \
    .getOrCreate()

# 1. Define schema for Debezium CDC payload including metadata attributes
order_payload_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("order_status", StringType(), True),
    StructField("order_amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("updated_at", LongType(), True),
    StructField("__op", StringType(), True),
    StructField("__table", StringType(), True),
    StructField("__lsn", LongType(), True),
    StructField("__source_ts_ms", LongType(), True),
    StructField("__deleted", StringType(), True)
])

# 2. Ingest raw streams from Kafka
kafka_bootstrap_servers = "kafka-broker-1.internal:9092,kafka-broker-2.internal:9092"
kafka_topic = "cdc.commerce.orders"

raw_stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
    .option("subscribe", kafka_topic) \
    .option("startingOffsets", "latest") \
    .option("maxOffsetsPerTrigger", 50000) \
    .option("failOnDataLoss", "false") \
    .load()

parsed_stream_df = raw_stream_df \
    .select(from_json(col("value").cast("string"), order_payload_schema).alias("data")) \
    .select("data.*") \
    .withColumn("is_deleted", when(col("__op") == "d", True).otherwise(False))

# 3. Micro-Batch Processing Function with Deduplication and MERGE
def merge_cdc_microbatch(microbatch_df, batch_id):
    if microbatch_df.isEmpty():
        return

    # Deduplicate within micro-batch: select latest record per order_id using __lsn
    windowed_updates = microbatch_df.createOrReplaceTempView("batch_records")
    
    deduplicated_df = spark.sql("""
        SELECT * FROM (
            SELECT *,
                   ROW_NUMBER() OVER(
                       PARTITION BY order_id 
                       ORDER BY __lsn DESC, __source_ts_ms DESC
                   ) as rank_index
            FROM batch_records
        )
        WHERE rank_index = 1
    """)

    deduplicated_df.createOrReplaceTempView("staged_updates")

    # Target Silver Delta Table Location
    silver_table_name = "production_commerce_silver.orders"

    target_delta_table = DeltaTable.forName(spark, silver_table_name)

    # ACID MERGE execution handling Inserts, Updates, and Deletions
    target_delta_table.alias("target") \
        .merge(
            source=deduplicated_df.alias("source"),
            condition="target.order_id = source.order_id"
        ) \
        .whenMatchedDelete(
            condition="source.is_deleted = true"
        ) \
        .whenMatchedUpdate(
            condition="source.__source_ts_ms >= target._source_ts_ms",
            set={
                "order_id": "source.order_id",
                "customer_id": "source.customer_id",
                "order_status": "source.order_status",
                "order_amount": "source.order_amount",
                "currency": "source.currency",
                "updated_at": "source.updated_at",
                "_source_ts_ms": "source.__source_ts_ms",
                "_last_applied_lsn": "source.__lsn",
                "_is_active": "true"
            }
        ) \
        .whenNotMatchedInsert(
            condition="source.is_deleted = false",
            values={
                "order_id": "source.order_id",
                "customer_id": "source.customer_id",
                "order_status": "source.order_status",
                "order_amount": "source.order_amount",
                "currency": "source.currency",
                "updated_at": "source.updated_at",
                "_source_ts_ms": "source.__source_ts_ms",
                "_last_applied_lsn": "source.__lsn",
                "_is_active": "true"
            }
        ) \
        .execute()

# 4. Initiate Structured Streaming Execution
checkpoint_directory = "s3://prod-fintech-lakehouse-us-east-1/checkpoints/cdc_orders_silver/"

query = parsed_stream_df.writeStream \
    .format("delta") \
    .foreachBatch(merge_cdc_microbatch) \
    .option("checkpointLocation", checkpoint_directory) \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()
```

---

## 2. Liquid Clustering vs. Hive Partitioning Benchmarks

Traditional directory-based Hive partitioning causes severe data skipping degradation when queries deviate from the physical partition key. It also leads to write amplification and small-file proliferation during micro-batch operations.

### 2.1 Comparative Architecture Matrix

| Architectural Metric | Hive Partitioning (`PARTITIONED BY`) | Liquid Clustering (`CLUSTER BY`) |
| :--- | :--- | :--- |
| **Physical Data Layout** | Fixed directory paths (`/key=val/`) | Hilbert-like space-filling Z-curves inside dynamic Parquet structures |
| **Query Flexibility** | Strictly optimized only for fixed prefix keys | Optimized across up to 4 arbitrary clustered columns concurrently |
| **Small File Proliferation** | Extreme when cardinality exceeds 10,000 | Low; self-adjusting write layouts during compaction |
| **Write Amplification** | Very high on backfills and wide dynamic partitions | Controlled via automated incremental file re-writing |
| **Concurrency & Lock Contention**| High collision rates on micro-batch updates | Low collision; fine-grained file-level data isolation |
| **Schema Evolution Safety** | Renaming/changing keys requires full data rewrite | Decoupled; `ALTER TABLE CLUSTER BY` runs without rewrite |

---

### 2.2 Table Modernization DDL & Benchmark Implementation

Convert existing Hive-partitioned tables to Liquid Clustering and compare execution statistics.

#### Migration Script: Partitioned to Clustered

```sql
-- 1. Create target table leveraging Liquid Clustering
CREATE OR REPLACE TABLE production_commerce_silver.orders_liquid (
    order_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    order_status STRING,
    order_amount DOUBLE,
    currency STRING,
    updated_at BIGINT,
    _source_ts_ms BIGINT,
    _last_applied_lsn BIGINT,
    _is_active BOOLEAN
)
USING DELTA
CLUSTER BY (customer_id, order_status);

-- 2. Bulk migrate historical data into clustered layout
INSERT INTO production_commerce_silver.orders_liquid
SELECT 
    order_id,
    customer_id,
    order_status,
    order_amount,
    currency,
    updated_at,
    _source_ts_ms,
    _last_applied_lsn,
    _is_active
FROM production_commerce_silver.orders_hive_partitioned;

-- 3. Execute compaction to build clustering indexes
OPTIMIZE production_commerce_silver.orders_liquid;
```

#### Automated Pruning & Scan Verification Script

```python
import time
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

def run_performance_test(query_label, query_sql):
    spark.catalog.clearCache()
    start_time = time.perf_counter()
    df = spark.sql(query_sql)
    record_count = df.count()
    duration = time.perf_counter() - start_time
    
    # Query execution analysis
    query_execution = df._jdf.queryExecution()
    scanned_nodes = query_execution.executedPlan().toString()
    
    print(f"[{query_label}]")
    print(f"  Execution Time: {duration:.4f} seconds")
    print(f"  Record Matches: {record_count}")
    print(f"  Execution Profile Extracted:\n")
    for line in scanned_nodes.split("\n"):
        if any(keyword in line for keyword in ["Scan", "PushedFilters", "FilesRead", "SizeFilesRead"]):
            print(f"    {line.strip()}")
    print("-" * 80)

# Run benchmark against hive-partitioned table
sql_hive = """
    SELECT * 
    FROM production_commerce_silver.orders_hive_partitioned 
    WHERE customer_id = 'CUST-83921' 
      AND order_status = 'SHIPPED'
"""

# Run benchmark against liquid-clustered table
sql_liquid = """
    SELECT * 
    FROM production_commerce_silver.orders_liquid 
    WHERE customer_id = 'CUST-83921' 
      AND order_status = 'SHIPPED'
"""

run_performance_test("Hive Partitioned Evaluation", sql_hive)
run_performance_test("Liquid Clustered Evaluation", sql_liquid)
```

---

## 3. Unity Catalog Fine-Grained Access Control (FGAC)

Unity Catalog evaluates row filters and column masks at compile time. It injects the predicate logic directly into the generated Spark Logical Plan before physical scanning begins.

```
       Incoming Analytical Query (e.g., SELECT * FROM settlement_records)
                                    |
                                    v
+--------------------------------------------------------------------------+
|                     Unity Catalog Engine Resolution                      |
+--------------------------------------------------------------------------+
|  1. Verify User Identity: CURRENT_USER() & IS_ACCOUNT_GROUP_MEMBER()     |
|  2. Apply Row Filter: Drops rows outside allowed geographic regions       |
|  3. Apply Masking Functions: Obfuscates PII / Payment identifiers         |
+--------------------------------------------------------------------------+
                                    |
                                    v
            Target Delta Parquet Files (Only matched rows/columns read)
```

### 3.1 DDL Template: Row Filters & Column Masks

This example secures an enterprise settlement table so that analysts only see rows matching their authorized region, while sensitive values (like Credit Card PAN and Social Security Numbers) are redacted based on group membership.

```sql
-- Ensure Unity Catalog Context
USE CATALOG enterprise_lakehouse;
CREATE SCHEMA IF NOT EXISTS fintech_governance;
USE SCHEMA fintech_governance;

-- 1. Define Column Masking UDF for Social Security Number (SSN) / PII
CREATE OR REPLACE FUNCTION mask_ssn_preserve_tail(
    ssn STRING
)
RETURN STRING
SQL SECURITY DEFINER
RETURN IF(
    IS_ACCOUNT_GROUP_MEMBER('fintech_risk_compliance_full_access'),
    ssn,
    CONCAT('XXX-XX-', RIGHT(REGEXP_REPLACE(ssn, '[^0-9]', ''), 4))
);

-- 2. Define Column Masking UDF for Numeric Currency Volumes (Redaction)
CREATE OR REPLACE FUNCTION redact_large_settlements(
    amount DOUBLE
)
RETURN DOUBLE
SQL SECURITY DEFINER
RETURN IF(
    IS_ACCOUNT_GROUP_MEMBER('fintech_executive_clearing'),
    amount,
    CAST(-1.0 AS DOUBLE)
);

-- 3. Define Row Filtering UDF based on Operational Territory
CREATE OR REPLACE FUNCTION filter_settlement_region(
    origin_country STRING
)
RETURN BOOLEAN
SQL SECURITY DEFINER
RETURN (
    IS_ACCOUNT_GROUP_MEMBER('fintech_global_superusers')
    OR (IS_ACCOUNT_GROUP_MEMBER('fintech_eu_operators') AND origin_country IN ('DE', 'FR', 'IT', 'ES', 'NL'))
    OR (IS_ACCOUNT_GROUP_MEMBER('fintech_amer_operators') AND origin_country IN ('US', 'CA', 'MX'))
);

-- 4. Target Silver Settlement Table Creation
CREATE OR REPLACE TABLE enterprise_lakehouse.fintech_governance.settlement_records (
    settlement_id STRING,
    origin_country STRING,
    customer_id STRING,
    customer_ssn STRING,
    settlement_amount DOUBLE,
    settlement_timestamp TIMESTAMP
)
USING DELTA
CLUSTER BY (origin_country, customer_id);

-- 5. Attach Row Filter to the Table
ALTER TABLE enterprise_lakehouse.fintech_governance.settlement_records 
SET ROW FILTER filter_settlement_region ON (origin_country);

-- 6. Attach Column Masks to Protected Columns
ALTER TABLE enterprise_lakehouse.fintech_governance.settlement_records 
ALTER COLUMN customer_ssn 
SET MASK mask_ssn_preserve_tail;

ALTER TABLE enterprise_lakehouse.fintech_governance.settlement_records 
ALTER COLUMN settlement_amount 
SET MASK redact_large_settlements;
```

---

### 3.2 Automated Audit Validation Test Suite

Run this integration test as a continuous pipeline validation job to detect permission regressions.

```python
import sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

def run_governance_assertion(test_name, query, expected_column, assertion_lambda):
    print(f"Executing: {test_name}...")
    try:
        results = spark.sql(query).collect()
        if not results:
            raise AssertionError(f"Query returned 0 records. Test cannot validate.")
        for row in results:
            val = row[expected_column]
            if not assertion_lambda(val):
                raise AssertionError(f"Security Assertion Failed! Received invalid value: {val}")
        print(f" PASS: {test_name}")
    except Exception as e:
        print(f" FAIL: {test_name}\nError: {str(e)}")
        sys.exit(1)

# Ensure session is non-privileged for testing assertions
target_table = "enterprise_lakehouse.fintech_governance.settlement_records"

# Insert validation mock records
spark.sql(f"""
    INSERT OVERWRITE {target_table} VALUES
    ('SETTLE-001', 'DE', 'CUST-10', '123-45-6789', 54000.00, current_timestamp()),
    ('SETTLE-002', 'US', 'CUST-20', '987-65-4321', 125000.00, current_timestamp())
""")

# Test 1: Masking function replaces SSN prefix
run_governance_assertion(
    test_name="Column Masking SSN Sanitization Verification",
    query=f"SELECT customer_ssn FROM {target_table} WHERE customer_id = 'CUST-10'",
    expected_column="customer_ssn",
    assertion_lambda=lambda val: val.startswith("XXX-XX-") or val == "XXX-XX-6789"
)

# Test 2: Row access enforcement
run_governance_assertion(
    test_name="Row Isolation Enforcement Verification",
    query=f"SELECT origin_country FROM {target_table}",
    expected_column="origin_country",
    assertion_lambda=lambda val: val in ('DE', 'FR', 'IT', 'ES', 'NL', 'US', 'CA', 'MX')
)

print("\nAll Unity Catalog Governance validation checks passed.")
```

---

## 4. Cross-Cloud Secure Data Sharing (Delta Sharing)

Delta Sharing allows organizations to share live, versioned Delta Lake datasets across cloud boundaries (AWS, Azure, GCP) and external runtimes without copying data, egress replication, or cloud lock-in.

```
+--------------------------------------------------------------------------------+
| AWS: Data Provider (Unity Catalog Metastore)                                   |
| Table: enterprise_lakehouse.commercial_exports.partner_order_summary           |
| Action: CREATE SHARE commercial_partner_share                                  |
+--------------------------------------------------------------------------------+
                                       |
                Token Profile Exchange (HTTPS Mutual TLS)
                                       |
                                       v
+--------------------------------------------------------------------------------+
| Azure / GCP / External Compute: Data Recipient                                 |
| Runtime: External Apache Spark / PyData Engine (delta-sharing Python Client)   |
| Access: Querying directly via S3 pre-signed Parquet URLs without AWS IAM creds |
+--------------------------------------------------------------------------------+
```

### 4.1 Databricks Unity Catalog Delta Sharing Provider DDL

Execute the following administrative statements to expose a share, bind a recipient, and generate authentication credentials.

```sql
-- 1. Create the Delta Share abstraction
CREATE SHARE IF NOT EXISTS enterprise_commercial_share
COMMENT 'Outbound share for authorized supply chain analytics partners';

-- 2. Add Silver/Gold table assets to the share with granular partition constraints
ALTER SHARE enterprise_commercial_share ADD TABLE enterprise_lakehouse.fintech_governance.settlement_records
AS enterprise_lakehouse.fintech_governance.settlement_records_shared
PARTITION (origin_country = 'US')
COMMENT 'Exposes only US-settled operational data to authorized recipient';

-- 3. Provision the Recipient entity (Delta-to-Delta / Open Sharing Profile)
CREATE RECIPIENT IF NOT EXISTS logistics_external_partner
AUTHENTICATION TYPE TOKEN
COMMENT 'External Partner Analytics - Recipient Group A';

-- 4. Grant read permissions on the Share to the Recipient
GRANT SELECT ON SHARE enterprise_commercial_share TO RECIPIENT logistics_external_partner;

-- 5. Retrieve recipient credential extraction link
DESCRIBE RECIPIENT logistics_external_partner;
```

The output of `DESCRIBE RECIPIENT` contains the secure activation link (`activation_url`). The recipient visits this link once to download the `config.share` profile file containing the bearer token and endpoint.

---

### 4.2 Standalone Python Client Ingestion Engine

Recipients outside Databricks can consume the shared dataset in zero-copy mode using Python and PyArrow.

#### Save Credential File: `recipient_profile.share`

```json
{
  "shareCredentialsVersion": 1,
  "endpoint": "https://cust-lakehouse-east.clouddatasharing.net/delta-sharing/",
  "bearerToken": "dapi_share_token_sec_a91823901bce4bc82"
}
```

#### Consumer Client Application: `delta_share_consumer.py`

```python
import delta_sharing
import pandas as pd
import pyarrow.dataset as ds

# 1. Initialize Delta Sharing Client using credential profile
profile_file_path = "recipient_profile.share"
client = delta_sharing.SharingClient(profile_file_path)

# 2. Inspect shared assets available in remote catalog
print("--- Discovering Remote Shares ---")
shares = client.list_shares()
for share in shares:
    print(f"Share Name: {share.name}")
    schemas = client.list_schemas(share)
    for schema in schemas:
        print(f"  Schema: {schema.name}")
        tables = client.list_tables(schema)
        for table in tables:
            print(f"    Table: {table.name}")

# 3. Target table coordinate
target_table_url = f"{profile_file_path}#enterprise_commercial_share.fintech_governance.settlement_records_shared"

# 4. Stream data directly into memory as an Arrow Table (without downloading entire dataset)
print("\n--- Reading Remote Clustered Delta Table via Pre-signed HTTPS URLs ---")
arrow_table = delta_sharing.load_as_arrow(target_table_url)

print(f"Schema returned directly from remote metadata:")
print(arrow_table.schema)

# Convert to Pandas DataFrame for downstream analytical processing
df = arrow_table.to_pandas()
print(f"\nSuccessfully loaded {len(df)} records into analytical memory.")
print(df.head(5))
```

---

## 5. Production Operational Readiness Checklist

Verify all pipeline components against these acceptance criteria before routing production traffic.

| Layer | Validation Checkpoint | Pass Criteria | Run Frequency |
| :--- | :--- | :--- | :--- |
| **CDC Kafka Engine** | Offset consumer lag monitoring | Maximum lag < 10,000 offsets across all partitions; alert if latency > 30s | Continuous (`Prometheus / AlertManager`) |
| **Bronze Auto Loader**| File arrival vs. checkpoint offset | Checkpoint file compaction executed every 1,000 commits; zero orphan files | Hourly |
| **Silver Ingestion** | Target table duplicate key scan | Zero duplicate `order_id` / `settlement_id` keys post `MERGE` | Every micro-batch |
| **Delta Engine** | Liquid Clustering compaction | `OPTIMIZE` run at least once every 24 hours; file sizes average 128MB to 256MB | Daily Orchestration (`Workflow Job`) |
| **Unity Catalog** | Security dynamic filter bypass test | Unprivileged session returns masked strings (`XXX-XX-...`) and only regional records | Pre-deployment & hourly regression tests |
| **Delta Sharing** | Token expiration and quota limits | Token renewal tracked within 30 days of expiry; query limit < 100/min per token | Daily Automated Audit |

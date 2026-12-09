# Module 2: Production PySpark, SQL & Delta Live Tables (DLT) Templates

This module delivers 26 production-grade, copy-paste recipes, patterns, and configurations for Databricks and Delta Lake 3.x/4.x on Unity Catalog. Every script contains explicit schemas, configs, and error boundaries.

---

## 1. Enterprise SparkSession & Unity Catalog Foundation

### Recipe 1: Production Engine SparkSession Bootstrap
Instantiate an enterprise-grade `SparkSession` configured for Unity Catalog, Adaptive Query Execution (AQE), RocksDB state storage, and aggressive shuffle management.

```python
from pyspark.sql import SparkSession

def get_production_spark_session(app_name: str = "Lakehouse-Production-Pipeline") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        # Unity Catalog Catalog Plugin Configuration
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Adaptive Query Execution (AQE) Optimization
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.initialPartitionNum", "2048")
        .config("spark.sql.adaptive.coalescePartitions.minPartitionNum", "32")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "134217728")  # 128 MB
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
        .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "268435456")  # 256 MB
        # Dynamic Partition Pruning & Broadcast Control
        .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", "67108864")  # 64 MB
        # RocksDB State Store for Stateful Streaming & Large Windows
        .config("spark.sql.streaming.stateStore.providerClass", 
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        # Optimized Writes and Auto Compaction Defaults
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
        # Schema and Parquet Serialization Standards
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

spark = get_production_spark_session()
```

### Recipe 2: Unity Catalog Namespace & Table Asserter
Enforces catalog, schema, and volume boundaries prior to executing ingestion jobs.

```python
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

def assert_uc_governance_hierarchy(
    spark: SparkSession, 
    catalog: str, 
    schema: str, 
    tables: list[str], 
    volumes: list[str]
) -> None:
    """
    Validates the existence of Unity Catalog components. 
    Halts execution with precise systemic errors if dependencies fail.
    """
    # 1. Assert Catalog
    catalogs = [row.catalog for row in spark.sql("SHOW CATALOGS").collect()]
    if catalog not in catalogs:
        raise ValueError(f"CRITICAL: Catalog '{catalog}' is missing or unauthorized.")

    # 2. Assert Schema
    spark.sql(f"USE CATALOG {catalog}")
    schemas = [row.databaseName for row in spark.sql("SHOW SCHEMAS").collect()]
    if schema not in schemas:
        raise ValueError(f"CRITICAL: Schema '{catalog}.{schema}' does not exist.")

    # 3. Assert Tables
    spark.sql(f"USE SCHEMA {schema}")
    existing_tables = [row.tableName for row in spark.sql("SHOW TABLES").collect()]
    for tbl in tables:
        if tbl not in existing_tables:
            raise AnalysisException(f"CRITICAL: Required table '{catalog}.{schema}.{tbl}' is missing.")

    # 4. Assert Volumes
    existing_volumes = [row.volume_name for row in spark.sql("SHOW VOLUMES").collect()]
    for vol in volumes:
        if vol not in existing_volumes:
            raise AnalysisException(f"CRITICAL: Required Volume '{catalog}.{schema}.{vol}' is missing.")

    print(f"SUCCESS: Namespace {catalog}.{schema} verified with {len(tables)} tables and {len(volumes)} volumes.")

assert_uc_governance_hierarchy(
    spark=spark,
    catalog="prod_enterprise",
    schema="supply_chain",
    tables=["dim_facilities", "fct_inventory_snapshots"],
    volumes=["raw_landing_zone"]
)
```

### Recipe 3: Dynamic Idempotent Partition Overwrite
Overwrites only matching partitions dynamically without dropping or unlinking non-targeted partitions.

```python
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def write_dynamic_partition_overwrite(
    df: DataFrame, 
    target_catalog: str, 
    target_schema: str, 
    target_table: str, 
    partition_keys: list[str]
) -> None:
    full_table_name = f"{target_catalog}.{target_schema}.{target_table}"
    
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy(*partition_keys)
        .saveAsTable(full_table_name)
    )

# Invocation: Re-process single day dynamically
source_data = spark.table("prod_enterprise.supply_chain.stg_facility_metrics") \
    .filter(F.col("metric_date") == "2024-10-25")

write_dynamic_partition_overwrite(
    df=source_data,
    target_catalog="prod_enterprise",
    target_schema="supply_chain",
    target_table="fct_daily_facility_metrics",
    partition_keys=["metric_date"]
)
```

### Recipe 4: Schema Enforcement Guard with Strict Casting Engine
Forces incoming bronze data frames to strictly match a validated Silver StructType schema, routing malformed records to an isolation array.

```python
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType, LongType

SILVER_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("amount", DoubleType(), True),
    StructField("retry_count", LongType(), True),
    StructField("event_timestamp", TimestampType(), False)
])

def enforce_schema_with_corrupt_quarantine(df_raw: DataFrame, target_schema: StructType) -> tuple[DataFrame, DataFrame]:
    """
    Splits an incoming untyped/string-based DataFrame into valid and corrupted DataFrames.
    """
    expressions = []
    corruption_conditions = []

    for field in target_schema.fields:
        col_name = field.name
        target_type = field.dataType
        
        # Cast expression
        cast_expr = F.col(col_name).cast(target_type).alias(col_name)
        expressions.append(cast_expr)
        
        # Nullability validation (if field cannot be null, catch null conversions)
        if not field.nullable:
            corruption_conditions.append(F.col(col_name).cast(target_type).isNull())

    processed_df = df_raw.select(*expressions)
    
    # Combined corruption condition
    combined_corrupt_filter = corruption_conditions[0]
    for cond in corruption_conditions[1:]:
        combined_corrupt_filter = combined_corrupt_filter | cond
        
    corrupt_df = processed_df.filter(combined_corrupt_filter)
    valid_df = processed_df.filter(~combined_corrupt_filter)
    
    return valid_df, corrupt_df

# Usage
raw_landing = spark.read.table("prod_enterprise.supply_chain.raw_partner_orders")
valid_orders, invalid_orders = enforce_schema_with_corrupt_quarantine(raw_landing, SILVER_SCHEMA)

invalid_orders.write.format("delta").mode("append").saveAsTable("prod_enterprise.supply_chain.quarantine_orders")
valid_orders.write.format("delta").mode("append").saveAsTable("prod_enterprise.supply_chain.clean_orders")
```

---

## 2. Production PySpark Read/Write Engine & Liquid Clustering

### Recipe 5: Liquid Clustering Table Definition (DDL & DataFrameWriterV2)
Liquid clustering replaces fixed Hive partitioning and legacy Z-Ordering with flexible clustering keys.

```sql
-- Production DDL with Liquid Clustering
CREATE TABLE IF NOT EXISTS prod_enterprise.finance.fct_settlement_transactions (
    transaction_id STRING NOT NULL,
    account_id STRING NOT NULL,
    counterparty_id STRING NOT NULL,
    transaction_date DATE NOT NULL,
    booking_timestamp TIMESTAMP NOT NULL,
    currency_code STRING NOT NULL,
    settlement_amount DECIMAL(18, 4) NOT NULL,
    payload_hash STRING
)
USING DELTA
CLUSTER BY (transaction_date, account_id, currency_code)
TBLPROPERTIES (
    'delta.tuneFileSizesForRewrites' = 'true',
    'delta.enableDeletionVectors' = 'true',
    'delta.minReaderVersion' = '3',
    'delta.minWriterVersion' = '7'
);
```

```python
# Programmatic DataFrameWriterV2 creation with Liquid Clustering
from pyspark.sql import DataFrame

def create_liquid_clustered_table(df: DataFrame, full_table_name: str, cluster_keys: list[str]) -> None:
    (
        df.writeTo(full_table_name)
        .tableProperty("delta.enableDeletionVectors", "true")
        .tableProperty("delta.autoCompact", "true")
        .tableProperty("delta.optimizeWrite", "true")
        .clusterBy(*cluster_keys)
        .createOrReplace()
    )

sample_df = spark.table("prod_enterprise.finance.stg_settlement_seed")
create_liquid_clustered_table(
    df=sample_df,
    full_table_name="prod_enterprise.finance.fct_settlement_transactions_v2",
    cluster_keys=["transaction_date", "account_id"]
)
```

### Recipe 6: De-duplication on Append (Latest-Record Resolution Window)
Deduplicates incoming batches using window functions over non-deterministic payload inputs before writing to Gold.

```python
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

def append_deduplicated_records(
    df_batch: DataFrame, 
    target_table: str, 
    primary_keys: list[str], 
    ordering_key: str
) -> None:
    """
    Filters batch rows to retain only the latest record per primary key, 
    preventing state-corruption duplicates on concurrent appends.
    """
    window_spec = Window.partitionBy(*[F.col(k) for k in primary_keys]).orderBy(F.col(ordering_key).desc())
    
    deduped_batch = (
        df_batch
        .withColumn("_dense_rank", F.row_number().over(window_spec))
        .filter(F.col("_dense_rank") == 1)
        .drop("_dense_rank")
    )
    
    (
        deduped_batch.write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )

batch_input = spark.read.table("prod_enterprise.raw.iot_sensor_telemetry")
append_deduplicated_records(
    df_batch=batch_input,
    target_table="prod_enterprise.silver.sensor_telemetry_deduped",
    primary_keys=["sensor_id", "telemetry_metric"],
    ordering_key="reading_timestamp"
)
```

### Recipe 7: Delta Column Mapping with Safe Drop and Rename
Applies column mapping metadata to eliminate full-table data rewrites during column name changes and drops.

```sql
-- Step 1: Upgrade existing table properties to support Column Mapping
ALTER TABLE prod_enterprise.crm.dim_customers 
SET TBLPROPERTIES (
    'delta.columnMapping.mode' = 'name',
    'delta.minReaderVersion' = '2',
    'delta.minWriterVersion' = '5'
);

-- Step 2: Instantaneous non-blocking column rename (Metadata-only modification)
ALTER TABLE prod_enterprise.crm.dim_customers 
RENAME COLUMN legacy_phone_num TO mobile_number_e164;

-- Step 3: Instantaneous structural column drop (Metadata-only modification)
ALTER TABLE prod_enterprise.crm.dim_customers 
DROP COLUMN internal_obsolete_notes;
```

### Recipe 8: Deterministic Hash Diffing for High-Volume Checksums
Generates predictable SHA-256 binary hash profiles across variable column sequences, isolating changed rows before executing expensive merge steps.

```python
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def append_hash_diff_signature(
    df: DataFrame, 
    excluded_columns: list[str], 
    hash_column_name: str = "row_hash_sha256"
) -> DataFrame:
    """
    Sorts non-key columns, converts them to null-safe strings, and applies SHA-256 hashing.
    """
    hashing_cols = sorted([col for col in df.columns if col not in excluded_columns])
    
    # Coalesce null values to avoid hash collisions
    coalesced_cols = [
        F.coalesce(F.col(c).cast("string"), F.lit("__NULL_SENTINEL__")) 
        for c in hashing_cols
    ]
    
    return df.withColumn(
        hash_column_name, 
        F.sha2(F.concat_ws("||", *coalesced_cols), 256)
    )

# Execution
source_df = spark.table("prod_enterprise.silver.crm_contacts")
hashed_df = append_hash_diff_signature(
    df=source_df,
    excluded_columns=["contact_id", "created_timestamp", "updated_timestamp"]
)
hashed_df.write.format("delta").mode("append").saveAsTable("prod_enterprise.silver.crm_contacts_hashed")
```

### Recipe 9: Predicate Pushdown and Parquet Column Pruning Validation
Verifies whether a critical query leverages partition skipping, liquid data skipping, or vector scanning via execution plan introspection.

```python
from pyspark.sql import SparkSession

def validate_data_skipping(spark: SparkSession, query: str) -> dict:
    """
    Parses Spark Physical Query Plan to assert predicate pushdown status.
    """
    df = spark.sql(query)
    plan = df._jdf.queryExecution().executedPlan().toString()
    
    results = {
        "is_partition_filters_pushed": "PartitionFilters:" in plan and "PartitionFilters: []" not in plan,
        "is_data_filters_pushed": "PushedFilters:" in plan and "PushedFilters: []" not in plan,
        "is_liquid_skipping_active": "DeltaTableV2" in plan and "DataFilters" in plan
    }
    
    if not (results["is_partition_filters_pushed"] or results["is_data_filters_pushed"]):
        print("PERFORMANCE WARNING: Full scan detected. No filters were pushed to storage layer.")
    else:
        print("OPTIMAL: Query filters pushed directly to Delta Storage Layer.")
        
    return results

# Validate pushdown on large fact table
validation = validate_data_skipping(
    spark, 
    "SELECT * FROM prod_enterprise.finance.fct_settlement_transactions WHERE transaction_date = '2024-10-01' AND account_id = 'ACC-88392'"
)
print(validation)
```

---

## 3. Declarative Delta Live Tables (DLT) Framework

The following complete DLT pipeline demonstrates raw data ingestion, cleansing expectations, Change Data Capture (CDC), and dynamic aggregation.

```python
import dlt
from pyspark.sql import functions as F

# =========================================================================
# RECIPE 10: BRONZE STREAMING INGESTION (Auto Loader + Schema Rescue)
# =========================================================================
@dlt.table(
    name="dlt_bronze_orders",
    comment="Raw streaming orders ingested via Auto Loader with rescue data schema tracking.",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableDeletionVectors": "true"
    }
)
def dlt_bronze_orders():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", "/Volumes/prod_enterprise/logistics/checkpoints/orders_schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaHints", "order_id STRING, customer_id STRING, order_amt DOUBLE, order_timestamp STRING")
        .load("/Volumes/prod_enterprise/logistics/raw_landing_zone/orders/")
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

# =========================================================================
# RECIPE 11: SILVER ENFORCEMENT WITH MULTI-TIER DATA QUALITY EXPECTATIONS
# =========================================================================
@dlt.table(
    name="dlt_silver_orders_clean",
    comment="Enriched Silver orders verified with rigorous quarantine and fail expectations."
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_fail("non_negative_amount", "order_amt >= 0.0")
@dlt.expect("reasonable_timestamp", "order_timestamp >= '2020-01-01'")
def dlt_silver_orders_clean():
    return (
        dlt.read_stream("dlt_bronze_orders")
        .select(
            F.col("order_id").cast("string"),
            F.col("customer_id").cast("string"),
            F.col("order_amt").cast("decimal(12, 2)"),
            F.to_timestamp("order_timestamp").alias("order_datetime"),
            F.col("_ingestion_timestamp")
        )
    )

# =========================================================================
# RECIPE 12: SILVER CDC SCD TYPE 1 MERGE (APPLY CHANGES INTO)
# =========================================================================
dlt.create_streaming_table(
    name="dlt_silver_orders_active",
    comment="Latest state of active orders tracking mutating status events.",
    table_properties={"delta.enableDeletionVectors": "true"}
)

dlt.apply_changes(
    target="dlt_silver_orders_active",
    source="dlt_silver_orders_clean",
    keys=["order_id"],
    sequence_by="order_datetime",
    ignore_null_updates=False,
    stored_as_scd_type=1
)

# =========================================================================
# RECIPE 13: GOLD REAL-TIME AGGREGATIONS (Materialized View)
# =========================================================================
@dlt.table(
    name="dlt_gold_daily_customer_metrics",
    comment="Aggregated Gold table tracking daily sales velocity per customer.",
    table_properties={
        "quality": "gold",
        "delta.enableDeletionVectors": "true"
    }
)
def dlt_gold_daily_customer_metrics():
    return (
        dlt.read("dlt_silver_orders_active")
        .groupBy(
            F.window(F.col("order_datetime"), "1 day").alias("time_window"),
            F.col("customer_id")
        )
        .agg(
            F.sum("order_amt").alias("total_spend"),
            F.count("order_id").alias("total_order_count"),
            F.max("order_amt").alias("peak_single_order_amt")
        )
        .select(
            F.col("time_window.start").alias("metric_date"),
            F.col("customer_id"),
            F.col("total_spend"),
            F.col("total_order_count"),
            F.col("peak_single_order_amt")
        )
    )
```

### Recipe 14: DLT Pipeline Spec (JSON Definition for Automation API / Bundles)
JSON asset specification for deploying this DLT pipeline using the Databricks CLI or REST API.

```json
{
  "name": "Production_Logistics_DLT_Engine",
  "storage": "dbfs:/pipelines/production_logistics",
  "target": "prod_enterprise_logistics",
  "continuous": false,
  "development": false,
  "channel": "CURRENT",
  "photon": true,
  "libraries": [
    {
      "notebook": {
        "path": "/Repos/Production/DataPipelines/dlt_pipeline_orders_core"
      }
    }
  ],
  "clusters": [
    {
      "label": "default",
      "autoscale": {
        "min_workers": 2,
        "max_workers": 10,
        "mode": "ENHANCED"
      },
      "custom_tags": {
        "CostCenter": "Finance-Logistics-7741",
        "Environment": "Production"
      },
      "spark_conf": {
        "spark.sql.streaming.stateStore.providerClass": "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
      }
    }
  ],
  "notifications": [
    {
      "email_recipients": ["dataops_pager@company.com"],
      "alerts": ["on-update-fatal-failure", "on-update-failure"]
    }
  ]
}
```

---

## 4. Advanced Merge Patterns & SCD Type 2

### Recipe 15: ANSI SQL Native SCD Type 2 MERGE Pattern
Tracks changing entity attributes over time using standard SQL. It identifies changes, closes out old records, and inserts new versions within an atomic transaction.

```sql
-- Target table definition
CREATE TABLE IF NOT EXISTS prod_enterprise.crm.dim_customers_scd2 (
    customer_pk BIGINT GENERATED ALWAYS AS IDENTITY,
    customer_id STRING NOT NULL,
    email_address STRING,
    credit_tier STRING,
    country_code STRING,
    effective_start_timestamp TIMESTAMP NOT NULL,
    effective_end_timestamp TIMESTAMP,
    is_current BOOLEAN NOT NULL
)
USING DELTA
CLUSTER BY (customer_id, is_current);

-- Staging merge query executing SCD Type 2
MERGE INTO prod_enterprise.crm.dim_customers_scd2 AS target
USING (
    -- Subquery identifying new rows and records requiring closure
    SELECT 
        source.customer_id AS merge_key, 
        source.*
    FROM prod_enterprise.crm.stg_customer_updates AS source
    
    UNION ALL
    
    SELECT 
        NULL AS merge_key, 
        source.*
    FROM prod_enterprise.crm.stg_customer_updates AS source
    JOIN prod_enterprise.crm.dim_customers_scd2 AS target
      ON source.customer_id = target.customer_id
     AND target.is_current = true
    WHERE (
        target.email_address <> source.email_address 
        OR target.credit_tier <> source.credit_tier 
        OR target.country_code <> source.country_code
    )
) AS staged_changes
ON target.customer_id = staged_changes.merge_key
WHEN MATCHED AND target.is_current = true AND (
    target.email_address <> staged_changes.email_address 
    OR target.credit_tier <> staged_changes.credit_tier 
    OR target.country_code <> staged_changes.country_code
) THEN
  UPDATE SET 
    target.effective_end_timestamp = staged_changes.updated_timestamp,
    target.is_current = false
WHEN NOT MATCHED THEN
  INSERT (
    customer_id,
    email_address,
    credit_tier,
    country_code,
    effective_start_timestamp,
    effective_end_timestamp,
    is_current
  )
  VALUES (
    staged_changes.customer_id,
    staged_changes.email_address,
    staged_changes.credit_tier,
    staged_changes.country_code,
    staged_changes.updated_timestamp,
    NULL,
    true
  );
```

### Recipe 16: PySpark DeltaTable SCD Type 2 Framework
High-performance programmatic SCD Type 2 implementation using the `DeltaTable` API.

```python
from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def execute_scd_type2_merge(
    spark: SparkSession,
    target_table_name: str,
    updates_df: DataFrame,
    primary_key: str,
    track_columns: list[str],
    effective_timestamp_col: str
) -> None:
    target_delta = DeltaTable.forName(spark, target_table_name)
    target_df = target_delta.toDF()

    # Isolate modified rows
    current_target = target_df.filter(F.col("is_current") == True)
    
    joined_stg = (
        updates_df.alias("src")
        .join(current_target.alias("tgt"), on=primary_key, how="inner")
    )
    
    # Construct change detector predicate
    change_conditions = [
        F.col(f"src.{col}") != F.col(f"tgt.{col}") 
        for col in track_columns
    ]
    combined_change_condition = change_conditions[0]
    for cond in change_conditions[1:]:
        combined_change_condition = combined_change_condition | cond

    changed_records = joined_stg.filter(combined_change_condition).select(f"src.{primary_key}")
    
    # Prep staging dataset: Stage 1 = records that expire current row; Stage 2 = new row inserts
    updates_with_null_key = (
        updates_df.join(changed_records, on=primary_key, how="inner

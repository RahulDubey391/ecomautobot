# Module 3: Advanced Incremental CDC, Time Travel & Schema Evolution

This module provides the complete architectural pattern and deployment artifacts for running an enterprise-grade Change Data Capture (CDC) lakehouse layer on Apache Hudi. The pipeline ingests row-level changes from operational databases via Debezium and Kafka, processes upserts and deletes into Hudi Merge-On-Read (MOR) tables using Hudi Streamer (formerly DeltaStreamer), handles multi-writer conflicts via Optimistic Concurrency Control (OCC), dynamically adapts to schema evolution, and orchestrates downstream micro-batch DAGs using incremental commit pulls.

---

## 1. End-to-End Ingestion Topology

The CDC stream flows from operational PostgreSQL instances into an S3/GCS/ADLS-backed Hudi Bronze Lakehouse, then incrementally triggers Silver/Gold aggregations.

```
+----------------------------------------------------------------------------------------------------+
|                                    OPERATIONAL LAYER                                               |
|  +--------------------+           Logical Replication (pgoutput)                                  |
|  | PostgreSQL Primary | ===================================================+                       |
|  +--------------------+                                                    |                       |
+----------------------------------------------------------------------------|-----------------------+
                                                                             v
+----------------------------------------------------------------------------------------------------+
|                                      TRANSPORT LAYER                       |                       |
|                                                     +------------------------------------+         |
|                                                     | Debezium Kafka Connect Cluster     |         |
|                                                     +------------------------------------+         |
|                                                                    |                               |
|                                                                    v                               |
|                                                     +------------------------------------+         |
|                                                     | Apache Kafka (JSON / Schema Reg.)  |         |
|                                                     +------------------------------------+         |
+----------------------------------------------------------------------------|-----------------------+
                                                                             v
+----------------------------------------------------------------------------------------------------+
|                                    HUDI INGESTION & STORAGE LAYER          |                       |
|                                                                            v                       |
|  +-------------------------------------+                +---------------------------------------+  |
|  | AWS DynamoDB / Zookeeper Lock Store | <============> | Hudi Streamer (Spark Continuous)      |  |
|  +-------------------------------------+   (Locking)    | - MOR Table Type                      |  |
|                                                         | - PostgresDebeziumAvroPayload         |  |
|                                                         | - Record-Level Bloom / Global Index   |  |
|                                                         +---------------------------------------+  |
|                                                                            |                       |
|                                                                            v                       |
|                                                         +---------------------------------------+  |
|                                                         | Base Parquet Files + Delta Log (.log) |  |
|                                                         | Hoodie Timeline (.hoodie/)            |  |
|                                                         +---------------------------------------+  |
+----------------------------------------------------------------------------|-----------------------+
                                                                             v
+----------------------------------------------------------------------------------------------------+
|                                   INCREMENTAL DOWNSTREAM LAYER                                     |
|                                                                                                    |
|  +-------------------------------------+                +---------------------------------------+  |
|  | Apache Airflow Commit Sensor        | -------------> | PySpark Incremental Silver Transform  |  |
|  +-------------------------------------+ (Poll Commits) | - hoodie.datasource.query.type = inc  |  |
|                                                         +---------------------------------------+  |
+----------------------------------------------------------------------------------------------------+
```

### Debezium PostgreSQL Connector Configuration

Deploy this configuration to your Kafka Connect cluster via the REST API (`POST /connectors`) to stream raw WAL events with full pre- and post-images, correctly routing tombstone markers for Hudi CDC processing.

```json
{
  "name": "debezium-postgres-orders-source",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "plugin.name": "pgoutput",
    "database.hostname": "postgres-primary.production.internal",
    "database.port": "5432",
    "database.user": "cdc_debezium",
    "database.password": "P@ssw0rdSecureProductionOnly!",
    "database.dbname": "order_service",
    "database.server.name": "pg_prod",
    "table.include.list": "public.orders,public.order_line_items",
    "tombstones.on.delete": "true",
    "decimal.handling.mode": "double",
    "time.precision.mode": "connect",
    "database.history.skip.unparseable.ddl": "true",
    "slot.name": "hudi_lakehouse_cdc_slot",
    "publication.name": "hudi_lakehouse_publication",
    "publication.autocreate.mode": "all_tables",
    
    "key.converter": "io.confluent.connect.avro.AvroConverter",
    "key.converter.schema.registry.url": "http://schema-registry.production.internal:8081",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry.production.internal:8081",
    
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "transforms.unwrap.add.fields": "op,table,source.ts_ms"
  }
}
```

---

## 2. Real-Time Ingestion Engine: Hudi Streamer

Hudi Streamer consumes CDC streams from Kafka and merges updates, inserts, and hard deletes into an existing Merge-On-Read (MOR) Hudi dataset.

### Pipeline Configuration File: `kafka-source.properties`

```properties
# Kafka Consumer Configuration
hoodie.streamer.source.kafka.topic=pg_prod.public.orders
bootstrap.servers=kafka-broker-1.production.internal:9092,kafka-broker-2.production.internal:9092
auto.offset.reset=earliest
group.id=hudi_streamer_orders_cdc_group
schema.registry.url=http://schema-registry.production.internal:8081

# Key & Payload Management
hoodie.datasource.write.recordkey.field=order_id
hoodie.datasource.write.partitionpath.field=order_date
hoodie.datasource.write.precombine.field=__source_ts_ms
hoodie.datasource.write.keygenerator.class=org.apache.hudi.keygen.TimestampBasedKeyGenerator

# Timestamp-based Partitioning Configuration
hoodie.deltastreamer.keygen.timebased.timestamp.type=EPOCHMILLISECONDS
hoodie.deltastreamer.keygen.timebased.output.dateformat=yyyy/MM/dd
hoodie.deltastreamer.keygen.timebased.timezone=UTC
hoodie.deltastreamer.keygen.timebased.input.dateformat=yyyy-MM-dd HH:mm:ss

# Payload Handling for Debezium CDC (Hard Deletes & Updates)
hoodie.datasource.write.payload.class=org.apache.hudi.common.model.debezium.PostgresDebeziumAvroPayload

# Compaction & Write Performance Tuning
hoodie.compact.inline=false
hoodie.compact.schedule.inline=true
hoodie.compact.inline.max.delta.commits=5
hoodie.parquet.small.file.limit=104857600
hoodie.parquet.max.file.size=134217728

# Schema On Read & Evolution Configs
hoodie.schema.on.read.enable=true
hoodie.datasource.write.reconcile.schema=true

# Index Configuration (Record-level Lookup)
hoodie.index.type=GLOBAL_BLOOM
hoodie.bloom.index.update.partition.path=true
```

### Production `spark-submit` Ingestion Script

```bash
#!/usr/bin/env bash
set -eo pipefail

SPARK_HOME="/opt/spark"
HUDI_UTILITIES_JAR="/opt/hudi/hudi-utilities-bundle_2.12-0.14.0.jar"
SPARK_AVRO_JAR="/opt/spark/jars/spark-avro_2.12-3.4.1.jar"

${SPARK_HOME}/bin/spark-submit \
  --class org.apache.hudi.utilities.streamer.HoodieStreamer \
  --master yarn \
  --deploy-mode cluster \
  --name "hudi-streamer-orders-cdc" \
  --num-executors 12 \
  --executor-cores 4 \
  --executor-memory 16g \
  --driver-memory 8g \
  --driver-cores 4 \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog \
  --conf spark.streaming.stopGracefullyOnShutdown=true \
  --conf spark.task.maxFailures=4 \
  --conf spark.yarn.maxAppAttempts=2 \
  --jars ${SPARK_AVRO_JAR} \
  ${HUDI_UTILITIES_JAR} \
  --table-type MERGE_ON_READ \
  --source-class org.apache.hudi.utilities.sources.AvroKafkaSource \
  --source-ordering-field __source_ts_ms \
  --target-base-path s3a://lakehouse-bronze-production/hudi/orders \
  --target-table orders \
  --props file:///etc/hudi/conf/kafka-source.properties \
  --schemaprovider-class org.apache.hudi.utilities.schema.SchemaRegistryProvider \
  --continuous \
  --min-sync-interval-seconds 60 \
  --op UPSERT \
  --enable-sync
```

---

## 3. Schema Evolution Mechanics & Governance

Hudi supports full Schema-on-Read capabilities powered by internal Avro/Parquet schema translation. 

### Schema Evolution Compatibility Matrix

| Schema Operation | Avro Compatibility | Parquet Impact | Hudi Engine Action | Backward Compatible |
| :--- | :--- | :--- | :--- | :--- |
| **Add Nullable Column** | Full | Metadata modification only | Appends field with default/null to `.hoodie/*.schema` | Yes |
| **Add Non-Nullable Column** | Incompatible | Data rewrite required | Rejected unless a concrete default is declared | No |
| **Drop Column** | Full | Metadata column omit | Removes field reference from internal schema | Yes |
| **Promote `int` to `long`** | Full | Binary compatible promotion | Read schema upcasts storage blocks on scan | Yes |
| **Promote `float` to `double`**| Full | Binary compatible promotion | Read schema upcasts storage blocks on scan | Yes |
| **Rename Column** | Full (with alias) | Requires metadata mapping | Translates old name to new name during scan | Yes (with config) |
| **Change Column Type (Incompatible)**| None | Complete format mismatch | Pipeline halts; requires blue/green table rewrite | No |

### Operational DDL for Schema Evolution via Spark SQL

The following Spark SQL execution details how changes apply to existing Hudi tables without altering underlying physical files:

```sql
-- Configure session for Schema-on-Read
SET spark.sql.catalog.spark_catalog = org.apache.spark.sql.hudi.catalog.HoodieCatalog;
SET hoodie.schema.on.read.enable = true;

-- 1. In-place Addition of Columns
ALTER TABLE spark_catalog.default.orders 
ADD COLUMNS (
    loyalty_tier_id STRING AFTER customer_id,
    discount_rate DOUBLE DEFAULT 0.0
);

-- 2. In-place Safe Type Promotion (int -> bigint)
ALTER TABLE spark_catalog.default.orders 
ALTER COLUMN store_id TYPE BIGINT;

-- 3. In-place Column Dropping
ALTER TABLE spark_catalog.default.orders 
DROP COLUMN internal_ledger_code;

-- 4. In-place Column Renaming
ALTER TABLE spark_catalog.default.orders 
RENAME COLUMN legacy_tax TO tax_amount;
```

---

## 4. Multi-Writer Optimistic Concurrency Control (OCC)

When multiple streaming or batch writers write to the same Hudi dataset (e.g., streaming writes along with backfill or deletion jobs), Hudi prevents data corruption through file-level conflict detection and distributed locking.

```
                           +------------------------------------------------+
                           |           Distributed Lock Provider            |
                           |       (AWS DynamoDB / Apache Zookeeper)        |
                           +------------------------------------------------+
                                       ^                        ^
                       Acquires Lock   |                        |   Acquires Lock
                       During Commit   |                        |   During Commit
                                       |                        |
            +--------------------------+----+              +----+---------------------------+
            |                               |              |                                |
+-----------------------+       +----------------------+ +--------------------+  +----------------------+
| Hudi Streamer Worker  |       | Conflict Validation: | | Batch Backfill Job |  | Conflict Validation: |
| Writes: Partition B   |       | Check Intersecting   | | Writes: Partition  |  | Check Intersecting   |
| (Commit: Instant 001) | ----> | File Slices          | | B + C              |->| File Slices          |
+-----------------------+       | [Status: COMMITTED]  | | (Instant 002)      |  | [Status: CONFLICT]   |
                                +----------------------+ +--------------------+  +----------------------+
                                                                                            |
                                                                                    Resolution Engine:
                                                                                    Abort Instant 002
                                                                                    & Rollback Markers
```

### Complete DynamoDB Lock Configuration Block

Include these properties in all writer configurations targeting the table:

```properties
# Concurrency Mode Switch
hoodie.write.concurrency.mode=optimistic_concurrency_control
hoodie.cleaner.policy.failed.writes=LAZY
hoodie.write.lock.provider=org.apache.hudi.aws.transaction.lock.DynamoDBBasedLockProvider

# DynamoDB Configuration
hoodie.write.lock.dynamodb.table=hudi_locks_orders_production
hoodie.write.lock.dynamodb.partition_key=orders_bronze
hoodie.write.lock.dynamodb.region=us-east-1
hoodie.write.lock.dynamodb.endpoint_url=https://dynamodb.us-east-1.amazonaws.com
hoodie.write.lock.dynamodb.billing_mode=PAY_PER_REQUEST

# Conflict Resolution Strategy & Timeouts
hoodie.write.lock.conflict.resolution.strategy=org.apache.hudi.client.transaction.SimpleConcurrentFileWritesConflictResolutionStrategy
hoodie.write.lock.client.num_retries=10
hoodie.write.lock.client.retry_delay_ms=2000
hoodie.write.lock.acquire.retry.max.interval.ms=5000
hoodie.write.lock.heartbeat.interval.ms=10000
hoodie.write.lock.acquire.timeout.ms=60000
```

### Complete ZooKeeper Lock Configuration Block

```properties
# ZooKeeper Concurrency Configuration Alternative
hoodie.write.concurrency.mode=optimistic_concurrency_control
hoodie.cleaner.policy.failed.writes=LAZY
hoodie.write.lock.provider=org.apache.hudi.client.transaction.lock.ZookeeperBasedLockProvider

# ZK Specific Connection Details
hoodie.write.lock.zookeeper.url=zk-prod-01.internal:2181,zk-prod-02.internal:2181,zk-prod-03.internal:2181
hoodie.write.lock.zookeeper.port=2181
hoodie.write.lock.zookeeper.zk_path=/hudi/locks/orders_bronze
hoodie.write.lock.zookeeper.session_timeout_ms=60000
hoodie.write.lock.zookeeper.connection_timeout_ms=15000
hoodie.write.lock.conflict.resolution.strategy=org.apache.hudi.client.transaction.SimpleConcurrentFileWritesConflictResolutionStrategy
```

---

## 5. Incremental Downstream Consumption & Time Travel

Downstream systems (e.g., an aggregation layer) can consume data incrementally by querying the Hudi commit timeline rather than scanning entire tables or processing duplicate streaming messages.

### PySpark Incremental Silver Materialization Engine

This batch script runs on an automated cadence. It discovers the last processed commit timestamp from the downstream table and loads only the modified and newly inserted records up to the latest available commit.

```python
#!/usr/bin/env python3
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def create_hudi_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .getOrCreate()
    )

def get_last_processed_commit(spark: SparkSession, silver_target_path: str) -> str:
    try:
        df = spark.read.format("hudi").load(silver_target_path)
        last_commit = (
            df.select(F.max("_hoodie_commit_time"))
            .collect()[0][0]
        )
        return last_commit if last_commit else "00000000000000"
    except Exception:
        # Fallback to cold start initial timeline instant
        return "00000000000000"

def run_incremental_pipeline(
    bronze_source_path: str,
    silver_target_path: str
):
    spark = create_hudi_session("orders_bronze_to_silver_incremental")
    start_commit_time = get_last_processed_commit(spark, silver_target_path)
    
    print(f"[*] Commencing incremental pull from commit timestamp: {start_commit_time}")

    # Configure Incremental Read View
    incremental_read_options = {
        "hoodie.datasource.query.type": "incremental",
        "hoodie.datasource.read.begin.instanttime": start_commit_time
    }

    cdc_delta_df = (
        spark.read
        .format("hudi")
        .options(**incremental_read_options)
        .load(bronze_source_path)
    )

    if cdc_delta_df.rdd.isEmpty():
        print("[!] No new changes detected on commit timeline. Exiting execution cleanly.")
        sys.exit(0)

    # Filter deletes handled via Debezium metadata rewrite flag
    valid_records_df = cdc_delta_df.filter(
        (F.col("__deleted") == "false") | (F.col("__deleted").isNull())
    )

    # Silver Processing: Compute Order Level Totals
    silver_orders_df = valid_records_df.groupBy(
        "order_id", "customer_id", "order_date"
    ).agg(
        F.sum("order_amount").alias("net_total_amount"),
        F.max("__source_ts_ms").alias("last_updated_timestamp")
    )

    # Write Incremental Deduplicated View back to Silver Table
    (
        silver_orders_df.write
        .format("hudi")
        .option("hoodie.table.name", "orders_silver")
        .option("hoodie.datasource.write.table.type", "MERGE_ON_READ")
        .option("hoodie.datasource.write.operation", "upsert")
        .option("hoodie.datasource.write.recordkey.field", "order_id")
        .option("hoodie.datasource.write.precombine.field", "last_updated_timestamp")
        .option("hoodie.datasource.write.partitionpath.field", "order_date")
        .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.SimpleKeyGenerator")
        .mode("Append")
        .save(silver_target_path)
    )

    print(f"[+] Incrementally committed delta view up to latest timeline state.")

if __name__ == "__main__":
    SOURCE_PATH = "s3a://lakehouse-bronze-production/hudi/orders"
    TARGET_PATH = "s3a://lakehouse-silver-production/hudi/orders_aggregated"
    run_incremental_pipeline(SOURCE_PATH, TARGET_PATH)
```

### PySpark Structured Streaming with Hudi Incremental Read

```python
# Streaming incremental reader processing records as micro-batches
streaming_cdc_df = (
    spark.readStream
    .format("hudi")
    .load("s3a://lakehouse-bronze-production/hudi/orders")
)

query = (
    streaming_cdc_df.writeStream
    .format("hudi")
    .option("checkpointLocation", "s3a://lakehouse-silver-production/checkpoints/orders_stream")
    .option("hoodie.table.name", "orders_silver_stream")
    .option("hoodie.datasource.write.recordkey.field", "order_id")
    .option("hoodie.datasource.write.precombine.field", "__source_ts_ms")
    .option("hoodie.datasource.write.partitionpath.field", "order_date")
    .outputMode("append")
    .start("s3a://lakehouse-silver-production/hudi/orders_silver_stream")
)

query.awaitTermination()
```

### Point-in-Time Travel Queries

To query the historical state of data as of a specific point in time:

```python
# Instant query syntax: specify as_of_instant as YYYYMMDDHHMMSS format
snapshot_at_instant_df = (
    spark.read
    .format("hudi")
    .option("as.of.instant", "20260330080000")
    .load("s3a://lakehouse-bronze-production/hudi/orders")
)
```

---

## 6. Production Orchestration: Airflow Commit Sensor

To avoid polling files directly, run an Airflow sensor that interrogates the Hudi `.hoodie` timeline directly to trigger downstream DAGs when a commit completes.

```python
from datetime import datetime, timedelta
import json
from airflow import DAG
from airflow.sensors.base import BaseSensorOperator
from airflow.operators.python import PythonOperator
from airflow.utils.decorators import apply_defaults
from botocore.session import get_session

class HudiNewCommitSensor(BaseSensorOperator):
    """
    Interrogates the Hudi table timeline to check for completed commits 
    greater than the specified last processed commit instant.
    """
    template_fields = ('last_processed_commit',)

    @apply_defaults
    def __init__(
        self,
        s3_bucket: str,
        hudi_table_prefix: str,
        last_processed_commit: str,
        *args, **kwargs
    ):
        super(HudiNewCommitSensor, self).__init__(*args, **kwargs)
        self.s3_bucket = s3_bucket
        self.hudi_table_prefix = hudi_table_prefix.rstrip('/')
        self.last_processed_commit = last_processed_commit

    def poke(self, context) -> bool:
        s3_client = get_session().create_client('s3')
        timeline_prefix = f"{self.hudi_table_prefix}/.hoodie/"
        
        self.log.info(f"Checking for commits after: {self.last_processed_commit}")
        
        response = s3_client.list_objects_v2(
            Bucket=self.s3_bucket,
            Prefix=timeline_prefix
        )
        
        if 'Contents' not in response:
            return False

        # Identify all completed commits (.commit or .deltacommit)
        commit_suffixes = ('.commit', '.deltacommit')
        completed_instants = []
        
        for item in response['Contents']:
            key = item['Key'].replace(timeline_prefix, '')
            for suffix in commit_suffixes:
                if key.endswith(suffix):
                    instant = key.replace(suffix, '')
                    if instant > self.last_processed_commit:
                        completed_instants.append(instant)

        if completed_instants:
            completed_instants.sort()
            next_instant = completed_instants[0]
            self.log.info(f"Discovered new completed commit: {next_instant}")
            context['task_instance'].xcom_push(key='next_commit_instant', value=next_instant)
            return True
            
        return False

# DAG Definition
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='hudi_cdc_incremental_silver_trigger',
    default_args=default_args,
    schedule_interval='*/15 * * * *',
    catchup=False,
    max_active_runs=1
) as dag:

    wait_for_commit = HudiNewCommitSensor(
        task_id='wait_for_bronze_commit',
        s3_bucket='lakehouse-bronze-production',
        hudi_table_prefix='hudi/orders',
        last_processed_commit="{{ task_instance.xcom_pull(task_ids='wait_for_bronze_commit', key='next_commit_instant') or '00000000000000' }}",
        poke_interval=30,
        timeout=600,
        mode='reschedule'
    )

    def trigger_silver_transformation(**kwargs):
        ti = kwargs['task_instance']
        commit_to_process = ti.xcom_pull(task_ids='wait_for_bronze_commit', key='next_commit_instant')
        print(f"Triggering downstream Spark ETL for instant: {commit_to_process}")

    process_silver = PythonOperator(
        task_id='process_silver_incremental',
        python_callable=trigger_silver_transformation,
        provide_context=True
    )

    wait_for_commit >> process_silver
```

---

## 7. Production Operations Runbook

### Incident Management Matrix

| Symptom / Error | Root Cause | Immediate Remediation Action |
| :--- | :--- | :--- |
| `HoodieWriteConflictException` | Two writers modified records in the same Parquet file slice simultaneously. | OCC automatically aborts the later transaction. Re-trigger the failed job. To resolve persistently, isolate writer partition paths or switch the backfill job to an insert-only timeline path. |
| `SchemaIncompatibleException` | Kafka topic produced messages with an incompatible schema change (e.g., field type demotion). | 1. Pause Hudi Streamer.<br>2. Roll back the schema registry to the latest compatible version.<br>3. Fix the producer schema.<br>4. Restart the streamer using `--schemaprovider-class` with strict conversion. |
| Ingestion Lag Increasing | File compaction or global indexing bottlenecking ingestion. | 1. Disable inline compaction (`hoodie.compact.inline=false`).<br>2. Schedule compaction asynchronously with `HoodieCompactor`.<br>3. Increase executor resources.<br>4. Switch indexing to `BUCKET` or `BLOOM` index. |
| `HoodieCorruptedDataException` | A writer died mid-write without releasing files, leaving orphaned markers. | Run the Hudi CLI to repair markers and roll back uncommitted files: `hoodie> rollback --commit <FAILED_INSTANT>`. Set `hoodie.cleaner.policy.failed.writes=LAZY`. |

### Disaster Recovery: Rollback via Hudi CLI

When an unrecoverable failure occurs (such as upstream CDC generating corrupt records during a bad schema rollout), roll back to a specific healthy commit:

```bash
# Launch the Hudi CLI Shell
export HUDI_CONF_DIR="/etc/hudi/conf"
/opt/hudi/bin/hudi-cli.sh
```

Execute the following diagnostic and rollback commands within the interactive shell:

```text
# 1. Connect to the Base Table
connect --path s3a://lakehouse-bronze-production/hudi/orders

# 2. View Timeline Integrity and Instants
commits show

# 3. Identify the Broken Commit Instant (e.g., 20260330101500)
# Check details and affected files
commit show --instant 20260330101500

# 4. Initiate Table Rollback to the Preceding Instant
rollback --commit 20260330101500

# 5. Validate Repaired Timeline State
commits show
desc

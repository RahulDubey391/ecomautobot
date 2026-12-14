# Module 2: Ready-to-Use Hudi Ingestion, Upsert & Compaction Templates

Production-grade Apache Hudi lakehouse deployments demand zero-deviation configurations. A misconfigured index type, an under-provisioned write buffer, or an unmanaged compaction queue instantly leads to write amplification, OutOfMemory (OOM) crashes, and small file degradation.

This deliverable contains end-to-end, drop-in templates for continuous ingestion, low-latency streaming upserts, asynchronous table services, and automated maintenance workflows.

---

## 1. Production Index Selection Matrix

Select your indexing strategy based on update pattern, partition mutability, and throughput requirements. Using the wrong index degrades write throughput by up to 10x.

| Workload Characteristic | Recommended Index Engine | Hudi Index Config Value | Ingestion Latency | Query Overhead | Best For |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Append-only or partitioned updates with high locality | Simple / Bloom (Partitioned) | `BLOOM` or `SIMPLE` | Low | Very Low | Time-series events, audit logs, append-dominant streams |
| High-volume cross-partition updates (Global Deduplication) | Record-Level Index (RLI) | `RECORD_INDEX` | Ultra-Low | Negligible | CDC pipelines with primary keys migrating across partitions |
| Massive ingestion throughput (>100k records/sec) | Consistent / Simple Bucket | `BUCKET` | Lowest | Low | Known key-hash distributions, high-throughput IoT & telemetry |
| Skewed primary keys with unpredictable distribution | Consistent Hashing Bucket | `BUCKET` with `CONSISTENT_HASHING` | Medium-Low | Low | CDC with massive key skews (e.g., enterprise B2B tenants) |
| Low-volume dimensions with random updates | Global Bloom | `GLOBAL_BLOOM` | High | Low | Slowly Changing Dimensions (SCD Type 1/2) under 50M rows |

---

## 2. HudiStreamer (DeltaStreamer) Production Pipelines

### 2.1 Kafka JSON to Merge-on-Read (MoR) with Schema Registry & Bloom Index

This pipeline continuously consumes raw JSON from Kafka, validates schema evolution via Confluent Schema Registry, and writes to a Merge-on-Read table using an optimized Bloom index.

#### Launcher Shell Script: `run_hudistreamer_kafka_mor.sh`
```bash
#!/usr/bin/env bash
set -euo pipefail

SPARK_HOME="/opt/spark"
HUDI_UTILITIES_JAR="/opt/hudi/hudi-utilities-bundle_2.12-0.14.1.jar"
SPARK_KAFKA_JAR="/opt/spark/jars/spark-sql-kafka-0-10_2.12-3.4.2.jar"

${SPARK_HOME}/bin/spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name "hudi-streamer-orders-mor" \
  --driver-memory 4g \
  --driver-cores 2 \
  --executor-memory 8g \
  --executor-cores 4 \
  --num-executors 12 \
  --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \
  --conf "spark.kryoserializer.buffer.max=512m" \
  --conf "spark.sql.streaming.forceDeleteTempCheckpointLocation=true" \
  --conf "spark.streaming.stopGracefullyOnShutdown=true" \
  --conf "spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension" \
  --class org.apache.hudi.utilities.streamer.HoodieStreamer \
  --jars "${SPARK_KAFKA_JAR}" \
  "${HUDI_UTILITIES_JAR}" \
  --table-type MERGE_ON_READ \
  --target-base-path "s3a://production-lakehouse-data/tables/orders_mor" \
  --target-table "orders_mor" \
  --source-class org.apache.hudi.utilities.sources.JsonKafkaSource \
  --source-ordering-field "updated_at" \
  --schemaprovider-class org.apache.hudi.utilities.schema.SchemaRegistryProvider \
  --props "file:///opt/hudi/config/kafka_orders_mor.properties" \
  --continuous \
  --min-sync-interval-seconds 30 \
  --enable-hive-sync
```

#### Configuration File: `kafka_orders_mor.properties`
```properties
# Base Table Properties
hoodie.datasource.write.recordkey.field=order_id
hoodie.datasource.write.partitionpath.field=order_date
hoodie.datasource.write.precombine.field=updated_at
hoodie.datasource.write.keygenerator.class=org.apache.hudi.keygen.SimpleKeyGenerator
hoodie.table.name=orders_mor

# Source Kafka Configuration
hoodie.streamer.source.kafka.topic=telemetry.orders.events
bootstrap.servers=kafka-broker-1.prod.internal:9092,kafka-broker-2.prod.internal:9092
auto.offset.reset=latest
group.id=hudi_orders_consumer_group
security.protocol=PLAINTEXT

# Schema Registry Integration
hoodie.streamer.schemaprovider.registry.baseUrl=http://schema-registry.prod.internal:8081
hoodie.streamer.schemaprovider.registry.url=http://schema-registry.prod.internal:8081/subjects/telemetry.orders.events-value/versions/latest

# Indexing & Write Pipeline Optimizations
hoodie.index.type=BLOOM
hoodie.bloom.index.use.caching=true
hoodie.bloom.index.use.metadata=true
hoodie.metadata.enable=true
hoodie.metadata.index.bloom.filter.enable=true
hoodie.metadata.index.column.stats.enable=true

# Memory & Small File Management
hoodie.memory.merge.fraction=0.8
hoodie.memory.merge.max.size=1073741824
hoodie.parquet.max.file.size=134217728
hoodie.parquet.small.file.limit=104857600
hoodie.copyonwrite.record.size.estimate=1024

# Compaction Strategy (Decoupled inline compaction for high-throughput)
hoodie.compact.inline=false
hoodie.compact.schedule.inline=true
hoodie.compact.inline.max.delta.commits=5

# Hive / Metastore Synchronization
hoodie.sync.meta.store.type=HIVE
hoodie.datasource.hive_sync.enable=true
hoodie.datasource.hive_sync.database=lakehouse_db
hoodie.datasource.hive_sync.table=orders_mor
hoodie.datasource.hive_sync.use_jdbc=false
hoodie.datasource.hive_sync.mode=hms
hoodie.datasource.hive_sync.metastore.uris=thrift://hive-metastore.prod.internal:9083
hoodie.datasource.hive_sync.partition_fields=order_date
hoodie.datasource.hive_sync.partition_extractor_class=org.apache.hudi.hive.MultiPartKeysValueExtractor
```

---

### 2.2 Kafka Debezium CDC Pipeline to MoR with Native Avro CDC Payload

This configuration captures row-level changes from Postgres via Debezium and handles hard deletes, updates, and inserts using Hudi's native CDC engine.

#### Configuration File: `kafka_debezium_cdc_mor.properties`
```properties
# Base Table Configuration
hoodie.table.name=inventory_cdc_mor
hoodie.datasource.write.recordkey.field=inventory_id
hoodie.datasource.write.partitionpath.field=warehouse_id
hoodie.datasource.write.precombine.field=cdc_lsn
hoodie.datasource.write.keygenerator.class=org.apache.hudi.keygen.SimpleKeyGenerator

# CDC Ingestion Engine Handling
hoodie.datasource.write.payload.class=org.apache.hudi.common.model.debezium.PostgresDebeziumAvroPayload
hoodie.streamer.source.kafka.topic=cdc.postgres.inventory
bootstrap.servers=kafka-broker-1.prod.internal:9092,kafka-broker-2.prod.internal:9092
auto.offset.reset=earliest
group.id=hudi_cdc_inventory_consumer_group

# Schema Management
hoodie.deltastreamer.schemaprovider.registry.url=http://schema-registry.prod.internal:8081/subjects/cdc.postgres.inventory-value/versions/latest
hoodie.streamer.schemaprovider.registry.baseUrl=http://schema-registry.prod.internal:8081

# Index Configuration - Record Level Index (RLI) for CDC Primary Key lookups
hoodie.index.type=RECORD_INDEX
hoodie.metadata.enable=true
hoodie.metadata.record.index.enable=true

# Concurrency & Clean Configurations
hoodie.cleaner.policy=KEEP_LATEST_COMMITS
hoodie.cleaner.commits.retained=24
hoodie.clean.async=true

# Hive Sync Config
hoodie.datasource.hive_sync.enable=true
hoodie.datasource.hive_sync.database=cdc_lakehouse
hoodie.datasource.hive_sync.table=inventory_cdc_mor
hoodie.datasource.hive_sync.mode=hms
hoodie.datasource.hive_sync.metastore.uris=thrift://hive-metastore.prod.internal:9083
```

---

### 2.3 Cloud Storage (S3/GCS) Parquet Ingestion to Copy-on-Write (CoW) with Bucket Indexing

This pipeline consumes micro-batch Parquet files written to S3 and updates a Copy-on-Write analytics table using deterministic Bucket Indexing to eliminate partition-wide shuffles.

#### Launcher Shell Script: `run_hudistreamer_s3_cow.sh`
```bash
#!/usr/bin/env bash
set -euo pipefail

/opt/spark/bin/spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name "hudi-streamer-s3-parquet-cow" \
  --driver-memory 6g \
  --executor-memory 12g \
  --num-executors 8 \
  --executor-cores 4 \
  --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \
  --conf "spark.hadoop.fs.s3a.fast.upload=true" \
  --conf "spark.hadoop.fs.s3a.connection.maximum=100" \
  --class org.apache.hudi.utilities.streamer.HoodieStreamer \
  /opt/hudi/hudi-utilities-bundle_2.12-0.14.1.jar \
  --table-type COPY_ON_WRITE \
  --target-base-path "s3a://production-lakehouse-data/tables/clickstream_cow" \
  --target-table "clickstream_cow" \
  --source-class org.apache.hudi.utilities.sources.ParquetDFSSource \
  --source-ordering-field "event_time" \
  --schemaprovider-class org.apache.hudi.utilities.schema.FilebasedSchemaProvider \
  --props "file:///opt/hudi/config/s3_parquet_cow.properties" \
  --continuous \
  --min-sync-interval-seconds 60
```

#### Configuration File: `s3_parquet_cow.properties`
```properties
# Base Identifiers
hoodie.table.name=clickstream_cow
hoodie.datasource.write.recordkey.field=client_session_id
hoodie.datasource.write.partitionpath.field=event_date
hoodie.datasource.write.precombine.field=event_time
hoodie.datasource.write.keygenerator.class=org.apache.hudi.keygen.SimpleKeyGenerator

# S3 Source Data Location
hoodie.streamer.source.dfs.root=s3a://production-landing-bucket/raw_clickstream/

# Schema File Definitions
hoodie.streamer.schemaprovider.source.schema.file=s3a://production-lakehouse-data/schemas/clickstream_schema.avsc
hoodie.streamer.schemaprovider.target.schema.file=s3a://production-lakehouse-data/schemas/clickstream_schema.avsc

# Deterministic Bucket Index (High-throughput Write Profile)
hoodie.index.type=BUCKET
hoodie.index.bucket.engine=SIMPLE
hoodie.bucket.index.num.buckets=128
hoodie.bucket.index.hash.field=client_session_id

# CoW File Allocations
hoodie.parquet.max.file.size=268435456
hoodie.parquet.small.file.limit=134217728
hoodie.copyonwrite.insert.split.size=1000000
```

---

## 3. Spark Structured Streaming Production Pipelines

### 3.1 PySpark High-Throughput MoR Upsert Pipeline with Record-Level Index

This PySpark streaming application uses the `foreachBatch` orchestrator, integrates directly with Kafka, writes to a Hudi MoR table, and coordinates metadata index checkpoints.

#### Complete Application Script: `spark_streaming_hudi_mor.py`
```python
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_date
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, TimestampType

def build_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("Hudi-StructuredStreaming-Orders-RLI") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.kryoserializer.buffer.max", "512m") \
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension") \
        .getOrCreate()

SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("order_status", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("created_at", StringType(), False),
    StructField("updated_at", LongType(), False)
])

TARGET_PATH = "s3a://production-lakehouse-data/tables/orders_streaming_mor"
CHECKPOINT_LOCATION = "s3a://production-lakehouse-data/checkpoints/orders_streaming_mor"
KAFKA_BOOTSTRAP_SERVERS = "kafka-broker-1.prod.internal:9092,kafka-broker-2.prod.internal:9092"
KAFKA_TOPIC = "orders.production.stream"

hudi_options = {
    'hoodie.table.name': 'orders_streaming_mor',
    'hoodie.datasource.write.table.type': 'MERGE_ON_READ',
    'hoodie.datasource.write.operation': 'upsert',
    'hoodie.datasource.write.recordkey.field': 'order_id',
    'hoodie.datasource.write.partitionpath.field': 'order_date',
    'hoodie.datasource.write.precombine.field': 'updated_at',
    'hoodie.datasource.write.keygenerator.class': 'org.apache.hudi.keygen.SimpleKeyGenerator',
    'hoodie.datasource.write.hive_style_partitioning': 'true',
    
    # Enable Metadata and Record Level Index (RLI)
    'hoodie.metadata.enable': 'true',
    'hoodie.metadata.record.index.enable': 'true',
    'hoodie.index.type': 'RECORD_INDEX',
    
    # Buffer Management for Ultra-Low Latency
    'hoodie.write.buffer.limit.bytes': '67108864',
    'hoodie.memory.merge.fraction': '0.7',
    
    # Asynchronous Compaction Decoupled from Stream Ingestion
    'hoodie.compact.inline': 'false',
    'hoodie.compact.schedule.inline': 'true',
    'hoodie.compact.inline.max.delta.commits': '6',
    
    # Hive Metastore Sync
    'hoodie.datasource.hive_sync.enable': 'true',
    'hoodie.datasource.hive_sync.mode': 'hms',
    'hoodie.datasource.hive_sync.metastore.uris': 'thrift://hive-metastore.prod.internal:9083',
    'hoodie.datasource.hive_sync.database': 'lakehouse_db',
    'hoodie.datasource.hive_sync.table': 'orders_streaming_mor',
    'hoodie.datasource.hive_sync.partition_fields': 'order_date',
    'hoodie.datasource.hive_sync.partition_extractor_class': 'org.apache.hudi.hive.MultiPartKeysValueExtractor'
}

def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    
    record_count = batch_df.count()
    print(f"Ingesting Batch ID: {batch_id} - Record Count: {record_count}")
    
    batch_df.write \
        .format("hudi") \
        .options(**hudi_options) \
        .mode("append") \
        .save(TARGET_PATH)

def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_stream_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 50000) \
        .option("failOnDataLoss", "false") \
        .load()

    parsed_df = kafka_stream_df \
        .selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), SCHEMA).alias("data")) \
        .select("data.*") \
        .withColumn("order_date", to_date(col("created_at")))

    query = parsed_df.writeStream \
        .format("hudi") \
        .trigger(processingTime="15 seconds") \
        .foreachBatch(process_batch) \
        .option("checkpointLocation", CHECKPOINT_LOCATION) \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
```

---

## 4. Flink SQL Streaming Ingestion Engines

Apache Flink provides native, continuous micro-pipelining for Hudi with streaming compaction.

### 4.1 Production Flink SQL DDL: Kafka CDC to Hudi MoR with Bucket Index

Run these statements in the Flink SQL Client (`sql-client.sh`) or deploy via the Flink Table API runner.

```sql
CREATE CATALOG hudi_catalog WITH (
    'type' = 'hudi',
    'mode' = 'hms',
    'hive.conf.dir' = '/etc/hive/conf'
);

USE CATALOG hudi_catalog;
USE lakehouse_db;

-- Source Table: Confluent Kafka CDC Source
CREATE TEMPORARY TABLE kafka_customer_cdc_source (
    customer_id STRING,
    email STRING,
    tier_level STRING,
    loyalty_points BIGINT,
    updated_at TIMESTAMP(3),
    WATERMARK FOR updated_at AS updated_at - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'cdc.mysql.customers',
    'properties.bootstrap.servers' = 'kafka-broker-1.prod.internal:9092,kafka-broker-2.prod.internal:9092',
    'properties.group.id' = 'flink_hudi_customer_sync',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'debezium-json'
);

-- Target Table: Hudi MoR Sink with Deterministic Bucket Index
CREATE TABLE IF NOT EXISTS customer_profile_mor (
    customer_id STRING,
    email STRING,
    tier_level STRING,
    loyalty_points BIGINT,
    updated_at TIMESTAMP(3),
    partition_tier STRING,
    PRIMARY KEY (customer_id) NOT ENFORCED
) PARTITIONED BY (partition_tier)
WITH (
    'connector' = 'hudi',
    'path' = 's3a://production-lakehouse-data/tables/customer_profile_mor',
    'table.type' = 'MERGE_ON_READ',
    
    -- Bucket Index Strategy for Ingestion Speed
    'index.type' = 'BUCKET',
    'hoodie.bucket.index.num.buckets' = '64',
    'hoodie.index.bucket.engine' = 'SIMPLE',
    
    -- Record Key & Precombine Logic
    'hoodie.datasource.write.recordkey.field' = 'customer_id',
    'write.precombine.field' = 'updated_at',
    
    -- Write Buffer Tuning
    'write.task.max.size' = '1024MB',
    'write.batch.size' = '64MB',
    'write.merge.max_memory' = '512MB',
    
    -- Compaction Execution Strategy (Async embedded within streaming runtime)
    'compaction.async.enabled' = 'true',
    'compaction.trigger.strategy' = 'num_or_time',
    'compaction.delta_commits' = '5',
    'compaction.delta_seconds' = '1800',
    'compaction.max_memory' = '1024MB',
    
    -- Metadata Table Generation
    'metadata.enabled' = 'true',
    
    -- Hive Metastore Automatic Synchronization
    'hive_sync.enable' = 'true',
    'hive_sync.mode' = 'hms',
    'hive_sync.metastore.uris' = 'thrift://hive-metastore.prod.internal:9083',
    'hive_sync.db' = 'lakehouse_db',
    'hive_sync.table' = 'customer_profile_mor',
    'hive_sync.partition_fields' = 'partition_tier'
);

-- Streaming Insert Transformation
INSERT INTO customer_profile_mor
SELECT 
    customer_id,
    email,
    tier_level,
    loyalty_points,
    updated_at,
    tier_level AS partition_tier
FROM kafka_customer_cdc_source;
```

---

## 5. Dedicated Table Service Schedulers & Scripts

High-performance streaming lakehouses isolate write paths from compaction and clustering compute workloads to eliminate resource contention.

### 5.1 Standalone Asynchronous Compaction Scheduler

Submit this dedicated job on a chronologically scheduled basis (e.g., Kubernetes CronJob, Airflow, or Systemd Timer).

#### Script: `run_standalone_compactor.sh`
```bash
#!/usr/bin/env bash
set -euo pipefail

SPARK_HOME="/opt/spark"
HUDI_UTILITIES_JAR="/opt/hudi/hudi-utilities-bundle_2.12-0.14.1.jar"
BASE_PATH="s3a://production-lakehouse-data/tables/orders_mor"
TABLE_NAME="orders_mor"

${SPARK_HOME}/bin/spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name "hudi-compactor-${TABLE_NAME}" \
  --driver-memory 8g \
  --driver-cores 4 \
  --executor-memory 16g \
  --executor-cores 4 \
  --num-executors 16 \
  --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \
  --conf "spark.kryoserializer.buffer.max=512m" \
  --conf "spark.memory.fraction=0.6" \
  --conf "spark.memory.storageFraction=0.4" \
  --conf "spark.sql.parquet.filterPushdown=true" \
  --class org.apache.hudi.utilities.HoodieCompactor \
  "${HUDI_UTILITIES_JAR}" \
  --base-path "${BASE_PATH}" \
  --table-name "${TABLE_NAME}" \
  --schema-provider-class org.apache.hudi.utilities.schema.SchemaRegistryProvider \
  --spark-memory 16g \
  --mode "scheduleAndExecute" \
  --parallelism 128 \
  --strategy org.apache.hudi.table.action.compact.strategy.BoundedIOCompactionStrategy \
  --hoodie-conf "hoodie.compaction.target.io=524288" \
  --hoodie-conf "hoodie.compaction.daybased.lookback.partitions=7" \
  --hoodie-conf "hoodie.compact.plan.strategy=org.apache.hudi.table.action.compact.strategy.DayBasedCompactionStrategy"
```

---

### 5.2 Standalone Spatial Z-Order Clustering Script

Execute this schedule to re-order and co-locate parquet data blocks on object storage, optimizing partition scanning for analytical range and filter queries.

#### Script: `run_zorder_clustering.sh`
```bash
#!/usr/bin/env bash
set -euo pipefail

SPARK_HOME="/opt/spark"
HUDI_UTILITIES_JAR="/opt/hudi/hudi-utilities-bundle_2.12-0.14.1.jar"
BASE_PATH="s3a://production-lakehouse-data/tables/orders_mor"
TABLE_NAME="orders_mor"

${SPARK_HOME}/bin/spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name "hudi-clustering-zorder-${TABLE_NAME}" \
  --driver-memory 8g \
  --executor-memory 16g \
  --num-executors 20 \
  --executor-cores 4 \
  --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \
  --conf "spark.default.parallelism=160" \
  --conf "spark.sql.shuffle.partitions=160" \
  --class org.apache.hudi.utilities.HoodieClusteringJob \
  "${HUDI_UTILITIES_JAR}" \
  --base-path "${BASE_PATH}" \
  --table-name "${TABLE_NAME}" \
  --mode "scheduleAndExecute" \
  --parallelism 160 \
  --hoodie-conf "hoodie.clustering.plan.strategy.class=org.apache.hudi.client.clustering.plan.strategy.SparkSizeBasedClusteringPlanStrategy" \
  --hoodie-conf "hoodie.clustering.execution.strategy.class=org.apache.hudi.client.clustering.run.strategy.SparkSortAndSizeExecutionStrategy" \
  --hoodie-conf "hoodie.clustering.plan.strategy.target.file.max.bytes=536870912" \
  --hoodie-conf "hoodie.clustering.plan.strategy.small.file.limit=268435456" \
  --hoodie-conf "hoodie.clustering.sort.columns=customer_id,created_at" \
  --hoodie-conf "hoodie.layout.optimize.strategy=z-order" \
  --hoodie-conf "hoodie.layout.optimize.enable=true"
```

---

### 5.3 Automated Cleaner and Timeline Archival Script

Over-retaining commits slows commit validation and degrades listing speeds. Use this standalone cleaner script to prune old commit slices according to your retention SLA.

#### Script: `run_hoodie_cleaner.sh`
```bash
#!/usr/bin/env bash
set -euo pipefail

SPARK_HOME="/opt/spark"
HUDI_UTILITIES_JAR="/opt/hudi/hudi-utilities-bundle_2.12-0.14.1.jar"

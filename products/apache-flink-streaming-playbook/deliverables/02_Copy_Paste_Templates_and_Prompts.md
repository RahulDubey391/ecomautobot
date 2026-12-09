# Module 2: Ready-to-Use Templates, Configurations & Code

This module provides production-grade, drop-in configurations, DDL templates, infrastructure manifests, and pipeline scripts for mission-critical Apache Flink deployments writing to Apache Iceberg lakehouses. Every block is formatted for direct operational deployment with zero placeholders.

---

## 1. Flink SQL DDL Catalog & Table Templates

### 1.1 Apache Iceberg REST Catalog Setup (Production AWS S3 / MinIO)

Execute in the Flink SQL Client or submit via SQL Gateway to initialize an Iceberg REST catalog backed by an S3-compatible object store.

```sql
CREATE CATALOG iceberg_catalog WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://iceberg-rest.lakehouse.svc.cluster.local:8181',
  'warehouse' = 's3a://prod-lakehouse-warehouse/iceberg-data/',
  's3.endpoint' = 'https://s3.us-east-1.amazonaws.com',
  's3.path-style-access' = 'false',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  'client.region' = 'us-east-1'
);

USE CATALOG iceberg_catalog;
CREATE DATABASE IF NOT EXISTS telemetry_bronze;
USE telemetry_bronze;
```

---

### 1.2 Upstream Kafka Ingestion Table with Watermarks & Metadata

This DDL maps high-velocity operational telemetry from an Apache Kafka topic. It extracts metadata headers, handles event-time watermarking with a 5-second bounded out-of-orderness tolerance, and uses JSON parsing with dead-letter fault tolerance.

```sql
CREATE TABLE telemetry_bronze.kafka_device_events (
  `device_id` STRING,
  `metric_type` STRING,
  `metric_value` DOUBLE,
  `battery_level` FLOAT,
  `firmware_version` STRING,
  `ip_address` STRING,
  `event_timestamp` TIMESTAMP(3),
  `kafka_ingest_time` TIMESTAMP(3) METADATA FROM 'timestamp' VIRTUAL,
  `kafka_partition` INT METADATA FROM 'partition' VIRTUAL,
  `kafka_offset` BIGINT METADATA FROM 'offset' VIRTUAL,
  WATERMARK FOR `event_timestamp` AS `event_timestamp` - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'iot.edge.events.v1',
  'properties.bootstrap.servers' = 'kafka-broker-1.kafka.svc.cluster.local:9092,kafka-broker-2.kafka.svc.cluster.local:9092',
  'properties.group.id' = 'flink-bronze-ingestion-consumer',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.fail-on-missing-field' = 'false',
  'json.ignore-parse-errors' = 'true',
  'json.timestamp-format.standard' = 'ISO-8601'
);
```

---

### 1.3 High-Throughput Partitioned Iceberg Sink Table

This sink enforces Apache Iceberg equality deletes for deduplication on `(device_id, metric_type)`, utilizes Parquet compression, enables small-file mitigation via target file sizes, and writes partitioned records by event date and metric.

```sql
CREATE TABLE telemetry_bronze.iceberg_device_events_sink (
  `device_id` STRING,
  `metric_type` STRING,
  `metric_value` DOUBLE,
  `battery_level` FLOAT,
  `firmware_version` STRING,
  `ip_address` STRING,
  `event_timestamp` TIMESTAMP(3),
  `event_date` STRING,
  PRIMARY KEY (`device_id`, `metric_type`) NOT ENFORCED
) PARTITIONED BY (`event_date`, `metric_type`)
WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.parquet.compression-codec' = 'zstd',
  'write.parquet.compression-level' = '7',
  'write.target-file-size-bytes' = '134217728', -- 128 MB target file size
  'write.upsert.enabled' = 'true',
  'write.metadata.previous-versions-max' = '10',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.distribution-mode' = 'hash',
  'commit.manifest.target-size-bytes' = '8388608' -- 8 MB manifest sizes
);
```

---

### 1.4 Streaming Insertion and Partition Derivation Pipeline

Continuous streaming query transforming Kafka ingest to partitioned Iceberg format, applying in-flight column pruning and partition derivation.

```sql
SET 'execution.checkpointing.interval' = '60000'; -- Commit Iceberg manifests every 60s
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.exec.sink.not-null-enforcer' = 'DROP';

INSERT INTO telemetry_bronze.iceberg_device_events_sink
SELECT 
  device_id,
  metric_type,
  metric_value,
  battery_level,
  firmware_version,
  ip_address,
  event_timestamp,
  DATE_FORMAT(event_timestamp, 'yyyy-MM-dd') AS event_date
FROM telemetry_bronze.kafka_device_events
WHERE device_id IS NOT NULL 
  AND event_timestamp IS NOT NULL;
```

---

### 1.5 PostgreSQL CDC Source to Iceberg Upsert Table

Captures transactional change logs (CDC) from an operational database using Debezium and streams the writes directly to an Iceberg lakehouse table handling `INSERT`, `UPDATE`, and `DELETE` semantics natively.

```sql
CREATE TABLE postgres_order_cdc (
  `order_id` BIGINT,
  `customer_id` BIGINT,
  `order_status` STRING,
  `total_amount` DECIMAL(12, 2),
  `updated_at` TIMESTAMP(3),
  PRIMARY KEY (`order_id`) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = 'pg-master.db.svc.cluster.local',
  'port' = '5432',
  'username' = 'debezium_cdc_user',
  'password' = 'ProductionSecurePassword123!',
  'database-name' = 'ecommerce_db',
  'schema-name' = 'public',
  'table-name' = 'orders',
  'decoding.plugin.name' = 'pgoutput',
  'slot.name' = 'flink_lakehouse_cdc_slot',
  'debezium.snapshot.mode' = 'initial'
);

CREATE TABLE iceberg_catalog.telemetry_bronze.dim_orders_lakehouse (
  `order_id` BIGINT,
  `customer_id` BIGINT,
  `order_status` STRING,
  `total_amount` DECIMAL(12, 2),
  `updated_at` TIMESTAMP(3),
  PRIMARY KEY (`order_id`) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.parquet.compression-codec' = 'snappy'
);

INSERT INTO iceberg_catalog.telemetry_bronze.dim_orders_lakehouse
SELECT 
  order_id, 
  customer_id, 
  order_status, 
  total_amount, 
  updated_at 
FROM postgres_order_cdc;
```

---

## 2. Production PyFlink Event Enrichment Pipeline

This complete PyFlink script demonstrates real-time asynchronous data enrichment using an external key-value cache (Redis) via Async I/O, integrates standard watermarks, and formats payloads for streaming ingestion into an Iceberg Sink.

Save this script as `pyflink_enrichment_pipeline.py`.

```python
import json
import os
import sys
import asyncio
from typing import Iterator

from pyflink.common import WatermarkStrategy, Time, Duration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment, CheckpointingMode, ExternalizedCheckpointCleanup
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.functions import AsyncFunction, ResultFuture

class RedisAsyncEnrichmentFunction(AsyncFunction):
    """
    Non-blocking external lookup function using asyncio.
    Performs batch reads or asynchronous calls against Redis.
    """
    def __init__(self, redis_host: str, redis_port: int):
        self.redis_host = redis_host
        self.redis_port = redis_port
        self.redis_pool = None

    def open(self, runtime_context):
        # Initialized on each TaskManager worker instance
        import redis.asyncio as aioredis
        self.redis_pool = aioredis.ConnectionPool(
            host=self.redis_host, 
            port=self.redis_port, 
            db=0, 
            max_connections=50
        )

    def close(self):
        if self.redis_pool:
            asyncio.run(self.redis_pool.disconnect())

    def async_invoke(self, input_str: str, result_future: ResultFuture):
        loop = asyncio.get_event_loop()
        loop.create_task(self._async_lookup(input_str, result_future))

    async def _async_lookup(self, input_str: str, result_future: ResultFuture):
        import redis.asyncio as aioredis
        try:
            record = json.loads(input_str)
            customer_id = record.get("customer_id")
            
            client = aioredis.Redis(connection_pool=self.redis_pool)
            cached_tier = await client.get(f"customer:tier:{customer_id}")
            
            record["customer_tier"] = cached_tier.decode('utf-8') if cached_tier else "STANDARD"
            record["enriched_at_epoch_ms"] = int(loop.time() * 1000)
            
            result_future.complete([json.dumps(record)])
        except Exception as e:
            # Drop record to dead-letter, or fall back with defaults to prevent pipeline halt
            fallback_record = json.loads(input_str)
            fallback_record["customer_tier"] = "UNKNOWN_ERROR"
            fallback_record["error_cause"] = str(e)
            result_future.complete([json.dumps(fallback_record)])

def run_enrichment_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # -------------------------------------------------------------------------
    # Core Checkpoint Configuration
    # -------------------------------------------------------------------------
    env.enable_checkpointing(30000, CheckpointingMode.EXACTLY_ONCE)
    ckpt_config = env.get_checkpoint_config()
    ckpt_config.set_checkpoint_timeout(60000)
    ckpt_config.set_min_pause_between_checkpoints(15000)
    ckpt_config.set_max_concurrent_checkpoints(1)
    ckpt_config.enable_unaligned_checkpoints(True)
    ckpt_config.set_externalized_checkpoint_cleanup(
        ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
    )

    # -------------------------------------------------------------------------
    # Source: Kafka Stream
    # -------------------------------------------------------------------------
    kafka_source = KafkaSource.builder() \
        .set_bootstrap_servers("kafka-broker.kafka.svc.cluster.local:9092") \
        .set_topics("order.events.raw") \
        .set_group_id("pyflink-order-enrichment-cg") \
        .set_starting_offsets(KafkaOffsetsInitializer.committed_offsets()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()

    watermark_strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(5)
    )

    raw_stream = env.from_source(
        source=kafka_source,
        watermark_strategy=watermark_strategy,
        source_name="Kafka_Order_Events_Source"
    )

    # -------------------------------------------------------------------------
    # Async Lookup Pattern
    # -------------------------------------------------------------------------
    enrichment_fn = RedisAsyncEnrichmentFunction(
        redis_host="redis-master.storage.svc.cluster.local", 
        redis_port=6379
    )

    # Enforce concurrency timeout and maximum concurrent requests
    enriched_stream = AsyncFunction.unordered_wait(
        raw_stream,
        enrichment_fn,
        Time.milliseconds(2500),
        500 # Capacity of internal buffer for in-flight async calls
    )

    # -------------------------------------------------------------------------
    # Sink: Enriched Egress Kafka Topic (Ready for Iceberg Flink SQL Ingestion)
    # -------------------------------------------------------------------------
    from pyflink.datastream.connectors.kafka import KafkaSink, KafkaRecordSerializationSchema
    
    kafka_sink = KafkaSink.builder() \
        .set_bootstrap_servers("kafka-broker.kafka.svc.cluster.local:9092") \
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
                .set_topic("order.events.enriched")
                .set_value_serialization_schema(SimpleStringSchema())
                .build()
        ) \
        .build()

    enriched_stream.sink_to(kafka_sink).name("Kafka_Enriched_Events_Sink")

    env.execute("PyFlink_Order_Async_Redis_Enrichment_Pipeline")

if __name__ == "__main__":
    run_enrichment_job()
```

---

## 3. Tuned RocksDB State Backend Configurations

Below is a production-hardened `flink-conf.yaml` snippet designed to prevent Out-Of-Memory (OOM) exceptions and fragmentation when processing multi-terabyte state across rocksdb-backed task managers.

### 3.1 Production RocksDB Configuration (`flink-conf.yaml`)

```yaml
# ==============================================================================
# Flink State Backend: RocksDB Production Tuned
# ==============================================================================
state.backend.type: rocksdb
state.backend.incremental: true
state.checkpoints.dir: s3a://prod-lakehouse-warehouse/flink-checkpoints/
state.savepoints.dir: s3a://prod-lakehouse-warehouse/flink-savepoints/

# S3 Client Performance Tuning
fs.s3a.connection.maximum: 512
fs.s3a.fast.upload: true
fs.s3a.fast.upload.buffer: disk
fs.s3a.fast.upload.disk.limit: 2147483648 # 2GB
fs.s3a.threads.max: 128

# Memory Management Architecture
state.backend.rocksdb.memory.managed: true
state.backend.rocksdb.memory.write-buffer-ratio: 0.5
state.backend.rocksdb.memory.high-prio-pool-ratio: 0.1

# Compaction & Thread Tuning
state.backend.rocksdb.thread.num: 8
state.backend.rocksdb.max-background-jobs: 6
state.backend.rocksdb.compaction.style: LEVEL
state.backend.rocksdb.use-direct-reads: true
state.backend.rocksdb.use-direct-io-for-flush-and-compaction: true

# RocksDB File Management
state.backend.rocksdb.localdir: /data/flink/rocksdb
state.backend.rocksdb.files.open: 100000

# Checkpointing Resilience
execution.checkpointing.max-concurrent-checkpoints: 1
execution.checkpointing.min-pause-between-checkpoints: 30000
execution.checkpointing.timeout: 180000
execution.checkpointing.unaligned: true
execution.checkpointing.alignment-timeout: 15s
```

---

### 3.2 TaskManager Memory Allocation Matrices

RocksDB runs as native off-heap code (C++). Allocating excessive memory to the JVM heap starves RocksDB and causes Kubernetes kernel OOM killer events (`ExitCode 137`).

| TaskManager Profile | Total Container Memory | JVM Heap (`taskmanager.memory.task.heap.size`) | Managed Memory RocksDB (`taskmanager.memory.managed.size`) | Network Memory (`taskmanager.memory.network.max`) | JVM Overhead / Metaspace | RocksDB Block Cache Target |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **8 GB Worker** | `8192 MB` | `2048 MB` | `3686 MB` (45%) | `819 MB` (10%) | `1639 MB` | ~1.8 GB |
| **16 GB Worker** | `16384 MB` | `4096 MB` | `8192 MB` (50%) | `1638 MB` (10%) | `2458 MB` | ~4.1 GB |
| **32 GB Worker** | `32768 MB` | `8192 MB` | `18022 MB` (55%) | `3276 MB` (10%) | `3278 MB` | ~9.0 GB |

---

## 4. Kubernetes Operator Manifests (Production CRDs)

Deploy standard Flink clusters using the official `FlinkDeployment` Custom Resource (CRD `flink.apache.org/v1beta1`) via the Flink Kubernetes Operator.

### 4.1 Production `FlinkDeployment` Custom Resource

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: flink-iceberg-telemetry-pipeline
  namespace: data-streaming
spec:
  image: flink-custom-lakehouse:1.17.2-scala_2.12-java11
  imagePullPolicy: IfNotPresent
  flinkVersion: v1_17
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "4"
    parallelism.default: "16"
    state.backend.type: rocksdb
    state.backend.incremental: "true"
    state.checkpoints.dir: s3a://prod-lakehouse-warehouse/checkpoints/telemetry/
    state.savepoints.dir: s3a://prod-lakehouse-warehouse/savepoints/telemetry/
    high-availability.type: kubernetes
    high-availability.storageDir: s3a://prod-lakehouse-warehouse/ha/telemetry/
    metrics.reporters: prometheus
    metrics.reporter.prometheus.factory.class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory
    metrics.reporter.prometheus.port: "9249"
  serviceAccount: flink-k8s-operator-sa
  jobManager:
    resource:
      memory: "4096m"
      cpu: 2.0
    replicas: 1
    podTemplate:
      spec:
        containers:
          - name: flink-main-container
            volumeMounts:
              - name: flink-artifacts
                mountPath: /opt/flink/usrlib
        volumes:
          - name: flink-artifacts
            emptyDir: {}
  taskManager:
    resource:
      memory: "16384m"
      cpu: 4.0
    replicas: 4
    podTemplate:
      spec:
        affinity:
          podAntiAffinity:
            preferredDuringSchedulingIgnoredDuringExecution:
              - weight: 100
                podAffinityTerm:
                  labelSelector:
                    matchExpressions:
                      - key: app
                        operator: In
                        values:
                          - flink-iceberg-telemetry-pipeline
                  topologyKey: kubernetes.io/hostname
        containers:
          - name: flink-main-container
            volumeMounts:
              - name: rocksdb-storage
                mountPath: /data/flink/rocksdb
        volumes:
          - name: rocksdb-storage
            emptyDir:
              medium: Memory
              sizeLimit: 12Gi
  job:
    jarURI: local:///opt/flink/usrlib/lakehouse-ingestion-fatjar.jar
    entryClass: com.lakehouse.streaming.TelemetryPipelineJob
    parallelism: 16
    upgradeMode: savepoint
    state: running
```

---

### 4.2 Horizontal Pod Autoscaler and Metric Scrape Configuration

Annotated Service Monitor manifest allowing Prometheus Operator to harvest cluster metrics natively.

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: flink-telemetry-pipeline-monitor
  namespace: data-streaming
  labels:
    release: prometheus-stack
spec:
  selector:
    matchLabels:
      app: flink-iceberg-telemetry-pipeline
  endpoints:
    - port: metrics
      interval: 10s
      path: /
      scrapeTimeout: 8s
      metricRelabelings:
        - sourceLabels: [__name__]
          regex: "flink_taskmanager_job_task_operator_.*"
          action: keep
```

---

## 5. Diagnostic Runbooks & Incident Prompts

Use the following incident prompts when debugging production Flink-Iceberg issues with internal LLM systems, diagnostic agents, or platform triage scripts.

### 5.1 OOM & Native Memory Leak Diagnostic Prompt

```text
You are an expert distributed systems engineer specializing in Apache Flink and the JVM. Analyze the following TaskManager incident logs and environment metrics:

Context:
- TaskManager Container Memory Limit: 16384 MB
- JVM Max Heap: 4096 MB
- Managed Memory: 8192 MB
- State Backend: EmbeddedRocksDBStateBackend
- Sinks: Apache Iceberg with Parquet output
- Exit Reason: Kubernetes exit code 137 (OOMKilled)

Incident Logs:
[PASTE TASKMANAGER LOG TAIL AND GC LOGS HERE]

Task:
1. Determine if the OOM was caused by:
   a) Direct buffer native leaks (Netty/Network buffers)
   b) RocksDB native memory allocation exceeding managed boundaries
   c) Native Parquet writer dictionary/row-group buffering off-heap
   d) JVM Metaspace/Thread stack growth
2. Isolate the specific configuration discrepancy in the provided environment context.
3. Output exact configuration changes for `flink-conf.yaml` to mathematically bound the offending allocation.
```

---

### 5.2 Checkpoint Barrier Lag & Backpressure Diagnostic Prompt

```text
You are a streaming platform architect diagnosing backpressure and checkpoint degradation in an Apache Flink streaming pipeline with an Apache Iceberg sink.

Metrics Dump:
- flink_taskmanager_job_task_checkpointAlignmentTime: [VALUE ms]
- flink_taskmanager_job_task_buffers_outPoolUsage: [VALUE %]
- flink_taskmanager_job_task_buffers_inPoolUsage: [VALUE %]
- flink_taskmanager_job_task_backPressuredTimeMsPerSecond: [VALUE ms]
- Iceberg Commits Per Minute: [VALUE]
- Catalog REST Latency: [VALUE ms]

Operator Trace:
[PASTE FLINK UI OPERATOR WATERFALL AND CALL STACK HERE]

Analyze the above data and provide:
1. Root cause identification: Distinguish between upstream skew, network buffer saturation, slow Iceberg metadata commit transactions, or object store (S3) rate limits.
2. An assessment of whether unaligned checkpoints (`execution.checkpointing.unaligned: true`) will resolve or worsen this scenario.
3. A corrective operational runbook with 3 sequential mitigation steps.
```

---

## 6. Production Operational Runbook: Pre-Flight Checklist

Every checklist item must be verified prior to promoting any Flink job writing into Apache Iceberg to a production environment.

```markdown
### Pre-Flight Verification Checklist

- [ ] 1. Checkpoint Configuration
  - [ ] Checkpoint interval is set between 30s and 120s (avoids high Iceberg commit metadata frequency).
  - [ ] Min pause between checkpoints is >= 15 seconds.
  - [ ] Checkpoint timeout is set to at least 3x the average checkpoint duration.
  - [ ] `ExternalizedCheckpointCleanup` is set to `RETAIN_ON_CANCELLATION`.

- [ ] 2. State & RocksDB Memory Bounds
  - [ ] `state.backend.rocksdb.memory.managed` is set to `true`.
  - [ ] The sum of (Task Heap + Managed Memory + Network Memory + Metaspace + Overhead) is strictly <= K8s memory limits.
  - [ ] TaskManager local storage (`state.backend.rocksdb.localdir`) points to dedicated high-IOPS NVMe, SSD, or fast `emptyDir` mount.

- [ ] 3. Iceberg Sink Health & Catalog
  - [ ] Table format is specified as Version 2 (`format-version: 2`) if equality deletes or upserts are required.
  - [ ] Commit retries are configured (`commit.retry.num-retries: 5` or higher).
  - [ ] Small file protection configured (`write.target-file-size-bytes` matched to typical 128MB or 256MB bounds).
  - [ ] Downstream Spark or Flink Compaction / Snapshot Expiration maintenance cron jobs are scheduled.

- [ ] 4. Resiliency & High Availability
  - [ ] Flink JobManager HA is active (`high-availability.type: kubernetes` or `zookeeper`).
  - [ ] `high-availability.storageDir` writes directly to persistent object store (S3/GCS/MinIO).
  - [ ] Upgrade mode is set to `savepoint` or `last-state` in the Kubernetes Operator spec.

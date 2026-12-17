# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

This module serves as the production operations manual and deployment swipe file for Apache Paimon running on top of Apache Flink, Trino, and cloud object storage (Amazon S3, Google Cloud Storage, or MinIO). 

---

## 1. Pre-Production & Architecture Audit Rubric

Every Paimon deployment must pass this 20-point audit before production traffic cutover. Score each dimension on a binary Pass/Fail basis. A single Fail in a Critical item blocks production promotion.

| ID | Category | Audit Item & Verification Command | Passing Standard | Severity | Remediation on Failure |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **01** | **Catalog** | Verify filesystem/metastore locks.<br>`SHOW TBLPROPERTIES tbl;` | Object store catalog configured with external lock engine (Hive Metastore or JDBC catalog with auto-cleanup enabled). | **CRITICAL** | Set `lock.enabled = true` and configure a distributed lock provider (JDBC/Zookeeper/Hive) to avoid concurrent commit corruption. |
| **02** | **Storage** | Object store endpoint configuration & multi-part upload.<br>`SHOW CREATE TABLE` | Endpoint uses regional direct path, S3 Multi-Part Upload enabled (`s3.fast-upload = true`), upload buffer set to SSD/RAM. | **CRITICAL** | Update Flink `core-site.xml` or Paimon catalog configuration with high-throughput S3A/native settings. |
| **03** | **LSM Layout** | File format and compression.<br>`SHOW TBLPROPERTIES tbl;` | `file.format = 'zstd'` or `'parquet'`, with `zstd.compression.level = 3` or `parquet.compression = 'zstd'`. Snappy is rejected for long-term storage. | **HIGH** | Alter table properties to apply `zstd` on all future compaction files. |
| **04** | **LSM Layout** | Target file size sizing.<br>`SHOW TBLPROPERTIES tbl;` | `target-file-size` between `64mb` and `256mb` based on query latency targets. Zero instances of default `16mb` in high-throughput sinks. | **HIGH** | Run `ALTER TABLE tbl SET ('target-file-size' = '128mb');` |
| **05** | **Bucket Mode** | Bucketing strategy evaluation.<br>`SHOW CREATE TABLE` | Primary key tables use either `bucket = -1` (Dynamic Bucket) for unpredictable cardinalities, or fixed `bucket = N` where `N = Peak_MBps / 10MB`. | **CRITICAL** | Recreate table. Dynamic bucketing cannot be hot-swapped from fixed bucketing without table migration. |
| **06** | **Changelog** | Changelog producer mode validation.<br>`SHOW TBLPROPERTIES tbl;` | Primary key tables consumed by streaming downstream consumers use `changelog-producer = 'lookup'` or `'full-compaction'`. | **CRITICAL** | Set `changelog-producer = 'lookup'`. If latency allows, set to `'full-compaction'` to avoid state overhead. |
| **07** | **Compaction** | Dedicated vs. Inline Compaction isolation.<br>`SHOW TBLPROPERTIES tbl;` | In streaming jobs with checkpoint < 30s, `write-only = true` is set on the writer pipeline, with a standalone compaction job deployed. | **CRITICAL** | Enable `write-only = true` on Flink streaming ingest job; spin up dedicated Flink compaction topology. |
| **08** | **Memory** | TaskManager Managed Memory allocations.<br>`env.toConfiguration().get(TaskManagerOptions.MANAGED_MEMORY_FRACTION)` | `taskmanager.memory.managed.fraction` >= `0.40`. Paimon dynamic write buffer takes managed memory; unmanaged leads to OOM. | **CRITICAL** | Set `taskmanager.memory.managed.fraction: 0.4` and verify `write-buffer-spillable: true`. |
| **09** | **Write Buffer** | Shared vs Pre-allocated Memory.<br>`SHOW TBLPROPERTIES tbl;` | Dynamic write buffer enabled (`write-buffer-for-each-bucket = false`). Individual bucket allocation rejected for tables with > 8 buckets/task. | **HIGH** | Set `write-buffer-for-each-bucket = false` and define `write-buffer-size = 64mb` per writer. |
| **10** | **Checkpointing**| Flink alignment & interval.<br>JobManager REST API: `/jobs/:jobid/checkpoints/config` | Mode = `EXACTLY_ONCE`, Unaligned Checkpoints enabled (`execution.checkpointing.unaligned.enabled: true`), Min pause between checkpoints >= 50% of interval. | **CRITICAL** | Enable unaligned checkpoints to prevent write stalls upstream from bubbling up into checkpoint timeouts. |
| **11** | **GC** | Snapshot retention enforcement.<br>`SHOW TBLPROPERTIES tbl;` | `snapshot.time-retained` configured explicitly between `1h` and `72h`. `snapshot.num-retained.min` >= 5, `snapshot.num-retained.max` <= 200. | **HIGH** | Set `snapshot.time-retained = 24h`, `snapshot.num-retained.min = 10`, `snapshot.num-retained.max = 60`. |
| **12** | **Orphan Files**| Orphan file cleanup automation.<br>Crontab / Airflow Scheduler verification | Scheduled execution of `orphan_files_clean` action running at least once every 24 hours. | **MEDIUM** | Deploy nightly Paimon maintenance action with a 24-hour threshold window (`-older_than '1 d'`). |
| **13** | **Commit** | Max concurrent commits.<br>`SHOW TBLPROPERTIES tbl;` | `commit.max-retries` >= 10. `commit.timeout` >= `30s` to account for transient object store S3 503 Service Unavailable delays. | **HIGH** | Run `ALTER TABLE tbl SET ('commit.max-retries' = '15', 'commit.timeout' = '60s');`. |
| **14** | **Downstream** | Trino engine reader configurations.<br>`/etc/trino/catalog/paimon.properties` | Connector pool configured with native split caching and small file read batching enabled. | **MEDIUM** | Add `paimon.split-target-size = 128MB`, `paimon.split-open-file-cost = 4MB` to Trino catalog. |
| **15** | **Monitoring** | Prometheus metrics exposition.<br>`GET /metrics` | `Paimon.writer.writeRecordNum`, `Paimon.compact.costMs`, `Paimon.commit.costMs`, `Paimon.file.numTotalFiles` routed to dashboard. | **HIGH** | Expose Paimon TaskManager metric groups to system Prometheus scraper. |
| **16** | **Lookups** | Lookup local SSD spill directory.<br>`SHOW TBLPROPERTIES tbl;` | Tables using `lookup` changelog producer have `lookup.cache-file-retention = '1h'` and path mapped to local NVMe scratch volume. | **HIGH** | Mount local ephemeral NVMe drive to Flink container at `/mnt/nvme` and set `lookup.cache-dir = /mnt/nvme`. |
| **17** | **Dynamic Bucket**| Target row number calibration.<br>`SHOW TBLPROPERTIES tbl;` | Dynamic bucket tables must define `dynamic-bucket.target-bucket-row-num` calibrated to target file size (e.g., `2000000` to `5000000`). | **HIGH** | Calibrate `dynamic-bucket.target-bucket-row-num` based on row size: `Target = TargetFileSize / AvgRowBytes`. |
| **18** | **Network** | Object storage request connection pool.<br>`core-site.xml` | `fs.s3a.connection.maximum` >= 1000, `fs.s3a.threads.max` >= 128. Default pools (15-20) cause thread starvation. | **CRITICAL** | Update Hadoop S3A configurations inside Flink base container. |
| **19** | **Schema** | Schema evolution safeguards.<br>CI/CD pipeline check | DDL migration scripts do not alter primary keys or partition fields in-place without write cutover. | **CRITICAL** | Block schema changes altering primary keys in Paimon table via schema registry or pipeline gate. |
| **20** | **DR Plan** | Tagging and Point-in-Time-Recovery (PITR).<br>`SHOW TAGS FROM tbl;` | Daily snapshot tagging enabled (`tag.automatic-creation = 'watermark'` or scheduled via CLI). | **MEDIUM** | Configure automated tag management via Paimon Flink Actions. |

---

## 2. Write Stall & Backpressure Diagnostic Runbook

### Diagnostic Decision Tree

```
Write Backpressure Observed in Flink Sink
│
├──► Check Flink JobManager UI -> TaskMetrics -> Task "Record Writer" -> isBackPressured == true?
│    │
│    ├──► NO: Bottleneck is upstream (Source, CDC connection, network, or deserialization).
│    └──► YES: Bottleneck is inside Paimon Committer, Writer, or Compactor.
│
├──► Is Checkpoint Alignment Duration growing monotonically?
│    │
│    ├──► YES: Committer is hanging.
│    │    ├──► Check Object Store metrics: S3/GCS 503 SlowDown?
│    │    │    └──► YES: Key prefix collisions or partition hotspots. Enable S3 prefix entropy / increase retries.
│    │    └──► Check Catalog Locks: Is an external job holding the table lock?
│    │         └──► YES: Release lock, reduce compaction lock hold times, check Metastore health.
│    │
│    └──► NO: Committer is fast; Writer tasks are stalled locally.
│         │
│         ├──► Check metric: `Paimon.compact.costMs` inside Writer
│         │    └──► High Compaction Spikes: Synchronous Level 0 -> Level Max compaction.
│         │         └──► REMEDY: Switch to standalone compaction (`write-only = true`).
│         │
│         ├──► Check metric: `Paimon.writer.writeBufferPoolUsage` == 1.0 (100%)
│         │    └──► Memory manager throttled. Writer cannot flush memtable to storage.
│         │         └──► REMEDY: Increase `write-buffer-size`, enable `write-buffer-spillable`.
│         │
│         └──► Check TaskManager data distribution (Bucket Skew)
│              └──► Single TaskManager handling 10x records of others.
│                   └──► REMEDY: Dynamic bucket tuning or PK redesign.
```

### Critical Metrics Reference Matrix

| Metric Name | Source / Path | Critical Threshold | Root Cause Identified |
| :--- | :--- | :--- | :--- |
| `Paimon.commit.costMs` | Committer Operator | `> 5000 ms` | Storage catalog latency, metastore lock starvation, or too many files per manifest. |
| `Paimon.compact.costMs` | Writer Task (Inline) | `> 15000 ms` | Inline compaction backlog; storage layer unable to merge Level-0 runs fast enough. |
| `Paimon.writer.writeBufferPoolUsage` | Writer Task | `>= 0.95` | Writers throttled by managed memory starvation; files being written slower than memory fill. |
| `Paimon.file.numTotalFiles` | Snapshot Reader / Table | Growing indefinitely | Compaction is failing, disabled, or snapshot deletion is broken. Query performance degrades. |
| `Paimon.lookup.cacheHitRate` | Writer Task (`lookup`) | `< 0.80` | Local lookup state cache too small; reading cold SST files continuously from remote object store. |
| `Paimon.compaction.backlogRecords` | Standalone Compactor | Monotonically rising | Compactor parallelism is under-provisioned relative to writer throughput. |

### Diagnostic Execution Commands

Run these queries and commands to gather diagnostic context during an active write stall:

```bash
# 1. Identify active commit locks and schema conflicts on metastore
# For Hive Metastore Catalog:
mysql -h ${METASTORE_HOST} -u ${MS_USER} -p${MS_PASS} -e "
SELECT HL.HL_LOCK_EXT_ID, HL.HL_DB, HL.HL_TABLE, HL.HL_STATE, HL.HL_TYPE, HL.HL_LAST_HEARTBEAT 
FROM HIVE_LOCKS HL 
WHERE HL.HL_TABLE = 'customer_orders_cdc';
"

# 2. Check Flink TaskManager S3 Socket State & Thread Blocks
jstack $(pgrep -f "org.apache.flink.yarn.YarnTaskExecutorRunner") | grep -A 20 -B 2 "org.apache.paimon"

# 3. Inspect Current Paimon Manifest Size and Snapshot Metadata
# Print latest snapshot JSON directly from object store:
aws s3 cp s3://production-lakehouse/tables/customer_orders_cdc/snapshot/LATEST . && cat LATEST
```

---

## 3. Checkpoint & Latency Optimization Matrix

Finding the operational balance between **Data Freshness (Latency)**, **File Overhead (Amplification)**, and **Query Performance** requires specific configuration tuning based on write profiles.

### Architecture Trade-Off Topology

```
Ingestion Latency < 10 Seconds
  │──► High Checkpoint Frequency (5s - 10s)
  │──► High Manifest Count & Small Files (Amplification)
  │──► MUST USE: Standalone Compactor, Unaligned Checkpoints, Lookup Changelog
  │──► IMPACT: High Object Store API Costs (S3 PUTs), High Query Split Overhead

Ingestion Latency 1 to 5 Minutes
  │──► Moderate Checkpoint Frequency (1m - 5m)
  │──► Balanced LSM Compaction Lifecycle
  │──► CAN USE: Inline Compaction, Larger Target File Sizes (128MB)
  │──► IMPACT: Low API Costs, Fast Trino Query Acceleration
```

### Configuration Matrix for Distinct Workloads

| Parameter | Sub-Minute Profile (Near-Real-Time Stream) | Production Normal Profile (Streaming Micro-Batch) | High-Throughput Bulk Ingest (Backfill / Initial Load) |
| :--- | :--- | :--- | :--- |
| **Flink Checkpoint Interval** | `10s` (Unaligned) | `60s` (Unaligned) | `5min` or Disabled (Batch Execution) |
| `write-only` | `true` (Compactor completely isolated) | `false` (Inline permitted if CPU > 4 cores/task) | `true` (Compact once after load completes) |
| `changelog-producer` | `'lookup'` | `'input'` (if CDC provides full events) / `'lookup'` | `'none'` |
| `target-file-size` | `64mb` | `128mb` | `256mb` |
| `compaction.min.file-num` | `3` | `5` | `10` |
| `compaction.max.file-num` | `8` | `15` | `30` |
| `write-buffer-size` | `64mb` | `128mb` | `256mb` |
| `write-buffer-for-each-bucket` | `false` | `false` | `false` |
| `num-sorted-run.stop-trigger` | `15` | `10` | `2147483647` (Never stop during load) |
| `commit.force-compact` | `false` | `false` | `false` |
| `snapshot.num-retained.min` | `30` | `10` | `1` |
| `snapshot.num-retained.max` | `120` | `60` | `5` |

### Fully Tuned Ingestion DDLs

#### Sub-Minute CDC Profile (Zero-Stall, Lookup Changelog)

```sql
CREATE TABLE paimon_catalog.prod_lakehouse.orders_realtime (
    order_id BIGINT,
    customer_id BIGINT,
    order_status VARCHAR(32),
    total_amount DECIMAL(18, 4),
    order_timestamp TIMESTAMP(3),
    PRIMARY KEY (customer_id, order_id) NOT ENFORCED
) WITH (
    'bucket' = '-1',                                    -- Dynamic bucketing handles cardinality skew
    'dynamic-bucket.target-bucket-row-num' = '2000000',  -- Target 2M records per bucket (~100MB data)
    'dynamic-bucket.assigner-parallelism' = '16',       -- Decouple bucket assignment parallelism
    'write-only' = 'true',                              -- Compaction isolated to external job
    'file.format' = 'zstd',
    'zstd.compression.level' = '3',
    'target-file-size' = '64mb',
    'write-buffer-size' = '64mb',
    'write-buffer-for-each-bucket' = 'false',           -- Dynamic shared memory pool across buckets
    'changelog-producer' = 'lookup',                    -- Enable point-in-time changelog reconstruction
    'lookup.cache-file-retention' = '1h',
    'lookup.cache-max-memory-size' = '1gb',
    'snapshot.time-retained' = '4h',
    'snapshot.num-retained.min' = '20',
    'snapshot.num-retained.max' = '100',
    'commit.timeout' = '45s',
    'commit.max-retries' = '10'
);
```

#### Cost-Optimized Analytical Ingestion Profile

```sql
CREATE TABLE paimon_catalog.prod_lakehouse.telemetry_events (
    device_id BIGINT,
    metric_name STRING,
    metric_value DOUBLE,
    event_timestamp TIMESTAMP(3),
    dt STRING,
    hh STRING,
    PRIMARY KEY (dt, hh, device_id, metric_name) NOT ENFORCED
) PARTITIONED BY (dt, hh)
WITH (
    'bucket' = '8',                                     -- Static bucketing per hour partition
    'write-only' = 'false',                             -- Inline compaction (balanced)
    'file.format' = 'parquet',
    'parquet.compression' = 'zstd',
    'target-file-size' = '128mb',
    'compaction.min.file-num' = '5',
    'compaction.max.file-num' = '20',
    'compaction.max-size-amplification-percent' = '200',
    'changelog-producer' = 'none',                      -- Optimized exclusively for analytical appended data
    'snapshot.time-retained' = '72h',
    'snapshot.num-retained.min' = '10',
    'snapshot.num-retained.max' = '120'
);
```

---

## 4. Snapshot Expiration, Compaction & Garbage Collection Runbook

Continuous streaming creates thousands of metadata manifests and data SST files daily. Without rigid lifecycle orchestration, querying engines experience severe latency degradation when resolving snapshots, and object storage incurs high API and storage costs.

### Snapshot Expiration Mechanics

Every snapshot points to a Manifest List, which references Manifest Files, which contain Data Files.

```
Snapshot N (Retained) ─────► ManifestList N ─────► ManifestFile A ─────► DataFile 1, 2, 3
Snapshot N-1 (Expired) ───► ManifestList N-1 ───► ManifestFile B ─────► DataFile 4 (MARKED FOR DELETE)
```

Files are removed from storage **if and only if** they are not present in any currently unexpired snapshot manifest list.

### Standalone Dedicated Compactor Topology

Never run compactions inside a sub-minute Flink ingestion task. Deploy this standalone Flink job dedicated exclusively to level merges.

```bash
#!/usr/bin/env bash
# Deploy dedicated Paimon Compactor for High-Volume Ingest Tables
set -euo pipefail

FLINK_HOME="/opt/flink"
PAIMON_ACTION_JAR="/opt/paimon/paimon-flink-action-0.8.2.jar"

${FLINK_HOME}/bin/flink run-application \
    -t yarn-application \
    -Djobmanager.memory.process.size=2048m \
    -Dtaskmanager.memory.process.size=4096m \
    -Dtaskmanager.memory.managed.fraction=0.6 \
    -Dtaskmanager.numberOfTaskSlots=4 \
    -Dparallelism.default=8 \
    -class org.apache.paimon.flink.action.FlinkActions \
    ${PAIMON_ACTION_JAR} \
    compact \
    --warehouse s3://production-lakehouse/paimon/ \
    --database prod_lakehouse \
    --table orders_realtime \
    --catalog_conf hive-conf-dir=/opt/flink/conf/hive \
    --catalog_conf s3.endpoint=s3.us-east-1.amazonaws.com \
    --compact_strategy full \
    --order_strategy sort \
    --order_by customer_id \
    --compaction_options "compaction.max.file-num=10,target-file-size=128mb"
```

### Nightly Maintenance Pipeline: Purge Orphan Files & Expire Snapshots

Deploy the following Bash runbook via cron, Airflow, or Kubernetes CronJob every 24 hours.

```bash
#!/usr/bin/env bash
# Production Paimon Storage Maintenance & Orphan File Cleanup
set -eo pipefail

WAREHOUSE_PATH="s3://production-lakehouse/paimon"
DATABASE="prod_lakehouse"
TABLE="orders_realtime"
PAIMON_JAR="/opt/paimon/paimon-flink-action-0.8.2.jar"
FLINK_BIN="/opt/flink/bin/flink"

echo "=== [Step 1/3] Expiring snapshots older than retention threshold ==="
${FLINK_BIN} run \
    -m yarn-cluster \
    -yn 1 \
    -yjm 1024m \
    -ytm 2048m \
    -class org.apache.paimon.flink.action.FlinkActions \
    ${PAIMON_JAR} \
    expire_snapshots \
    --warehouse ${WAREHOUSE_PATH} \
    --database ${DATABASE} \
    --table ${TABLE} \
    --retain_max 60 \
    --retain_min 10 \
    --older_than "1 d"

echo "=== [Step 2/3] Cleaning up non-referenced orphan files (Older than 24h) ==="
# Orphan files happen when TaskManagers crash mid-write without catalog commit.
${FLINK_BIN} run \
    -m yarn-cluster \
    -yn 1 \
    -yjm 1024m \
    -ytm 2048m \
    -class org.apache.paimon.flink.action.FlinkActions \
    ${PAIMON_JAR} \
    remove_orphan_files \
    --warehouse ${WAREHOUSE_PATH} \
    --database ${DATABASE} \
    --table ${TABLE} \
    --older_than "1 d"

echo "=== [Step 3/3] Validate manifests and storage consistency ==="
# Health-check physical count against snapshot manifest
python3 - << 'EOF'
import boto3, json, sys

s3 = boto3.client('s3')
bucket = 'production-lakehouse'
prefix = 'paimon/prod_lakehouse.db/orders_realtime/snapshot/'

response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
snapshots = [obj['Key'] for obj in response.get('Contents', []) if not obj['Key'].endswith('/')]
print(f"Verified {len(snapshots)} snapshots remaining in metadata ledger.")
if len(snapshots) > 120:
    print("WARNING: Snapshot pruning did not reduce target metadata counts!")
    sys.exit(1)
EOF

echo "Paimon Maintenance Cycle Executed Successfully."
```

---

## 5. The Production Swipe File

### Production Table DDL (Primary Key + Dynamic Bucketing + Compaction Locks)

```sql
-- Production Grade Primary Key Schema
-- Target: High-throughput ingestion, zero upfront bucket partition knowledge, Trino accelerated
CREATE TABLE paimon_catalog.commerce.customer_event_stream (
    account_id BIGINT NOT NULL,
    session_id STRING NOT NULL,
    event_id STRING NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    payload STRING,
    ingestion_time TIMESTAMP(3) NOT NULL,
    event_date DATE NOT NULL,
    PRIMARY KEY (event_date, account_id, session_id, event_id) NOT ENFORCED
) PARTITIONED BY (event_date)
WITH (
    -- File and Storage Layout
    'file.format' = 'zstd',
    'zstd.compression.level' = '3',
    'target-file-size' = '128mb',
    
    -- Dynamic Bucketing Architecture
    'bucket' = '-1',
    'dynamic-bucket.target-bucket-row-num' = '4000000',
    'dynamic-bucket.assigner-parallelism' = '8',
    
    -- Ingestion Decoupling
    'write-only' = 'true',
    'write-buffer-size' = '128mb',
    'write-buffer-spillable' = 'true',
    'write-buffer-for-each-bucket' = 'false',
    
    -- Changelog Extraction Strategy
    'changelog-producer' = 'lookup',
    'lookup.cache-file-retention' = '2h',
    'lookup.cache-max-memory-size' = '2gb',
    
    -- Metadata Lifecycle
    'snapshot.time-retained' = '12h',
    'snapshot.num-retained.min' = '10',
    'snapshot.num-retained.max' = '48',
    
    -- Distributed Commit Hardening
    'commit.timeout' = '60s',
    'commit.max-retries' = '15',
    'lock.enabled' = 'true',
    'lock.type' = 'hive'
);
```

### Kubernetes Native FlinkDeployment Manifest (Dedicated Continuous Compactor)

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: paimon-compactor-customer-event-stream
  namespace: data-platform
spec:
  image: flink:1.18.1-scala_2.12-java11
  flinkVersion: v1_18
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "2"
    taskmanager.memory.process.size: "4096m"
    taskmanager.memory.managed.fraction: "0.6"
    jobmanager.memory.process.size: "2048m"
    execution.checkpointing.interval: "30s"
    execution.checkpointing.mode: "EXACTLY_ONCE"
    fs.s3a.connection.maximum: "500"
    fs.s3a.fast.upload: "true"
    state.checkpoints.dir: "s3://production-lakehouse/flink-checkpoints/compactor"
  serviceAccount: flink-k8s-operator
  podTemplate:
    spec:
      containers:
        - name: flink-main-container
          volumeMounts:
            - name: ephemeral-scratch
              mountPath: /mnt/scratch
      volumes:
        - name: ephemeral-scratch
          emptyDir: {}
  job:
    jarURI: "local:///opt/paimon/paimon-flink-action-0.8.2.jar"
    entryClass: "org.apache.paimon.flink.action.FlinkActions"
    args:
      - "compact"
      - "--warehouse"
      - "s3://production-lakehouse/paimon"
      - "--database"
      - "commerce"
      - "--table"
      - "customer_event_stream"
      - "--catalog_conf"
      - "metastore=hive"
      - "--catalog_conf"
      - "uri=thrift://hive-metastore.data-platform:9083"
    parallelism: 4
    upgradeMode: stateless
```

### Complete Trino Engine Catalog Configuration

Drop this configuration into `/etc/trino/catalog/paimon.properties` across all Trino Coordinators and Workers.

```properties
connector.name=paimon

# Catalog Access Details
warehouse=s3://production-lakehouse/paimon
paimon.metastore=hive
hive.metastore.uri=thrift://hive-metastore.data-platform:9083

# Performance Accelerations
paimon.max-split-size=128MB
paimon.split-target-size=64MB
paimon.split-open-file-cost=8MB
paimon.max-merge-files-read=12

# Object Store Access Optimization
hive.s3.path-style-access=true
hive.s3.max-connections=500
hive.s3.socket-timeout=30s
hive.s3.connect-timeout=10s
hive.s3.fast-upload=true

# Memory Management for Split Generation
paimon.parquet.vector-read-enabled=true
paimon.orc.vector-read-enabled=true
paimon.scan.parallelism=32
```

### Prometheus Alerting Rules for Paimon Degradation Detection

Deploy these alerts into your Prometheus rule definitions (`/etc/prometheus/rules/paimon-lakehouse.yaml`).

```yaml
groups:
  - name: paimon_streaming_alerts
    rules:
      - alert: PaimonWrite

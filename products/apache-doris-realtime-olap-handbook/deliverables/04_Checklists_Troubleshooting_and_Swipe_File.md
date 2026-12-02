# Module 4: Master Checklists, OOM Prevention & Query Optimization Rubric

---

## 1. Backend (BE) Memory Architecture & OOM Prevention Rubric

Apache Doris utilizes Jemalloc alongside an internal hierarchical `MemTracker` tree to govern heap allocations across query executions, caching, compaction, and schema changes. When physical memory consumption crosses safety thresholds, the Backend (BE) triggers process-level terminations or aggressive query cancellations.

### Memory Hierarchy Breakdown
```
Physical Host RAM
└── Doris BE Process (mem_limit = e.g., 85%)
    ├── Cache Tracker (page_cache, inverted_index_cache, chunk_allocator)
    ├── Query Pool Tracker (Sum of all concurrent execution fragments)
    │   ├── Query_1 (query_mem_limit)
    │   └── Query_N (query_mem_limit)
    ├── Load / Ingestion Tracker (MemTable flushes, DeltaWriter)
    ├── Compaction Tracker (Base & Cumulative compaction tasks)
    └── Engine / Metadata Tracker (Tablet schemas, Rowset metadata)
```

### Production `be.conf` Memory Optimization Template
Paste these parameters directly into `/opt/apache-doris/be/conf/be.conf` on bare-metal or VM deployments with 64GB–256GB RAM:

```properties
# ==============================================================================
# MEMORY CONFIGURATION: Target Node RAM: 128 GB
# ==============================================================================

# Total memory limit percentage available to BE process
mem_limit = 85%

# Memory tracker update and synchronization interval (ms)
memory_tracker_logging_interval_ms = 1000

# Aggressive memory reclamation triggers
# If memory exceeds warning watermark (default 85%), non-essential tasks throttle
memory_high_watermark_warning_soft_percentage = 85
memory_high_watermark_warning_hard_percentage = 95

# Buffer & Cache limits
# Data Page Cache: 20% of mem_limit
storage_page_cache_limit = 20%

# Inverted Index Searcher Cache: 10% of mem_limit (Required if utilizing full-text indices)
inverted_index_searcher_cache_limit = 10%

# Point Query Lookup Key Cache
pk_index_point_query_cache_limit = 5%

# Jemalloc background dirty page purging
# Set dirty page decay time to 0 to prevent RSS bloat from fragmentation
jemalloc_conf = dirty_decay_ms:0,muzzy_decay_ms:0,background_thread:true

# Ingestion write buffer allocation per tablet writer
write_buffer_size = 1073741824
max_tablet_version_num = 2000
```

### Runaway Query Detection & Execution Interruption

Run this query directly from any MySQL client connected to the Frontend (FE) to identify memory-hogging sessions:

```sql
SELECT 
    query_id,
    user,
    client_ip,
    database_name,
    time / 1000 AS execution_time_seconds,
    memory_usage / 1024 / 1024 AS memory_used_mb,
    LEFT(query_text, 100) AS truncated_query
FROM information_schema.active_queries
WHERE memory_usage > 5368709120 -- Threshold: > 5GB
ORDER BY memory_usage DESC;
```

Kill the target query using the retrieved `query_id`:

```sql
-- Replace '580b85ea84014f3b-8716503b0d463870' with actual query_id
KILL QUERY "580b85ea84014f3b-8716503b0d463870";
```

### BE Memory Diagnostic Bash Script
Run this script on a suspected BE node to identify the exact subsystem driving up allocations:

```bash
#!/usr/bin/env bash
set -eo pipefail

BE_HTTP_PORT=8040
TRACKER_ENDPOINT="http://127.0.0.1:${BE_HTTP_PORT}/api/mem_tracker"

echo "=== TOP 10 MEMORY CONSUMING TRACKERS ==="
curl -s "${TRACKER_ENDPOINT}" | jq -r '.[] | [.name, .type, .current_consumption] | @tsv' \
  | awk '{ printf "%-40s %-15s %12.2f MB\n", $1, $2, $3/1024/1024 }' \
  | sort -k3 -n -r \
  | head -n 10

echo ""
echo "=== JEMALLOC STATS SUMMARY ==="
curl -s "http://127.0.0.1:${BE_HTTP_PORT}/api/jemalloc_profile/dump" || true
```

---

## 2. Compaction Backlog Triage & Remediation Workflow

A high tablet version count leads directly to query latency spikes and triggers the critical ingestion failure:
`[CANCELLED] tablet [id] has too many versions: 1001, limit: 1000`.

### Version Compaction Architecture

```
Small Appends (CDC, Stream Loads)
      │
      ▼
Rowsets: [v1] [v2] [v3] [v4] ... [vN]  <-- Version Count Bloat (>1000 causes write fail)
      │
      ├── Cumulative Compaction (Merges small Delta Rowsets into larger chunks)
      ▼
Cumulative Rowsets: [v1-100] [v101-200]
      │
      ├── Base Compaction (Merges Cumulative Rowsets into Base Data)
      ▼
Base Rowset: [v0-200]
```

### Compaction Emergency Tuning Parameters (`be.conf`)

Add or adjust these parameters to accelerate compaction throughput during backlog recovery:

```properties
# Maximum threads dedicated to Cumulative Compaction per data directory
max_cumulative_compaction_threads = 8

# Maximum threads dedicated to Base Compaction per data directory
max_base_compaction_threads = 4

# Total cumulative compaction runs allowed per disk concurrently
compaction_task_num_per_disk = 16

# Accelerate rowset selection rate
cumulative_compaction_rounds_for_each_rowsets = 10

# Maximum single batch rowsets to merge in one run
max_compaction_bundle_size = 10737418240  # 10GB
max_cumulative_compaction_num_singleton_deltas = 500

# Minimum rowsets to trigger cumulative compaction
min_cumulative_compaction_num_singleton_deltas = 5
```

### Tablet Version Inspection Script

Save as `audit_compaction_backlog.sh`:

```bash
#!/usr/bin/env bash
set -eo pipefail

BE_HOST="127.0.0.1"
BE_WEB_PORT="8040"
THRESHOLD=200

echo "Querying BE storage engine for compaction metrics..."
TABLET_JSON=$(curl -s "http://${BE_HOST}:${BE_WEB_PORT}/api/compaction/show_highest_version_tablet")

TABLET_ID=$(echo "$TABLET_JSON" | jq -r '.tablet_id // empty')
VERSION_COUNT=$(echo "$TABLET_JSON" | jq -r '.version_count // 0')

if [ -z "$TABLET_ID" ]; then
    echo "No high-version tablets returned by storage engine API. Checking manual status."
    exit 0
fi

echo "Critical Tablet ID: ${TABLET_ID} with ${VERSION_COUNT} versions."

if [ "$VERSION_COUNT" -gt "$THRESHOLD" ]; then
    echo "CRITICAL: Tablet ${TABLET_ID} exceeds threshold of ${THRESHOLD}. Fetching detailed info..."
    curl -s "http://${BE_HOST}:${BE_WEB_PORT}/api/compaction/show?tablet_id=${TABLET_ID}" | jq .
fi
```

### Triggering Manual Compaction via REST API

When a specific tablet is blocked by the version limit, bypass the internal task queue schedule by invoking compaction directly via curl:

```bash
# 1. Inspect tablet versions and schema_hash
TABLET_ID=1004523
METADATA=$(curl -s "http://127.0.0.1:8040/api/compaction/show?tablet_id=${TABLET_ID}")
SCHEMA_HASH=$(echo "$METADATA" | jq -r '.schema_hash')

echo "Running Cumulative Compaction on Tablet: ${TABLET_ID}, Schema Hash: ${SCHEMA_HASH}"

# 2. Trigger Cumulative Compaction
curl -X POST "http://127.0.0.1:8040/api/compaction/run?tablet_id=${TABLET_ID}&schema_hash=${SCHEMA_HASH}&compact_type=cumulative"

# 3. If versions remain high, trigger Base Compaction
curl -X POST "http://127.0.0.1:8040/api/compaction/run?tablet_id=${TABLET_ID}&schema_hash=${SCHEMA_HASH}&compact_type=base"

# 4. Check Compaction Status
curl -s "http://127.0.0.1:8040/api/compaction/run_status?tablet_id=${TABLET_ID}"
```

---

## 3. EXPLAIN Query Plan Audit Checklist & Optimization Rubric

### 6-Point EXPLAIN Audit Checklist

1. **Partition & Bucket Pruning**: Does the `VScanNode` prune partitions and tablets down to the bare minimum, or is it scanning the whole table?
2. **Runtime Filter Type & Pushdown**: Is `runtime_filters` present? Are they pushed down to storage as `BLOOM_FILTER` or `IN_OR_BLOOM_FILTER`?
3. **Join Distribution Strategy**: Is the plan executing a high-cardinality `BROADCAST` join (OOM risk) instead of `HASH_PARTITIONED` (Shuffle)?
4. **Colocate Join Alignment**: Are identical distribution keys using Colocate Join groups to eliminate network shuffles entirely?
5. **Pre-Aggregation Validation**: For Aggregate tables, does the scan node state `PREAGGREGATION: ON` or `OFF`?
6. **Streaming vs. Buffer Aggregation**: Are massive `GROUP BY` aggregations streaming or spilling, and is the Pipeline Engine enabled?

### Comprehensive Query Profile Inspection Workflow

Set session diagnostic variables prior to running the query:

```sql
-- Enable real-time detailed profile capturing
SET enable_profile = true;
SET profile_level = 2;

-- Force modern pipeline engine
SET enable_pipeline_engine = true;
SET enable_pipeline_x_engine = true;

-- Ensure optimal join dynamic reordering
SET enable_nereids_planner = true;
SET enable_nereids_rules = true;

-- Execute the problematic query
SELECT 
    o.order_date,
    c.customer_segment,
    SUM(o.total_amount) AS revenue
FROM orders o
JOIN [broadcast] customers c ON o.customer_id = c.customer_id
WHERE o.order_date >= '2024-01-01'
GROUP BY o.order_date, c.customer_segment;
```

Analyze the plan using `EXPLAIN VERBOSE`:

```sql
EXPLAIN VERBOSE
SELECT 
    o.order_date,
    c.customer_segment,
    SUM(o.total_amount) AS revenue
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.order_date >= '2024-01-01'
GROUP BY o.order_date, c.customer_segment;
```

### Annotated Problematic Plan vs. Optimized Production Plan

#### Anti-Pattern Plan (Broadcast Join, Pre-agg Disabled, Unpruned Scan)
```text
+--------------------------------------------------------------------------------------------------+
| Explain String (Nereids Planner)                                                                 |
+--------------------------------------------------------------------------------------------------+
| PLAN FRAGMENT 0                                                                                  |
|   OUTPUT EXPRS: ...                                                                              |
|   VAGGREGATE (merge finalize)                                                                    |
|   |  streaming: false                                                                            |
|   VHASH JOIN [BROADCAST]                                   <-- CRITICAL WARNING: Large table broadcasted |
|   |  join op: INNER JOIN(PARTITIONED)                                                            |
|   |  equal join conjunct: (o.customer_id = c.customer_id)                                        |
|   |  runtime filters: RF000[in_or_bloom] <- c.customer_id                                        |
|   |----VSCAN (customers c)                                                                       |
|   |       table: customers, rollup: customers                                                    |
|   |       partitions=1/1, tablets=32/32                    <-- No bucket pruning                 |
|   |       cardinality=50000000                             <-- 50M rows broadcasted (OOM risk!)  |
|   VSCAN (orders o)                                                                               |
|      table: orders, rollup: orders                                                               |
|      PREAGGREGATION: OFF. Reason: No Aggregate Key         <-- Degraded to detail scan           |
|      partitions=365/365, tablets=11680/11680               <-- Unpruned Scan: 100% of data read  |
|      runtime filters: RF000[in_or_bloom] -> o.customer_id                                        |
+--------------------------------------------------------------------------------------------------+
```

#### Optimized Target Plan
```text
+--------------------------------------------------------------------------------------------------+
| Explain String (Nereids Planner)                                                                 |
+--------------------------------------------------------------------------------------------------+
| PLAN FRAGMENT 0                                                                                  |
|   OUTPUT EXPRS: ...                                                                              |
|   VAGGREGATE (merge finalize)                                                                    |
|   |  streaming: true                                       <-- Pipelined streaming aggregation   |
|   VHASH JOIN [HASH_PARTITIONED]                            <-- Network shuffle over distributed buckets |
|   |  join op: INNER JOIN(PARTITIONED)                                                            |
|   |  equal join conjunct: (o.customer_id = c.customer_id)                                        |
|   |  runtime filters: RF000[bloom] <- c.customer_id                                              |
|   |----VEXCHANGE 01                                                                              |
|   VSCAN (orders o)                                                                               |
|      table: orders, rollup: orders                                                               |
|      partitions=1/365, tablets=16/11680                    <-- Partition and Bucket Pruning effective |
|      runtime filters: RF000[bloom] -> o.customer_id        <-- Filter pushed down to storage scan|
+--------------------------------------------------------------------------------------------------+
```

### Production Session Triage Variables (Copy-Paste Calibration)

```sql
-- Fix 1: Runtime Filter Optimization (Wait for small build-side tables)
SET runtime_filter_type = 'BLOOM_FILTER,IN_OR_BLOOM_FILTER';
SET runtime_filter_wait_time_ms = 1000;

-- Fix 2: Prevent Runaway Broadcast Joins across high-cardinality dimensions
SET broadcast_row_limit = 1500000;

-- Fix 3: Memory limits per query instance (16GB limit per query fragment)
SET exec_mem_limit = 17179869184;

-- Fix 4: Force Parallel Scan Instance generation matching BE physical cores
SET parallel_pipeline_task_num = 8;
```

---

## 4. Tablet Repair, Metadata Inconsistency & Storage Disaster Recovery

### Tablet State Health Commands

Execute from MySQL client:

```sql
-- Identify global cluster-level unbalanced, unhealthy, or missing replicas
SHOW PROC '/statistic';

-- Check tablets currently marked under failure states across a database
ADMIN SHOW REPLICA STATUS FROM prod_db.orders WHERE STATUS = "VERSION_MISSING";

-- Find dead replicas awaiting background garbage collection
ADMIN SHOW REPLICA STATUS FROM prod_db.orders WHERE STATUS = "DEAD";
```

### Tablet Recovery Workflow

```
[Replica Error Detected: VERSION_MISSING or CORRUPTED]
                        │
                        ▼
       Set Replica Status to BAD Manually
                        │
                        ▼
      Trigger Tablet Background Clone Engine
                        │
                        ▼
   FE identifies healthy peer replica on other BE
                        │
                        ▼
      Cloned snapshot pulled to target/new BE
                        │
                        ▼
               Replica Status -> OK
```

#### Step 1: Force a broken replica into BAD state to trigger self-healing
```sql
-- ADMIN SET REPLICA STATUS PROPERTIES("key" = "value");
-- Args: tablet_id, backend_id, status
ADMIN SET REPLICA STATUS PROPERTIES(
    "tablet_id" = "1004523",
    "backend_id" = "10003",
    "status" = "bad"
);
```

#### Step 2: Prioritize tablet background cloning
```sql
ADMIN REPAIR TABLET 1004523;
```

#### Step 3: Monitor repair progress
```sql
SHOW PROC '/cluster_balance/running_tablets';
SHOW PROC '/cluster_balance/history_tablets';
```

### BE Decommissioning / Dead Node Eviction Playbook

When a Backend hardware node crashes permanently (unrecoverable disk/motherboard failure), safely balance and drop it without data loss.

#### Case A: The BE node is permanently dead (Drop immediately)
```sql
-- Drop node immediately. Warning: Surviving replicas MUST satisfy quorum (>= 2 on a 3-replica table)
ALTER SYSTEM DROPP_BACKEND("192.168.10.45:9050");
```

#### Case B: Graceful decommissioning (Data automatically re-replicated to healthy nodes)
```sql
-- 1. Issue decommission command
ALTER SYSTEM DECOMMISSION BACKEND("192.168.10.45:9050");

-- 2. Validate data migration status
-- Under 'SystemInfo', check 'Decommission' column changes to 'true'.
-- The 'TabletNum' on the decommissioning BE must steadily decrease to 0.
SHOW BACKENDS;

-- 3. Confirm decommission has completed
SELECT 
    BackendId, 
    Host, 
    Alive, 
    TabletNum 
FROM information_schema.backends 
WHERE Host = '192.168.10.45';
```

### Frontend (FE) Metadata Snapshot Disaster Recovery

If FE metadata is corrupted and the leader cannot form a quorum via BDB JE, restore from the latest snapshot image.

#### Metadata Emergency Recovery Playbook

1. **Halt all FE processes immediately across all master/observer nodes:**
   ```bash
   /opt/apache-doris/fe/bin/stop_fe.sh
   ```

2. **Locate the latest consistent image on the Master FE:**
   ```bash
   cd /opt/apache-doris/fe/doris-meta/image
   ls -lt image.*
   # Example output: image.154238
   ```

3. **Backup corrupted metadata storage:**
   ```bash
   cp -r /opt/apache-doris/fe/doris-meta /opt/apache-doris/fe/doris-meta.corrupted.$(date +%s)
   ```

4. **Verify the valid image integrity using the FE Image Tool:**
   ```bash
   java -cp /opt/apache-doris/fe/lib/* org.apache.doris.common.util.CheckStorage image.154238
   ```

5. **Start single Master node in non-voting recovery metadata mode:**
   Add configuration to `/opt/apache-doris/fe/conf/fe.conf`:
   ```properties
   metadata_failure_recovery = true
   ```

6. **Start Master FE:**
   ```bash
   /opt/apache-doris/fe/bin/start_fe.sh --daemon
   ```

7. **Verify metadata catalog is loaded:**
   ```bash
   mysql -h 127.0.0.1 -P 9030 -u root -e "SHOW DATABASES; SHOW FRONTENDS;"
   ```

8. **Revert configuration:**
   Remove `metadata_failure_recovery = true` from `fe.conf`, clean directory structures on secondary Observer/Follower FEs, re-add them using `ALTER SYSTEM ADD FOLLOWER/OBSERVER`, and start them sequentially with the `--helper` flag:
   ```bash
   /opt/apache-doris/fe/bin/start_fe.sh --helper 192.168.10.11:9010 --daemon
   ```

---

## 5. Senior SRE & DBA Production Incident Swipe File

| Incident / Error String | Immediate Root Cause | Immediate Intervention (Copy-Paste) | Permanent Hardening Resolution |
| :--- | :--- | :--- | :--- |
| `Memory limit exceeded: [Allocated: X, Limit: Y]` | Single query fragment exceeded `exec_mem_limit` or entire BE hit `mem_limit`. | `SET exec_mem_limit = 34359738368;` (32GB) or cancel query via `KILL QUERY "id";` | Tune bucket count to match data size; add high-selectivity predicates; switch broadcast join to shuffle join. |
| `tablet [id] has too many versions: 1001` | High-frequency single-row stream inserts created rowset backlog; compaction cannot keep up. | `curl -X POST "http://BE:8040/api/compaction/run?tablet_id=X&schema_hash=Y&compact_type=cumulative"` | Micro-batch writes (buffer 5–10s minimum); increase `compaction_task_num_per_disk` and `max_cumulative_compaction_threads`. |
| `Failed to get scan range, no alive backend` | All target tablet replicas reside on offline or unresponsive BE nodes. | `SHOW BACKENDS;` Check host reachability, JVM crash logs, and Jemalloc OOM kills via `dmesg -T`. | Set `replication_num = 3` globally; configure auto-restart in `systemd`; set up cross-rack fault domains. |
| `fe/log/fe.log: BDBJE error: Insufficient log files` | FE transaction log files broken, deleted, or metadata disk reached 100% full. | Disk space clean; start FE with `metadata_failure_recovery = true` on the primary leader node. | Isolate `doris-meta` on its own dedicated NVMe mount; configure monitoring for metadata disk capacity at 70%. |
| `all partitions have no load data` | Stream Load or Broker Load received source files where all records were filtered out. | Check the error URL returned in the load response payload: `curl -s "<ErrorURL>"` | Correct CSV mapping syntax, date format strings (`%Y-%m-%d %H:%i:%s`), or strict-mode configurations in load script. |
| `reach max connections` | Client connection leak; application connection pool misconfigured or saturated. | `SET GLOBAL max_connections = 5000;` and execute `SHOW PROCESSLIST;` to identify and terminate orphaned client connections. | Configure connection pool timeouts (`maxIdleTime`, `testOnBorrow`); ensure microservices close connections cleanly. |
| `Wait schema change finish timeout` | Table alter operation blocked by active, high-volume ingestion streams. | Check alter status: `SHOW ALTER TABLE COLUMN;` Cancel blocking job: `CANCEL ALTER TABLE COLUMN FROM tbl;` | Run schema evolution during low-traffic maintenance windows; tune `lake_enable_schema_change_optimize = true`. |
| `Internal Error: VExprContext evaluate failed` | Cast expression error (e.g., malformed JSON parsing or invalid cast to non-nullable type). | `SET send_clear_stats_cache = true;` identify problematic row data using `CAST(col AS target_type)`. | Update schema to make destination column `NULLABLE`; implement strict data validation in upstream pipelines. |
| `Failed to commit txn: transaction already aborted` | Ingestion pipeline transaction timed out before reaching write completion. | In stream load invocation, increase the timeout parameter: `-H "timeout: 3600"` | Check BE write bandwidth; increase `write_buffer_size` and IO thread counts; balance cluster storage across disks. |
| `Tablet lost quorum, alive replicas: 1/3` | Two out of three BE storage nodes dropped offline simultaneously, dropping below write quorum. | If nodes are unrecoverable: `ADMIN SET REPLICA STATUS` to force surviving replica active, then lower required quorum. | Ensure proper anti-affinity rules in Kubernetes or deploy physical nodes across separated, distinct power racks. |

---

## 6. End-to-End Systemd Production Service Files

Standardize host configurations by managing Doris FE and BE processes via `systemd`.

### Frontend Service File (`/etc/systemd/system/doris-fe.service`)
```ini
[Unit]
Description=Apache Doris Frontend (FE)
After=network.target remote-fs.target

[Service]
Type=forking
User=doris
Group=doris
LimitNOFILE=655360
LimitNPROC=655360
LimitMEMLOCK=infinity
Environment="JAVA_HOME=/usr/lib/jvm/java-17-openjdk"
ExecStart=/opt/apache-doris/fe/bin/start_fe.sh --daemon
ExecStop=/opt/apache-doris/fe/bin/stop_fe.sh
Restart=on-failure
RestartSec=10s
TimeoutSec=300

[Install]
WantedBy=multi-user.target
```

### Backend Service File (`/etc/systemd/system/doris-be.service`)
```ini
[Unit]
Description=Apache Doris Backend (BE)
After=network.target remote-fs.target

[Service]
Type=forking
User=doris
Group=doris
LimitNOFILE=655360
LimitNPROC=655360
LimitMEMLOCK=infinity
LimitCORE=infinity
TasksMax=infinity
ExecStart=/opt/apache-doris/be/bin/start_be.sh --daemon
ExecStop=/opt/apache-doris/be/bin/stop_be.sh
Restart=on-failure
RestartSec=10s
TimeoutSec=300

[Install]
WantedBy=multi-user.target
```

### Reload and Enable Services
```bash
sudo systemctl daemon-reload
sudo systemctl enable --now doris-fe
sudo systemctl enable --now doris-be

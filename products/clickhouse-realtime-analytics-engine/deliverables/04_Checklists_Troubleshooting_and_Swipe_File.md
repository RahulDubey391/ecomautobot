# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

This module is an exhaustive technical reference containing production-tested audit matrices, real-time diagnostic queries, emergency incident runbooks, and query optimization transformations. It is engineered for ClickHouse operators, data infrastructure engineers, and site reliability teams managing mission-critical analytical clusters.

---

## 1. Production Readiness & Architectural Health Audit Rubric

Use this objective rubric to evaluate clusters before deploying to production or after executing infrastructure migrations. Grade each item from 0 to 3:
* **0 (Deficient):** Absent or violates minimum operating baseline; guaranteed production instability.
* **1 (Sub-standard):** Ad-hoc configuration; functions under low load but lacks resilience or scaling guarantees.
* **2 (Acceptable):** Meets standard production criteria; minor operational overhead under peak burst loads.
* **3 (Engineered):** Fully automated, optimized for maximum hardware efficiency, deterministic failure modes.

### 1.1 The Comprehensive Scoring Matrix

| Domain | Audit Vector | Scoring Criteria (0–3) | Target Baseline (Score 3) |
| :--- | :--- | :--- | :--- |
| **OS / Kernel** | Transparent Huge Pages (THP) | **0:** Enabled (`always`)<br>**1:** Set to `madvise`<br>**3:** Completely disabled via sysfs/systemd | `never` in `/sys/kernel/mm/transparent_hugepage/enabled` |
| **OS / Kernel** | Disk Scheduler & IO Queue | **0:** Default `mq-deadline`/`bfq` on NVMe<br>**1:** Unset IO depth<br>**3:** `none` (NVMe) or `kyber`, `read_ahead_kb=0` | `none` for local NVMe; zero readahead overhead |
| **OS / Kernel** | Memory Overcommit & Swappiness | **0:** `vm.swappiness=60`, overcommit default<br>**2:** `vm.swappiness=1`<br>**3:** `vm.swappiness=0`, `vm.overcommit_memory=0` | Swapping fully suppressed; predictable OOM behavior |
| **Storage Engine** | Storage Disks & Volume Hierarchy | **0:** Single mount without JBOD/tiered policies<br>**2:** S3 backed cold tier with hardcoded creds<br>**3:** Tiered JBOD fast NVMe + IAM-based Object Storage | Automated TTL offloading; `move_factor > 0.1` |
| **Storage Engine** | Partition Sizing Strategy | **0:** Partitioned by hour or low-cardinality enum<br>**1:** > 10,000 total parts per node<br>**3:** Partitioned by month/week; < 1,000 parts per node | Monthly/Weekly key yielding 100MB–10GB compressed parts |
| **Data Ingestion** | Batch Dimensions & Micro-batching | **0:** Individual `INSERT` statements per event<br>**1:** Buffer table without memory caps<br>**3:** Client-side micro-batches $\ge$ 10,000 rows or Kafka Engine | Native batches of 50k–100k rows; Kafka batch timeouts $\ge 500\text{ms}$ |
| **Replication** | Keeper Topology & Coordination | **0:** Single ZooKeeper instance<br>**1:** Shared external ZK cluster under heavy write load<br>**3:** Dedicated 3-node ClickHouse Keeper quorum | Dedicated RAFT quorum; SSD/NVMe backed keeper logs |
| **Resource Limits** | Query & Memory Governance | **0:** Default global profiles (unbounded memory)<br>**1:** `max_memory_usage` set without disk spilling<br>**3:** Tiered user profiles + spilling to disk configured | `max_bytes_before_external_group_by` active; soft limits |

---

### 1.2 Automated Linux OS & Hardware Validation Script

Save this script as `/usr/local/bin/ch-preflight-audit.sh`, make it executable (`chmod +x`), and run it across all candidate ClickHouse nodes:

```bash
#!/usr/bin/env bash
set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
NC='\033[0m'

echo "====================================================================="
echo "       ClickHouse Production Readiness Host Audit Script             "
echo "====================================================================="

# 1. THP Status
THP_FILE="/sys/kernel/mm/transparent_hugepage/enabled"
if [ -f "$THP_FILE" ]; then
    if grep -q "\[never\]" "$THP_FILE"; then
        echo -e "[${GREEN}PASS${NC}] THP is completely disabled."
    else
        echo -e "[${RED}FAIL${NC}] THP is active: $(cat $THP_FILE). Set to 'never'."
    fi
else
    echo -e "[${YELLOW}WARN${NC}] Unable to locate $THP_FILE."
fi

# 2. Virtual Memory Swappiness
SWAPPINESS=$(sysctl -n vm.swappiness)
if [ "$SWAPPINESS" -le 1 ]; then
    echo -e "[${GREEN}PASS${NC}] vm.swappiness is set to $SWAPPINESS."
else
    echo -e "[${RED}FAIL${NC}] vm.swappiness is $SWAPPINESS. Must be 0 or 1."
fi

# 3. Network Connection Tracking & Somaxconn
SOMAXCONN=$(sysctl -n net.core.somaxconn)
if [ "$SOMAXCONN" -ge 4096 ]; then
    echo -e "[${GREEN}PASS${NC}] net.core.somaxconn is adequate ($SOMAXCONN)."
else
    echo -e "[${RED}FAIL${NC}] net.core.somaxconn is $SOMAXCONN. Elevate to 4096 or 65535."
fi

# 4. Storage Disk Schedulers
for nvme in $(ls -d /sys/block/nvme* 2>/dev/null || true); do
    SCHEDULER=$(cat "${nvme}/queue/scheduler")
    DEV=$(basename "$nvme")
    if echo "$SCHEDULER" | grep -q "\[none\]"; then
        echo -e "[${GREEN}PASS${NC}] Device $DEV uses 'none' I/O scheduler."
    else
        echo -e "[${YELLOW}WARN${NC}] Device $DEV uses: $SCHEDULER. Set to 'none' for NVMe."
    fi
done

# 5. File Descriptor Limits
MAX_FDS=$(ulimit -n)
if [ "$MAX_FDS" -ge 262144 ]; then
    echo -e "[${GREEN}PASS${NC}] Max open files ($MAX_FDS) is adequate."
else
    echo -e "[${RED}FAIL${NC}] Max open files ($MAX_FDS) is unsafe. Configure nofile >= 262144."
fi

# 6. Disk Space Check on ClickHouse Data Path
CH_DATA_DIR="/var/lib/clickhouse"
if [ -d "$CH_DATA_DIR" ]; then
    AVAIL_PCT=$(df "$CH_DATA_DIR" | awk 'NR==2 {print 100 - $5}' | tr -d '%')
    if [ "$AVAIL_PCT" -gt 20 ]; then
        echo -e "[${GREEN}PASS${NC}] $CH_DATA_DIR has sufficient headroom (${AVAIL_PCT}% free)."
    else
        echo -e "[${RED}FAIL${NC}] $CH_DATA_DIR disk space critically low (${AVAIL_PCT}% free)."
    fi
fi
echo "====================================================================="
```

---

## 2. Parts-Per-Partition & Merge Lifecycle Diagnostics

ClickHouse scales write throughput by deferring sorting and deduplication to background merge processes. A breakdown in merge concurrency directly results in the critical error: `DB::Exception: Too many parts in all data parts in table (N > 300)`.

```
Write Batch ---> Staged Memory Buffer ---> Immutable Part Written to Disk
                                                    │
                                                    ▼
 [Part: 202401_1_1_0]   [Part: 202401_2_2_0]   [Part: 202401_3_3_0]
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 ▼
                     Background Merge Process
                                 │
                                 ▼
             Optimized Consolidated Part: [202401_1_3_1]
```

### 2.1 The Master Parts Health Monitor

Execute this query to identify tables that are dangerously close to hitting the part threshold. Any partition exceeding **150 parts** requires immediate intervention.

```sql
SELECT
    database,
    table,
    partition_id,
    count() AS active_parts_count,
    sum(rows) AS total_rows,
    formatReadableSize(sum(bytes_on_disk)) AS total_size_disk,
    round(sum(bytes_on_disk) / sum(rows), 2) AS avg_bytes_per_row,
    min(modification_time) AS oldest_part_time,
    max(modification_time) AS newest_part_time,
    max(level) AS max_tree_level
FROM system.parts
WHERE active = 1
GROUP BY database, table, partition_id
HAVING count() > 50
ORDER BY active_parts_count DESC
FORMAT PrettyCompact;
```

---

### 2.2 Active Merge Velocity and Progress

Inspect merge resource consumption and estimate time to merge completion when debugging slow storage tiers or throttled CPU threads.

```sql
SELECT
    database,
    table,
    elapsed,
    round(progress, 4) * 100 AS progress_pct,
    num_parts AS source_parts,
    formatReadableSize(total_size_bytes_compressed) AS unmerged_size,
    formatReadableSize(bytes_written_uncompressed) AS written_uncompressed,
    round(bytes_read_uncompressed / elapsed / 1024 / 1024, 2) AS read_mb_per_sec,
    round(bytes_written_uncompressed / elapsed / 1024 / 1024, 2) AS write_mb_per_sec,
    memory_usage,
    thread_id
FROM system.merges
ORDER BY elapsed DESC
FORMAT PrettyCompact;
```

---

### 2.3 Mutation Backlog and Stalled Alter Detection

Mutations rewrite complete data parts. A buildup of mutations directly starves regular compaction merges, causing parts counts to explode.

```sql
SELECT
    database,
    table,
    mutation_id,
    command,
    create_time,
    parts_to_do,
    is_done,
    latest_fail_reason,
    latest_fail_time
FROM system.mutations
WHERE is_done = 0
ORDER BY create_time ASC
FORMAT Vertical;
```

---

### 2.4 Diagnostic Runbook: Resolving "Too many parts in all data parts in table"

When mutations or client micro-batching trigger `Code: 252, DB::Exception: Too many parts in all data parts in table`:

#### Step 1: Pinpoint the Offending Partition
```sql
SELECT
    table,
    partition_id,
    count() AS parts
FROM system.parts
WHERE active AND database = 'analytics'
GROUP BY table, partition_id
ORDER BY parts DESC
LIMIT 5;
```

#### Step 2: Temporarily Lift the Part Cap
If emergency ingestion must continue while you merge down existing parts, raise the merge engine thresholds via dynamic runtime changes (or via `/etc/clickhouse-server/config.d/merge_tuning.xml`):

```xml
<clickhouse>
    <merge_tree>
        <parts_to_throw_insert>600</parts_to_throw_insert>
        <parts_to_delay_insert>300</parts_to_delay_insert>
        <max_delay_to_insert>2</max_delay_to_insert>
    </merge_tree>
</clickhouse>
```

#### Step 3: Force Targeted Partition Compaction
Force an optimization pass *specifically* on the saturated partition. **Never** execute an unbounded `OPTIMIZE TABLE xyz FINAL` on a large table, as it forces a global multi-way merge that will saturate your disk I/O.

```sql
-- Force merge only the problematic partition identified in Step 1
OPTIMIZE TABLE analytics.events_stream PARTITION ID '202403' FINAL;
```

#### Step 4: Validate Ingestion Stream Batch Sizes
Ensure client micro-batching matches ClickHouse's structural design:
* Minimum: 10,000 rows per insert block.
* Preferred: 50,000 to 100,000 rows per insert block.
* Ingestion Interval: No faster than once every 1 to 2 seconds per table per thread.

---

## 3. Memory Limit (`max_memory_usage`) Troubleshooting Runbook

Analytical queries frequently process tens of millions of wide records. ClickHouse defaults to terminating queries when memory allocation violates configured ceilings (`Code: 241. DB::Exception: Memory limit (for query) exceeded`).

```
                    Query Allocation Request
                              │
                              ▼
                 Is Memory > max_memory_usage?
                              │
             ┌────────────────┴────────────────┐
             │ YES                             │ NO
             ▼                                 ▼
 Is Spill-to-Disk Enabled?                Allocate RAM
             │
      ┌──────┴──────┐
      │ YES         │ NO
      ▼             ▼
Spill to Disk   THROW Code 241: DB::Exception
 (External Ops) (Memory Limit Exceeded)
```

### 3.1 Post-Mortem: Trace Memory Culprits from `system.query_log`

When a query is killed by the memory tracker, inspect its exact allocation trajectory, thread count, and peak memory usage:

```sql
SELECT
    event_time,
    user,
    query_id,
    elapsed,
    formatReadableSize(memory_usage) AS peak_memory,
    formatReadableSize(read_bytes) AS input_data_read,
    read_rows,
    result_rows,
    exception_code,
    substring(query, 1, 300) AS truncated_query
FROM system.query_log
WHERE event_time >= now() - INTERVAL 6 HOUR
  AND type = 'ExceptionWhileProcessing'
  AND exception_code = 241
ORDER BY event_time DESC
LIMIT 10
FORMAT Vertical;
```

---

### 3.2 Isolate Query Memory Allocations in Real-Time

Run this query when system alerts report high resident memory (`RES`) on a ClickHouse node:

```sql
SELECT
    query_id,
    user,
    elapsed,
    formatReadableSize(memory_usage) AS current_memory_allocated,
    formatReadableSize(peak_memory_usage) AS historical_peak,
    thread_ids,
    query
FROM system.processes
ORDER BY memory_usage DESC
LIMIT 5
FORMAT Vertical;
```

---

### 3.3 Dynamic Production Mitigation Strategy

To execute aggregation and sorting queries that exceed available physical RAM, apply these dynamic session settings to spill temporary buffers to disk.

#### Session Profile for High-Cardinality Aggregations & Sorts:
```sql
SET max_memory_usage = 64424509440; -- 60 GiB hard limit per query

-- Enable external aggregation when state exceeds 32 GiB
SET max_bytes_before_external_group_by = 34359738368;

-- Enable external sorting when sort buffer exceeds 16 GiB
SET max_bytes_before_external_sort = 17179869184;

-- Throttle read threads to reduce concurrent state allocations
SET max_threads = 16;

-- Constrain memory tracking to physical memory, bypassing synthetic caps
SET memory_overcommit_ratio_denominator = 1073741824;
```

#### Production Configuration Template (`/etc/clickhouse-server/users.d/heavy_queries.xml`):
```xml
<clickhouse>
    <profiles>
        <heavy_analytics>
            <max_memory_usage>68719476736</max_memory_usage>
            <max_bytes_before_external_group_by>34359738368</max_bytes_before_external_group_by>
            <max_bytes_before_external_sort>17179869184</max_bytes_before_external_sort>
            <spill_mode>parallel</spill_mode>
            <tmp_path>/var/lib/clickhouse/tmp/</tmp_path>
            <max_threads>16</max_threads>
        </heavy_analytics>
    </profiles>
</clickhouse>
```

---

### 3.4 OS-Level Linux OOM-Killer Triage Matrix

If the ClickHouse process (`clickhouse-server`) is terminated abruptly without logging an exception to `system.query_log`, the Linux Out-Of-Memory (OOM) killer likely intervened.

```bash
# Verify OS OOM-Killer activity
dmesg -T | grep -E -i -C 3 'killed process.*clickhouse-serv'
```

#### Remediation Procedures:

1. **Calculate Safe Process Ceilings:** Set ClickHouse server limits to 90% of total system RAM in `/etc/clickhouse-server/config.d/memory_limits.xml`:
```xml
<clickhouse>
    <!-- On a 128GB RAM dedicated instance, cap at 115GB -->
    <max_server_memory_usage>123480309760</max_server_memory_usage>
</clickhouse>
```

2. **Adjust Linux Out-Of-Memory Priority:** Ensure the host prioritizes background processes over `clickhouse-server` in the event of memory starvation:
```bash
pgrep -f clickhouse-server | while read pid; do
    echo -1000 > /proc/${pid}/oom_score_adj
done
```

---

## 4. Query Optimization Swipe File & Anti-Pattern Catalog

Transform resource-heavy queries into sub-second vector sweeps using these battle-tested schema and query rewrite templates.

---

### 4.1 Anti-Pattern 1: Unbounded Primary Key Scan vs. Prefix Alignment

* **The Trap:** Querying unindexed dimensions triggers a full-table disk scan, bypassing the sparse primary index entirely.
* **Root Cause:** ClickHouse organizes physical marks based purely on the defined `ORDER BY (tenant_id, event_type, created_at)`. Querying `WHERE event_type = 'LOGIN'` without passing `tenant_id` prevents index skipping.

```
Table Index Tuple: (tenant_id, event_type, created_at)

[Query 1]: WHERE event_type = 'LOGIN'
           ───► Cannot skip marks! Full Scan required.

[Query 2]: WHERE tenant_id = 42 AND event_type = 'LOGIN'
           ───► Granules identified via primary index prefix. Only relevant marks read.
```

#### Inefficient Query:
```sql
-- Scans every part completely because tenant_id is omitted
SELECT
    count(),
    uniqExact(user_id)
FROM analytics.cluster_events
WHERE event_type = 'CHECKOUT_COMPLETED'
  AND created_at >= '2024-03-01 00:00:00';
```

#### Production-Optimized Transformation:
```sql
-- Option A: Explicit tenant scanning via index hint
SELECT
    count(),
    uniqExact(user_id)
FROM analytics.cluster_events
WHERE tenant_id IN (SELECT DISTINCT tenant_id FROM analytics.cluster_events)
  AND event_type = 'CHECKOUT_COMPLETED'
  AND created_at >= '2024-03-01 00:00:00'
SETTINGS force_primary_key = 1;

-- Option B: Materialized Inverted Index Projection
ALTER TABLE analytics.cluster_events
ADD PROJECTION prj_event_type_lookup (
    SELECT *
    ORDER BY event_type, created_at
);

ALTER TABLE analytics.cluster_events
MATERIALIZE PROJECTION prj_event_type_lookup;
```

---

### 4.2 Anti-Pattern 2: The `FINAL` Deduplication Bottleneck

* **The Trap:** Issuing `SELECT ... FROM table FINAL` across billions of records to merge rows on the fly.
* **Root Cause:** `FINAL` forces an inline single-threaded merge sort across multiple parts within each granule, which spikes read latencies from milliseconds to tens of seconds.

#### Inefficient Query:
```sql
SELECT
    user_id,
    status,
    updated_at
FROM analytics.user_states FINAL
WHERE tenant_id = 902
  AND status = 'SUSPENDED';
```

#### Production-Optimized Transformation:
Replace expensive on-the-fly row merges with state aggregation primitives using the `argMax` state tracking engine:

```sql
SELECT
    user_id,
    argMax(status, updated_at) AS current_status,
    max(updated_at) AS last_updated
FROM analytics.user_states
WHERE tenant_id = 902
GROUP BY user_id
HAVING current_status = 'SUSPENDED';
```

---

### 4.3 Anti-Pattern 3: Distributed Cross-Join Amplification

* **The Trap:** Joining two large distributed tables using standard ANSI SQL `JOIN` semantics.
* **Root Cause:** Standard distributed joins trigger an $N \times N$ network cartesian product where every node broadcasts its right-hand table across the entire cluster.

#### Inefficient Query:
```sql
-- Fires an N x N network broadcast storm across every shard
SELECT
    ev.event_id,
    ev.user_id,
    usr.email,
    usr.tier
FROM distributed_events AS ev
LEFT JOIN distributed_users AS usr
  ON ev.user_id = usr.user_id
WHERE ev.event_date = today();
```

#### Production-Optimized Transformation:
Convert the right-hand dimension to a local dictionary or use ClickHouse's internal network orchestration with `GLOBAL JOIN`:

```sql
-- Solution A: Use GLOBAL JOIN to serialize the right-hand table only once to orchestrator
SELECT
    ev.event_id,
    ev.user_id,
    usr.email,
    usr.tier
FROM distributed_events AS ev
GLOBAL LEFT JOIN (
    SELECT user_id, email, tier 
    FROM distributed_users 
    WHERE active = 1
) AS usr ON ev.user_id = usr.user_id
WHERE ev.event_date = today();

-- Solution B: Use High-Performance In-Memory Dictionary (Sub-microsecond local lookups)
SELECT
    event_id,
    user_id,
    dictGet('analytics.dict_users', 'email', tuple(user_id)) AS email,
    dictGet('analytics.dict_users', 'tier', tuple(user_id)) AS tier
FROM distributed_events
WHERE event_date = today();
```

---

### 4.4 Anti-Pattern 4: High-Cardinality `uniqExact` Memory Explosions

* **The Trap:** Running `uniqExact()` (equivalent to `COUNT(DISTINCT)`) across high-cardinality values like UUIDs, IP addresses, or tracking tokens.
* **Root Cause:** `uniqExact` builds full in-memory hash sets using deterministic row allocation, which quickly triggers `max_memory_usage` exceptions.

#### Inefficient Query:
```sql
SELECT
    account_id,
    uniqExact(session_tracking_uuid) AS unique_visitors
FROM analytics.web_traffic
WHERE event_date >= today() - 7
GROUP BY account_id;
```

#### Production-Optimized Transformation:
Use HyperLogLog approximations via `uniqCombined64` (producing $\le 0.5\%$ error while using a fraction of the RAM) or run state pre-aggregation pipelines:

```sql
-- Direct query substitution: 98% reduction in peak RAM, sub-second execution
SELECT
    account_id,
    uniqCombined64(session_tracking_uuid) AS unique_visitors
FROM analytics.web_traffic
WHERE event_date >= today() - 7
GROUP BY account_id;

-- Architecture Substitution: Pre-aggregate HyperLogLog States in a Materialized View
-- Base definition:
-- uniqCombined64State(session_tracking_uuid) AS hll_state
-- Query:
SELECT
    account_id,
    uniqCombined64Merge(hll_state) AS unique_visitors
FROM analytics.mv_daily_unique_visitors
WHERE event_date >= today() - 7
GROUP BY account_id;
```

---

## 5. Emergency Production Incident Playbooks

Detailed, step-by-step technical playbooks for high-severity production incidents.

---

### Playbook A: Read-Only Replicas & ZooKeeper / Keeper Session Expiry

#### Incident Symptoms
* Write queries fail with: `DB::Exception: Table is in readonly mode (Code: 242)`.
* Server logs display: `ZooKeeper session has expired` or `Coordination::Exception: Session expired`.

#### Immediate Diagnostic Checklist

```bash
# 1. Inspect keeper cluster status
echo "mntr" | nc 127.0.0.1 9181 | grep -E "(zk_version|zk_avg_latency|zk_outstanding_requests)"

# 2. Check ClickHouse server error log for sync drops
tail -n 100 /var/log/clickhouse-server/clickhouse-server.err.log | grep -E -i "(Coordination|ZooKeeper)"
```

#### Step-by-Step Restoration Procedure

##### Step 1: Query the Internal Replica State
Identify whether the failure is global or isolated to local data nodes:

```sql
SELECT
    database,
    table,
    is_readonly,
    is_session_expired,
    absolute_delay,
    zookeeper_path
FROM system.replicas
WHERE is_readonly = 1
FORMAT Vertical;
```

##### Step 2: Systemically Reload Communication Pipes
Force ClickHouse to drop stale socket descriptors and re-negotiate coordination sessions without restarting the database daemon:

```sql
-- Execute globally across every node reporting read-only status
SYSTEM RESTART REPLICAS;
```

##### Step 3: Inspect for Zombie Sessions on Dedicated Keepers
If the replicas remain locked in read-only mode, check the Keeper node logs for connection leaks or continuous snapshot serialization failures:

```bash
# Verify connection counts per ClickHouse node
netstat -anp | grep :9181 | grep ESTABLISHED | awk '{print $5}' | cut -d: -f1 | sort | uniq -c | sort -nr
```

##### Step 4: Fallback Emergency Table Restart
If an individual table is wedged in an un-synced state, detach and re-attach it to reload its local sync state:

```sql
DETACH TABLE analytics.events_stream_shard_01;
ATTACH TABLE analytics.events_stream_shard_01;
```

---

### Playbook B: Disk Full on Hot Tier (`jbod`/`default`)

#### Incident Symptoms
* Server logs display: `DB::Exception: No free space on disk 'default' (Code: 243)`.
* Disk storage alerts trigger at $> 95\%$ capacity on the root partition or NVMe mount point.
* Merge engines fail, halting parts consolidation.

#### Step-by-Step Restoration Procedure

##### Step 1: Identify the Heaviest Data Parts on the Exhausted Disk
Locate which tables and individual partitions are driving the capacity spike:

```sql
SELECT
    database,
    table,
    partition,
    formatReadableSize(sum(bytes_on_disk)) AS size_consumed,
    count() AS parts
FROM system.parts
WHERE active = 1 AND disk_name = 'default'
GROUP BY database, table, partition
ORDER BY sum(bytes_on_disk) DESC
LIMIT 10;
```

##### Step 2: Force Immediate Partition Eviction to Cold/S3 Tier
If a multi-volume tiered storage lifecycle policy is defined (e.g., NVMe moving to Object Storage), force partition offloading immediately:

```sql
-- Move a high-volume partition directly to cold storage
ALTER TABLE analytics.events_stream 
MOVE PARTITION ID '202401' TO DISK 's3_cold';
```

##### Step 3: Execute Emergency Partition Detachment
If an offload disk is not configured and the partition must be cleared to keep the instance operational, **detach** the oldest partition. This unlinks the files from the active parts lifecycle without dropping the underlying data.

```sql
-- Move data parts out of the live engine view into /detached/ folder
ALTER TABLE analytics.events_stream 
DETACH PARTITION ID '202310';
```

##### Step 4: Drop Non-Critical Partitions Permanently
If host stability requires freeing up storage immediately, drop intermediate staging tables, dead materialized views, or historical raw data:

```sql
-- Immediately unlinks and removes bits from physical block storage
ALTER TABLE staging.raw_kafka_logs 
DROP PARTITION ID '20240201';
```

##### Step 5: Clean Up Orphaned or Broken Parts
Clear out orphaned directories, lingering mutation artifacts, or stale dropped data parts from storage:

```sql
-- Force ClickHouse to immediately clean up dropped objects
SYSTEM DROP REPLICA 'node-01'; -- Only if cleaning failed nodes
SYSTEM FLUSH LOGS;
```

```bash
# Check the ClickHouse detached store for safe manual eviction
cd /var/lib/clickhouse/data/analytics/events_stream/detached/
# Ensure parts within are confirmed non-recoverable before deleting
ls -lh
```

---

## 6. Real-Time Cluster Diagnostic Dashboard

Deploy this single script to retrieve an immediate health summary of an active ClickHouse node. It audits memory, merge pipelines, replication queues, and storage pressure in a single execution.

Save this script as `/usr/local/bin/ch-status`:

```bash
#!/usr/bin/env bash
# Production ClickHouse Status Overview Dashboard
set -e

CLICKHOUSE_CLIENT=$(command -v clickhouse-client || echo "/usr/bin/clickhouse-client")

echo "=== System Connections & Running Workloads ==="
$CLICKHOUSE_CLIENT --query "
SELECT
    count() AS total_running_queries,
    max(elapsed) AS longest_running_seconds,
    formatReadableSize(sum(memory_usage)) AS current_memory_allocated
FROM system.processes;
" --format PrettyCompact

echo "=== Storage Disks Health ==="
$CLICKHOUSE_CLIENT --query "
SELECT
    name,
    path,
    formatReadableSize(free_space) AS free,
    formatReadableSize(total_space) AS total,
    round((free_space / total_space) * 100, 2) AS free_pct
FROM system.disks;
" --

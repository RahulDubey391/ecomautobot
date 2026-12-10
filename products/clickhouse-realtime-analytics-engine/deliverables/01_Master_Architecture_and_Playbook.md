# Module 1: Complete Architecture & Core Playbook

This module establishes the foundational blueprint for a sub-second, petabyte-scale ClickHouse deployment. It covers end-to-end topological design, internal storage engine mechanics, index layout optimization, partition lifecycle governance, and an enterprise multi-tier storage implementation connecting local NVMe flash to Amazon S3.

---

## 1. System Architecture Overview

The ClickHouse real-time analytics pipeline decouples write ingest paths, analytical query processing, and persistent storage states. At production scale, ingest streams must decouple write backpressure from analytical query concurrency while tiering data across hot and cold storage volumes.

### End-to-End Architectural Topology

```mermaid
flowchart TD
    subgraph Ingestion Layer
        K[Kafka Ingestion Cluster / Event Sources] -->|Micro-batches / Native Protocol| V[Vector / Data Pipeline Ingest Routers]
    end

    subgraph ClickHouse Compute & Storage Nodes
        V -->|Round Robin / Chk-Hash| CH1[ClickHouse Node 01\nReplica A]
        V -->|Round Robin / Chk-Hash| CH2[ClickHouse Node 02\nReplica B]
        V -->|Round Robin / Chk-Hash| CH3[ClickHouse Node 03\nReplica C]

        CH1 <-->|Metadata Coordination\nDDL Log & Mutexes| KPR[ClickHouse Keeper Cluster\n3-Node Quorum RAFT]
        CH2 <-->|Metadata Coordination\nDDL Log & Mutexes| KPR
        CH3 <-->|Metadata Coordination\nDDL Log & Mutexes| KPR

        CH1 <-->|Distributed DDL & Data Sync| CH2
        CH2 <-->|Distributed DDL & Data Sync| CH3
    end

    subgraph Tiered Storage Subsystem
        CH1 -->|Hot Tier: < 7 Days| NVME1[(Local NVMe Storage\nHigh IOPS / XFS)]
        CH2 -->|Hot Tier: < 7 Days| NVME2[(Local NVMe Storage\nHigh IOPS / XFS)]
        CH3 -->|Hot Tier: < 7 Days| NVME3[(Local NVMe Storage\nHigh IOPS / XFS)]

        CH1 -->|Cold Tier: Background Eviction| S3[(Amazon S3 / GCS\nObject Storage Lakehouse)]
        CH2 -->|Cold Tier: Background Eviction| S3
        CH3 -->|Cold Tier: Background Eviction| S3
    end

    subgraph Consumer Analytics Layer
        BI[BI Visualizations / APIs] -->|HTTP / Native Client 9000| LB[Internal Load Balancer]
        LB --> CH1
        LB --> CH2
        LB --> CH3
    end
```

### Node Topologies: Keeper, Sharding, and Replication

To guarantee linear horizontal scalability without single points of failure (SPOF), production deployments isolate coordination from query processing:

1. **Coordination Engine (ClickHouse Keeper vs. Apache ZooKeeper):** Run a dedicated, 3-node ClickHouse Keeper quorum off-box on independent, lower-specification nodes (e.g., 4 vCPU, 8 GB RAM, dedicated NVMe disks for WAL logs). ClickHouse Keeper uses the Raft consensus algorithm, avoids JVM garbage-collection pauses, and directly processes metadata synchronization for `ReplicatedMergeTree` operations.
2. **Replication Strategy:** Use `ReplicatedMergeTree` with a replication factor of 2 or 3 (`rf=2` or `rf=3`). Never use external master-replica replication layers; ClickHouse replication operates at the physical data part level across nodes coordinated via Keeper.
3. **Sharding Strategy:** Implement a multi-shard topology only when query concurrency or dataset volume exceeds the compute and memory boundaries of a single replica pair (typically > 15–20 TB active dataset per node or > 50,000 ingest rows/second sustained per core). Use the `Distributed` table engine strictly as an abstraction for queries; inserts must be pushed directly to underlying tables on explicit nodes using a deterministic load balancer or upstream router key.

---

## 2. MergeTree Engine Family & ReplacingMergeTree Mechanics

The `MergeTree` family sits at the core of ClickHouse analytical throughput. The engine relies on an append-only, Log-Structured Merge (LSM) architectural design.

### Data Part Lifecycles

1. **Write Phase:** Every batch insert creates a new immutable data part containing data files (`.bin`), primary index markers (`.mrk2`), and primary indices (`.idx`).
2. **Merge Phase:** ClickHouse executes background threads governed by dynamic heuristics to merge small parts into larger, sorted parts. 
3. **State Transitions:**
   - **Active:** Parts currently read by query threads.
   - **Outdated:** Parts that have been merged into a newer, larger part. They remain in the filesystem for a configurable cooldown window (`old_parts_lifetime`, defaults to 8 minutes) to service queries executing against the older state.
   - **Deleting:** Parts queued for absolute physical unlink via OS filesystem calls.

### ReplacingMergeTree Deep Dive

`ReplacingMergeTree` removes duplicate rows based on identical sorting key (`ORDER BY`) values. However, **deduplication is eventually consistent**: duplicates are only pruned during opportunistic background merges.

#### The Role of Version and Soft-Delete Flags

To prevent obsolete records from resurrecting when rows arrive out-of-order, specify an explicit version column (e.g., `updated_at_us UInt64`). The engine keeps only the entry with the highest version integer. If versions match, the engine keeps the row with the latest physical ingest time.

Soft deletes require a 1-bit integer flag (`is_deleted UInt8`). When querying, filter out soft-deleted entries or combine `is_deleted` with an expression-based engine variant.

#### Query Strategies: `FINAL` vs. `argMax()` vs. Aggregation

| Strategy | Syntax Example | Query Latency | Memory Overhead | Best Use Case |
| :--- | :--- | :--- | :--- | :--- |
| **`FINAL` Optimization** | `SELECT * FROM events FINAL WHERE tenant_id = 42` | High (CPU bound) | High (Single-thread fallback if legacy) | Real-time dashboards needing absolute consistency; Point-lookups. |
| **Parallel `FINAL` (Modern)** | `SELECT * FROM events FINAL SETTINGS max_final_threads = 8` | Medium | Medium-High | Analytic scans requiring up-to-the-millisecond deduplication. |
| **`argMax()` Aggregation** | `SELECT user_id, argMax(state, updated_at) FROM events GROUP BY user_id` | Low | Moderate | Large aggregations across high-cardinality entities. |
| **Pre-Filtered Scans** | `SELECT * FROM events WHERE (user_id, updated_at) IN (...)` | Very Low | Low | Specific high-priority lookups with known primary dimensions. |

#### Complete DDL: Production ReplicatedReplacingMergeTree

```sql
CREATE DATABASE IF NOT EXISTS telemetry_core;

CREATE TABLE telemetry_core.device_events_local ON CLUSTER production_cluster
(
    tenant_id UInt32,
    device_id UUID,
    event_timestamp DateTime64(6, 'UTC'),
    event_type LowCardinality(String),
    payload String CODEC(ZSTD(3)),
    version UInt64,
    is_deleted UInt8 DEFAULT 0
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/telemetry_core/device_events_local',
    '{replica}',
    version,
    is_deleted
)
PARTITION BY toYYYYMM(event_timestamp)
PRIMARY KEY (tenant_id, device_id)
ORDER BY (tenant_id, device_id, event_timestamp)
SETTINGS
    index_granularity = 8192,
    clean_deleted_rows = 'Always',
    ttl_only_drop_parts = 1;
```

---

## 3. Primary Key & Sorting Key (`ORDER BY`) Engineering

ClickHouse does not use traditional B-Trees. It constructs a sparse primary index derived directly from the physical column order established in the `ORDER BY` clause.

### Sparse Index Mechanics

- **Marks and Granules:** ClickHouse divides contiguous sorted rows into *granules* (defined by `index_granularity`, standard value: `8192` rows).
- **Primary Index File (`.idx`):** Contains the extracted boundary values from every 8192nd row. This file is loaded directly into RAM.
- **Mark Files (`.mrk2`):** Act as pointer translation layers. They map every mark index entry in RAM to exact compressed and uncompressed byte-offsets inside the physical `.bin` column files on disk.

```
Table: 24,576 Rows Total (3 Granules of 8192 Rows)

Primary Index (.idx) in RAM:
Mark 0 (Row 0):      tenant_id=100, device_id='0000-...'
Mark 1 (Row 8192):   tenant_id=100, device_id='08fa-...'
Mark 2 (Row 16384):  tenant_id=200, device_id='0012-...'
       │                    │                    │
       ▼                    ▼                    ▼
Mark Files (.mrk2) on Disk (Compressed / Uncompressed Offsets):
[Part_0.mrk2: Byte Offsets: Block 0, Mark 0] ──────► [Part_0.bin: Compressed Block]
[Part_0.mrk2: Byte Offsets: Block 1, Mark 1] ──────► [Part_0.bin: Compressed Block]
[Part_0.mrk2: Byte Offsets: Block 2, Mark 2] ──────► [Part_0.bin: Compressed Block]
```

### `PRIMARY KEY` vs. `ORDER BY`

- The `ORDER BY` clause defines the physical sorting sequence of row values written inside the `.bin` column files.
- The `PRIMARY KEY` defines which specific prefix of the `ORDER BY` columns gets indexed in the `.idx` file.
- If unspecified, `PRIMARY KEY` defaults identically to `ORDER BY`. Decouple them only when you want rows ordered by additional columns for compression or merge purposes without inflating the in-memory sparse index footprint:

```sql
-- Optimal decoupled key declaration
ORDER BY (tenant_id, device_id, event_timestamp, event_type)
PRIMARY KEY (tenant_id, device_id, event_timestamp)
```

### Cardinality, Monotonicity, and Multi-Tenant Layout Rules

1. **Strict Cardinality Ascendance:** Order columns left-to-right from lowest cardinality to highest cardinality, unless an exact-match equality condition is used across almost all queries.
   - *Correct:* `ORDER BY (tenant_id, event_type, device_id, event_timestamp)`
   - *Incorrect:* `ORDER BY (device_id, event_timestamp, tenant_id)`
2. **Monotonicity Caveat:** Avoid starting an `ORDER BY` with monotonically increasing elements like high-resolution timestamps (`DateTime64`). If timestamp is first, ClickHouse must scan every mark whenever a query filters on `tenant_id` or `device_id`.
3. **The Leading Prefix Invariant:** A query can only leverage the sparse index to skip granules if its `WHERE` filters constrain the leading columns of the `PRIMARY KEY`. If `PRIMARY KEY` is `(A, B, C)`, filtering by `WHERE B = 10` forces a scan of all marks; filtering by `WHERE A = 1 AND B = 10` executes precise index range pruning.

---

## 4. Partitioning Strategies

Partitioning in ClickHouse serves an administrative role: it enables part-level lifecycle actions (drops, backup snapshots, volume migrations, and mutations). It is **not** an alternative to index layout optimization.

### Production Partitioning Rules

- **The 1,000 Part Limit:** Keep total active data parts per table across all partitions strictly below `1,000` (aim for `< 300`). Excessive partitions create high IOPS workloads, exhaust OS file handles, cause high Keeper latency, and trigger "Too many parts in all data parts in table" ingest rejections.
- **Do Not Partition By High-Cardinality Columns:** Never use expressions like `PARTITION BY tenant_id` or `PARTITION BY toDate(timestamp)` if you have historical data spanning multiple years.
- **Golden Rule:** Partition monthly (`toYYYYMM(timestamp)`) for high-scale enterprise workloads, or weekly (`toMonday(timestamp)`) for ultra-high-throughput ingest (billions of rows per day). Partition daily only if you ingest more than 100,000,000 rows daily and continuously run drop/truncate routines on rolling retention windows.

### Administrative Partition Lifecycle Commands

Execute partition maintenance explicitly using the following DDL mutations:

```sql
-- 1. Detach a partition (instantly taken offline from query routing, preserved on disk)
ALTER TABLE telemetry_core.device_events_local DETACH PARTITION 202401;

-- 2. Re-attach the detached partition after offline processing/verification
ALTER TABLE telemetry_core.device_events_local ATTACH PARTITION 202401;

-- 3. Drop partition: Atomic, immediate hard deletion from disk bypassing mutations
ALTER TABLE telemetry_core.device_events_local DROP PARTITION 202311;

-- 4. Move a specific partition explicitly to cold object store
ALTER TABLE telemetry_core.device_events_local MOVE PARTITION 202402 TO VOLUME 'cold_s3';

-- 5. Freeze partition for physical backup creation under /var/lib/clickhouse/shadow/
ALTER TABLE telemetry_core.device_events_local FREEZE PARTITION 202403;
```

---

## 5. Tiered Storage Topology (NVMe Hot -> AWS S3 Cold)

Production workloads leverage local NVMe arrays for sub-second ingest and real-time analytical slicing. Historical data older than a dynamic window (e.g., 7 days) moves automatically to cold S3 object storage without altering table query signatures.

```
[ Ingest Stream ]
        │
        ▼
┌────────────────────────────────────────────────────────┐
│ ClickHouse Node (Compute Engine)                       │
│                                                        │
│  ┌──────────────────────────────────────────────────┐  │
│  │ Local Volume: 'hot_nvme'                         │  │
│  │ (Active data parts < 7 days old)                 │  │
│  │ Path: /var/lib/clickhouse/disks/hot_nvme/        │  │
│  └──────────────────────┬───────────────────────────┘  │
│                         │                              │
│                         │ TTL Exceeded                 │
│                         │ (Automatic Background Move)  │
│                         ▼                              │
│  ┌──────────────────────────────────────────────────┐  │
│  │ Object Storage Volume: 'cold_s3'                 │  │
│  │ (Historical parts >= 7 days old)                 │  │
│  │ s3.us-east-1.amazonaws.com                       │  │
│  │ Metadata Cache: /var/lib/clickhouse/disks/s3/    │  │
│  └──────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────┘
```

### Complete Configuration Blueprint: `storage_configuration.xml`

Deploy this XML template inside `/etc/clickhouse-server/config.d/storage_configuration.xml`:

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <!-- Hot Tier: Direct NVMe mount point -->
            <hot_nvme>
                <type>local</type>
                <path>/var/lib/clickhouse/disks/hot_nvme/</path>
                <keep_free_space_bytes>10737418240</keep_free_space_bytes> <!-- 10 GiB Safety Margin -->
            </hot_nvme>

            <!-- Cold Tier: AWS S3 Object Storage with Local Cache -->
            <cold_s3_source>
                <type>s3</type>
                <endpoint>https://company-telemetry-lakehouse.s3.us-east-1.amazonaws.com/clickhouse_data/</endpoint>
                <access_key_id>AKIAIOSFODNN7EXAMPLE</access_key_id>
                <secret_access_key>wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY</secret_access_key>
                <region>us-east-1</region>
                <max_single_part_upload_size>33554432</max_single_part_upload_size>
                <min_bytes_for_seek>1048576</min_bytes_for_seek>
            </cold_s3_source>

            <cold_s3>
                <type>cache</type>
                <disk>cold_s3_source</disk>
                <path>/var/lib/clickhouse/disks/s3_cache/</path>
                <max_size>107374182400</max_size> <!-- 100 GiB Local Read Cache -->
                <cache_on_write_operations>0</cache_on_write_operations>
            </cold_s3>
        </disks>

        <policies>
            <hot_to_cold_tiering>
                <volumes>
                    <hot>
                        <disk>hot_nvme</disk>
                    </hot>
                    <cold>
                        <disk>cold_s3</disk>
                    </cold>
                </volumes>
                <move_factor>0.10</move_factor>
            </hot_to_cold_tiering>
        </policies>
    </storage_configuration>
</clickhouse>
```

### Table DDL Integrating Storage Policy and Dynamic TTL

This DDL automatically migrates data parts to the cold tier when data passes 7 days old, and terminates (drops) the data completely after 365 days.

```sql
CREATE TABLE telemetry_core.node_metrics_local ON CLUSTER production_cluster
(
    metric_date Date,
    metric_timestamp DateTime,
    host_id UUID,
    cpu_utilization Float32,
    memory_used_bytes UInt64,
    disk_io_time_ms UInt32
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/telemetry_core/node_metrics_local',
    '{replica}'
)
PARTITION BY toYYYYMM(metric_date)
PRIMARY KEY (host_id)
ORDER BY (host_id, metric_timestamp)
TTL metric_timestamp + INTERVAL 7 DAY TO VOLUME 'cold',
    metric_timestamp + INTERVAL 365 DAY DELETE
SETTINGS
    storage_policy = 'hot_to_cold_tiering',
    index_granularity = 8192;
```

### Zero-Copy Replication Realities

In modern ClickHouse versions, avoid setting `allow_remote_fs_zero_copy_replication = 1` across shared remote tiers (like S3). 

**Production Risk:** Zero-copy replication decouples physical file lifecycles from metadata coordination across replicas. If ClickHouse Keeper drops state, or when parts are merged simultaneously across instances, zero-copy mutations can trigger metadata race conditions. This can cause severe cluster lockups, ghost parts, or silent index corruption.

**Recommended Pattern:** Treat S3 like a standard disk volume. Allow ClickHouse to replicate remote metadata safely via normal Keeper protocols. Let each node manage its own remote pointers independently without cross-server zero-copy references.

---

## 6. Production Deployment Blueprint & Checklist

### Hardware Sizing Matrix

| Deployment Tier | Profile | CPU (vCPU) | RAM (GiB) | Hot Storage (NVMe) | Network | Max Sustained Ingestion |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Ingestion Edge** | Kafka / Vector | 8 - 16 | 32 | 200 GB SSD | 10 Gbps | 250,000 rows/sec |
| **Coordination** | ClickHouse Keeper | 4 - 8 | 16 | 100 GB NVMe (Low Latency fsync) | 10 Gbps | N/A (State Only) |
| **Analytics (Hot)** | Core ClickHouse | 32 - 64 | 128 - 256 | 2x 3.84 TB NVMe (RAID 0/XFS) | 25 Gbps | 1,500,000 rows/sec |
| **Massive Archive** | Compute-Optimized | 64 - 128 | 512 | 1 TB NVMe Cache + Object Storage | 40-100 Gbps | Cold Queries Focused |

### Linux OS Kernel Parameter Tuning: `/etc/sysctl.d/99-clickhouse.conf`

```ini
# ClickHouse Memory & Virtual Memory Optimization
vm.max_map_count = 2621440
vm.swappiness = 1
vm.dirty_background_ratio = 5
vm.dirty_ratio = 10
vm.overcommit_memory = 0

# Network Connection Queue & Port Allocations
net.core.somaxconn = 4096
net.ipv4.tcp_max_syn_backlog = 4096
net.ipv4.ip_local_port_range = 10240 65535
net.core.netdev_max_backlog = 10000
net.ipv4.tcp_slow_start_after_idle = 0

# TCP Socket Buffer Allocations (For large block transfer)
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
net.ipv4.tcp_rmem = 4096 87380 16777216
net.ipv4.tcp_wmem = 4096 65536 16777216
```

Apply immediately via system shell:

```bash
sudo sysctl --system
```

### System Limits & Transparent Huge Pages Tuning

Add these limits to `/etc/security/limits.d/clickhouse.conf`:

```text
clickhouse   soft   nofile      1048576
clickhouse   hard   nofile      1048576
clickhouse   soft   nproc       524288
clickhouse   hard   nproc       524288
clickhouse   soft   memlock     unlimited
clickhouse   hard   memlock     unlimited
```

Disable Transparent Huge Pages (THP) to avoid memory fragmentation and high latency during continuous memory allocations. Create `/etc/systemd/system/disable-thp.service`:

```ini
[Unit]
Description=Disable Transparent Huge Pages (THP) for ClickHouse
DefaultDependencies=no
After=sysinit.target local-fs.target
Before=mongod.service clickhouse-server.service

[Service]
Type=oneshot
ExecStart=/bin/sh -c 'echo never > /sys/kernel/mm/transparent_hugepage/enabled && echo never > /sys/kernel/mm/transparent_hugepage/defrag'

[Install]
WantedBy=basic.target
```

Enable and start the service:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now disable-thp.service
```

### Pre-Flight Production Readiness Audit Checklist

Use this checklist to validate each node before routing production traffic:

```markdown
- [ ] Disk Subsystem
  - [ ] Filesystem is formatted with XFS and mounted with options: `noatime,nodiratime,logbufs=8,logbsize=256k`.
  - [ ] Dedicated physical drive allocated to Keeper/ZooKeeper transaction logs (WAL) to eliminate cross-process disk contention.
  - [ ] Hot NVMe block write-cache operational; verified with `fio` achieving > 200,000 random write IOPS.

- [ ] Linux Kernel Validation
  - [ ] `cat /sys/kernel/mm/transparent_hugepage/enabled` returns `always madvise [never]`.
  - [ ] `cat /sys/kernel/mm/transparent_hugepage/defrag` returns `always madvise [never]`.
  - [ ] Open file descriptors (`ulimit -n`) for user `clickhouse` returns `1048576`.
  - [ ] `sysctl vm.max_map_count` displays minimum `2621440`.

- [ ] ClickHouse Server Configuration
  - [ ] `<max_connections>` scaled to `4096` in `config.xml`.
  - [ ] `<max_server_memory_usage_to_ram_ratio>` defined between `0.85` and `0.90`.
  - [ ] Dedicated network interfaces isolated: Client query parsing segregated from inter-replica data sync channels.
  - [ ] Automated monitoring established via Prometheus scraping the ClickHouse native endpoint: `http://127.0.0.1:9363/metrics`.

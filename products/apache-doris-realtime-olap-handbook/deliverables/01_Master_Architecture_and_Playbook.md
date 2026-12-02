# Module 1: Complete Doris Architecture & Core Storage Models

Apache Doris achieves sub-second analytical query response times across multi-billion-row datasets by decoupling control metadata from vectorized columnar execution, while enforcing strict physical data colocation and pre-aggregation schemes. This module breaks down the system topology, the internal consensus mechanics of the Frontend (FE), the LSM-Tree and vectorized layout of the Backend (BE), and the implementation of the three primary data storage models.

---

## 1. Frontend (FE) Deep-Dive & Cluster Metadata Consensus

The Frontend (FE) subsystem is responsible for connection management, query parsing, cost-based query optimization (CBO), execution plan generation, and metadata state management. It stores the full catalog, partition layouts, tablet replica mappings, and user permissions entirely in memory, checkpointing mutations to disk via an append-only edit log.

```
                         +-----------------------+
                         |      MySQL Client     |
                         +-----------+-----------+
                                     |
                                     v
                       +-------------+-------------+
                       |   Load Balancer (HAProxy)  |
                       +------+-------------+------+
                              |             |
                 +------------v--+       +--v------------+
                 |  FE (Leader)  |       | FE (Follower) |
                 |  Read / Write |<=====>|   Read Only   |
                 +-------+-------+  BDB  +-------+-------+
                         |          JE           |
                         | Heartbeat & Execution |
                         +-----------+-----------+
                                     |
             +-----------------------+-----------------------+
             |                       |                       |
             v                       v                       v
      +--------------+        +--------------+        +--------------+
      | Backend (BE) |        | Backend (BE) |        | Backend (BE) |
      | Tablet 10001 |        | Tablet 10001 |        | Tablet 10002 |
      | (Replica 1)  |        | (Replica 2)  |        | (Replica 1)  |
      +--------------+        +--------------+        +--------------+
```

### 1.1 FE Node Roles and Quorum Mechanics

The FE layer relies on **BDB JE (Berkeley DB Java Edition)** to implement a replicated, highly available state machine. 

```
                                      FE Nodes
    +-------------------------------------------------------------------------+
    |                                                                         |
    |  +--------------------+   Replication   +--------------------+          |
    |  |    FE Follower     | <=============> |  FE Leader/Master  |          |
    |  | (Electable Quorum) |      BDB JE     | (Writes Edit Logs) |          |
    |  +---------+----------+                 +----------+---------+          |
    |            ^                                       ^                    |
    |            |             Async Metadata Sync       |                    |
    |            +-------------------+-------------------+                    |
    |                                |                                        |
    |                     +----------v---------+                              |
    |                     |    FE Observer     |                              |
    |                     |  (Scale-out Reads) |                              |
    |                     +--------------------+                              |
    +-------------------------------------------------------------------------+
```

*   **Leader (Master):** Exactly one Follower is elected Leader. The Leader processes all schema modifications (DDL), transaction starts/commits, load scheduling, and metadata mutations. It sequentially writes these actions to the edit log and broadcasts journal batches to the Followers.
*   **Follower:** Followers participate in the Paxos-style election quorum using BDB JE. A cluster with $N$ Followers can tolerate $\lfloor (N - 1) / 2 \rfloor$ failures. A minimum of 3 Followers is required for high availability (tolerating 1 failure). Followers maintain an in-memory replica of metadata by replaying logs received from the Leader and can independently parse, optimize, and orchestrate read-only queries.
*   **Observer:** Observers do not participate in elections or quorum writes. They scale read capacity for ad-hoc query planning and connection pooling. They subscribe asynchronously to the edit log stream from the Leader.

The quorum size $Q$ required to successfully commit an edit log transaction to disk is:

$$Q = \left\lfloor \frac{N_{\text{followers}}}{2} \right\rfloor + 1$$

If the cluster drops below $Q$ active Follower nodes, the Leader relinquishes its status, the FE cluster degrades to read-only mode for historical metadata, and write operations (loads, transactions, and DDLs) are rejected.

### 1.2 Production-Grade `fe.conf` Template

Deploy this configuration on all FE nodes. Ensure that `priority_networks` matches the CIDR of your primary interface to avoid binding to secondary or virtual network interfaces.

```properties
# ==============================================================================
# Apache Doris Frontend (FE) Production Configuration
# File: /opt/apache-doris/fe/conf/fe.conf
# ==============================================================================

# Cluster Identity & Ports
sys_log_level = INFO
sys_log_roll_mode = SIZE-MB-1024
sys_log_roll_num = 10
sys_log_verbose_modules = org.apache.doris
http_port = 8030
rpc_port = 9020
query_port = 9030
edit_log_port = 9010
arrow_flight_sql_port = 9040

# Network Topology Binding
# Mandatory: Define the precise subnet CIDR to prevent binding to docker/loopback
priority_networks = 10.100.0.0/20

# Metadata Storage
meta_dir = /data/doris-meta

# Memory and JVM Configuration Linkage
# Standard baseline: 32GB min, 32GB max heap. Set via JAVA_OPTS in fe.conf:
# JAVA_OPTS="-Xmx32768m -Xms32768m -XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:InitiatingHeapOccupancyPercent=45"

# Metadata Management & Checkpoints
edit_log_roll_num = 50000
checkpoint_interval_second = 1800
meta_delay_toleration_second = 300
max_fe_cp_threads = 4

# Query Planning & Execution
max_conn = 4096
qe_max_connection = 4096
enable_cost_based_optimizer = true
dynamic_partition_enable = true
dynamic_partition_check_interval_seconds = 600

# Tablet & Replica Balance
tablet_create_timeout_second = 10
max_balancing_tablets = 500
balance_load_score_threshold = 0.15
storage_high_watermark_usage_percent = 85
storage_flood_filter_usage_percent = 95

# Audit Logging & Statistics Engine
enable_audit_plugin = true
full_auto_analyze_start_time = 00:00:00
full_auto_analyze_end_time = 06:00:00
analyze_record_limit = 20000
```

---

## 2. Backend (BE) Architecture & Storage Subsystem

Doris Backend nodes handle distributed storage, physical plan execution, vectorized processing, rowset compaction, and external table integration.

```
+--------------------------------------------------------------------------+
|                               Backend (BE)                               |
|                                                                          |
|  +--------------------------------------------------------------------+  |
|  |                 Vectorized SIMD Query Execution Engine             |  |
|  +-----------------------------------+--------------------------------+  |
|                                      |                                   |
|                                      v                                   |
|  +--------------------------------------------------------------------+  |
|  |                       Storage Engine (Tablets)                     |  |
|  |                                                                    |  |
|  |  +--------------------------------------------------------------+  |  |
|  |  |                         Rowsets                              |  |  |
|  |  |                                                              |  |  |
|  |  |  [ Rowset (Base) ]  <--- Compact ---  [ Rowset (Delta) ]     |  |  |
|  |  |         |                                      |             |  |  |
|  |  |         v                                      v             |  |  |
|  |  |  +---------------+                      +---------------+    |  |  |
|  |  |  | Segment Files |                      | Segment Files |    |  |  |
|  |  |  |    (.dat)     |                      |    (.dat)     |    |  |  |
|  |  |  +---------------+                      +---------------+    |  |  |
|  |  +--------------------------------------------------------------+  |  |
|  |                                                                    |  |
|  |  +--------------------------------------------------------------+  |  |
|  |  |                 Page Cache & Index Subsystem                 |  |  |
|  |  |   - Ordinal Index     - ZoneMap Pruning Engine               |  |  |
|  |  |   - Short Key Index   - Bloom Filter Cache                   |  |  |
|  |  |   - Inverted Index    - Compressed Column Pages (LZ4/ZSTD)   |  |  |
|  |  +--------------------------------------------------------------+  |  |
|  +--------------------------------------------------------------------+  |
+--------------------------------------------------------------------------+
```

### 2.1 Storage Subsystem Anatomy: Tablets and Segments

The fundamental physical unit of storage is the **Tablet**. Each table is partitioned logically and distributed into a deterministic number of tablets, replicated across BE nodes according to user specifications. 

Inside each tablet directory on disk:
*   Data is organized into **Rowsets**. A Rowset represents a versioned collection of data written during a single commit or compaction run.
*   Rowsets are composed of one or more **Segment Files** (e.g., `0100000000000001_0_0.dat`), capped by default at 256MB.
*   Segments are structured into sequential data pages (typically 64KB uncompressed). Data pages are compressed using LZ4 or ZSTD.

Every segment file embeds metadata indexes directly inside its tail block:

```
+----------------------------------------------------------------------------+
|                          Segment File Format (.dat)                        |
+----------------------------------------------------------------------------+
| [Data Page 0 (Column 1)] [Data Page 1 (Column 1)] ...                      |
+----------------------------------------------------------------------------+
| [Data Page 0 (Column 2)] [Data Page 1 (Column 2)] ...                      |
+----------------------------------------------------------------------------+
| Short Key Index Pages (Sparse index on primary sort keys)                  |
+----------------------------------------------------------------------------+
| Ordinal Index Pages (Row-ID to page offset index)                          |
+----------------------------------------------------------------------------+
| ZoneMap Index Pages (Min/Max values, Null count per page)                  |
+----------------------------------------------------------------------------+
| Bloom Filter Pages (Optional probabilistic lookup index)                   |
+----------------------------------------------------------------------------+
| Inverted Index Pages (Optional text tokenization & full-text search)       |
+----------------------------------------------------------------------------+
| Segment Footer (File metadata, page dictionary pointers, total rows)      |
+----------------------------------------------------------------------------+
```

### 2.2 Compaction Subsystem: Cumulative vs. Base

To handle write amplification and support high-frequency streaming ingestion, Doris implements a two-tier LSM-tree compaction scheme:

```
[ Ingest Stream ]
       │
       ▼
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│ Rowset [0-0] │     │ Rowset [1-1] │     │ Rowset [2-2] │  ... (Raw Rowsets)
└──────┬───────┘     └──────┬───────┘     └──────┬───────┘
       │                    │                    │
       └────────────────────┼────────────────────┘
                            │
                            ▼
              ┌──────────────────────────┐
              │  Cumulative Compaction   │ (Target: Reduce segment fragmentation)
              └─────────────┬────────────┘
                            ▼
                    ┌──────────────┐
                    │ Rowset [0-2] │
                    └──────┬───────┘
                           │
                           ▼
              ┌──────────────────────────┐
              │     Base Compaction      │ (Target: Merge large, cold rowsets)
              └─────────────┬────────────┘
                            ▼
                    ┌──────────────┐
                    │ Rowset [0-N] │
                    └──────────────┘
```

1.  **Cumulative Compaction:** Merges small, newly committed rowsets into a single, intermediate rowset once the number of delta rowsets crosses `cumulative_compaction_min_deltas`. This process bounds open file descriptors and minimizes short-term lookup degradation.
2.  **Base Compaction:** Merges the consolidated cumulative rowsets with the baseline historical rowset ($[0-N]$). Base compaction runs at longer intervals, rewriting broad spans of data to purge historical row versions, reclaim deleted space, and re-order data pages physically for sequential scan performance.

### 2.3 Production-Grade `be.conf` Template

Deploy this configuration on all BE worker nodes. It is tuned for an NVMe-backed host with 64 CPU cores and 256GB RAM.

```properties
# ==============================================================================
# Apache Doris Backend (BE) Production Configuration
# File: /opt/apache-doris/be/conf/be.conf
# ==============================================================================

# Cluster Identity & Network
be_port = 9060
webserver_port = 8040
heartbeat_service_port = 9050
brpc_port = 8060
priority_networks = 10.100.0.0/20

# Storage Locations (Multiple NVMe mount points with capacity tracking)
# Format: path,medium:capacity_limit_gb
storage_root_path = /data1/doris,medium:ssd;/data2/doris,medium:ssd

# Memory Allocations (Tuned for 256GB Host)
# Limit total BE process consumption to 85% of physical memory: ~217GB
mem_limit = 85%
query_max_memory_limit_percent = 70
buffer_pool_limit = 20%
disable_memory_overcommit = false

# Vectorized Engine Page Cache Settings
storage_page_cache_limit = 20%
index_page_cache_percentage = 10
inverted_index_cache_limit = 10%
enable_storage_vectorization = true

# Compaction Throttling & Concurrency
cumulative_compaction_min_deltas = 5
cumulative_compaction_max_deltas = 64
base_compaction_min_slice = 10
base_compaction_interval_seconds_since_last_operation = 7200
compaction_task_num_per_disk = 4
max_compaction_threads = 16
total_compaction_threads = 32

# Ingestion Pipeline & Write Buffer Controls
write_buffer_size = 1073741824
load_process_max_memory_limit_percent = 40
push_worker_count_high_priority = 16
push_worker_count_normal_priority = 16

# Disk Health & Spill Operations
min_disk_free_mem = 34359738368
disk_stat_monitor_interval = 5
enable_disk_failure_detection = true
```

---

## 3. The Three Core Data Models: Mechanics & DDLs

Selecting the correct storage model determines read latency, write amplification, and merge costs during ingestion.

```
+---------------------------------------------------------------------------------------+
|                                    Apache Doris Models                                |
+---------------------------+-------------------------------+---------------------------+
|      DUPLICATE KEY        |          UNIQUE KEY           |       AGGREGATE KEY       |
|   (Fact / Append-Only)    |      (Upsert / Primary)       |     (Pre-aggregated Roll) |
+---------------------------+-------------------------------+---------------------------+
| - Pure append-only logs   | - Merge-on-Write (MoW)        | - Values update via       |
| - No key merges           | - Deletion bitmap tracking    |   aggregation functions:  |
| - Fast, raw ingestion     | - Direct lookup without       |   SUM, MAX, MIN,          |
| - Slices by duplicate keys|   runtime merge step          |   HLL_UNION, BITMAP_UNION |
+---------------------------+-------------------------------+---------------------------+
```

### 3.1 Duplicate Key Model

The **Duplicate Key** model is an append-only structure. Rows with identical sort keys are preserved as distinct physical records. 

*   **Ingestion:** Inserts are appended without scanning existing segments.
*   **Querying:** Provides the fastest raw scan performance. The specified duplicate keys serve as a sparse sorting index for fast range pruning.
*   **Use Cases:** Raw clickstream telemetry, high-volume append logs, and audit trails.

#### Production DDL: Duplicate Key
```sql
CREATE TABLE telemetry.network_flow_log (
    event_timestamp DATETIME NOT NULL,
    device_id VARCHAR(64) NOT NULL,
    source_ip VARCHAR(45) NOT NULL,
    dest_ip VARCHAR(45) NOT NULL,
    protocol VARCHAR(16) NOT NULL,
    bytes_sent BIGINT NOT NULL,
    bytes_received BIGINT NOT NULL,
    packets INT NOT NULL,
    tcp_flags VARCHAR(32) NOT NULL
) ENGINE=OLAP
DUPLICATE KEY(event_timestamp, device_id, source_ip)
PARTITION BY RANGE(event_timestamp) ()
DISTRIBUTED BY HASH(device_id) BUCKETS 32
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-30",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "32",
    "compression" = "LZ4",
    "replication_num" = "3"
);
```

### 3.2 Unique Key Model (Merge-on-Write vs. Merge-on-Read)

The **Unique Key** model guarantees row-level uniqueness on designated primary keys. Historically, Doris used **Merge-on-Read (MoR)**: multiple versions of the same primary key were written to disk, and the engine applied a multi-way min-heap merge iterator at read time to resolve the latest version. This imposed high compute overhead and prevented predicate pushdown into segment pages.

Modern workloads should use **Merge-on-Write (MoW)** (`"enable_unique_key_merge_on_write" = "true"`). During ingestion, the BE engine consults an in-memory and disk-backed primary key index to mark superseded versions in a **Deletion Bitmap**. 

```
                               MERGE-ON-WRITE (MoW)
                        
   Ingested Key: K1, Val: "New"
             │
             ├───► Check Primary Key Index
             │
             └───► Old version found in Segment 0, Row ID: 4
                         │
                         ▼
             ┌───────────────────────┐
             │    Segment 0 Footer   │
             │  ┌─────────────────┐  │
             │  │ Deletion Bitmap │  │ ──► [Bit 4 set to TRUE]
             │  └─────────────────┘  │
             └───────────────────────┘
                         │
             Query Execution (Zero Merge Overhead):
             ┌────────────────────────────────────────┐
             │ Scan Segment 0, skip rows via Bitmaps  │ ──► Sub-second Scan!
             └────────────────────────────────────────┘
```

*   **Read Performance:** Matches the Duplicate Key model because it uses direct page scans, completely skipping deleted rows marked in the deletion bitmap.
*   **Write Performance:** Slightly higher ingestion write amplification, but eliminates query-time degradation.

#### Production DDL: Unique Key (Merge-on-Write)
```sql
CREATE TABLE ecommerce.customer_orders (
    order_id BIGINT NOT NULL,
    customer_id BIGINT NOT NULL,
    order_status VARCHAR(32) NOT NULL,
    total_amount DECIMAL(12, 2) NOT NULL,
    payment_method VARCHAR(32) NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
) ENGINE=OLAP
UNIQUE KEY(order_id, customer_id)
PARTITION BY RANGE(created_at) ()
DISTRIBUTED BY HASH(order_id) BUCKETS 64
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "MONTH",
    "dynamic_partition.start" = "-24",
    "dynamic_partition.end" = "1",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "64",
    "compression" = "ZSTD",
    "replication_num" = "3",
    "store_row_column" = "false"
);
```

### 3.3 Aggregate Key Model

The **Aggregate Key** model pre-aggregates non-key value columns based on defined aggregation functions (`SUM`, `MAX`, `MIN`, `REPLACE`, `HLL_UNION`, `BITMAP_UNION`).

*   **Ingestion:** Incoming records that match an existing composite key are aggregated into the existing row, rather than appended as new rows.
*   **Compaction:** Background compaction combines aggregated rows across segments, reducing total row counts.
*   **Use Cases:** Highly dimensional rollup reporting, real-time hourly metrics, and accurate HyperLogLog/Roaring Bitmap tracking.

#### Production DDL: Aggregate Key
```sql
CREATE TABLE analytics.hourly_ad_performance (
    metric_date DATE NOT NULL,
    campaign_id INT NOT NULL,
    ad_group_id INT NOT NULL,
    device_type VARCHAR(16) NOT NULL,
    impressions BIGINT SUM DEFAULT "0",
    clicks BIGINT SUM DEFAULT "0",
    spend DECIMAL(14, 4) SUM DEFAULT "0.0",
    last_event_time DATETIME REPLACE DEFAULT CURRENT_TIMESTAMP,
    unique_visitors BITMAP BITMAP_UNION,
    distinct_devices HLL HLL_UNION
) ENGINE=OLAP
AGGREGATE KEY(metric_date, campaign_id, ad_group_id, device_type)
PARTITION BY RANGE(metric_date) ()
DISTRIBUTED BY HASH(campaign_id) BUCKETS 16
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-60",
    "dynamic_partition.end" = "2",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "16",
    "compression" = "LZ4",
    "replication_num" = "3"
);
```

### 3.4 Data Models: Architectural Comparison

| Dimension | Duplicate Key | Unique Key (MoW) | Unique Key (MoR) | Aggregate Key |
| :--- | :--- | :--- | :--- | :--- |
| **Ingestion Throughput** | Extreme (Append only) | High | High | Medium (Merge-bound) |
| **Query Latency** | Sub-second (Zero merge) | Sub-second (Direct scan) | High (Heap merge scan) | Sub-second (Pre-aggregated) |
| **Point Lookup Cost** | High (Scans matching range) | Low (Direct index hit) | Medium (Version merge) | Low (Composite key lookup) |
| **Row-level Mutations** | Not supported | Full Upsert & Delete | Full Upsert & Delete | In-place aggregate update |
| **Compaction Cost** | Low | Medium | High | High (Vector evaluation) |
| **Storage Footprint** | Largest (Unmerged) | Medium (Bitmap overhead) | High (Retains versions) | Smallest (Rollup reduction) |

---

## 4. Partitioning & Primary Bucket Distribution Strategies

Doris employs a two-tier physical distribution architecture:
1.  **Level 1 (Logical Partitioning):** Splits a table into non-overlapping partitions based on a Range or List strategy (typically time-series).
2.  **Level 2 (Physical Sharding / Bucketing):** Divides each partition into a fixed set of **Tablets** using deterministic hash functions on specified bucket keys.

```
Table: customer_orders
┌────────────────────────────────────────────────────────────────────────┐
│ Partition: p20260301 (Range: [2026-03-01, 2026-03-02))                 │
│ ┌───────────────────┐ ┌───────────────────┐     ┌───────────────────┐  │
│ │ Bucket 0 (Hash=0) │ │ Bucket 1 (Hash=1) │ ... │ Bucket N (Hash=N) │  │
│ └─────────┬─────────┘ └─────────┬─────────┘     └─────────┬─────────┘  │
└───────────┼─────────────────────┼─────────────────────────┼────────────┘
            │                     │                         │
      ┌─────▼──────┐        ┌─────▼──────┐            ┌─────▼──────┐
      │  Tablet 1  │        │  Tablet 2  │            │  Tablet N  │
      │ (BE Node 1)│        │ (BE Node 2)│            │ (BE Node 3)│
      └────────────┘        └────────────┘            └────────────┘
```

### 4.1 Sizing Buckets Correctly

Follow these guidelines for sizing tablets (buckets):
*   **Target Compressed Size:** Tablets should be sized between **100 MB and 1 GB** compressed (equating to roughly 500 MB to 5 GB uncompressed).
*   **Under-bucketing anti-pattern:** Single tablets larger than 10 GB prevent effective thread parallelism, degrade Base Compaction, and complicate cluster rebalancing.
*   **Over-bucketing anti-pattern:** Allocating thousands of tiny tablets (e.g., < 10 MB) exhausts FE heap memory, degrades BDB JE performance, and increases disk read amplification through excessive random I/O.

Use this formula to determine the ideal bucket count:

$$\text{Bucket Count} = \left\lceil \frac{\text{Projected Daily Ingestion Size (Uncompressed)}}{\text{BE Cores} \times \text{Compression Ratio (4 to 5)} \times 1\text{ GB}} \right\rceil \times \text{Safety Factor (1.5)}$$

*Example:* An uncompressed daily intake of 300 GB with 30 CPU cores across the BE pool:
1.  Assume a $4:1$ compression ratio: $300\text{ GB} / 4 = 75\text{ GB}$ compressed daily data.
2.  Targeting $\approx 1\text{ GB}$ per bucket results in: $75 \div 1 = 75\text{ buckets}$.
3.  Round to an integer that distributes evenly across BE nodes (e.g., $64$ or $80$ buckets).

### 4.2 Colocate Join Optimization

When joining two tables that share the same bucketing keys and distribution layout, Doris can eliminate network shuffle operations via **Colocate Joins**. Data is colocated by hashing join keys to the same physical BE nodes.

```
Standard Join (Network Shuffle Required):
  BE 1 (Table A, Bucket 1) ──[Network Transfer]──► BE 2 (Hash Join Engine)
  BE 2 (Table B, Bucket 1) ───────────────────────► BE 2 (Hash Join Engine)

Colocate Join (Local Scan, Zero Network Shuffle):
  BE 1 [Table A, Bucket 1  +  Table B, Bucket 1] ──► Direct Local Join
```

To set up a colocation group:
1. Ensure both tables use identical bucketing column types, bucket counts, and replica counts.
2. Add the `"colocate_with" = "<group_name>"` property to both tables.

#### Production DDL: Colocate Join Tables
```sql
-- Parent Table: Order Headers
CREATE TABLE sales.orders (
    order_id BIGINT NOT NULL,
    customer_id BIGINT NOT NULL,
    order_date DATE NOT NULL,
    net_revenue DECIMAL(15, 2) NOT NULL
) ENGINE=OLAP
UNIQUE KEY(order_id, customer_id)
PARTITION BY RANGE(order_date) ()
DISTRIBUTED BY HASH(order_id) BUCKETS 32
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "colocate_with" = "sales_order_correlation_grp",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-90",
    "dynamic_partition.end" = "1",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "32",
    "replication_num" = "3"
);

-- Child Table: Order Line Items (Targeting the identical group)
CREATE TABLE sales.order_items (
    order_id BIGINT NOT NULL,
    item_sequence INT NOT NULL,
    sku_id VARCHAR(64) NOT NULL,
    quantity INT NOT NULL,
    unit_price DECIMAL(12, 2) NOT NULL,
    order_date DATE NOT NULL
) ENGINE=OLAP
DUPLICATE KEY(order_id, item_sequence)
PARTITION BY RANGE(order_date) ()
DISTRIBUTED BY HASH(order_id) BUCKETS 32
PROPERTIES (
    "colocate_with" = "sales_order_correlation_grp",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-90",
    "dynamic_partition.end" = "1",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "32",
    "replication_num" = "3"
);
```

To verify physical alignment of the colocation group, query the metadata table:

```sql
SHOW PROC '/colocation_group';
```

---

## 5. Day-1 Production Deployment & Verification Playbook

### 5.1 Host System Optimization (`/etc/sysctl.conf` and `limits.conf`)

Run the following configuration commands on all host machines running FE or BE instances.

```bash
# 1. Append low-level kernel parameters
cat << 'EOF' >> /etc/sysctl.conf

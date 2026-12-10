# Module 2: Ready-to-Use Templates, Prompts & Configurations

This module delivers production-hardened configuration files, catalog definitions, resource group topologies, and query optimization prompts for enterprise Trino deployments. Every configuration is designed to be copied directly into bare-metal, virtualized, or Kubernetes (`trino-operator` / Helm) environments.

---

## 1. Production Trino Node Configurations

The following configurations assume an enterprise deployment running **Trino 440+** on Linux (RHEL 9 / Ubuntu 22.04 LTS) with **64-core, 256GB RAM** worker nodes and a **32-core, 128GB RAM** dedicated coordinator.

### 1.1 Coordinator `config.properties`

Save this file to `/etc/trino/config.properties` on your dedicated coordinator instance.

```properties
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=8080
http-server.log.path=/var/log/trino/http-request.log
http-server.log.max-size=100MB
http-server.log.max-history=14

# Memory Allocation (System Heap: 96GB)
query.max-memory=2TB
query.max-total-memory=3TB
query.max-memory-per-node=64GB
query.max-total-memory-per-node=72GB

# Cluster Discovery & Communication
discovery.uri=http://trino-coordinator.internal.lakehouse.net:8080
internal-communication.shared-secret=9f8c6e2b5d4a1387e0c4b2a9d7e5f1a3c6b8d0e2f4a7b9c1d3e5f7a9b2c4d6e8

# Spill-to-Disk Configuration (Coordinator Orchestration)
experimental.spill-enabled=true
experimental.spiller-spill-path=/mnt/fast-nvme/trino/spill
experimental.max-spill-per-node=400GB
experimental.query-max-spill-per-node=200GB

# Concurrency & Execution Engine
query.execution-policy=all-at-once
query.max-run-time=4h
query.max-execution-time=2h
query.client.timeout=10m
task.concurrency=16
task.max-worker-threads=128

# Cost-Based Optimizer (CBO) & Dynamic Filtering
optimizer.optimize-metadata-queries=true
optimizer.push-table-write-through-union=true
optimizer.dictionary-aggregation=true
join-distribution-type=AUTOMATIC
dynamic-filtering.enabled=true
dynamic-filtering.mode=LARGE
dynamic-filtering.max-per-driver-row-count=1000000
dynamic-filtering.max-per-driver-size=64MB
dynamic-filtering.range-row-limit-per-driver=1000000

# Management & Health
management.user=trino-admin
```

### 1.2 Dedicated Worker `config.properties`

Save this file to `/etc/trino/config.properties` on each Trino worker node.

```properties
coordinator=false
http-server.http.port=8080
http-server.log.path=/var/log/trino/http-request.log
http-server.log.max-size=100MB
http-server.log.max-history=14

# Memory Allocation (Node Heap: 192GB)
query.max-memory-per-node=140GB
query.max-total-memory-per-node=160GB

# Cluster Discovery & Communication
discovery.uri=http://trino-coordinator.internal.lakehouse.net:8080
internal-communication.shared-secret=9f8c6e2b5d4a1387e0c4b2a9d7e5f1a3c6b8d0e2f4a7b9c1d3e5f7a9b2c4d6e8

# Spill-to-Disk Settings (Local NVMe Storage)
experimental.spill-enabled=true
experimental.spiller-spill-path=/mnt/fast-nvme/trino/spill
experimental.max-spill-per-node=800GB
experimental.query-max-spill-per-node=400GB
experimental.spill-compression-codec=LZ4

# Data Exchange & Network Pipeline
exchange.client-threads=32
exchange.concurrent-request-multiplier=3
exchange.max-buffer-size=2GB
sink.max-buffer-size=1GB

# Task Processing
task.concurrency=32
task.max-worker-threads=256
task.min-drivers=64
```

### 1.3 `jvm.config` Presets

Trino 440+ runs on Java 21 LTS. Choose between the **G1GC** preset (recommended for multi-catalog federation with heavy joins) and the **ZGC** preset (for sub-second interactive BI workloads where GC pauses must remain below 5ms).

#### Coordinator `jvm.config` (G1GC, 96GB Heap)
Save this file to `/etc/trino/jvm.config` on the coordinator.

```properties
-server
-Xmx96G
-Xms96G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:MetaspaceSize=512M
-XX:MaxMetaspaceSize=2G
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/var/log/trino/dump_oom.hprof
-Djdk.attach.allowAttachSelf=true
-Dsun.reflect.inflationThreshold=1000000000
-XX:+UseG1GC
-XX:InitiatingHeapOccupancyPercent=45
-XX:G1ReservePercent=15
-XX:MaxGCPauseMillis=75
-XX:+PerfDisableSharedMem
-Xlog:gc*,gc+phases=debug:file=/var/log/trino/trino-gc.log:time,uptime,pid:filecount=10,filesize=100M
```

#### Worker `jvm.config` (Generational ZGC, 192GB Heap)
Save this file to `/etc/trino/jvm.config` on high-throughput worker nodes.

```properties
-server
-Xmx192G
-Xms192G
-XX:+UseZGC
-XX:+ZGenerational
-XX:MetaspaceSize=512M
-XX:MaxMetaspaceSize=2G
-XX:+ExitOnOutOfMemoryError
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/var/log/trino/dump_oom.hprof
-Djdk.attach.allowAttachSelf=true
-Dsun.reflect.inflationThreshold=1000000000
-XX:+UnlockDiagnosticVMOptions
-XX:GuaranteedSafepointInterval=0
-XX:+PerfDisableSharedMem
-Xlog:gc*:file=/var/log/trino/trino-gc.log:time,uptime,pid:filecount=10,filesize=100M
```

---

## 2. Enterprise Catalog Configurations

Place all catalog properties files in `/etc/trino/catalog/`.

### 2.1 Apache Iceberg + AWS Glue + Amazon S3

Save to `/etc/trino/catalog/iceberg.properties`.

```properties
connector.name=iceberg
iceberg.catalog.type=glue

# AWS Configuration & IAM Role Assumption
hive.metastore.glue.region=us-east-1
hive.metastore.glue.default-warehouse-dir=s3://lakehouse-gold-us-east-1/iceberg/
fs.native-s3.enabled=true
s3.region=us-east-1
s3.iam-role=arn:aws:iam::123456789012:role/TrinoLakehouseExecutionRole
s3.external-id=trino-production-federated
s3.endpoint=https://s3.us-east-1.amazonaws.com
s3.max-connections=500
s3.connection-timeout=5s
s3.socket-timeout=5s

# Iceberg Performance Tuning
iceberg.file-format=PARQUET
iceberg.max-partitions-per-writer=1000
iceberg.target-split-size=64MB
iceberg.split-manager-threads=32
iceberg.delete-as-join-rewrite-enabled=true
iceberg.orc.bloom-filters.enabled=true
iceberg.use-file-size-from-metadata=true

# Metastore and Manifest Caching
iceberg.metadata-cache.max-retain-duration=1h
iceberg.metadata-cache.max-size=50000
iceberg.manifest-caching.enabled=true
iceberg.manifest-caching.max-cache-size=100000
```

### 2.2 Apache Iceberg + Hive Metastore (HMS) + MinIO / Pure S3

Save to `/etc/trino/catalog/iceberg_onprem.properties`.

```properties
connector.name=iceberg
iceberg.catalog.type=hive_metastore
hive.metastore.uri=thrift://metastore-primary.internal.lakehouse.net:9083,thrift://metastore-secondary.internal.lakehouse.net:9083
hive.metastore.username=trino-iceberg

# S3 Compatible Storage (MinIO / Ceph / Dell ECS)
fs.native-s3.enabled=true
s3.endpoint=https://minio.internal.lakehouse.net:9000
s3.aws-access-key=AKIAIOSFODNN7EXAMPLE
s3.aws-secret-key=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
s3.path-style-access=true
s3.ssl.enabled=true
s3.max-connections=200

# File Formats & Read Operations
iceberg.file-format=ORC
iceberg.target-split-size=128MB
iceberg.orc.dynamic-filter-pushdown.enabled=true
```

### 2.3 Delta Lake + Amazon S3

Save to `/etc/trino/catalog/delta.properties`.

```properties
connector.name=delta_lake
hive.metastore=glue
hive.metastore.glue.region=us-east-1
fs.native-s3.enabled=true
s3.region=us-east-1
s3.iam-role=arn:aws:iam::123456789012:role/TrinoDeltaExecutionRole

# Delta Lake Reading Optimizations
delta.max-split-size=64MB
delta.metadata.cache-ttl=10m
delta.metadata.live-files.cache-size=500000
delta.checkpoint-filtering.enabled=true
delta.dynamic-filtering.enabled=true
delta.parquet.dereference-pushdown-enabled=true
```

### 2.4 PostgreSQL OLTP Store (Federation Target)

Save to `/etc/trino/catalog/aurora_pg.properties`.

```properties
connector.name=postgresql
connection-url=jdbc:postgresql://aurora-pg-cluster.cluster-c7x8wz9.us-east-1.rds.amazonaws.com:5432/production_app
connection-user=trino_federated_user
connection-password=k8#mP$9xL2!vN5qR8@zY1*wB
case-insensitive-name-matching=true

# Connection Pooling
connection-pool.enabled=true
connection-pool.max-size=64
connection-pool.idle-timeout=10m
connection-pool.max-connection-lifetime=30m

# Pushdown Configurations
postgresql.experimental.pushdown-dereference-enabled=true
join-pushdown.enabled=true
allow-drop-table=false
```

---

## 3. Production Resource Groups (`resource-groups.json`)

Trino's resource groups allocate memory, concurrency, and queue limits across distinct personas to prevent uncontrolled ad-hoc queries from starving critical automated pipelines.

Save this configuration to `/etc/trino/resource-groups.json` and configure `access-control.properties` and `config.properties` with:
```properties
resource-groups.configuration-manager=file
resource-groups.config-file=/etc/trino/resource-groups.json
```

```json
{
  "rootGroups": [
    {
      "name": "global",
      "softMemoryLimit": "85%",
      "hardConcurrencyLimit": 250,
      "maxQueued": 1000,
      "schedulingPolicy": "weighted",
      "subGroups": [
        {
          "name": "system",
          "softMemoryLimit": "10%",
          "hardConcurrencyLimit": 10,
          "maxQueued": 100,
          "schedulingPolicy": "query_priority"
        },
        {
          "name": "bi-interactive",
          "softMemoryLimit": "40%",
          "hardConcurrencyLimit": 120,
          "maxQueued": 300,
          "schedulingPolicy": "fair",
          "hardCpuLimit": "1h",
          "subGroups": [
            {
              "name": "executive-dashboards",
              "softMemoryLimit": "60%",
              "hardConcurrencyLimit": 50,
              "maxQueued": 100,
              "schedulingWeight": 3
            },
            {
              "name": "general-bi",
              "softMemoryLimit": "40%",
              "hardConcurrencyLimit": 70,
              "maxQueued": 200,
              "schedulingWeight": 1
            }
          ]
        },
        {
          "name": "etl-batch",
          "softMemoryLimit": "35%",
          "hardConcurrencyLimit": 15,
          "maxQueued": 50,
          "schedulingPolicy": "fifo",
          "hardCpuLimit": "8h"
        },
        {
          "name": "adhoc-exploratory",
          "softMemoryLimit": "15%",
          "hardConcurrencyLimit": 20,
          "maxQueued": 150,
          "schedulingPolicy": "fair",
          "hardCpuLimit": "30m"
        }
      ]
    }
  ],
  "selectors": [
    {
      "user": "admin",
      "group": "global.system"
    },
    {
      "source": ".*tableau.*",
      "user": "exec_report_svc",
      "group": "global.bi-interactive.executive-dashboards"
    },
    {
      "source": "(?i).*(superset|metabase|powerbi|tableau).*",
      "group": "global.bi-interactive.general-bi"
    },
    {
      "source": "(?i).*(airflow|dbt|dagster).*",
      "group": "global.etl-batch"
    },
    {
      "source": "(?i).*(dbeaver|datagrip|trino-cli).*",
      "group": "global.adhoc-exploratory"
    },
    {
      "group": "global.adhoc-exploratory"
    }
  ],
  "cpuQuotaPeriod": "1h"
}
```

### Resource Group Allocation Matrix

| Group Name | Soft Memory Limit | Hard Concurrency | Max Queued | Target Persona / Client |
| :--- | :--- | :--- | :--- | :--- |
| `global.system` | 10% | 10 | 100 | Metadata sync, admin scripts, cluster health |
| `global.bi-interactive.executive-dashboards` | 24% (Effective) | 50 | 100 | C-Suite dashboards, SLA-backed Tableau reports |
| `global.bi-interactive.general-bi` | 16% (Effective) | 70 | 200 | Ad-hoc dashboards (Superset, Metabase, PowerBI) |
| `global.etl-batch` | 35% | 15 | 50 | Heavy lakehouse ETL writes, dbt transformations |
| `global.adhoc-exploratory` | 15% | 20 | 150 | Analysts running arbitrary queries via DBeaver / CLI |

---

## 4. LLM-Assisted Query Optimization & EXPLAIN Plan Prompts

Use the following system prompts in an LLM interface (GPT-4o, Claude 3.5 Sonnet, etc.) to analyze execution plans and optimize distributed join topologies across catalogs.

### 4.1 Distributed Query Plan Analyzer Prompt

Copy and paste this system prompt into your LLM workspace:

```text
You are an elite Distributed Query Engine Performance Architect specialized in Trino, Presto, and Apache Iceberg internal execution engines.

Your objective is to analyze the user's provided `EXPLAIN (ANALYZE, DISTRIBUTED)` output and `SELECT` query to identify execution bottlenecks, cross-network distribution failures, memory amplification, and incorrect join orders.

You must parse the raw text output and produce an operational diagnostic report divided into the following five sections:

1. EXECUTIVE DIAGNOSTIC:
- Execution state (Wall time, CPU time, Peak Memory per Node, Total Memory).
- Primary bottleneck: CPU-bound, Memory-bound, I/O-bound (S3/HDFS), or Network-bound (Cross-node exchanges).

2. JOIN & DISTRIBUTION AUDIT:
- Verify whether table scans are using Broadcast (REPLICATED) or Partitioned (HASHED) distribution.
- Identify instances where large dimension or fact tables were incorrectly REPLICATED to all workers.
- Verify whether the build side (right input) of HashJoins is smaller than the probe side (left input). If inverted, explicitly rewrite the query to swap them or use `/*+ BROADCAST */` hints.
- Flag any Cartesian products (NestedLoopJoin) or full-cluster data redistributions (Cross-Exchange).

3. PUSH-DOWN & PRUNING VERIFICATION:
- ScanFilterProject operators: Identify if WHERE filters are pushed directly to the storage connector (Glue/Iceberg/PostgreSQL) or if raw, unpruned records are traversing the network into Trino.
- Dynamic Filtering: State whether dynamic filter consumers (DynamicFilterConsumer) exist and if Dynamic Filter pushdown was applied to upstream scans.

4. SKEW & SPILL WARNINGS:
- Identify driver runtime variance (e.g., Worker A processed 10M rows in 2s, Worker B processed 80M rows in 45s).
- Identify spill activations (experimental.spill-enabled) and identify the stage causing local SSD fallback.

5. REFACTORED SQL & SESSION PROPERTY RECIPES:
- Provide the exact refactored SQL string eliminating unnecessary cross joins, casting mismatches on join keys, or partition pruning bypasses.
- Provide a list of concrete `SET SESSION <property> = <value>;` commands designed specifically to optimize this query execution (e.g., `SET SESSION join_distribution_type = 'PARTITIONED';`, `SET SESSION hash_partition_count = 128;`).
```

### 4.2 Lakehouse Partition Pruning & Metadata Auditor Prompt

Copy and paste this prompt when diagnosing slow partition pruning on Iceberg and Delta Lake:

```text
You are an expert Data Lakehouse Storage Systems Engineer specializing in Apache Iceberg, Delta Lake metadata internals, and Trino split generation mechanics.

The user will provide you with an Iceberg table DDL, an `EXPLAIN` query plan output, and optional metadata statistics extracted from `$manifests` and `$partitions` system tables.

Analyze the input and provide an exhaustive audit based on these rules:

1. METADATA SPLIT BOTTLENECK ANALYSIS:
- Determine if the split generation overhead (Time to First Row) is excessive relative to read time.
- Identify if manifest files contain out-of-order column metrics (min/max stats) causing Trino to read excessive data files.

2. IDENTITY VS. TRANSFORM PARTITION EVALUATION:
- Inspect `WHERE` predicates in the query against table partition transformations (`days(timestamp)`, `bucket(N, col)`, `truncate(L, col)`).
- Flag any queries where a client wrapped a partitioned column in an explicit function (e.g., `WHERE date(event_time) = '2024-03-01'`) that inadvertently broke Trino's partition pruning compiler.

3. SMALL FILE COMPACTION & MANIFEST REWRITE DIRECTIVES:
- Calculate average file size per partition based on provided metrics.
- If average file size is < 64MB, generate the exact Apache Iceberg maintenance SQL procedure calls:
  * `ALTER TABLE iceberg.catalog.target_table EXECUTE optimize(file_size_threshold => '64MB')`
  * `ALTER TABLE iceberg.catalog.target_table EXECUTE remove_orphan_files(retention_threshold => '7d')`
  * `CALL iceberg.system.rewrite_manifests('schema', 'target_table')`

4. CATALYST / METASTORE LATENCY RESOLUTION:
- State whether the issue originates at the catalog layer (AWS Glue rate-limiting, Hive metastore connection exhaustion) or the S3 storage scan layer.
```

---

## 5. Deployment Verification Checklist & Runbook

Execute this verification sequence after applying any changes from this module to confirm the cluster is operating correctly before routing live analytics traffic.

### 5.1 Pre-Flight Deployment Checklist

| Step | Verification Target | Command / Validation Procedure | Success Criteria |
| :--- | :--- | :--- | :--- |
| **01** | JVM Memory Allocation | `jstat -gc <trino_pid>` | Heap size reflects `jvm.config`; Max Metaspace clamped to 2GB. |
| **02** | Worker Registration | `SELECT count(*) FROM system.runtime.nodes WHERE coordinator = false;` | Matches total expected worker count in cluster. |
| **03** | Shared Secret Auth | Check `/var/log/trino/server.log` for 403 Forbidden handshake entries. | Zero `403 Access Denied` from worker-to-coordinator communication. |
| **04** | Spill Disk Write Rights | `touch /mnt/fast-nvme/trino/spill/test.tmp && rm /mnt/fast-nvme/trino/spill/test.tmp` | User `trino:trino` has non-blocking write permissions. |
| **05** | Resource Group Rules | `SELECT * FROM system.runtime.queries;` | Queries match designated selectors (e.g., `global.etl-batch`). |

### 5.2 Federation Smoke Test Query

Execute this single federated query via the Trino CLI to confirm data integration across **Iceberg (Glue)**, **PostgreSQL**, and **Delta Lake**:

```sql
WITH regional_orders AS (
    -- Read from PostgreSQL Aurora (OLTP Engine)
    SELECT 
        order_id,
        customer_id,
        order_status,
        order_amount,
        created_at
    FROM aurora_pg.public.orders
    WHERE created_at >= CURRENT_DATE - INTERVAL '30' DAY
),
customer_profiles AS (
    -- Read from Apache Iceberg (Lakehouse Gold Layer via AWS Glue)
    SELECT 
        customer_id,
        first_name,
        last_name,
        country_code,
        tier
    FROM iceberg.customer_domain.dim_customers
    WHERE is_active = true
),
clickstream_activity AS (
    -- Read from Delta Lake (Bronze Event Pipeline)
    SELECT 
        customer_id,
        COUNT(event_id) AS total_events,
        MAX(event_timestamp) AS last_interaction
    FROM delta.telemetry.user_clicks
    WHERE event_timestamp >= CURRENT_DATE - INTERVAL '30' DAY
    GROUP BY customer_id
)
SELECT 
    c.customer_id,
    c.first_name,
    c.last_name,
    c.tier,
    COUNT(o.order_id) AS total_recent_orders,
    COALESCE(SUM(o.order_amount), 0.00) AS total_spent_usd,
    COALESCE(a.total_events, 0) AS digital_interactions_30d
FROM customer_profiles c
INNER JOIN regional_orders o 
    ON c.customer_id = o.customer_id
LEFT JOIN clickstream_activity a 
    ON c.customer_id = a.customer_id
WHERE c.country_code IN ('US', 'CA', 'GB')
GROUP BY 
    c.customer_id,
    c.first_name,
    c.last_name,
    c.tier,
    a.total_events
ORDER BY total_spent_usd DESC
LIMIT 50;
```

---

## 6. Real-World Execution Plan Tuning Example

### 6.1 Unoptimized Input (`EXPLAIN ANALYZE`)

The following execution output demonstrates an unoptimized federated join between an Iceberg fact table and an unindexed PostgreSQL customer table:

```text
Fragment 0 [SINGLE]
    Output layout: [sum, customer_id]
    Output: 100 rows
    - Aggregate[GLOBAL] => [sum:double, customer_id:bigint]
        - LocalExchange[SINGLE] () => [sum:double, customer_id:bigint]
            - RemoteSource[1] => [sum:double, customer_id:bigint]

Fragment 1 [SOURCE]
    Output layout: [sum, customer_id]
    - Aggregate[PARTIAL] => [sum:double, customer_id:bigint]
        - ScanFilterProject[table = iceberg:lakehouse_gold:fact_transactions, dynamicFilters = {}]
            Estimates: {rows: 250000000 (2.4GB), cpu: 2.4G, memory: 0B, network: 0B}
            CPU: 4.2m, Scheduled: 6.8m, Blocked: 0ns, Output: 250000000 rows (2.4GB)
            Input: 250000000 rows (2.4GB), Filtered: 0.00%
            
Fragment 2 [SOURCE]
    Output layout: [customer_id]
    - ScanFilterProject[table = aurora_pg:public:customers]
        Estimates: {rows: 5000000 (45MB), cpu: 45M, memory: 0B, network: 0B}
        CPU: 18.2s, Scheduled: 22.1s, Blocked: 0ns, Output: 5000000 rows (45MB)
        Input: 5000000 rows (45MB), Filtered: 0.00%
```

### 6.2 Analysis & Identified Flaws

1. **Missing Dynamic Filtering**: The scan on `iceberg:lakehouse_gold:fact_transactions` shows `dynamicFilters = {}`. All 250 million rows are read from S3 because no runtime filtering from the inner join was pushed down into the manifest file evaluations.
2. **Missing Join Node Pushdown**: The PostgreSQL scan reads all 5,000,000 records across the network without applying a pushdown filter on target customer segments.
3. **Partition Scanning Flaw**: The scan of `fact_transactions` processed 250 million rows with `Filtered: 0.00%`, indicating partition pruning was not applied (the query likely lacked the required partition column in the `WHERE` clause).

### 6.3 Corrected Production Implementation

```sql
-- Step 1: Force dynamic filtering and CBO re-planning
SET SESSION dynamic_filtering_mode = 'LARGE';
SET SESSION join_distribution_type = 'PARTITIONED';
SET SESSION postgresql.experimental.pushdown_dereference_enabled = true;

-- Step 2: Query refactored with partition pruning and explicit join ordering
SELECT 
    c.customer_id,
    SUM(t.transaction_amount) AS total_spent
FROM iceberg.lakehouse_gold.fact_transactions t
INNER JOIN aurora_pg.public.customers c 
    ON t.customer_id = c.customer_id
WHERE 
    -- Explicit Iceberg partition predicate (daily partition)
    t.transaction_date >= DATE '2024-01-01'
    AND t.transaction_date < DATE '2024-04-01'
    -- PostgreSQL pushdown predicate
    AND c.account_status = 'ACTIVE'
GROUP BY 
    c.customer_id
LIMIT 100;
```

This corrected query reduces the input scan from **250,0

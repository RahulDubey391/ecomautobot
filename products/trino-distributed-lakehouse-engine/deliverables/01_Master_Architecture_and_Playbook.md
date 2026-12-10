# Module 1: Complete Architecture & Core Playbook

## 1. High-Performance Topology & Memory Management

Trino decouples compute state from storage state. The coordinator accepts incoming SQL statements, parses them, analyzes the AST (Abstract Syntax Tree), generates distributed physical execution plans via the Cost-Based Optimizer (CBO), and schedules pipeline stages across a dynamic cluster of stateless workers.

```
+---------------------------------------------------------------------------------------+
|                                    CLIENT APPLICATION                                 |
|                     (BI Tools, Airflow, PyTrino, Trino CLI, dbt)                       |
+---------------------------------------------------------------------------------------+
                                            | HTTPS / JDBC / ODBC :8443
                                            v
+---------------------------------------------------------------------------------------+
|                                   TRINO COORDINATOR                                   |
|  +------------------------+  +--------------------------+  +-----------------------+  |
|  | Parser / Query Planner |  | Cost-Based Optimizer CBO |  |   Query Coordinator   |  |
|  +------------------------+  +--------------------------+  +-----------------------+  |
|  +---------------------------------------------------------------------------------+  |
|  | Dynamic Catalog Engine / Metastore Client Cache (Hive Metastore / Iceberg REST) |  |
|  +---------------------------------------------------------------------------------+  |
+---------------------------------------------------------------------------------------+
             |                                    |                             |
      Internal RPC / Flow Control          Internal RPC                  Internal RPC
             v                                    v                             v
+------------------------+       +------------------------+    +------------------------+
|      TRINO WORKER 1    |       |      TRINO WORKER 2    |    |      TRINO WORKER N    |
| +--------------------+ |       | +--------------------+ |    | +--------------------+ |
| | Driver Pipeline 1  | |       | | Driver Pipeline 1  | |    | | Driver Pipeline 1  | |
| +--------------------+ |       | +--------------------+ |    | +--------------------+ |
| | Driver Pipeline 2  | |       | | Driver Pipeline 2  | |    | | Driver Pipeline 2  | |
| +--------------------+ |       | +--------------------+ |    | +--------------------+ |
| +--------------------+ |       | +--------------------+ |    | +--------------------+ |
| | Local SSD Cache    | |       | | Local SSD Cache    | |    | | Local SSD Cache    | |
| +--------------------+ |       | +--------------------+ |    | +--------------------+ |
+------------------------+       +------------------------+    +------------------------+
             \                               |                                 /
              +------------------------------+--------------------------------+
                                             | Split Retrieval / Parquet Reads
                                             v
               +------------------------------------------------------------+
               |                  OBJECT STORAGE & METASTORE                |
               |   - S3 / MinIO Lakehouse (Apache Iceberg & Delta Lake)     |
               |   - Relational OLTP Stores (PostgreSQL, MySQL, Oracle)     |
               +------------------------------------------------------------+
```

### Memory Architecture Model

Modern Trino (version 400+) operates on a unified single-pool memory model. The historical `reserved` pool is permanently disabled to eliminate deadlock-prone head-of-line blocking:

*   **JVM Max Heap (`-Xmx`)**: Sized at 75–80% of total host physical memory. The remaining 20–25% is reserved for native kernel allocations, OS page cache, direct memory buffers used by Netty/transport, and connector native overhead.
*   **Query Max Total Memory Per Node (`query.max-total-memory-per-node`)**: Limits the combined user and system memory that a single query can consume on a single worker node.
*   **Query Max Memory Per Node (`query.max-memory-per-node`)**: Limits strict user space (hash aggregation tables, join hash tables, window operator buffers) per worker node. Set this to ~70% of `query.max-total-memory-per-node`.
*   **Spill-To-Disk**: Activates when non-recoverable joins and aggregations exceed allocated memory thresholds, preventing `EXCEEDED_MEMORY_LIMIT` runtime aborts at the cost of disk I/O latency.

```
Total Physical Host RAM: 128 GB
+-----------------------------------------------------------------------------------+
| OS Kernel, Page Cache, Off-Heap Memory Buffers (Netty / JVM Direct): 28 GB        |
+-----------------------------------------------------------------------------------+
| Trino JVM Max Heap (-Xmx): 100 GB                                                 |
|  +------------------------------------------------------------------------------+ |
|  | General Memory Pool (All Queries & Operators): 80 GB                         |
|  |  +-------------------------------------------------------------------------+ | |
|  |  | Per-Query Max Memory Per Node: 20 GB (User Aggregations/Joins)           | | |
|  |  +-------------------------------------------------------------------------+ | |
|  |  | Per-Query Max Total Memory Per Node: 28 GB (Includes internal framework)  | | |
|  |  +-------------------------------------------------------------------------+ | |
|  +------------------------------------------------------------------------------+ |
|  | System / Headroom: 20 GB (Short-lived objects, garbage collection space)      | |
|  +------------------------------------------------------------------------------+ |
+-----------------------------------------------------------------------------------+
```

### Coordinator Configuration

#### `/etc/trino/jvm.config`
```text
-server
-Xmx100G
-XX:+UseG1GC
-XX:G1ReservePercent=15
-XX:InitiatingHeapOccupancyPercent=45
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError
-Djdk.attach.allowAttachSelf=true
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/var/log/trino/dump.hprof
-Djava.security.egd=file:/dev/urandom
```

#### `/etc/trino/config.properties`
```properties
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=8080
http-server.https.enabled=true
http-server.https.port=8443
http-server.https.keystore.path=/etc/trino/certs/keystore.p12
http-server.https.keystore.key=ProductionSecretKeystorePassword456!

discovery.uri=https://coordinator.trino.lakehouse.internal:8443

query.max-memory=2TB
query.max-total-memory=3TB
query.max-memory-per-node=20GB
query.max-total-memory-per-node=28GB
query.max-execution-time=2h
query.max-planning-time=5m

spill-enabled=true
spiller-spill-path=/mnt/fast-nvme-spill/trino-spill
max-spill-per-node=500GB
query-max-spill-per-node=100GB

exchange.client-threads=64
task.concurrency=16
task.max-worker-threads=64
task.min-drivers=32
```

### Worker Configuration

#### `/etc/trino/config.properties`
```properties
coordinator=false
http-server.http.port=8080
http-server.https.enabled=true
http-server.https.port=8443
http-server.https.keystore.path=/etc/trino/certs/keystore.p12
http-server.https.keystore.key=ProductionSecretKeystorePassword456!

discovery.uri=https://coordinator.trino.lakehouse.internal:8443

query.max-memory-per-node=20GB
query.max-total-memory-per-node=28GB

spill-enabled=true
spiller-spill-path=/mnt/fast-nvme-spill/trino-spill
max-spill-per-node=500GB
query-max-spill-per-node=100GB

exchange.client-threads=64
task.concurrency=16
task.max-worker-threads=64
task.min-drivers=32
```

---

## 2. Distributed Cost-Based Optimizer (CBO) Engine

The Trino Cost-Based Optimizer relies on accurate table, partition, and column statistics to calculate execution tree costs, selecting between broadcast and partitioned joins, reordering multi-table joins, and applying dynamic pushdown filtering.

```
       +---------------------------------------------------------+
       |               Logical Query Plan from AST               |
       |  (e.g., SELECT * FROM large_fact JOIN small_dim ON ...) |
       +---------------------------------------------------------+
                                    |
                                    v
       +---------------------------------------------------------+
       |              Cost-Based Optimizer Engine                |
       |  - Consults Connector Metadata for Table Statistics     |
       |  - Calculates Memory Cost, CPU Cost, and Network Cost   |
       +---------------------------------------------------------+
             /                                             \
  Without CBO / Missing Stats                       With CBO / Stats Present
            v                                               v
+-------------------------------+               +-------------------------------+
|     Cross-Network Join        |               |   Optimized Broadcast Join    |
| - Both tables partitioned     |               | - Small table replicated      |
| - Massive shuffle over network|               | - Large table read locally    |
| - Execution Time: 45s         |               | - Execution Time: 1.2s        |
+-------------------------------+               +-------------------------------+
```

### Core CBO Settings in `config.properties`

```properties
# Global Cost-Based Optimizer Switch
optimizer.join-reordering-strategy=AUTOMATIC
optimizer.max-reordered-joins=9
join-distribution-type=AUTOMATIC

# Dynamic Filtering Optimization
enable-dynamic-filtering=true
dynamic-filtering.small-partitioned-subquery-threshold=200MB

# Statistics and Cost Calculations
optimizer.join-multi-clause-independence-factor=0.75
optimizer.nested-loop-join-pages=100
optimizer.experimental-features-enabled=true
```

### Join Execution Decisions

| Join Type | Strategy | Memory Impact | Network Overhead | Trigger Conditions |
| :--- | :--- | :--- | :--- | :--- |
| **Broadcast** | Right-side table is replicated to every worker node processing left-side data. | Multiplied by total active workers. | Low network shuffle; high initial distribution cost. | Right table footprint is smaller than `dynamic-filtering.small-partitioned-subquery-threshold` (e.g., dimension table). |
| **Partitioned (Distributed Hash)** | Both tables are hashed on the join keys and shuffled over the cluster network. | Divided evenly across all worker nodes. | High network serialization and deserialization load. | Both tables are large; memory on any single worker is insufficient to hold the right table build side. |

### Enforcing Statistics Generation

For the CBO to optimize queries, collect table statistics using explicit SQL commands:

```sql
-- Analyze table statistics for Iceberg catalog
ANALYZE iceberg.production.customer_transactions;

-- Validate collected column statistics
SHOW STATS FOR iceberg.production.customer_transactions;
```

Expected output confirms dynamic histogram collection:

```
 column_name  | data_size | null_fraction | distinct_values_count | low_value | high_value 
--------------+-----------+---------------+-----------------------+-----------+------------
 txn_id       | NULL      | 0.0           | 250000000.0           | 1         | 250000000  
 customer_id  | NULL      | 0.0001        | 12000000.0            | 1000      | 99999999   
 amount       | 8.0       | 0.0           | 450000.0              | 0.01      | 50000.00   
 txn_date     | NULL      | 0.0           | 1825.0                | 2020-01-01| 2024-12-31 
 NULL         | NULL      | NULL          | NULL                  | NULL      | NULL       
```

---

## 3. Table Format Metadata & Data Caching

Trino leverages direct object storage metadata optimization. Without caching, multi-partition Iceberg or Delta Lake queries spend up to 70% of execution time resolving metadata JSON, Avro manifests, and checkpoint Parquet files over high-latency S3 APIs.

### Iceberg REST Catalog with NVMe Local Data Caching

Configure `/etc/trino/catalog/iceberg.properties`:

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://iceberg-rest.lakehouse.internal:8181
iceberg.rest-catalog.warehouse=s3://lakehouse-gold-bucket/warehouse

hive.s3.endpoint=https://s3.us-east-1.amazonaws.com
hive.s3.path-style-access=false
hive.s3.ssl.enabled=true
hive.s3.aws-access-key=AKIAEXAMPLEACCESSKEY01
hive.s3.aws-secret-key=EXAMPLESECRETKEYDONOTEXPOSEINPLAINPLAINTEXT99

# Manifest and Snapshot Cache Configuration
iceberg.metadata-cache.enabled=true
iceberg.metadata-cache.max-size=500000
iceberg.metadata-cache.ttl=1h

# Local Built-in NVMe Block Caching
cache.enabled=true
cache.type=alluxio
cache.base-directory=/mnt/nvme-cache/trino-cache
cache.max-cache-size=1200GB
cache.alluxio.max-cache-size=1200GB

# File Format Optimizations
iceberg.file-format=PARQUET
iceberg.parquet.optimized-reader.enabled=true
parquet.optimized-nested-reader.enabled=true
parquet.bloom-filters.enabled=true
parquet.max-read-block-size=64MB
```

### Delta Lake Native Catalog Configuration

Configure `/etc/trino/catalog/delta.properties`:

```properties
connector.name=delta_lake
hive.metastore.uri=thrift://metastore.lakehouse.internal:9083

hive.s3.endpoint=https://s3.us-east-1.amazonaws.com
hive.s3.aws-access-key=AKIAEXAMPLEACCESSKEY01
hive.s3.aws-secret-key=EXAMPLESECRETKEYDONOTEXPOSEINPLAINPLAINTEXT99

# Delta Transaction Log / Checkpoint Cache
delta.metadata.cache-ttl=30m
delta.metadata.cache-missing=false
delta.metadata.live-files.cache-size=1000000

# Pushdown and Data Skipping
delta.pushdown-dereference-enabled=true
delta.parquet.dereference-pushdown-enabled=true
delta.checkpoint-filtering-enabled=true

# NVMe Block Caching on Workers
cache.enabled=true
cache.type=alluxio
cache.base-directory=/mnt/nvme-cache/trino-cache
cache.max-cache-size=1200GB
```

---

## 4. Dynamic Catalog Discovery & Hot-Reloading

Modern enterprise data architectures require adding or reconfiguring catalogs without restarting the coordinator and workers, avoiding disruption to long-running analytical queries.

Trino includes a native dynamic catalog management subsystem. Catalogs can be dynamically synchronized, validated, and managed via secure file-watchers or the Trino Dynamic Catalog API.

```
+---------------------------------------------------------------------------------------+
|                                    GitOps Catalog Repo                                |
|                        (Contains: iceberg.properties, delta.properties)               |
+---------------------------------------------------------------------------------------+
                                            |
                                            v  Git Webhook / Pipeline Run
+---------------------------------------------------------------------------------------+
|                             Deployment Sync Script Engine                             |
|                           (/usr/local/bin/sync_catalogs.sh)                           |
+---------------------------------------------------------------------------------------+
        |                                                               |
        | Direct Node Copy                                              | Dynamic REST Notification
        v                                                               v
+------------------------------------+          +--------------------------------------+
|   Local Coordinator Disk Path      |          |  Trino Coordinator Connector Engine  |
|     `/etc/trino/catalog/*`         |          |    `POST /v1/catalog` Management     |
+------------------------------------+          +--------------------------------------+
```

### Automated Hot-Reload Sync Script

Deploy this bash script `/usr/local/bin/sync_catalogs.sh` to dynamic runners or via Cron on the Trino Coordinator:

```bash
#!/usr/bin/env bash
set -euo pipefail

CATALOG_SOURCE_DIR="/opt/git-repo/lakehouse-catalogs"
TRINO_CATALOG_TARGET="/etc/trino/catalog"
TRINO_CLI="/usr/local/bin/trino"
COORDINATOR_URL="https://127.0.0.1:8443"
TRINO_USER="catalog_admin"
TRINO_PASSWORD="CatalogAdminSecurePassword2024!"

echo "[INFO] Starting dynamic catalog synchronization..."

# Track changes between the source repo and the live configuration directory
for catalog_file in "${CATALOG_SOURCE_DIR}"/*.properties; do
    catalog_name=$(basename "${catalog_file}" .properties)
    target_file="${TRINO_CATALOG_TARGET}/${catalog_name}.properties"

    if [ ! -f "${target_file}" ] || ! cmp -s "${catalog_file}" "${target_file}"; then
        echo "[INFO] Detected changes in catalog: ${catalog_name}. Updating..."
        cp "${catalog_file}" "${target_file}"
        chmod 640 "${target_file}"

        # If system dynamic connector is enabled, submit hot-reload command
        $TRINO_CLI \
            --server "${COORDINATOR_URL}" \
            --user "${TRINO_USER}" \
            --password \
            --insecure \
            --execute "CALL system.reload_catalog('${catalog_name}')" \
            <<< "${TRINO_PASSWORD}" || {
                echo "[WARN] Dynamic reload returned non-zero. Falling back to next poll."
            }
        echo "[SUCCESS] Catalog ${catalog_name} updated successfully."
    fi
done

echo "[INFO] Catalog synchronization loop complete."
```

---

## 5. Enterprise Security Hardening Architecture

Enterprise Trino deployments require a multi-tier security perimeter: external client-to-coordinator TLS, identity assertion through OpenID Connect (OIDC), internode mTLS encryption, and fine-grained authorization via role-based access control (RBAC).

```
                      INTERNET / INTRANET
                               |
                               | HTTPS / WSS :8443
                               | Bearer Token (JWT / OIDC)
                               v
               +-------------------------------+
               |       TRINO COORDINATOR       |
               |  - TLS 1.3 Termination        |
               |  - Okta / OIDC JWT Validator  |
               |  - Group-to-Role Mapping      |
               |  - RBAC Access Controller     |
               +-------------------------------+
                               |
                               | Internal mTLS Communication
                               | Port :8444
                               v
            +--------------------------------------+
            |            TRINO WORKER              |
            | - Client Auth: REQUIRED (Mutual TLS) |
            | - Encrypted Data Exchange Shuffle    |
            +--------------------------------------+
```

### OIDC Authentication Setup with Okta / Keycloak

Add the following to `/etc/trino/config.properties` on the Coordinator:

```properties
# Web UI and API Authentication
http-server.authentication.type=OAUTH2

oauth2.issuer=https://auth.company.internal/oauth2/default
oauth2.client-id=0oaabcdef1234567890
oauth2.client-secret=LiveProductionOktaOauth2ClientSecretKey987654321
oauth2.scopes=openid,email,profile,groups
oauth2.principal-field=email
oauth2.groups-field=groups
oauth2.user-mapping.pattern=(.*)@company\.com
oauth2.user-mapping.expression=$1
```

### Internode Mutual TLS (mTLS) Encryption

Generate internal certificates and apply these settings to `/etc/trino/config.properties` across **all** coordinator and worker nodes:

```properties
# Internal Cluster Wire Encryption
internal-communication.shared-secret=SuperSecureClusterSharedTokenKey8888!
internal-communication.https.enabled=true
internal-communication.https.keystore.path=/etc/trino/certs/internode-keystore.p12
internal-communication.https.keystore.key=InternalClusterKeystorePassword789!
internal-communication.https.trust-store.path=/etc/trino/certs/internode-truststore.p12
internal-communication.https.trust-store.key=InternalClusterTruststorePassword789!
internal-communication.https.required=true
```

### System & Catalog RBAC Access Engine

Create `/etc/trino/access-control.properties`:

```properties
access-control.name=file
security.config-file=/etc/trino/access-control.json
security.refresh-period=1m
```

Create `/etc/trino/access-control.json`:

```json
{
  "catalogs": [
    {
      "user": "admin",
      "catalog": ".*",
      "allow": "all"
    },
    {
      "group": "data_engineers",
      "catalog": "(iceberg|delta|postgres)",
      "allow": "all"
    },
    {
      "group": "data_analysts",
      "catalog": "iceberg",
      "allow": "read-only"
    },
    {
      "group": "data_analysts",
      "catalog": "postgres",
      "allow": "none"
    }
  ],
  "schemas": [
    {
      "group": "data_analysts",
      "schema": "production.*",
      "owner": false
    }
  ],
  "tables": [
    {
      "group": "data_analysts",
      "catalog": "iceberg",
      "schema": "production",
      "table": "customer_pii",
      "columns": [
        {
          "name": "ssn",
          "allow": "none"
        },
        {
          "name": "credit_card_number",
          "allow": "none"
        },
        {
          "name": ".*",
          "allow": "all"
        }
      ],
      "allow": "select"
    },
    {
      "group": "data_analysts",
      "catalog": "iceberg",
      "schema": "production",
      "table": "(?!customer_pii).*",
      "allow": "select"
    }
  ]
}
```

---

## 6. Production Verification, Diagnostics & Runbooks

Verify all optimization pipelines, distributed joins, and metadata caches using these operational scripts and Prometheus alerting rules.

### Production Verification Checklist

| Step | Component | Verification Command / Target | Success Criteria |
| :--- | :--- | :--- | :--- |
| 1 | **Topology** | `SELECT * FROM system.runtime.nodes WHERE status = 'active';` | Returns all expected workers; coordinator is not listing task work if isolated. |
| 2 | **CBO Validation** | `EXPLAIN (TYPE DISTRIBUTED) SELECT ...` | Plan explicitly lists `Distribution: BROADCAST` or `Distribution: PARTITIONED` based on statistics. |
| 3 | **Cache Function** | `jmx.current."trino.plugin.iceberg:name=cache,type=cachingfilesystem"` | Metric `CacheHitRate` is greater than 0.85 after initial query warmup. |
| 4 | **Security** | `curl -k -I https://coordinator.trino.lakehouse.internal:8443/v1/info` | Returns `HTTP/1.1 401 Unauthorized` without an OAuth2 Bearer token. |

### CBO Execution Diagnostic Query

Execute this query via the CLI to check whether dynamic filtering and distributed hash partitions are applied properly:

```sql
EXPLAIN ANALYZE
SELECT 
    c.customer_id,
    c.email,
    sum(t.amount) AS total_spend
FROM 
    iceberg.production.customers c
JOIN 
    iceberg.production.customer_transactions t
ON 
    c.customer_id = t.customer_id
WHERE 
    t.txn_date >= DATE '2024-01-01'
GROUP BY 
    c.customer_id, 
    c.email
ORDER BY 
    total_spend DESC 
LIMIT 10;
```

#### Diagnostic Plan Review
When analyzing the output from `EXPLAIN ANALYZE`:
1. Check **Dynamic Filter Consumers**: Confirm that the scan stage on `customer_transactions` lists dynamic filter IDs registered by the `customers` probe side.
2. Review **Input Split Metrics**: Compare input data sizes against read times to verify local SSD cache utilization. Look for `Input: X rows, Y GB; Read from cache: Y GB`.
3. Check **Memory Spilling**: Verify `Spilled Data: 0B`. If spilling occurred, evaluate whether `query.max-memory-per-node` should be raised or if join order reordering failed due to stale stats.

### Critical Prometheus Alerts Configuration

Save to `/etc/prometheus/alert_rules_trino.yml`:

```yaml
groups:
  - name: TrinoProductionAlerts
    rules:
      - alert: TrinoWorkerDown
        expr: count(trino_nodes{status="active"}) < 10
        for: 2m
        labels:
          severity: critical
          tier: lakehouse
        annotations:
          summary: "Trino active worker node count dropped below threshold"
          description: "Cluster has only {{ $value }} active workers out of 10 configured. Immediately check worker JVM metrics, OOM logs, and node health."

      - alert: TrinoHighMemoryUsage
        expr: (trino_execution_general_pool_memory_used_bytes / trino_execution_general_pool_total_memory_bytes) > 0.90
        for: 5m
        labels:
          severity: warning
          tier: lakehouse
        annotations:
          summary: "Trino General Memory Pool usage exceeds 90%"
          description: "General memory pool is running at {{ $value | humanizePercentage }}. Long running analytical queries risk being canceled or triggering disk spills."

      - alert: TrinoFrequentSpillToDisk
        expr: rate(trino_execution_spiller_spilled_bytes_total[5m]) > 500000000
        for: 5m
        labels:
          severity: warning
          tier: lakehouse
        annotations:
          summary: "Trino excessive disk spilling detected"
          description: "Spill subsystem is writing at rate of {{ $value | humanize1024 }}B/s. Indicates poorly optimized join order or insufficient per-query node memory allocations."

      - alert: TrinoLowCacheHitRatio
        expr: (rate(trino_cache_hits_total[10m]) / (rate(trino_cache_hits_total[10m]) + rate(trino_cache_misses_total[10m]))) < 0.60
        for: 30m
        labels:
          severity: page
          tier: lakehouse
        annotations:
          summary: "Trino NVMe Data Cache hit ratio below baseline"
          description: "Cache hit ratio dropped to {{ $value | humanizePercentage }}. Performance on primary lakehouse tables will degrade to object storage latency bounds."
```

### Direct Diagnostic SQL Command Matrix

Run these diagnostic commands directly within the Trino CLI to identify performance bottlenecks:

```sql
-- 1. Identify currently running queries consuming the most memory
SELECT 
    query_id,
    state,
    user,
    query,
    elapsed_time,
    total_cpu_time,
    total_memory_reservation,
    spilled_data_size
FROM 
    system.runtime.queries
WHERE 
    state = 'RUNNING'
ORDER BY 
    total_memory_reservation DESC
LIMIT 5;

-- 2. Inspect active worker task and thread saturation
SELECT 
    node_id,
    http_uri,
    running_splits,
    queued_splits,
    completed_splits
FROM 
    system.runtime.tasks
ORDER BY 
    running_splits DESC
LIMIT 10;

-- 3. Confirm status of Iceberg metadata caching performance
SELECT 
    node,
    hit_count,
    miss_count,
    load_success_count,
    load_failure_count
FROM 
    jmx.current."trino.plugin.iceberg:name=cache,type=cachingfilesystem"
LIMIT 10;
```

---

## 7. High-Volume Production Deployment Checklist

Before deploying this architecture into mission-critical production:

- [ ] Disable the legacy `reserved` pool across all nodes (`config.properties` has no `reserved` pool parameters).
- [ ] Mount independent high-speed NVMe drives specifically for `spiller-spill-path` and `cache.base-directory`. Do not use root volumes.
- [ ] Verify that JVM Max Heap (`-Xmx`) does not exceed 80% of node memory to prevent the Linux Out-Of-Memory (OOM) killer from terminating workers.
- [ ] Ensure that swap memory is completely disabled on every worker node host (`swapoff -a`).
- [ ] Run `ANALYZE` statements on the top 20 most frequently joined Lakehouse tables to populate statistics for the Cost-Based Optimizer.
- [ ] Audit TLS configurations: Verify port `8443` responds with valid non-self-signed certificates and enforce internode mTLS with `internal-communication.shared-secret`.
- [ ] Verify that `task.concurrency` aligns with worker CPU cores (recommended value: equal to physical CPU cores, maximum 32).
- [ ] Test the failure response: Terminate one worker during a query to verify network retry and split rescheduling behavior.

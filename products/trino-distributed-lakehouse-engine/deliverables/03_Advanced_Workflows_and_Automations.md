# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

This module delivers battle-tested production blueprints for enterprise Trino deployments. You will implement cross-engine federated joins across distributed object storage and transactional engines, configure bulletproof fault-tolerant execution (Tardigrade) with AWS S3 exchange spooling, deploy event-driven worker auto-scaling on Kubernetes using KEDA and Trino JMX metrics, and dissect distributed execution plans using low-level `EXPLAIN ANALYZE` teardowns.

---

## 1. Multi-Source Federated Join Architecture Blueprint

In a modern enterprise lakehouse, analytical queries regularly bridge slow-changing corporate master data, high-velocity clickstream event logs, and operational transactional records. Trino acts as the zero-copy compute plane unifying these heterogeneous engines.

### Enterprise Scenario
We must join:
1. **Fact Table (Clickstream Events):** Apache Iceberg backed by AWS S3 (`lakehouse_iceberg.events.page_views`).
2. **Dimension Table (User Profiles & Marketing Attribution):** Delta Lake backed by Azure ADLS Gen2 / AWS S3 (`lakehouse_delta.marketing.attribution_profiles`).
3. **Operational Core Data (Live Billing & Account Tiers):** PostgreSQL database (`oltp_core.public.accounts`).

```
                    +-----------------------------------+
                    |         Client / BI Tool          |
                    +-----------------+-----------------+
                                      |
                                      | Distributed SQL Query
                                      v
                    +-----------------------------------+
                    |     Trino Distributed Cluster     |
                    |     (Coordinator + Dynamic)       |
                    +----+------------+------------+----+
                         |            |            |
         Catalog: Iceberg|     Catalog: Delta      | Catalog: PostgreSQL
                         |            |            |
                         v            v            v
                 +------------+ +------------+ +------------+
                 |  AWS S3    | | Azure ADLS | | PostgreSQL |
                 | (Iceberg)  | |  (Delta)   | |  (RDS/OLTP)|
                 +------------+ +------------+ +------------+
```

### Production Catalog Configurations

Save these files within your Trino `/etc/trino/catalog/` directory:

#### `lakehouse_iceberg.properties`
```properties
connector.name=iceberg
iceberg.file-format=PARQUET
iceberg.catalog.type=glue
hive.metastore.glue.region=us-east-1
iceberg.max-partitions-per-writer=100
iceberg.security=read_only
fs.native-s3.enabled=true
s3.region=us-east-1
s3.endpoint=https://s3.us-east-1.amazonaws.com
s3.max-connections=500
s3.socket-connect-timeout=5s
s3.socket-read-timeout=15s
# Optimization: Enable dynamic partition pruning & pushdown
iceberg.dynamic-filtering.enabled=true
iceberg.compression-codec=ZSTD
```

#### `lakehouse_delta.properties`
```properties
connector.name=delta_lake
delta.metadata.cache-ttl=10m
hive.metastore=glue
hive.metastore.glue.region=us-east-1
fs.native-s3.enabled=true
s3.region=us-east-1
delta.max-partitions-per-writer=100
delta.enable-non-concurrent-writes=false
# Optimization: Read parity settings
delta.query-partition-filter-required=false
delta.dynamic-filtering.enabled=true
```

#### `oltp_core.properties`
```properties
connector.name=postgresql
connection-url=jdbc:postgresql://aurora-pg-cluster.internal.net:5432/core_banking
connection-user=trino_read_replica
connection-password=k8s-vault-injected-credential
case-insensitive-name-matching=true
# Split management & connection pooling
postgresql.experimental.split-manager.split-size=65536
connection.pool.enabled=true
connection.pool.max-idle=16
connection.pool.max-size=64
connection.pool.min-idle=8
```

### Optimized Cross-Engine SQL Blueprint

This query computes 30-day user engagement correlated with subscription tiers and marketing attribution. It executes dynamic filtering on Iceberg, filters Delta on projection-pruned partition boundaries, and parallelizes split fetches across the PostgreSQL JDBC boundary.

```sql
WITH billing_cohort AS (
    -- Read from operational Postgres instance
    SELECT 
        account_id,
        tier_level,
        billing_status,
        country_code
    FROM oltp_core.public.accounts
    WHERE billing_status = 'ACTIVE'
      AND created_at >= TIMESTAMP '2023-01-01 00:00:00 UTC'
),
marketing_segments AS (
    -- Read from Delta Lake table
    SELECT 
        user_uuid,
        account_id,
        acquisition_channel,
        campaign_id
    FROM lakehouse_delta.marketing.attribution_profiles
    WHERE platform = 'web'
),
event_metrics AS (
    -- Read from Iceberg fact table using Dynamic Filtering pushdown
    SELECT 
        e.user_uuid,
        COUNT(e.event_id) AS total_engagements,
        SUM(e.view_duration_ms) / 1000.0 AS engagement_duration_sec,
        MAX(e.event_timestamp) AS last_active_timestamp
    FROM lakehouse_iceberg.events.page_views e
    WHERE e.partition_date >= CURRENT_DATE - INTERVAL '30' DAY
    GROUP BY e.user_uuid
)
SELECT 
    b.tier_level,
    b.country_code,
    m.acquisition_channel,
    COUNT(DISTINCT m.user_uuid) AS active_subscribers,
    SUM(e.total_engagements) AS aggregate_engagements,
    ROUND(AVG(e.engagement_duration_sec), 2) AS mean_engagement_sec
FROM billing_cohort b
JOIN marketing_segments m 
    ON b.account_id = m.account_id
JOIN event_metrics e 
    ON m.user_uuid = e.user_uuid
GROUP BY 
    b.tier_level,
    b.country_code,
    m.acquisition_channel
ORDER BY 
    aggregate_engagements DESC;
```

### Performance Tuning Checklist for Cross-Engine Federation

| Optimization Area | Directive / Property | Operational Rationale |
| :--- | :--- | :--- |
| **Join Distribution** | `SET SESSION join_distribution_type = 'AUTOMATIC';` | Lets the Cost-Based Optimizer (CBO) choose between `BROADCAST` and `PARTITIONED` based on table statistics. |
| **Dynamic Filtering** | `SET SESSION enable_dynamic_filtering = true;` | Intercepts dynamic filter IDs on the probe side of the Iceberg scan to minimize object storage scan throughput. |
| **RDBMS Pushdown** | `postgresql.experimental.split-manager.split-size=65536` | Prevents a single worker thread from bottlenecking PostgreSQL; parallelizes JDBC reads across primary key bounds. |
| **Projection Pruning** | Explicit columns in CTEs; avoid `SELECT *` | Prevents scanning Parquet/ORC row groups in Iceberg/Delta that contain unused payload or JSON metadata columns. |
| **Connector Limits** | `SET SESSION oltp_core.query_pushdown_enabled = true;` | Ensures filters like `billing_status = 'ACTIVE'` execute directly within the PostgreSQL database engine. |

---

## 2. Fault-Tolerant Execution (Tardigrade Engine) with S3 Spooling

Trino's default pipelined memory execution model drops queries if any single worker fails. The Fault-Tolerant Execution (FTE) architecture replaces pipelined exchange states with durable spooled checkpoints on object storage. If a worker is terminated by AWS EC2 Spot eviction or a Kubernetes OOMKilled signal, Trino replays only the failed task without restarting the entire multi-hour query.

```
Pipelined Engine (Default):
[Worker 1] ---> In-Memory Pipeline (HTTP) ---> [Worker 2]  (Failure = Query Abortion)

Fault-Tolerant Execution Engine (Tardigrade):
[Worker 1] ---> Spool Stage Checkpoint ---> [AWS S3 Spool Bucket]
                                                    |
                                   (Worker Failure In Stage 2)
                                                    v
                               [Re-scheduled Worker 3 Reads from S3]
```

### Coordinator Configuration: `config.properties`
Append these directives to the Trino Coordinator `config.properties`:

```properties
# Fault-Tolerant Engine Activation
retry-policy=TASK
query.low-memory-killer.enabled=false

# Task Retry Limits
fault-tolerant-execution-task-memory=8GB
fault-tolerant-execution-max-task-split-count=512
fault-tolerant-execution-arbitrary-hash-aggregate-lossy-limit=10000000
query.remote-task.max-error-duration=15m
exchange.retry-count=5

# Intermediate Data Spooling Policy
exchange.data-encoding=LZ4
exchange.max-buffer-size=256MB
exchange.sink-buffers-per-partition=2
```

### Spooling Configuration: `exchange-manager.properties`
Create the dedicated exchange manager file at `/etc/trino/exchange-manager.properties`:

```properties
exchange-manager.name=filesystem
exchange.base-directories=s3://production-lakehouse-spool-us-east-1/trino-exchanges/

# AWS Native S3 Engine for Spool Storage
fs.native-s3.enabled=true
s3.region=us-east-1
s3.endpoint=https://s3.us-east-1.amazonaws.com
s3.max-connections=1000
s3.socket-connect-timeout=10s
s3.socket-read-timeout=30s

# Storage Pruning & Cleanup
exchange.s3.delete-on-successful-query=true
exchange.s3.directory-listing-batch-size=1000
exchange.s3.async-write.buffer-size=32MB
exchange.s3.async-write.max-concurrency=16
```

### AWS S3 Lifecycle Expiration Rule
To guarantee zero dead-byte accumulation if a coordinator catastrophically terminates before finishing cleanup routines, apply this AWS CLI lifecycle configuration to the exchange bucket:

```json
{
  "Rules": [
    {
      "ID": "PruneTrinoExchangeFiles",
      "Prefix": "trino-exchanges/",
      "Status": "Enabled",
      "Expiration": {
        "Days": 1
      },
      "AbortIncompleteMultipartUpload": {
        "DaysAfterInitiation": 1
      }
    }
  ]
}
```

```bash
aws s3api put-bucket-lifecycle-configuration \
    --bucket production-lakehouse-spool-us-east-1 \
    --lifecycle-configuration file://s3-lifecycle.json
```

### Operational Chaos Validation

Execute this test against a live cluster to verify non-stop query progression across worker loss:

```bash
#!/usr/bin/env bash
set -euo pipefail

TRINO_HOST="trino-coordinator.lakehouse.internal"
QUERY="SELECT COUNT(*), AVG(e.view_duration_ms) FROM lakehouse_iceberg.events.page_views e CROSS JOIN lakehouse_delta.marketing.attribution_profiles GROUP BY e.device_type;"

echo "Submitting long-running fault-tolerant query..."
trino --server "http://${TRINO_HOST}:8080" \
      --catalog lakehouse_iceberg \
      --schema events \
      --execute "${QUERY}" &
QUERY_PID=$!

sleep 25
echo "Simulating ungraceful infrastructure failure: Killing an active worker pod..."
RANDOM_WORKER_POD=$(kubectl get pods -n trino -l app=trino-worker -o jsonpath='{.items[0].metadata.name}')
kubectl delete pod "${RANDOM_WORKER_POD}" -n trino --grace-period=0 --force

echo "Monitoring query survival..."
wait ${QUERY_PID}
echo "SUCCESS: Query completed to terminal execution state despite worker termination."
```

---

## 3. Kubernetes Auto-Scaling Engine (EKS/GKE via KEDA & Prometheus)

Production lakehouse workloads are inherently spiky. Instead of using generic CPU/Memory metrics (which cause erratic scaling spikes during garbage collection or cold reads), we use **KEDA (Kubernetes Event-driven Autoscaling)** targeting Trino Coordinator JMX metrics exported to Prometheus.

```
                        +----------------------+
                        |  Prometheus Scraper  |
                        +----------+-----------+
                                   | Polls JMX
                                   v
                        +----------------------+
                        |  Trino Coordinator   |
                        |      (JMX MBean)     |
                        +----------------------+
                                   |
    Active / Queued Split Metrics  |
                                   v
                        +----------------------+
                        |    KEDA Operator     |
                        +----------+-----------+
                                   | Controls Replica Count
                                   v
+-----------------------------------------------------------------------+
|                       Worker Pods (StatefulSet)                       |
|  [Worker 1]    [Worker 2]    [Worker 3]  ...  [Scale In / Scale Out]  |
+-----------------------------------------------------------------------+
```

### Trino Coordinator Prometheus Scrape Annotations
Ensure your coordinator deployment exposes JMX metrics via Prometheus annotations:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: trino-coordinator
  namespace: trino
spec:
  replicas: 1
  template:
    metadata:
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8080"
        prometheus.io/path: "/v1/jmx"
    spec:
      containers:
        - name: trino-coordinator
          image: trinodb/trino:435
          ports:
            - containerPort: 8080
              name: http
```

### Complete KEDA `ScaledObject` Blueprint

This production manifest scales Trino workers based on two primary signals:
1. `queued_queries`: Indicates compute saturation where incoming requests wait for execution slots.
2. `running_splits`: Indicates parallel task saturation across worker capacity.

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: trino-worker-autoscaler
  namespace: trino
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: trino-worker
  minReplicaCount: 8
  maxReplicaCount: 120
  pollingInterval: 15
  cooldownPeriod: 300
  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        scaleUp:
          stabilizationWindowSeconds: 0
          policies:
            - type: Percent
              value: 50
              periodSeconds: 15
            - type: Pods
              value: 16
              periodSeconds: 15
          selectPolicy: Max
        scaleDown:
          stabilizationWindowSeconds: 300
          policies:
            - type: Percent
              value: 10
              periodSeconds: 60
          selectPolicy: Min
  triggers:
    - type: prometheus
      metadata:
        serverAddress: http://prometheus-k8s.monitoring.svc.cluster.local:9090
        metricName: trino_execution_queued_queries
        query: sum(trino_execution_query_manager_queued_queries{job="trino"})
        threshold: '5'
    - type: prometheus
      metadata:
        serverAddress: http://prometheus-k8s.monitoring.svc.cluster.local:9090
        metricName: trino_execution_running_splits
        query: sum(trino_execution_query_manager_running_splits{job="trino"})
        threshold: '400'
```

### Graceful Scale-Down Lifecycle Script

When workers scale down, terminating a node mid-operation will corrupt in-flight pipelined streams. Implement this production `preStop` hook inside the `trino-worker` container spec to orchestrate graceful draining:

```yaml
lifecycle:
  preStop:
    exec:
      command:
        - /bin/bash
        - -c
        - |
          set -e
          echo "Initiating graceful worker decommissioning..."
          WORKER_IP=$(hostname -I | awk '{print $1}')
          
          # Instruct coordinator to place worker into DRAINING state
          curl -s -X PUT \
               -H "Content-Type: application/json" \
               "http://trino-coordinator.trino.svc.cluster.local:8080/v1/cluster/worker/${WORKER_IP}/state" \
               -d '"DRAINING"'
          
          # Poll until local tasks drop to zero
          while true; do
            ACTIVE_TASKS=$(curl -s "http://127.0.0.1:8080/v1/task" | grep -c '"taskStatus":"RUNNING"' || true)
            echo "Current active running tasks: ${ACTIVE_TASKS}"
            if [ "${ACTIVE_TASKS}" -eq 0 ]; then
              echo "Worker completely drained. Safe to terminate pod."
              break
            fi
            sleep 5
          done
```

---

## 4. Deep-Dive EXPLAIN & EXPLAIN ANALYZE Execution Teardowns

Query planning optimizations decide whether your federated workload completes in 800 milliseconds or fails with an out-of-memory error after 45 minutes.

### The Problematic Federated Query
We run a cross-join aggregation pairing an unpartitioned Delta attribution log with our Iceberg event records:

```sql
EXPLAIN ANALYZE
SELECT 
    p.campaign_id,
    COUNT(e.event_id) AS total_events,
    AVG(e.view_duration_ms) AS avg_duration
FROM lakehouse_iceberg.events.page_views e
JOIN lakehouse_delta.marketing.attribution_profiles p
    ON e.user_uuid = p.user_uuid
WHERE e.partition_date = DATE '2023-10-15'
GROUP BY p.campaign_id;
```

### The Output: Raw `EXPLAIN ANALYZE` Output Dissection

```text
Fragment 0 [SINGLE]
    Output: [campaign_id, total_events, avg_duration]
    Cost: CPU: 12.42ms, Memory: 1.05MB, Input: 200 rows (8.40KB), Output: 200 rows (8.40KB)
    Output layout: [campaign_id, count, avg]
    Output partitioning: SINGLE []
    Stage Execution Strategy: UNGROUPED_EXECUTION
    - Aggregate[FINAL][campaign_id] => [campaign_id:varchar, count:bigint, avg:double]
            Cost: CPU: 8.20ms, Memory: 120.00KB
            count := count(count_partial)
            avg := avg(sum_duration, count_duration)
        - LocalExchange[HASH][$hashvalue] (campaign_id) => [campaign_id:varchar, count_partial:bigint, sum_duration:bigint, count_duration:bigint, $hashvalue:bigint]
                Cost: CPU: 4.22ms, Memory: 0B
            - RemoteExchange[REPARTITION] => [campaign_id:varchar, count_partial:bigint, sum_duration:bigint, count_duration:bigint, $hashvalue_1:bigint]
                    Cost: CPU: 0.00ns, Memory: 0B

Fragment 1 [SOURCE]
    Output: [campaign_id, count_partial, sum_duration, count_duration, $hashvalue_2]
    Cost: CPU: 3.12s, Memory: 1.22GB, Input: 45,200,000 rows (4.12GB), Output: 200 rows (8.40KB)
    Output layout: [campaign_id, count_partial, sum_duration, count_duration, $hashvalue_2]
    Output partitioning: HASH [campaign_id]
    Stage Execution Strategy: UNGROUPED_EXECUTION
    - Aggregate[PARTIAL][campaign_id] => [campaign_id:varchar, count_partial:bigint, sum_duration:bigint, count_duration:bigint, $hashvalue_2:bigint]
            Cost: CPU: 1.45s, Memory: 25.12MB
            count_partial := count(event_id)
            sum_duration := sum(view_duration_ms)
            count_duration := count(view_duration_ms)
        - InnerJoin[HASH][e.user_uuid = p.user_uuid] => [campaign_id:varchar, event_id:varchar, view_duration_ms:bigint]
                Cost: CPU: 1.67s, Memory: 1.19GB
                Distribution: REPLICATED
                Dynamic Filtering: [p.user_uuid -> [e.user_uuid]]
            - ScanFilterProject[table = lakehouse_iceberg:events.page_views, dynamicFilter = {user_uuid IN DynamicFilter(user_uuid)}]
                    Cost: CPU: 852.12ms, Memory: 0B, Input: 45,000,000 rows (3.91GB)
                    user_uuid := user_uuid:varchar
                    event_id := event_id:varchar
                    view_duration_ms := view_duration_ms:bigint
                    DPP status: ACTIVE, Dynamic filters applied: 1
                    Input: 45000000 rows, 4194304000 bytes
            - LocalExchange[BROADCAST] () => [user_uuid_3:varchar, campaign_id:varchar]
                    Cost: CPU: 12.11ms, Memory: 0B
                - RemoteExchange[REPLICATE] => [user_uuid_3:varchar, campaign_id:varchar]
                        Cost: CPU: 5.43ms, Memory: 0B
                    - ScanFilterProject[table = lakehouse_delta:marketing.attribution_profiles]
                            Cost: CPU: 241.15ms, Memory: 0B, Input: 200,000 rows (15.20MB)
                            user_uuid_3 := user_uuid:varchar
                            campaign_id := campaign_id:varchar
                            Input: 200000 rows, 15938400 bytes
```

### Forensic Teardown Analysis

#### 1. Dynamic Partition Pruning (DPP) & Filter Pushdown Mechanics
Look closely at Fragment 1:
```text
ScanFilterProject[table = lakehouse_iceberg:events.page_views, dynamicFilter = {user_uuid IN DynamicFilter(user_uuid)}]
DPP status: ACTIVE, Dynamic filters applied: 1
```
* **What is happening:** The Trino runtime created an in-memory bloom filter/hash set on the build side of the join (`lakehouse_delta:attribution_profiles`) during Stage 1 initialization.
* **Why it matters:** It passed this filter set directly down to the storage scan of the probe side (`lakehouse_iceberg:page_views`). The Iceberg connector evaluates this dynamic filter at the manifest list and Parquet file statistics level (`lower_bounds`/`upper_bounds`). If an entire data file's user IDs fall outside the dynamic filter range, the storage read skips the Parquet footer entirely, preventing redundant network read throughput from AWS S3.

#### 2. Join Distribution Decision: Replicated vs. Partitioned
Look at the distribution strategy within Fragment 1:
```text
- InnerJoin[HASH][e.user_uuid = p.user_uuid] => [campaign_id:varchar, event_id:varchar, view_duration_ms:bigint]
        Distribution: REPLICATED
```
* **The Mechanism:** The CBO determined that `attribution_profiles` (200,000 rows, 15.20MB) was small enough to fit within the `join-max-broadcast-table-size` threshold (default: 100MB). Trino broadcasts the complete right-side table (`REPLICATED`) to **all** worker nodes executing tasks for Fragment 1.
* **The Tradeoff:**
  * **When this is good:** The probe side (`page_views`, 45,000,000 rows) does not need to be re-partitioned over the network. It stays local to the scanning workers, eliminating petabytes of cross-rack network shuffling.
  * **When this is catastrophic:** If Delta Lake statistics are missing (`ANALYZE` hasn't run), Trino may mistakenly broadcast an unpartitioned table of 50,000,000 rows to 100 workers, instantly consuming `50,000,000 * RowSize * 100` memory across the cluster, triggering high JVM GC pauses or `CLUSTER_OUT_OF_MEMORY` exceptions.

#### 3. Stage 1 to Stage 0 Aggregation Bottlenecks
```text
Fragment 0 [SINGLE]
- Aggregate[FINAL][campaign_id] => [campaign_id:varchar, count:bigint, avg:double]
    - RemoteExchange[REPARTITION]
```
* **Performance Trap:** Trino performs a `PARTIAL` aggregation on the workers in Fragment 1, reducing 45.2 million rows down to a local key set of 200 rows per worker. Then it performs a `FINAL` aggregation on a `SINGLE` coordinator or node.
* **Skew Vulnerability:** If you group by high-cardinality keys (e.g., `user_uuid` instead of `campaign_id`), the worker partial aggregates provide almost zero compression. Millions of partially aggregated rows flush through the `RemoteExchange[REPARTITION]` step, overloading the network interface and skewing memory consumption on down-stream workers.

---

### Remediation Playbook: Resolving Join & Distribution Anti-Patterns

If your `EXPLAIN ANALYZE` shows skewed joins, failed broadcast estimates, or missing dynamic filtering, use this production matrix to enforce query plan stability:

```sql
-- 1. Override faulty broadcast join decisions when table statistics are stale
SET SESSION join_distribution_type = 'PARTITIONED';

-- 2. Force distributed hash aggregation if grouping cardinality exceeds worker limits
SET SESSION dynamic_filtering_mode = 'DISTRIBUTED';

-- 3. Increase dynamic filtering collection time if probe table reads begin prematurely
SET SESSION dynamic_filtering_wait_time = '2s';

-- 4. Enable spilled exchange storage during large unpartitioned sorts
SET SESSION spill_enabled = true;
SET SESSION join_spill_enabled = true;
```

#### Verification Matrix
Run this query before and after applying session configurations to verify the planner changes:

```sql
SELECT 
    stage_id, 
    tasks, 
    wall_time_millis, 
    cpu_time_millis, 
    processed_rows, 
    processed_bytes, 
    spilled_bytes
FROM system.runtime.queries
WHERE query_id = 'YOUR_QUERY_ID_HERE';
```

---

## 5. End-to-End Enterprise Architecture Blueprint: Production Verification Suite

Verify all components from this module by running this automated health check suite. It validates catalog connectivity, dynamic filtering pushdown, fault-tolerant exchange spooling, and auto-scaler responsiveness.

```bash
#!/usr/bin/env bash
set -Eeuo pipefail

TRINO_CLI="trino --server http://trino-coordinator.trino.svc.cluster.local:8080"
LOG_PREFIX="[LAKEHOUSE-ENGINE-AUDIT]"

echo "${LOG_PREFIX} Step 1: Validating Connector Connectivity..."
catalogs=$(${TRINO_CLI} --execute "SHOW CATALOGS" | tr -d '"')

for required_catalog in "lakehouse_iceberg" "lakehouse_delta" "oltp_core"; do
    if echo "${catalogs}" | grep -q "^${required_catalog}$"; then
        echo "${LOG_PREFIX} [OK] Catalog ${required_catalog} is fully mounted."
    else
        echo "${LOG_PREFIX} [CRITICAL] Catalog ${required_catalog} NOT found."
        exit 1
    fi
done

echo "${LOG_PREFIX} Step 2: Validating Object Storage Dynamic Filter Pushdown..."
PLAN_CHECK=$(${TRINO_CLI} --catalog lakehouse_iceberg --schema events --execute "
    EXPLAIN 
    SELECT COUNT(e.event_id) 
    FROM lakehouse_iceberg.events.page_views e 
    JOIN lakehouse_delta.marketing.attribution_profiles m 
      ON e.user_uuid = m.user_uuid 
    WHERE e.partition_date >= CURRENT_DATE - INTERVAL '1' DAY;
")

if echo "${PLAN_CHECK}" | grep -q "DynamicFilter"; then
    echo "${LOG_PREFIX} [OK] Dynamic Filtering pushdown confirmed present in plan."
else
    echo "${LOG_PREFIX}

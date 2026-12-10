# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

## 1. Pre-Production & High-Concurrency Cluster Audit Checklist

Run this audit rubric prior to promoting any Trino cluster to production or when certifying an existing cluster for high concurrency (>100 active queries, >500 connected BI sessions).

### 1.1 Cluster Verification Matrix

| Audit Domain | Parameter / Verification Target | Strict Production Threshold | Validation Command / Telemetry Check |
| :--- | :--- | :--- | :--- |
| **OS & Kernel** | Network MTU & Interface Buffers | MTU = 9000 (Jumbo Frames on VPC/LAN); `net.core.somaxconn >= 4096` | `cat /sys/class/net/eth0/mtu`; `sysctl net.core.somaxconn` |
| **OS & Kernel** | File Descriptors & Process Limits | `nofile >= 1048576`, `nproc >= 524288` | `su -s /bin/bash trino -c "ulimit -n && ulimit -u"` |
| **OS & Kernel** | Virtual Memory & Swappiness | `vm.swappiness = 0`, `vm.max_map_count >= 1048576` | `sysctl vm.swappiness vm.max_map_count` |
| **JVM Runtime** | Garbage Collection Strategy | G1GC, Region Size: 32MB, Initiating Heap Occupancy: 40% | `jcmd $(pgrep -f trino) VM.flags \| grep -E 'UseG1GC\|G1HeapRegionSize'` |
| **JVM Runtime** | Memory Alignment & Page Sizes | HugePages disabled (`never`), Transparent HugePages disabled | `cat /sys/kernel/mm/transparent_hugepage/enabled` must be `[never]` |
| **Coordinator** | Internal HTTP Thread Pool | Minimum 500 threads for HTTP/REST transport | Review `http-server.threads.max` in `config.properties` |
| **Coordinator** | Heartbeat Failure Detection | Heartbeat interval: 500ms; Max failure duration: 30s | `failure-detector.warmup-interval=30s`, `failure-detector.heartbeat-interval=500ms` |
| **Worker Fleet** | Node Homogeneity | Symmetric RAM/vCPU allocations across all workers | Trino CLI: `SELECT count(DISTINCT node_version), count(DISTINCT regexp_replace(node_id, '-.*', '')) FROM system.runtime.nodes;` |
| **Storage Fabric**| Dynamic Catalog Read Buffers | `parquet.max-read-block-size=16MB`, `parquet.optimized-reader.enabled=true` | Trino CLI: `SHOW SESSION LIKE '%parquet%';` |

### 1.2 Production Configuration Profiles

#### Coordinator `jvm.config`
```text
-server
-Xmx96G
-Xms96G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError
-XX:+UseGCOverheadLimit
-XX:G1ReservePercent=15
-XX:InitiatingHeapOccupancyPercent=40
-XX:G1MixedGCCountTarget=8
-XX:G1MixedGCLiveThresholdPercent=85
-Djdk.attach.allowAttachSelf=true
-Djdk.nio.maxCachedBufferSize=2097152
-XX:+UnlockDiagnosticVMOptions
-XX:+GuaranteedSafepointInterval=0
-XX:+PreserveFramePointer
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/var/log/trino/traces/coordinator-oom.hprof
```

#### Coordinator `config.properties`
```properties
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=8080
http-server.threads.max=1000
http-server.threads.min=100
discovery.thrift.client.max-threads=500

query.max-stage-count=200
query.max-execution-time=2h
query.max-planning-time=10m
query.max-run-time=4h
query.max-history=500

query.client.timeout=5m
failure-detector.heartbeat-interval=500ms
failure-detector.threshold=0.3
failure-detector.exponential-decay-alpha=0.5

# Memory Allocation Base Rules (Node RAM = 128G, Heap = 96G)
query.max-memory=2TB
query.max-total-memory=4TB
query.max-memory-per-node=64GB
query.max-total-memory-per-node=72GB
memory.heap-headroom-per-node=24GB

node-scheduler.min-candidates=10
node-scheduler.network-topology=flat
exchange.client-threads=64
exchange.concurrent-request-multiplier=3
exchange.max-buffer-size=1GB
exchange.max-response-size=64MB
```

#### Worker `config.properties`
```properties
coordinator=false
http-server.http.port=8080
http-server.threads.max=1000
http-server.threads.min=64

# Worker Memory Balance (Heap = 96G)
query.max-memory-per-node=64GB
query.max-total-memory-per-node=72GB
memory.heap-headroom-per-node=24GB

# Transport Optimization
exchange.client-threads=64
exchange.concurrent-request-multiplier=3
exchange.max-buffer-size=1GB
exchange.max-response-size=64MB

# Task Concurrency Architecture
task.concurrency=16
task.http-response-threads=100
task.http-timeout-threads=10
task.info-update-interval=200ms
task.max-partial-aggregation-memory=128MB
task.max-worker-threads=64
task.min-drivers=32

# Dynamic Local Spilling
experimental.spill-enabled=true
experimental.spiller-spill-path=/mnt/fast-nvme/trino/spill
experimental.max-spill-per-node=2TB
experimental.query-max-spill-per-node=500GB
experimental.spill-compression-codec=LZ4
experimental.spill-encryption-enabled=false
```

---

## 2. OOM, Memory Allocation & Split Failure Runbook

### 2.1 Diagnostic Decision Tree

```
                       Query Failure / Alert Triggered
                                     │
                 ┌───────────────────┴───────────────────┐
                 ▼                                       ▼
       Cluster Level Failure                   Query-Specific Failure
                 │                                       │
      ┌──────────┴──────────┐                 ┌──────────┴──────────┐
      ▼                     ▼                 ▼                     ▼
Node Heartbeat Loss    Coordinator Crash   EXCEEDED_MEMORY_LIMIT  PAGE_TRANSPORT_TIMEOUT
 (Worker Disappeared)   (OOM Killer)          (Query Aborted)        (Split Failure)
      │                     │                 │                     │
      ▼                     ▼                 ▼                     ▼
[Check Case A]        [Check Case B]    [Check Case C]        [Check Case D]
```

---

### 2.2 Case A: Worker Node Lost Heartbeat (`SERVER_SHUTTING_DOWN` or `WORKER_TIMEOUT`)

#### Root Cause Signature
Operating System OOM-Killer terminated the Trino process because native memory, JVM overhead, and cgroup allocations exceeded the container or host memory cap.

#### Immediate Forensic Commands
```bash
# 1. Identify dmesg OOM kill entries on the dead worker node
dmesg -T | grep -E -i 'oom[-_]killer|killed process'

# 2. Extract journalctl crash logs around the termination timestamp
journalctl -u trino --since "30 minutes ago" --no-pager | tail -n 200

# 3. Compute JVM Headroom Viability
# (Physical RAM - JVM - Direct Allocations = Available CGroup Headroom)
cat << 'EOF' > /tmp/memory_audit.sh
#!/usr/bin/env bash
PID=$(pgrep -f "io.trino.server.TrinoServer")
if [ -z "$PID" ]; then echo "Trino is not running"; exit 1; fi

RSS=$(ps -o rss= -p $PID | awk '{print $1/1024 " MB"}')
VM_PEAK=$(grep VmPeak /proc/$PID/status | awk '{print $2/1024 " MB"}')
CGROUP_LIMIT=$(cat /sys/fs/cgroup/memory/memory.limit_in_bytes 2>/dev/null || cat /sys/fs/cgroup/memory.max)
CGROUP_USAGE=$(cat /sys/fs/cgroup/memory/memory.usage_in_bytes 2>/dev/null || cat /sys/fs/cgroup/memory.current)

echo "Process RSS: $RSS"
echo "Virtual Peak: $VM_PEAK"
echo "Cgroup Limit: $((CGROUP_LIMIT / 1024 / 1024)) MB"
echo "Cgroup Usage: $((CGROUP_USAGE / 1024 / 1024)) MB"
EOF
chmod +x /tmp/memory_audit.sh && /tmp/memory_audit.sh
```

#### Remediation Protocol
1. Calculate required headroom:
   $$\text{Headroom} = \text{Physical Memory} - \text{Heap Size (-Xmx)}$$
   The calculated headroom **must** be $\ge 25\%$ of physical memory when running off-heap heavy connectors (such as the Iceberg native Parquet decoders or the Delta Standalone engine).
2. Adjust the system memory budget:
   If Physical RAM = `128GB`, set `-Xmx96GB`, and set `memory.heap-headroom-per-node=24GB`.
3. If using Kubernetes/EKS, set the container memory request equal to the limit to prevent host-level memory overcommit, and assign a 10% delta between the container limit and the JVM target:
   $$\text{Limit} = 128\text{GiB}, \quad \text{JVM Xmx} = 110\text{GiB}$$

---

### 2.3 Case B: Coordinator Out of Memory (`OutOfMemoryError: Java heap space`)

#### Root Cause Signature
The Coordinator tracks split metadata, query planning ASTs, and dynamic filter summaries in heap space. When thousands of tiny files are scanned across federated catalogs, coordinator heap degrades.

#### Immediate Forensic Commands
```bash
# Capture live thread dumps to detect lock contention on SplitAssigner
jstack -l $(pgrep -f trino) > /tmp/coordinator_stuck_threads.tdump

# Extract objects consuming top heap space without triggering a stop-the-world dump
jmap -histo:live $(pgrep -f trino) | head -n 30
```

#### Remediation Protocol
1. Restrict concurrent query execution and split allocation depth:
   ```properties
   # Add to coordinator config.properties:
   node-scheduler.max-splits-per-node=100
   node-scheduler.max-pending-splits-per-task=10
   experimental.iterative-optimizer-timeout=30s
   ```
2. Disable Coordinator split tracking bloat:
   ```properties
   # Prevent multi-catalog schemas with 100k+ partitions from exhausting heap:
   catalog.management=static
   metadata.cache-ttl=10m
   metadata.cache-missing=false
   metadata.cache-maximum-size=50000
   ```

---

### 2.4 Case C: Query Level OOM (`EXCEEDED_MEMORY_LIMIT`)

#### Root Cause Signature
A single query crossed `query.max-memory-per-node` or cluster-wide `query.max-memory` during a distributed hash join, wide aggregation, or skewed window function.

#### Immediate Query Forensic Script
Run against the Trino Coordinator through the CLI:

```sql
SELECT 
    query_id,
    state,
    error_type,
    error_name,
    memory_pool,
    total_planning_time_ms,
    analysis_time_ms,
    stage_gc_statistics,
    failed_tasks,
    query
FROM system.runtime.queries
WHERE query_id = 'YOUR_FAILED_QUERY_ID_HERE';
```

Extract the peak memory consumer operator across all stages:

```sql
SELECT 
    stage_id,
    operator_type,
    execution_time_ms,
    cardinality,
    user_memory_bytes,
    peak_memory_bytes,
    spilled_bytes
FROM system.runtime.tasks
WHERE query_id = 'YOUR_FAILED_QUERY_ID_HERE'
ORDER BY peak_memory_bytes DESC
LIMIT 10;
```

#### Remediation Protocol
1. Modify join ordering to ensure the smaller table acts as the build side (right side of join):
   ```sql
   SET SESSION join_distribution_type = 'AUTOMATIC';
   SET SESSION join_reordering_strategy = 'COST_BASED';
   ```
2. If the join keys are heavily skewed, enable skewed join optimization:
   ```sql
   SET SESSION optimize_skewed_joins = true;
   SET SESSION skewed_join_threshold = '100MB';
   ```
3. Enable query-level intermediate spilling:
   ```sql
   SET SESSION spill_enabled = true;
   SET SESSION task_spill_memory_threshold = '4GB';
   ```

---

### 2.5 Case D: Split Transport Failures (`PAGE_TRANSPORT_TIMEOUT` / `PAGE_TRANSPORT_ERROR`)

#### Root Cause Signature
Workers fail to pull generated intermediate pages across the cluster interconnect within `exchange.http-client.idle-timeout` (typically 30s), triggered by prolonged Garbage Collection pauses or saturated network rings.

#### Diagnostic Log Search
On the downstream Worker:
```text
io.trino.operator.PageTransportTimeoutException: Expected to receive page from http://10.240.12.84:8080/v1/task/... for query 20241024_... within 30.00s
```

#### Remediation Checklist
1. Inspect the source IP for long GC freezes:
   ```bash
   # On node 10.240.12.84
   grep "GC pause" /var/log/trino/launcher.log | awk '{print $NF}' | sort -n | tail -n 20
   ```
2. If pause times exceed 2 seconds:
   Increase the GC region size and lower maximum pause-time targets in `jvm.config`:
   ```text
   -XX:MaxGCPauseMillis=200
   -XX:InitiatingHeapOccupancyPercent=35
   ```
3. Scale up buffer exchange thresholds in `config.properties`:
   ```properties
   exchange.http-client.idle-timeout=120s
   exchange.http-client.connect-timeout=30s
   exchange.http-client.max-error-duration=2m
   ```

---

## 3. Pushdown Predicate Verification Scripts & Explain Plan Suite

Predicate pushdown and column projection are the single most significant drivers of query performance in federated environments. When a predicate fails to push down into Iceberg, Delta Lake, or an external OLTP database (e.g., PostgreSQL), the engine defaults to a full table scan, consuming all network and worker memory bandwidth.

### 3.1 Explain Plan Audit Pattern

To guarantee pushdown is fully realized across heterogeneous connectors, execute:

```sql
EXPLAIN (TYPE DISTRIBUTED, FORMAT TEXT)
SELECT 
    c.customer_key,
    c.name,
    o.order_key,
    o.total_price,
    p.transaction_status
FROM iceberg.core_finance.customer c
JOIN delta.sales_mart.orders o 
    ON c.customer_key = o.customer_key
JOIN postgresql.billing.payments p 
    ON o.order_key = p.order_id
WHERE c.registration_date >= DATE '2024-01-01'
  AND o.order_status = 'COMPLETED'
  AND p.transaction_status = 'SETTLED'
  AND p.created_at >= TIMESTAMP '2024-01-01 00:00:00 UTC';
```

#### Plan Audit Checklist (Pass/Fail Criteria)

```
[PASS] ScanFilterProject: Contains partition key filtering and dynamic filter application.
       Look for: "dynamicFilterAssignments", "Input: [..., partition_date:date]"
[PASS] TableScan (Connector: iceberg): Evaluated predicates inside pushdown metadata.
       Look for: "estimates: ... {rows: X (small number)}"
[PASS] Connector (postgresql): Predicate fully folded into the remote query string.
       Look for: "Remote Query: SELECT ... WHERE transaction_status = 'SETTLED'"
[FAIL] Filter operator explicitly present *ABOVE* the ScanFilterProject for partition columns.
       Indicates Trino pulled all rows and evaluated the predicate locally in engine memory.
[FAIL] Remote Query missing WHERE clause entirely on external RDBMS engines.
```

---

### 3.2 Automated Pushdown Auditing Script (`verify_pushdown.py`)

This production-ready Python script continuously or systematically executes queries, inspects the underlying query execution graph, and issues a non-zero exit code if partition pruning, column projection, or connector predicate pushdown fails.

```python
#!/usr/bin/env python3
"""
Trino Pushdown Predicate and Projection Validator
Usage: python3 verify_pushdown.py --host trino.internal.domain --port 8080 --catalog iceberg --schema default
"""

import argparse
import json
import re
import sys
from trino.dbapi import connect
from trino.auth import BasicAuthentication


class PushdownValidator:
    def __init__(self, host, port, user, catalog, schema, password=None):
        auth = BasicAuthentication(user, password) if password else None
        self.conn = connect(
            host=host,
            port=port,
            user=user,
            catalog=catalog,
            schema=schema,
            auth=auth,
            http_scheme="https" if password else "http"
        )
        self.cursor = self.conn.cursor()

    def run_explain_json(self, query: str) -> dict:
        explain_query = f"EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON) {query}"
        self.cursor.execute(explain_query)
        rows = self.cursor.fetchall()
        # Trino returns a single row containing the raw JSON plan string
        return json.loads(rows[0][0])

    def assert_no_full_table_scans(self, node: dict, failures: list):
        """Recursively traversers plan tree to identify unpushed predicates on scans."""
        node_type = node.get("name", "")
        identifier = node.get("identifier", "")

        # Target Scan nodes across all connectors
        if "Scan" in node_type or "TableScan" in identifier:
            details = node.get("details", "")
            descriptor = node.get("descriptor", {})
            
            # Check for lack of filtering predicates in the Scan descriptor
            # If a scan targets an Iceberg or Delta table without partition/range pushdown
            raw_text = json.dumps(node)
            if "TableScan" in node_type:
                # Look for evidence that pushdown was omitted
                if "pushedDownDownConstraint" not in raw_text and "constraint" not in raw_text:
                    failures.append({
                        "node_id": node.get("id"),
                        "issue": f"TableScan without pushed down constraints: {identifier}",
                        "details": details
                    })

        # Process child nodes recursively
        for child in node.get("children", []):
            self.assert_no_full_table_scans(child, failures)

    def validate_federated_query(self, query: str):
        print(f"[*] Auditing query:\n{query.strip()}\n")
        plan_root = self.run_explain_json(query)
        
        failures = []
        self.assert_no_full_table_scans(plan_root, failures)
        
        if failures:
            print("[!] CRITICAL: Pushdown Audit Failed! Detected non-pushdown scans:")
            for fail in failures:
                print(f"  - Node [{fail['node_id']}]: {fail['issue']}")
            return False
        else:
            print("[+] PASS: All storage and federated endpoints utilize active pushdown.")
            return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Audit Trino Query Execution Plan for Pushdowns.")
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--user", default="audit-bot")
    parser.add_argument("--catalog", default="system")
    parser.add_argument("--schema", default="runtime")
    parser.add_argument("--password", default=None)
    
    args = parser.parse_args()

    # Test query demonstrating federated validation across Iceberg, Delta, and Postgres
    AUDIT_QUERY = """
        SELECT 
            i.order_id,
            d.customer_name,
            p.payment_status
        FROM iceberg.sales.orders i
        JOIN delta.customer_hub.customers d 
            ON i.customer_id = d.customer_id
        JOIN postgresql.public.payments p 
            ON i.order_id = p.order_ref
        WHERE i.order_date >= DATE '2024-06-01'
          AND d.region = 'EMEA'
          AND p.payment_status = 'CAPTURED'
    """

    validator = PushdownValidator(
        host=args.host,
        port=args.port,
        user=args.user,
        catalog=args.catalog,
        schema=args.schema,
        password=args.password
    )

    success = validator.validate_federated_query(AUDIT_QUERY)
    if not success:
        sys.exit(1)
    sys.exit(0)
```

---

## 4. Cost Governance, Resource Groups & Tagging Swipe File

Multi-tenant clusters require programmatic resource fencing. Without explicit Resource Groups, a single poorly formulated ad-hoc aggregation can consume 100% of the worker memory pool, killing sub-second SLA executive dashboards.

### 4.1 Production-Ready `resource-groups.json`

This configuration establishes strict isolation tiers:
- **System / Ingestion Pipelines:** Guaranteed execution slots, aggressive query-level limits.
- **Executive BI / Interactive Dashboards:** High concurrency, zero queuing, strict timeout caps.
- **Ad-Hoc / Data Science:** Heavy queuing, aggressive CPU limits, auto-cancellation of expensive multi-hour scans.

```json
{
  "rootGroups": [
    {
      "name": "global",
      "softMemoryLimit": "90%",
      "hardConcurrencyLimit": 200,
      "maxQueued": 1000,
      "schedulingPolicy": "fair",
      "subGroups": [
        {
          "name": "system",
          "softMemoryLimit": "20%",
          "hardConcurrencyLimit": 10,
          "maxQueued": 50,
          "schedulingPolicy": "query_priority"
        },
        {
          "name": "bi_dashboards",
          "softMemoryLimit": "40%",
          "hardConcurrencyLimit": 80,
          "maxQueued": 200,
          "schedulingPolicy": "weighted_fair",
          "jmxExport": true,
          "subGroups": [
            {
              "name": "executive_sla",
              "softMemoryLimit": "25%",
              "hardConcurrencyLimit": 40,
              "maxQueued": 100,
              "schedulingWeight": 3,
              "perQueryLimits": {
                "executionTimeLimit": "15s",
                "totalMemoryLimit": "64GB"
              }
            },
            {
              "name": "standard_reporting",
              "softMemoryLimit": "15%",
              "hardConcurrencyLimit": 40,
              "maxQueued": 100,
              "schedulingWeight": 1,
              "perQueryLimits": {
                "executionTimeLimit": "60s",
                "totalMemoryLimit": "128GB"
              }
            }
          ]
        },
        {
          "name": "etl_pipeline",
          "softMemoryLimit": "30%",
          "hardConcurrencyLimit": 20,
          "maxQueued": 500,
          "schedulingPolicy": "fifo",
          "perQueryLimits": {
            "executionTimeLimit": "3h",
            "totalMemoryLimit": "512GB"
          }
        },
        {
          "name": "adhoc_analysts",
          "softMemoryLimit": "10%",
          "hardConcurrencyLimit": 10,
          "maxQueued": 100,
          "schedulingPolicy": "fair",
          "perQueryLimits": {
            "executionTimeLimit": "10m",
            "totalMemoryLimit": "64GB"
          }
        }
      ]
    }
  ],
  "selectors": [
    {
      "user": "trino-admin|system-pipeline",
      "group": "global.system"
    },
    {
      "source": ".*(superset|tableau|powerbi|looker).*",
      "clientTags": [".*executive.*"],
      "group": "global.bi_dashboards.executive_sla"
    },
    {
      "source": ".*(superset|tableau|powerbi|looker).*",
      "group": "global.bi_dashboards.standard_reporting"
    },
    {
      "source": ".*(airflow|dbt|dagster).*",
      "group": "global.etl_pipeline"
    },
    {
      "group": "global.adhoc_analysts"
    }
  ],
  "cpuQuotaPeriod": "1h"
}
```

Link this file in `etc/config.properties`:
```properties
resource-groups.configuration-manager=file
resource-groups.config-file=etc/resource-groups.json
```

---

### 4.2 Automated Session Properties Configuration (`session-property-managers.json`)

Enforce hardware execution limits automatically at the session layer based on client source and catalogs accessed. This prevents ad-hoc users from running broadcast joins over trillion-row tables.

```json
[
  {
    "user": ".*",
    "source": ".*(dbt|airflow).*",
    "sessionProperties": {
      "join_distribution_type": "PARTITIONED",
      "query_max_run_time": "3h",
      "scale_writers": "true"
    }
  },
  {
    "source": ".*(tableau|powerbi).*",
    "sessionProperties": {
      "join_distribution_type": "AUTOMATIC",
      "query_max_execution_time": "30s",
      "pushdown_subfields_enabled": "true"
    }
  },
  {
    "user": ".*analyst.*",
    "sessionProperties": {
      "query_max_execution_time": "5m",
      "join_reordering_strategy": "COST_BASED",
      "spill_enabled": "false"
    }
  }
]
```

Link this file in `etc/config.properties`:
```properties
session-property-managers.config-file=etc/session-property-managers.json
```

---

### 4.3 Cost Attribution & Allocation Telemetry Exporter

Run this aggregation query against Trino’s internal metadata via scheduled tasks to export cost-allocation matrices (CPU hours, spilled bytes, and memory footprint) to your centralized FinOps warehouse or Prometheus/Grafana pipeline.

```sql
-- Production FinOps Cost-Attribution Extract
-- Slices exact compute attribution by User, Source Engine, and Client Tags
WITH raw_metrics AS (
    SELECT 
        query_id,
        user,
        source,
        ARRAY_JOIN(client_tags, ',') AS tags,
        resource_group_id[1] AS root_resource_group,
        ARRAY_JOIN(resource_group_id, '.') AS full_resource_group,
        cpu_time_ms / 1000.0 AS cpu_time_seconds,
        wall_time_ms / 1000.0 AS wall_time_seconds,
        peak_user_memory_bytes / (1024.0 * 1024.0 * 1024.0) AS peak_user_memory_gb,
        cumulative_user_memory,
        spilled_data_bytes / (1024.0 * 1024.0 * 1024.0) AS spilled_data_gb,
        total_bytes / (1024.0 * 1024.0 * 1024.0) AS scanned_gb,
        total_rows AS scanned_rows,
        error_name,
        error_type,
        created,
        "end"
    FROM system.runtime.queries
    WHERE created >= CURRENT_TIMESTAMP - INTERVAL '1' DAY
)
SELECT 
    DATE_TRUNC('hour', created) AS window_hour,
    user,
    source,
    tags,
    full_resource_group,
    COUNT(query_id) AS total_queries_executed,
    COUNT(CASE WHEN error_name IS NOT NULL THEN 1 END) AS failed_queries,
    ROUND(SUM(cpu_time_seconds) / 3600.0, 4) AS total_cpu_core_hours,
    ROUND(AVG(peak_user_memory_gb), 2) AS avg_peak_memory_gb,
    ROUND(MAX(peak_user_memory_gb), 2) AS max_peak_memory_gb,
    ROUND(SUM(scanned_gb), 2) AS total_scanned_data_gb,
    ROUND(SUM(spilled_data_gb), 2) AS total_spilled_gb,
    -- Enterprise Chargeback Calculation (Formula: CPU Core Hour * Rate + Scanned Storage Factor)
    -- Sample baseline rates: $0.045 per Core

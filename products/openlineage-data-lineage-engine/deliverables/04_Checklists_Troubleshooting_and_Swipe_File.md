# Module 4: Lineage Audit Rubrics, Performance Tuning & Runbooks

## 1. Production Readiness & Overhead Mitigation Audit Rubrics

Integrating the OpenLineage Spark listener, Airflow lineage extraction, and dbt manifests can introduce driver-level CPU pauses, memory retention spikes, and network bottlenecks if unconstrained. Execute the following audit rubrics before moving any lineage-enabled cluster to production.

### 1.1 Spark OpenLineage Listener Production Verification Checklist

| Status | Verification Item | Production Requirement | Failure Consequence / Remediation |
| :--- | :--- | :--- | :--- |
| [ ] | **Dispatcher Thread Pool Isolation** | `spark.openlineage.transport.type` must run asynchronously using dedicated executor threads (`spark.openlineage.transport.timeout` set to `5`). | Synchronous HTTP calls will block the Spark Driver's event loop, stalling task scheduling and inflating stage completion time. |
| [ ] | **Facet Filtering** | Explicitly disable high-overhead or noisy facets via `spark.openlineage.facets.disabled=[spark_unknown;spark.logicalPlan]`. | Raw logical plans for complex SQL plans (e.g., 50+ joins/CTEs) generate multi-megabyte JSON payloads that exhaust Driver heap memory. |
| [ ] | **Driver Heap Headroom** | Allocate a minimum of +512MB to `spark.driver.memory` specifically for metadata serialization buffers when column-level lineage (CLL) is active. | Driver Out-Of-Memory (OOM) during `SparkListenerJobEnd` or `SparkListenerStageCompleted` events when schema column count exceeds 200. |
| [ ] | **Iceberg Catalog Metric Stripping** | Disable fine-grained file-level data metrics reporting on lineage emissions: `spark.openlineage.facets.custom.disabled=[iceberg.scan.metrics]`. | Iceberg commits on large tables generate thousands of partition/manifest metrics, bloating payload sizes beyond the maximum request entity limit. |
| [ ] | **Dead-Letter Pipeline (DLQ)** | Lineage emission errors must never fail the underlying batch job. Set `spark.openlineage.transport.continueOnFailure=true`. | Spark job fails due to an intermittent network hiccup to the metadata collector, breaking core SLAs for non-critical telemetry. |

#### Copy-Paste Production `spark-defaults.conf` Snippet
```properties
# OpenLineage Base Configuration
spark.extraListeners                                    io.openlineage.spark.agent.OpenLineageSparkListener
spark.openlineage.transport.type                        kafka
spark.openlineage.transport.topicName                   openlineage.events
spark.openlineage.transport.localServerId               production-spark-cluster-us-east-1
spark.openlineage.transport.properties.bootstrap.servers 10.0.12.15:9092,10.0.12.16:9092,10.0.12.17:9092
spark.openlineage.transport.properties.compression.type  zstd
spark.openlineage.transport.properties.acks              1
spark.openlineage.transport.properties.retries           3
spark.openlineage.transport.properties.linger.ms         50
spark.openlineage.transport.properties.batch.size        65536
spark.openlineage.transport.properties.buffer.memory     33554432

# Facet Overhead Mitigation Controls
spark.openlineage.facets.disabled                       [spark_unknown;spark.logicalPlan]
spark.openlineage.capturedEnvironmentVariables          [SPARK_CONF_DIR;DEPLOYMENT_ENV;GIT_COMMIT]
spark.openlineage.continueOnFailure                     true

# Driver Memory Safety Margins for Wide Schemas
spark.driver.extraJavaOptions                           -XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=45 -XX:G1ReservePercent=15
```

---

### 1.2 dbt & Airflow Overhead Mitigation Audit

```
                              PRODUCTION LINEAGE EMISSION AUDIT
                                              │
                      ┌───────────────────────┴───────────────────────┐
                      ▼                                               ▼
             dbt-lineage Pipeline                            Airflow Orchestrator
  ┌─────────────────────────────────────────┐     ┌─────────────────────────────────────────┐
  │ 1. Parse manifest via artifact cache    │     │ 1. Extract DAG lineage out-of-process   │
  │ 2. Filter ephemeral/intermediate models │     │ 2. Disable heavy task-instance payloads │
  │ 3. Emit post-run catalog state directly │     │ 3. Cap state backend metadata poll rate │
  └─────────────────────────────────────────┘     └─────────────────────────────────────────┘
                      │                                               │
                      └───────────────────────┬───────────────────────┘
                                              ▼
                             Metadata Buffer (Kafka / API)
```

- **dbt Artifact Stripping**: During `dbt-ol` parsing, set `--no-populate-raw-nodes` to avoid pushing full jinja source templates into metadata stores. Emit line items only for models, seeds, and snapshots; exclude ephemeral models from dataset registries to prevent graph fragmentation.
- **Airflow Task Instance Overhead**: In `airflow.cfg`, ensure:
  ```ini
  [openlineage]
  transport = {"type": "kafka", "topic": "openlineage.events", "config": {"bootstrap.servers": "10.0.12.15:9092"}}
  disable_source_code = True
  disabled_for_operators = airflow.operators.empty.EmptyOperator;airflow.operators.dummy.DummyOperator
  dag_state_change_process_pool_size = 4
  ```
  Setting `disable_source_code = True` cuts metadata event sizes by up to 85% for tasks wrapping expansive Python or SQL source files.

---

## 2. Kafka Metadata Buffer & Pipeline Sizing Calculations

When deploying OpenLineage at scale, an HTTP ingestion endpoint forms a single point of failure and causes backpressure into orchestrators. A Kafka buffer absorbs high-throughput batch bursts (e.g., hundreds of concurrent dbt models or Spark stages resolving simultaneously).

### 2.1 Buffer Sizing Formulas

The baseline mathematical variables required to calculate your Kafka topic sizing are:

$$\text{Daily Storage (Bytes)} = E \times S \times (R + 1)$$

$$\text{Peak Ingestion Throughput (MB/s)} = \frac{E_{\text{burst}} \times S}{\Delta t} \times 1.25$$

$$\text{Required Partition Count} = \left\lceil \frac{\text{Peak Throughput (MB/s)}}{P_{\text{capacity}}} \right\rceil$$

Where:
- $E$ = Total lineage events per day.
- $E_{\text{burst}}$ = Lineage events generated during the peak 30-minute processing window.
- $S$ = Average event payload size (observed: $12 \text{ KB}$ for standard runs, up to $85 \text{ KB}$ for wide schema column-level runs).
- $R$ = Broker replication factor (standard: `2` additional replicas, total `3`).
- $\Delta t$ = Peak duration in seconds ($1,800$ seconds).
- $P_{\text{capacity}}$ = Single partition write capacity limit with compression applied (safe estimate: $2.5 \text{ MB/s}$ per partition).
- $1.25$ = $25\%$ safety buffer for network framing, TLS overhead, and consumer rebalances.

#### Production Scenario Worksheet

- **Daily Jobs/Tasks**: 50,000 runs.
- **Events Per Run**: 3 (`START`, `RUNNING`/`STEP`, `COMPLETE`/`FAIL`) = 150,000 base events.
- **CLL Impact Factor**: 35% of jobs process tables with $>100$ columns, raising the mean event size ($S$) to $28 \text{ KB}$.
- **Total Uncompressed Daily Events Volume**: $150,000 \times 28 \text{ KB} = 4,200,000 \text{ KB} \approx 4.0 \text{ GB/day}$.
- **Peak Burst Ratio**: 60% of all tasks complete within a 60-minute batch window ($E_{\text{burst}} = 90,000$ events over 3,600 seconds).

$$\text{Peak MB/s} = \frac{90,000 \times 0.028 \text{ MB}}{3,600 \text{ s}} \times 1.25 = \frac{2,520 \text{ MB}}{3,600 \text{ s}} \times 1.25 = 0.875 \text{ MB/s}$$

*Resulting Partition Requirement*: Minimum of 4 partitions (maintaining 1 partition per $2.5 \text{ MB/s}$ ceiling, minimum 4 for consumer group parallelism across Marquez/DataHub ingestion workers).

### 2.2 Production Kafka Topic Specification (`Strimzi` Custom Resource)

```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: openlineage.events
  namespace: data-platform-infra
  labels:
    strimzi.io/cluster: production-kafka-cluster
spec:
  partitions: 8
  replicas: 3
  config:
    cleanup.policy: "delete"
    retention.ms: 604800000          # 7 Days Retention (Buffer drain window)
    retention.bytes: 107374182400    # 100 GiB Ceiling
    segment.bytes: 536870912         # 512 MiB per Segment
    max.message.bytes: 5242880       # 5 MiB (Permits heavy Column-Level Lineage events)
    compression.type: "zstd"
    min.insync.replicas: 2
```

### 2.3 Kafka-to-Collector Consumer Configuration (`librdkafka` / Java Properties)

```properties
# Consumer Group for Lineage Engine Ingestion Workers
group.id=openlineage-metadata-collectors
enable.auto.commit=false
auto.offset.reset=earliest

# Network Optimization
fetch.min.bytes=65536
fetch.max.wait.ms=250
max.partition.fetch.bytes=2097152
receive.buffer.bytes=1048576

# Reliability Settings
session.timeout.ms=45000
heartbeat.interval.ms=15000
max.poll.interval.ms=300000
max.poll.records=250
partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```

---

## 3. Orphan Lineage & Disconnected Graph Reconciliation

Lineage emission gaps occur when upstream pipelines change schemas without emitting version tags, tasks fail without emitting `FAIL` status runs, or datasets get renamed in storage (e.g., S3 path shifts) without updating lineage identifiers.

```
                           ORPHAN DETECTION AND EDGE LINKING
                                           
     Unlinked Datasets (Degree = 0)                   Dangling Terminal Runs
   ┌────────────────────────────────┐            ┌───────────────────────────────┐
   │ Dataset: s3://raw/events_v1    │            │ Run: spark_batch_job_42       │
   │ (Zero incoming & outgoing edges│            │ Status: RUNNING (for >48 hrs) │
   └────────────────────────────────┘            └───────────────────────────────┘
                   │                                             │
                   ▼                                             ▼
       Soft-Delete After TTL                         Synthesize FAILED Metric
 (Set `is_deleted = true` in catalog)           (Emit compensation lineage state)
```

### 3.1 Orphan Node Detection Query (PostgreSQL / Marquez Schema)

Execute this script daily to isolate and reconcile broken graphs, identifying datasets that lack producer links or consumer references, and auto-closing runs stuck in `RUNNING` status due to unexpected spot node terminations.

```sql
-- STEP 1: Identify and quarantine fully disconnected Datasets (In-degree = 0, Out-degree = 0)
WITH dataset_usage AS (
    SELECT 
        d.uuid AS dataset_uuid,
        d.name AS dataset_name,
        d.namespace_name,
        COUNT(DISTINCT edge_in.run_uuid) AS incoming_edges,
        COUNT(DISTINCT edge_out.run_uuid) AS outgoing_edges,
        d.created_at,
        d.updated_at
    FROM datasets d
    LEFT JOIN lineagedata_inputs_runs edge_in ON d.uuid = edge_in.dataset_uuid
    LEFT JOIN lineagedata_outputs_runs edge_out ON d.uuid = edge_out.dataset_uuid
    GROUP BY d.uuid, d.name, d.namespace_name, d.created_at, d.updated_at
)
SELECT 
    dataset_uuid,
    namespace_name || '.' || dataset_name AS qualified_name,
    created_at,
    updated_at
FROM dataset_usage
WHERE incoming_edges = 0 
  AND outgoing_edges = 0
  AND updated_at < NOW() - INTERVAL '14 days';

-- STEP 2: Detect and auto-resolve runs hanging in incomplete states (Terminated Spark Drivers)
WITH hung_runs AS (
    SELECT 
        r.uuid AS run_uuid,
        r.job_name,
        r.namespace_name,
        rs.state AS current_state,
        rs.transitioned_at
    FROM runs r
    JOIN (
        SELECT DISTINCT ON (run_uuid) run_uuid, state, transitioned_at
        FROM run_states
        ORDER BY run_uuid, transitioned_at DESC
    ) rs ON r.uuid = rs.run_uuid
    WHERE rs.state IN ('RUNNING', 'START')
      AND rs.transitioned_at < NOW() - INTERVAL '24 hours'
)
INSERT INTO run_states (uuid, transitioned_at, run_uuid, state)
SELECT 
    gen_random_uuid(),
    NOW(),
    hr.run_uuid,
    'ABORTED'
FROM hung_runs hr;

-- STEP 3: Map orphan S3 path variations to unified canonical Iceberg tables
-- Re-point fragmented partition-level datasets back to parent datasets
UPDATE lineagedata_inputs_runs
SET dataset_uuid = canonical.uuid
FROM datasets fragmented
JOIN datasets canonical ON canonical.name = REGEXP_REPLACE(fragmented.name, '/part-[0-9a-zA-Z\-_]+\.parquet$', '')
WHERE lineagedata_inputs_runs.dataset_uuid = fragmented.uuid
  AND fragmented.name ~ '/part-[0-9a-zA-Z\-_]+\.parquet$'
  AND fragmented.uuid != canonical.uuid;
```

---

## 4. Privacy & PII Tag Propagation Verification Suite

When a transformation reads from an upstream column tagged with classification facets (e.g., `PII`, `RESTRICTED`), column-level lineage engines must propagate those classifications downstream. The suite below uses `pytest` to assert that transformation jobs maintain privacy tags from raw landing zones down to reporting marts.

### 4.1 Automated Tag Propagation Test Suite (`test_lineage_pii_propagation.py`)

```python
"""
PII Propagation Verification Framework
Tests column-level lineage metadata assertions against Marquez / OpenLineage API
"""

import os
import requests
import pytest
from typing import Dict, List, Set

OPENLINEAGE_URL = os.getenv("OPENLINEAGE_API_URL", "http://metadata-api.internal:5000/api/v1")
NAMESPACE = os.getenv("LINEAGE_NAMESPACE", "production-warehouse")

class LineageGraphClient:
    def __init__(self, base_url: str, namespace: str):
        self.base_url = base_url.rstrip("/")
        self.namespace = namespace

    def get_dataset(self, name: str) -> Dict:
        url = f"{self.base_url}/namespaces/{self.namespace}/datasets/{name}"
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        return resp.json()

    def get_column_lineage(self, name: str) -> Dict:
        url = f"{self.base_url}/lineage"
        params = {
            "nodeId": f"dataset:{self.namespace}:{name}",
            "depth": 3,
            "direction": "UPSTREAM"
        }
        resp = requests.get(url, params=params, timeout=10)
        resp.raise_for_status()
        return resp.json()

@pytest.fixture(scope="session")
def client() -> LineageGraphClient:
    return LineageGraphClient(base_url=OPENLINEAGE_URL, namespace=NAMESPACE)

def extract_pii_fields(dataset_json: Dict) -> Set[str]:
    """Isolate fields explicitly stamped with classification facets."""
    pii_fields = set()
    fields = dataset_json.get("fields", [])
    for field in fields:
        field_facets = field.get("facets", {})
        
        # Check standard OpenLineage ColumnLineage / Documentation tags
        tag_facets = field_facets.get("columnProperties", {}).get("tags", [])
        custom_facet = field_facets.get("privacyClassification", {})
        
        if "PII" in tag_facets or custom_facet.get("securityLevel") in ["CONFIDENTIAL", "RESTRICTED"]:
            pii_fields.add(field["name"].lower())
    return pii_fields

def test_raw_to_intermediate_pii_propagation(client: LineageGraphClient):
    """
    Verify that staging_customers inherits PII tags on 
    first_name, last_name, and tax_identifier from landing_customers.
    """
    upstream_dataset_name = "landing_customers"
    downstream_dataset_name = "stg_customers"

    upstream = client.get_dataset(upstream_dataset_name)
    downstream = client.get_dataset(downstream_dataset_name)

    upstream_pii = extract_pii_fields(upstream)
    downstream_pii = extract_pii_fields(downstream)

    assert "tax_identifier" in upstream_pii, "Baseline test failure: Source field missing PII tag"
    
    # Assert downstream propagation
    missing_tags = upstream_pii.difference(downstream_pii)
    assert not missing_tags, f"Lineage dropped PII tags downstream: {missing_tags}"

def test_column_level_lineage_graph_completeness(client: LineageGraphClient):
    """
    Assert downstream reporting mart column traces to upstream masked source
    verifying end-to-end edge propagation through complex CTE transformations.
    """
    lineage_graph = client.get_column_lineage("analytics_customer_sales")
    
    graph_edges = lineage_graph.get("graph", [])
    
    # Validate trace exists from source to target
    traced_columns: List[str] = []
    for edge in graph_edges:
        destination_facet = edge.get("facets", {}).get("columnLineage", {})
        for dest_col, col_meta in destination_facet.get("fields", {}).items():
            for input_field in col_meta.get("inputFields", []):
                if input_field.get("field") == "tax_identifier":
                    traced_columns.append(dest_col)

    assert "masked_tax_id" in traced_columns, (
        "Column lineage trace broken: 'masked_tax_id' in analytics_customer_sales "
        "has no lineage link to upstream 'tax_identifier'"
    )

def test_no_unmasked_pii_exposure_in_views(client: LineageGraphClient):
    """
    Verify downstream dataset with tag PII does not contain unmasked identifiers
    unless explicit exclusion policy facets are applied.
    """
    mart = client.get_dataset("public_bi_reporting_view")
    mart_fields = {f["name"].lower(): f for f in mart.get("fields", [])}
    
    for unmasked_column in ["ssn", "social_security_number", "tax_identifier", "raw_credit_card"]:
        assert unmasked_column not in mart_fields, (
            f"Security Violation: Highly restricted column '{unmasked_column}' "
            f"surfaced in analytics mart without pseudonymization step."
        )
```

---

## 5. High-Throughput Batch Cluster Troubleshooting Runbook

This runbook covers critical failure modes across Spark, Iceberg, Airflow, and downstream lineage metadata brokers.

### 5.1 Quick Reference Triage Matrix

| Incident / Symptom | Root Cause | Primary Verification Command | Immediate Mitigation |
| :--- | :--- | :--- | :--- |
| **Spark Driver OOM (`java.lang.OutOfMemoryError`)** | OpenLineage serialization on wide schemas ($>500$ columns) or high execution step count. | `jcmd <spark-driver-pid> GC.heap_dump /tmp/driver_oom.hprof` inspect for `io.openlineage.client.OpenLineage` objects. | Strip logical plans and raw facets via `spark.openlineage.facets.disabled`. Increase Driver memory by 25%. |
| **Airflow Tasks Hang at Completion** | OpenLineage listener blocked synchronously polling metadata backend during DAG completion. | Search logs for: `Timeout while emitting OpenLineage event to <transport_url>`. | Convert Airflow Lineage transport to asynchronous Kafka buffer or drop request timeout to `1s`. |
| **Marquez / API Collector Returning 504** | Ingestion pipeline backpressure; heavy DB connection pool exhaustion in backend. | `curl -i -X GET http://<collector>:5000/healthcheck` | Scale lineage API deployment horizontally; increase backend DB pool `max_connections` to 300+. |
| **Missing Downstream Lineage on Iceberg Writes** | Iceberg metadata commit isolation level hid snapshot version transition from OpenLineage listener. | Verify Spark catalog config: `spark.sql.catalog.<name>.cache-enabled=false`. | Upgrade OpenLineage Spark integration to $\ge 1.9.0$; set explicit snapshot tracking. |
| **Kafka Broker Under-Replicated Partitions** | Lineage event payload spikes caused by unfiltered AST emission filling segment buffers. | `kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list <brokers> --topic openlineage.events --time -1` | Force message maximum limits via `max.message.bytes=2097152` and apply Zstandard compression. |

---

### 5.2 Deep-Dive Troubleshooting Scenarios

#### Scenario A: Spark Driver Out-Of-Memory via Wide Schema Column-Level Lineage

```
                               SCENARIO A: DRIVER OOM CRASH
                                            
   Spark Driver Execution Loop                        OpenLineage Listener
  ┌───────────────────────────────┐                  ┌───────────────────────────────┐
  │ Physical Plan Generation      │                  │ SparkListenerJobEnd triggered │
  │ 800+ Column Iceberg Table     │ ───────────────> │ Traverse full Catalyst plan   │
  │ Complex multi-join operations │                  │ Generate massive JSON schema  │
  └───────────────────────────────┘                  └───────────────────────────────┘
                                                                     │
                                                                     ▼
                                                         JVM HEAP EXHAUSTION
                                                    (OutOfMemory: Java heap space)
```

##### 1. Symptoms
- Spark Driver dies suddenly during job termination (`SparkListenerJobEnd`), while all cluster compute executors have completely finished their tasks.
- Spark Driver logs display:
  ```text
  ERROR SparkContext: Error in direct listener execution:
  java.lang.OutOfMemoryError: Java heap space
      at java.base/java.util.Arrays.copyOf(Arrays.java:3745)
      at io.openlineage.client.OpenLineage$ColumnLineageDatasetFacetFieldsAdditionalBuilder...
      at io.openlineage.spark.agent.lifecycle.plan.column.ColumnLevelLineageVisitor.apply(...)
  ```

##### 2. Diagnostic Path
Check the size of the plan traversal in the driver log:
```bash
grep -i "OpenLineage" /var/log/spark/driver.log | grep -E "(processing took|visiting node)"
```
Inspect if memory consumption corresponds with Catalyst logical plan translation over tables containing hundreds of nested columns.

##### 3. Remediation Sequence
Disable fine-grained column lineage on that specific wide-table extraction job without halting global dataset tracking. In your `spark-submit` command:
```bash
--conf spark.openlineage.facets.disabled="[spark.logicalPlan;columnLineage]" \
--conf spark.openlineage.columnLineage.additionalProviders="" \
--conf spark.driver.memory=8g
```
To permanently keep column lineage enabled on wide tables, restrict max extraction depth in `spark-defaults.conf`:
```properties
spark.openlineage.columnLineage.maxDepth 3
spark.openlineage.facet.columnLineage.dataset.fields.limit 250
```

---

#### Scenario B: Downstream Lineage Drop During Iceberg Rewrite/Compaction Operations

##### 1. Symptoms
- Upstream datasets write to an Iceberg table successfully, but periodic maintenance operations (`rewrite_data_files` or snapshot compactions) erase existing upstream input traces in the lineage UI.
- Historical lineage reflects the compaction maintenance job as the *only* producer, breaking visibility back to raw ingestion inputs.

##### 2. Diagnostic Path
Verify the Spark Lineage emission logs during compaction:
```bash
grep -A 10 "rewrite_data_files" /var/log/spark/driver.log | grep "openlineage.events"
```
Look for input/output dataset arrays where the same table acts simultaneously as the single input and single output with an identical snapshot ID:
```json
"inputs": [{"name": "finance.invoices", "facets": {"icebergCommit": {"snapshot-id": 8492048201}}}],
"outputs": [{"name": "finance.invoices", "facets": {"icebergCommit": {"snapshot-id": 8492048202}}}]
```

##### 3. Remediation Sequence
Configure the OpenLineage listener to bypass recording lineage events for internal optimization commands by setting maintenance exclusions in cluster-wide properties:

```properties
# Filter maintenance and optimization procedures from resetting graph dependencies
spark.openlineage.filter.actions.excluded = [rewrite_data_files;rewrite_manifests;expire_snapshots]
```

Add an Airflow task execution condition to run compaction strictly out-of-band under an isolated lineage system namespace:
```python
compact_task = SparkSubmitOperator(
    task_id="iceberg_table_compaction",
    application="/opt/jobs/maintenance.py",
    conf={
        "spark.openlineage.namespace": "internal_maintenance_ignore",
        "spark.openlineage.continueOnFailure": "true"
    },
    dag=dag
)
```

---

#### Scenario C: Lineage Backend Backpressure Stalling Airflow Workers

##### 1. Symptoms
- Airflow tasks succeed in execution, but the Airflow worker processes freeze for 60 to 120 seconds per task at the conclusion boundary (`Post-execution lineage extraction`).
- Celery / Kubernetes worker task state transitions are delayed, backing up DAG processing queues.

##### 2. Diagnostic Path
Inspect the task execution execution logs around lineage dispatch:
```text
[2024-10-24 14:02:11,102] {openlineage.py:180} INFO - OpenLineage listener sending event to http://lineage-api.infra:5000
[2024-10-24 14:04:11,105] {openlineage.py:192} WARNING - OpenLineage client failed to send event: timed out
```
Observe that the default synchronous client blocks worker processes until reaching client socket timeouts.

##### 3. Remediation Sequence
1. Switch the Airflow OpenLineage transport layer from direct HTTP to an asynchronous Kafka configuration or drop socket timeouts.
2. In `airflow.cfg`, update the configuration:
```ini
[openlineage]
# Change from HTTP to Kafka buffering
transport = {"type": "kafka", "topic": "openlineage.events", "config": {"bootstrap.servers": "10.0.12.15:9092,10.0.12.16:9092", "acks": "1", "linger.ms": "20"}}

# If forced to retain HTTP, enforce short timeouts and background dispatch
# transport = {"type": "http", "url": "http://lineage-api.infra:5000", "timeout": 1.5}
```
3. Test connectivity and buffer latency directly from an executor pod:
```bash
curl -w "\nTime Connect: %{time_connect}\nTime Total: %{time_total}\nHTTP Code: %{http_code}\n" \
     -s -o /dev/null -X POST http://lineage-api.infra:5000/api/v1/lineage \
     -H "Content-Type: application/json" -d '{}'
```
If `Time Total` exceeds `0.50` seconds, scale backend ingestion API replicas or scale the Postgres connection pool allocation underneath your metadata collection engine. Ensure all production components are governed by non-blocking dispatch rules.

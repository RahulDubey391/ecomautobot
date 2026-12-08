# Module 1: Modern Orchestration Architecture & Core Mental Models

Data orchestration has moved past simple cron replacements and static workflow graphs. As data platforms scale to petabyte volumes, hundreds of daily pipelines, and heterogeneous compute targets, orchestration failures become distributed systems problems.

This module breaks down the mental models, runtime architectures, memory footprints, and state transitions required to design production-grade orchestration topologies across Apache Airflow 2.10+ and Dagster.

---

## 1. Paradigm Shift: Task-Based vs. Asset-Based Orchestration

Modern data orchestration centers around two main paradigms: **Task-Centric Execution** and **Asset-Centric Declarative State**. Choosing between them dictates how pipelines are authored, monitored, tested, and recovered.

```
Task-Centric (Airflow)                Asset-Centric (Dagster)
=====================                 =======================
[ Step 1: Run SQL ]                   [ Materialize: raw_events ]
        |                                       |
        v                                       v
[ Step 2: Run Python ]                [ Materialize: clean_users ]
        |                                       |
        v                                       v
[ Step 3: Trigger Sync ]              [ Materialize: user_analytics ]
(Focus: "Run these jobs in order")    (Focus: "Bring these assets up to date")
```

### The Task-Centric Paradigm (Apache Airflow)

Airflow models the world as Directed Acyclic Graphs (DAGs) composed of individual compute operations (`Tasks`). The orchestrator coordinates dependencies between verbs: *extract*, *transform*, *load*, *ping*, *publish*.

* **State Boundary**: Tracked via task run states (`queued`, `running`, `success`, `failed`, `up_for_retry`). Airflow records whether an operation succeeded, but remains agnostic to the data artifacts emitted unless you explicitly define downstream checks.
* **Granularity**: The unit of execution and retry is the individual task. If a task fails midway, the entire task retries from scratch unless state checkpoints are explicitly handled in external object storage.
* **Decoupling**: Business logic and data lineage live outside the orchestrator's native model. Lineage must be backported using OpenLineage listeners or custom metadata emission callbacks.

### The Asset-Centric Paradigm (Dagster)

Dagster models pipelines around the data artifacts themselves (**Software-Defined Assets**). The orchestrator coordinates nouns: *tables*, *feature stores*, *ML model weights*, *reports*.

* **State Boundary**: Tracked via asset partitions, freshness policies, and upstream lineage. Dagster records whether the asset matches its target state in storage.
* **Granularity**: The unit of reconciliation is the asset partition. Compute runs strictly as a side effect of bringing an asset (or slice of an asset) up to date.
* **Native Lineage**: Lineage is determined declaratively at parse time through code signatures. Downstream assets read metadata produced directly by upstream assets.

### Side-by-Side Architectural Comparison

| Dimension | Apache Airflow 2.10+ (TaskFlow) | Dagster (Software-Defined Assets) |
| :--- | :--- | :--- |
| **Primary Abstraction** | Action (`@task`, `BaseOperator`) | Entity (`@asset`, `AssetSpec`) |
| **Data Passing** | XCom (Metadata DB or Custom Backends) | Built-in I/O Managers (S3, Snowflake, etc.) |
| **Lineage Tracking** | Add-on (OpenLineage / DataHub via listeners) | Native (Derived from asset dependencies) |
| **Partitioning Model** | Execution Date / Data Interval (`logical_date`) | Native multi-dimensional asset partitions |
| **Backfill Behavior** | Task-by-task execution across date slices | Asset-graph reconciliation over partition ranges |
| **Dynamic Execution** | Dynamic Task Mapping (`.expand()`, `.partial()`) | Dynamic Outputs & Runtime Partitioning |
| **Local Unit Testing** | Complex (Requires mocking TaskInstance, DB) | Simple (Assets invoke as pure Python functions) |

---

## 2. Code Implementations: TaskFlow vs. Software-Defined Assets

Below are production-ready implementations demonstrating the structural differences between Airflow's functional TaskFlow API and Dagster's declarative Asset pattern for an e-commerce aggregation pipeline.

### Apache Airflow 2.10+ TaskFlow Implementation

```python
"""
production_airflow_pipeline.py
Production-grade Airflow 2.10+ DAG using TaskFlow, dynamic tasks, and custom XComs.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule


DEFAULT_ARGS: Dict[str, Any] = {
    "owner": "data-platform-team",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["alerts-data-engineers@internal.enterprise.com"],
    "retries": 3,
    "retry_delay": timedelta(seconds=60),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=45),
}


@dag(
    dag_id="ecommerce_revenue_aggregation_v2",
    default_args=DEFAULT_ARGS,
    description="Ingests transaction partitions and computes aggregate metrics per region.",
    start_date=datetime(2024, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["core-data", "revenue", "daily"],
)
def ecommerce_revenue_aggregation():
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.ALL_SUCCESS)

    @task(task_id="discover_partitions")
    def discover_active_regions() -> List[str]:
        """Discovers active transactional operational partitions from external metadata store."""
        regions = json.loads(Variable.get("active_ecommerce_regions", default_var='["us-east", "us-west", "eu-central"]'))
        if not regions:
            raise ValueError("No active enterprise regions discovered.")
        return regions

    @task(task_id="extract_region_transactions")
    def extract_transactions(region: str) -> Dict[str, Any]:
        """Simulates regional payload extraction; emits structured metadata to XCom backend."""
        # In production: pull from S3/Postgres using dynamic credentials
        mock_data = {
            "region": region,
            "raw_record_count": 14500,
            "s3_staged_uri": f"s3://internal-lake-landing/{region}/2024-01-01/tx.parquet",
        }
        return mock_data

    @task(task_id="aggregate_metrics")
    def calculate_regional_aggregates(payload: Dict[str, Any]) -> Dict[str, Any]:
        """Transforms extracted regional payload into aggregated performance metrics."""
        region = payload["region"]
        record_count = payload["raw_record_count"]
        # Simulation of heavy transformation
        total_revenue = record_count * 42.50
        return {
            "region": region,
            "total_revenue": total_revenue,
            "status": "PROCESSED",
        }

    @task(task_id="publish_global_metrics")
    def publish_metrics(aggregated_payloads: List[Dict[str, Any]]) -> None:
        """Consolidates mapped calculations into final enterprise presentation layer."""
        total_system_revenue = sum(p["total_revenue"] for p in aggregated_payloads)
        total_system_records = len(aggregated_payloads)
        print(f"Pipeline succeeded: Processed {total_system_records} regions for ${total_system_revenue:,.2f}")

    # Build the task dependency graph
    regions_list = discover_active_regions()
    raw_payloads = extract_transactions.expand(region=regions_list)
    calculated_payloads = calculate_regional_aggregates.expand(payload=raw_payloads)
    final_output = publish_metrics(aggregated_payloads=calculated_payloads)

    start >> regions_list
    final_output >> end


# Instantiate the DAG
ecommerce_revenue_aggregation()
```

### Dagster Software-Defined Assets Implementation

```python
"""
production_dagster_assets.py
Production-grade Dagster asset definitions utilizing IOManagers, Partitions, and Lineage.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List

from dagster import (
    AssetExecutionContext,
    AssetIn,
    Config,
    DailyPartitionsDefinition,
    Definitions,
    FilesystemIOManager,
    MetadataValue,
    Output,
    StaticPartitionsDefinition,
    asset,
)


# Partition schemes
REGION_PARTITIONS = StaticPartitionsDefinition(["us-east", "us-west", "eu-central"])
DAILY_PARTITIONS = DailyPartitionsDefinition(start_date="2024-01-01")


class ExtractionConfig(Config):
    stage_environment: str = "production"
    read_batch_size: int = 5000


@asset(
    partitions_def=REGION_PARTITIONS,
    group_name="ingestion",
    compute_kind="python",
    description="Loads partitioned raw transaction telemetry from cloud landing zones.",
)
def raw_regional_transactions(context: AssetExecutionContext, config: ExtractionConfig) -> Output[Dict[str, Any]]:
    region = context.partition_key
    context.log.info(f"Extracting transactions for region {region} in {config.stage_environment} env.")

    payload = {
        "region": region,
        "record_count": 14500,
        "landing_uri": f"s3://internal-lake-landing/{region}/data.parquet",
    }

    return Output(
        value=payload,
        metadata={
            "record_count": MetadataValue.int(payload["record_count"]),
            "landing_uri": MetadataValue.text(payload["landing_uri"]),
            "environment": MetadataValue.text(config.stage_environment),
        },
    )


@asset(
    partitions_def=REGION_PARTITIONS,
    ins={"raw_regional_transactions": AssetIn(key="raw_regional_transactions")},
    group_name="transformation",
    compute_kind="duckdb",
    description="Processes raw regional payloads to compute localized financial metrics.",
)
def regional_revenue_metrics(
    context: AssetExecutionContext,
    raw_regional_transactions: Dict[str, Any],
) -> Output[Dict[str, Any]]:
    region = context.partition_key
    record_count = raw_regional_transactions["record_count"]
    total_rev = record_count * 42.50

    result = {
        "region": region,
        "total_revenue": total_rev,
        "processed_records": record_count,
    }

    return Output(
        value=result,
        metadata={
            "calculated_revenue": MetadataValue.float(total_rev),
            "source_records": MetadataValue.int(record_count),
        },
    )


@asset(
    group_name="presentation",
    compute_kind="python",
    description="Aggregates metric points across all operational regions into a single dashboard summary.",
)
def global_revenue_summary(
    context: AssetExecutionContext,
    regional_revenue_metrics: Dict[str, Dict[str, Any]],
) -> Output[Dict[str, Any]]:
    total_gross = sum(val["total_revenue"] for val in regional_revenue_metrics.values())
    total_records = sum(val["processed_records"] for val in regional_revenue_metrics.values())

    summary = {
        "global_gross_revenue": total_gross,
        "global_total_records": total_records,
        "regions_covered": list(regional_revenue_metrics.keys()),
    }

    context.log.info(f"Global Aggregations Complete: Total Gross = ${total_gross:,.2f}")

    return Output(
        value=summary,
        metadata={
            "global_gross_revenue": MetadataValue.float(total_gross),
            "global_total_records": MetadataValue.int(total_records),
            "partition_count": MetadataValue.int(len(regional_revenue_metrics)),
        },
    )


defs = Definitions(
    assets=[
        raw_regional_transactions,
        regional_revenue_metrics,
        global_revenue_summary,
    ],
    resources={
        "io_manager": FilesystemIOManager(base_dir="/opt/dagster/storage"),
    },
)
```

---

## 3. Deep Dive: State Management & Idempotency

Production orchestration requires that runs can be restarted at any point without human intervention or data corruption.

```
State Reconciliation Engine
===========================
[ Orchestrator Run ] ───> Checks Task/Asset State ───> Matches Storage Marker?
                                                             │
                              ┌──────────────────────────────┴──────────────────────────────┐
                              ▼                                                             ▼
                           [ YES ]                                                       [ NO ]
                              │                                                             │
                      Skip Processing                                           Materialize / Compute
                  (No Idempotency Leak)                                                     │
                                                                                            ▼
                                                                                Write Deterministic Partition
                                                                                   (Atomic Move / Merge)
```

### Idempotency Principles

An idempotent pipeline run yields the exact same state in the target data store whether it executes once or five times consecutively.

1. **Deterministic Partition Overwrites**: Never rely on raw SQL `INSERT` statements. Always use `INSERT OVERWRITE` against explicit date, hour, or hash partitions, or execute atomic swaps via micro-partition table formats (Apache Iceberg, Delta Lake, Snowflake).
2. **Explicit Upstream State Invalidation**: In Airflow, clearing an upstream task must clear downstream states (configurable via `clear_downstream=True`). In Dagster, an asset re-materialization identifies un-materialized downstreams using `FreshnessPolicy` triggers.
3. **Stateless Compute Workers**: Orchestrator workers should never maintain local operational state between task instances. Shared scratch disks on multi-tenant workers cause concurrency bugs and unrepeatable builds.

### Concrete State Management Checklist

* [ ] Target transformations run inside an ACID-compliant merge window or deterministic target overwrite:
  ```sql
  MERGE INTO analytics.fact_orders AS target
  USING staging.stg_orders AS source
  ON target.order_id = source.order_id 
     AND target.partition_date = '{{ ds }}'
  WHEN MATCHED THEN UPDATE SET ...
  WHEN NOT MATCHED THEN INSERT ...;
  ```
* [ ] XCom state payloads never carry actual data blocks (no raw Pandas/Polars frames); they only pass immutable pointers (S3 paths, UUIDs, target table locators).
* [ ] Pipeline runs rely strictly on the orchestrator's injected execution windows (`data_interval_start`, `data_interval_end`, or Dagster's `context.partition_time_window`). Never use non-deterministic functions like `datetime.now()` inside data extraction filters.
* [ ] Every step has a well-defined `execution_timeout` to kill abandoned worker processes before they consume shared resources.

---

## 4. Executor Topologies: Celery vs. Kubernetes Executor

Choosing an orchestration executor dictates your cluster's resource utilization, operational overhead, and blast radius.

```
+---------------------------------------------------------------------------------------------------+
| CELERY EXECUTOR                                                                                   |
|                                                                                                   |
|  [Scheduler] ───> [Redis / RabbitMQ Queue]                                                       |
|                                  │                                                                |
|         ┌────────────────────────┴────────────────────────┐                                       |
|         ▼                                                 ▼                                       |
|  [Static Worker Pod 1]                            [Static Worker Pod 2]                           |
|  ├── Slot 1: Task A (512MB)                       ├── Slot 1: Task C (4GB) ──> OOM KILL!          |
|  └── Slot 2: Task B (1GB)                         └── Slot 2: Task D (512MB) ──> CASCADE CRASH!   |
+---------------------------------------------------------------------------------------------------+

+---------------------------------------------------------------------------------------------------+
| KUBERNETES EXECUTOR                                                                               |
|                                                                                                   |
|  [Scheduler] ───> [Kube API Server]                                                               |
|                           │                                                                       |
|         ┌─────────────────┴─────────────────┐                                                     |
|         ▼                                   ▼                                                     |
|  [Dedicated Task Pod 1]             [Dedicated Task Pod 2]                                        |
|  └── Task A: CPU 0.5, Mem 1Gi       └── Task C: CPU 4.0, Mem 16Gi                                |
|      (Graceful isolated lifecycle)      (Isolated blast radius; OOM kills only this pod)          |
+---------------------------------------------------------------------------------------------------+
```

### CeleryExecutor

The `CeleryExecutor` runs tasks across long-lived, multi-tenant worker nodes managed via message brokers (Redis or RabbitMQ).

* **Pros**: Sub-second task start latency; low operational churn on the Kubernetes API server; optimal for high-throughput, short-duration tasks (under 30 seconds).
* **Cons**: Shared runtime memory space. A single task that leaks memory or throws an unhandled `OOMKilled` signal can destabilize the underlying worker container, killing adjacent tasks in the same worker slots. Dependency management requires installing all Python libraries across every long-lived worker image.

### KubernetesExecutor

The `KubernetesExecutor` calls the Kubernetes API directly to dynamically launch an isolated pod for every task instance, destroying the pod upon task completion.

* **Pros**: Complete process, memory, and runtime isolation. Blast radius is strictly constrained to the individual task pod. Every task can define custom Docker images, resource requests/limits, ServiceAccounts, and tolerations.
* **Cons**: Task start latency overhead (15–45 seconds) incurred by dynamic pod scheduling, container creation, volume mounting, and image pulling. Puts significant load on the Kubernetes control plane if running thousands of dynamic sub-tasks concurrently.

### Production Decision Engine

Use this matrix to select your executor topology based on pipeline characteristics:

| Pipeline Workload Characteristic | Recommended Topology | Justification |
| :--- | :--- | :--- |
| Dynamic API polling / short ping-tasks (<10s) | **Celery** or **CeleryKubernetes** | Kubernetes pod startup overhead dwarfs the actual execution time. |
| Mixed resource profiles (e.g., small SQL extraction vs. 32GB model training) | **KubernetesExecutor** | Static Celery worker slots cannot efficiently scale to accommodate wide variations in RAM usage. |
| Strict multi-tenant security / fine-grained IAM | **KubernetesExecutor** | Celery runs under a shared worker IAM identity; KubernetesExecutor supports task-level dynamic ServiceAccounts via annotations. |
| Massive throughput (>10,000 tasks/hr) | **Celery** (with auto-scaling) | Prevents the Kubernetes control plane `kube-apiserver` from throttling due to high rates of pod churn. |

---

## 5. Memory Boundaries & Execution Safety

Out-Of-Memory (`OOMKilled`, status code 137) events are the most common source of platform instability in high-throughput orchestration clusters.

### Strict Worker Memory Sizing Rules

1. **The Orchestrator is a Traffic Controller, Not a Compute Engine**: Orchestration memory should scale with the size of DAG metadata, not with data volumes. Heavy compute must be offloaded to push-down engines (Snowflake, BigQuery, Databricks, EMR, or isolated container jobs).
2. **Hard XCom Limits**: The orchestrator's backend database should never store raw tabular data. Set a custom XCom backend to route large payloads to object storage, and enforce a 512KB payload threshold limit on internal message buses.
3. **Enforce Container Limits**: Always configure explicit Kubernetes `requests` and `limits`. Setting `limits` without understanding task memory profiles causes frequent 137 exit codes; omitting `limits` entirely can starve host nodes of memory, destabilizing cluster daemons like `kubelet`.

### Airflow Custom S3/GCS XCom Backend Pattern

This drop-in custom XCom backend intercepts task return values. Payloads exceeding the configured threshold are serialized as Parquet files in S3/GCS, returning an immutable reference string to the database.

```python
"""
custom_xcom_backend.py
Production-ready drop-in S3-backed XCom storage engine for Apache Airflow.
Offloads heavy worker payloads to S3 to prevent metadata database degradation.
"""

from __future__ import annotations

import json
import os
import uuid
from typing import Any
import boto3
from airflow.models.xcom import BaseXCom


class S3OffloadXComBackend(BaseXCom):
    PREFIX = "xcom_s3_ref://"
    BUCKET_NAME = os.getenv("AIRFLOW_XCOM_BUCKET", "internal-data-orchestration-xcoms-prod")
    PAYLOAD_THRESHOLD_BYTES = 65536  # 64 KB threshold

    @classmethod
    def serialize_value(cls, value: Any, **kwargs: Any) -> Any:
        # JSON serialize to measure string size
        serialized_string = json.dumps(value, default=str)
        payload_bytes = serialized_string.encode("utf-8")

        if len(payload_bytes) > cls.PAYLOAD_THRESHOLD_BYTES:
            key = f"xcom_payloads/{uuid.uuid4()}.json"
            s3_client = boto3.client("s3")
            s3_client.put_object(
                Bucket=cls.BUCKET_NAME,
                Key=key,
                Body=payload_bytes,
                ContentType="application/json",
            )
            # Return pointer string stored directly inside Airflow Postgres backend
            reference_pointer = f"{cls.PREFIX}{cls.BUCKET_NAME}/{key}"
            return super().serialize_value(reference_pointer)

        return super().serialize_value(value)

    @classmethod
    def deserialize_value(cls, result: Any) -> Any:
        raw_val = super().deserialize_value(result)
        if isinstance(raw_val, str) and raw_val.startswith(cls.PREFIX):
            clean_path = raw_val.replace(cls.PREFIX, "")
            bucket, key = clean_path.split("/", 1)
            
            s3_client = boto3.client("s3")
            response = s3_client.get_object(Bucket=bucket, Key=key)
            decompressed_data = response["Body"].read().decode("utf-8")
            return json.loads(decompressed_data)

        return raw_val
```

---

## 6. Dependency Graph Design: Antipatterns vs. Hardened Architectures

Poor dependency design degrades cluster performance, creates bottlenecks in the scheduler, and leads to operational drift.

```
ANTIPATTERN: The Monolithic Hairball
(Linear chain with brittle bottlenecks and unhandled state recovery)
[ Ingest 1 ] ──┐
[ Ingest 2 ] ──┼──> [ Run 10,000-line Stored Proc ] ──> [ Transform ] ──> [ Sync ]
[ Ingest 3 ] ──┘                ▲
                                │
                    Fails here: Everything crashes,
                    no intermediate checkpointing

HARDENED: Dynamic Fan-Out / Fan-In with Checkpoints
[ Ingest 1 ] ──> [ Stage 1 ] ──┐
[ Ingest 2 ] ──> [ Stage 2 ] ──┼──> [ Checksum Validation ] ──> [ Transform ] ──> [ Atomic Swap ]
[ Ingest 3 ] ──> [ Stage 3 ] ──┘
```

### Antipattern 1: The Monolithic Mega-DAG
* **Failure Mode**: Placing hundreds of unrelated extraction steps into a single DAG run. A single API timeout in an edge-case extraction blocks critical-path business datasets from refreshing.
* **Production Fix**: Decouple pipelines into domain-oriented bounded contexts. Use Dagster's native multi-asset lineage definitions or coordinate independent Airflow DAGs using dataset triggers (`Dataset` / dynamic schedules) rather than monolithic graphs.

### Antipattern 2: Parsing Code Inside DAG Scope (Top-Level Execution)
* **Failure Mode**: Making database queries, hitting API endpoints, or importing heavy machine learning frameworks at the root of an Airflow DAG file. The Airflow scheduler executes the top-level code of every DAG file every few seconds to detect changes.
* **Impact**: Scheduler process CPU spikes to 100%, metadata database connections pool-exhaust, and DAG processing timeouts stall orchestration runs.
* **Production Fix**: Move dynamic lookups inside tasks, behind local function scopes, or into caching layers that update out-of-band.

### Top-Level Code Impact

```python
# ====================================================================
# BROKEN ANTIPATTERN: TOP-LEVEL CODE EXECUTION (DO NOT DO THIS)
# This hits the database every 10 seconds per scheduler loop cycle!
# ====================================================================
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests

# TOP-LEVEL QUERY: Destroys scheduler throughput
ACTIVE_TABLES = requests.get("https://internal-catalog.enterprise/api/v1/active-tables").json()

with DAG(dag_id="catastrophic_scheduler_bottleneck", schedule_interval="@daily"):
    for table in ACTIVE_TABLES:
        # Dynamic task generation tied to scheduler loop network calls
        pass


# ====================================================================
# PRODUCTION FIX: DYNAMIC MAPPING AT RUNTIME
# ====================================================================
from airflow.decorators import dag, task

@dag(dag_id="hardened_runtime_generation", schedule_interval="@daily")
def hardened_pipeline():

    @task
    def fetch_active_tables():
        # Executes isolated strictly on a worker, strictly during execution runtime
        import requests
        return requests.get("https://internal-catalog.enterprise/api/v1/active-tables").json()

    @task
    def process_table(table_name: str):
        print(f"Processing table {table_name}")

    tables = fetch_active_tables()
    # Dynamic Task Mapping (Airflow 2.3+) offloads dynamic graphs safely
    process_table.expand(table_name=tables)

hardened_pipeline()
```

---

## 7. Reference Deployment Configurations

Below are production-ready deployment configurations for running container-native Airflow and Dagster instances on Kubernetes.

### Production Airflow `pod_template_file`

When using the `KubernetesExecutor`, the scheduler uses this pod template as the base schema for every task pod it launches. It enforces explicit resource limits, applies non-root security contexts, and configures ephemeral storage limits to isolate tasks and maintain worker node stability.

```yaml
# pod_template.yaml
# Production Kubernetes pod template for Airflow KubernetesExecutor
apiVersion: v1
kind: Pod
metadata:
  name: airflow-task-pod
  labels:
    tier: airflow-worker
    cluster: production-data-platform
spec:
  restartPolicy: Never
  serviceAccountName: airflow-worker-sa
  securityContext:
    runAsNonRoot: true
    runAsUser: 50000
    fsGroup: 50000
    seccompProfile:
      type: RuntimeDefault
  nodeSelector:
    workload: data-platform-batch
  tolerations:
    - key: "data-workload"
      operator: "Equal"
      value: "true"
      effect: "NoSchedule"
  containers:
    - name: base
      image: "internal-registry.enterprise.com/data/airflow-custom-runtime:2.10.2-py3.11"
      imagePullPolicy: IfNotPresent
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: false
        capabilities:
          drop:
            - ALL
      resources:
        requests:
          cpu: "500m"
          memory: "1Gi"
          ephemeral-storage: "1Gi"
        limits:
          cpu: "2000m"
          memory: "4Gi"
          ephemeral-storage: "5Gi"
      env:
        - name: AIRFLOW__CORE__LOGGING_LEVEL
          value: "INFO"
        - name: AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED
          value: "False"
      volumeMounts:
        - name: scratch-storage
          mountPath: /opt/airflow/scratch
  volumes:
    - name: scratch-storage
      emptyDir:
        sizeLimit: 4Gi
```

### Production Dagster Helm Deployment Override Values

This configuration provisions a production-grade Dagster cluster on Kubernetes. It enables daemon replicas for high availability, sets up run queue concurrency throttling to prevent database connection exhaustion, and configures the `K8sRunLauncher` with secure default resource envelopes.

```yaml
# dagster_values.yaml
# Production Dagster deployment overrides for production Kubernetes clusters
global:
  postgresql:
    enabled: false  # External AWS RDS PostgreSQL instance utilized in production

dagsterHome: "/opt/dagster/dagster_home"

postgresqlSecretName: "dagster-production-rds-credentials"

dagsterDaemon:
  enabled: true
  replicas: 2
  sensors:
    useThreads: true
    numWorkers: 4
  schedules:
    useThreads: true
    numWorkers: 4
  runCoordinator:
    queuedRunCoordinator:
      maxConcurrentRuns: 25
      tagConcurrencyLimits:
        - key: "database"
          value: "redshift"
          limit: 3
        - key: "target"
          value: "snowflake"
          limit: 10

runLauncher:
  type: K8sRunLauncher
  config:
    k8sRunLauncher:
      loadInclusterConfig: true
      jobNamespace: "data-orchestration"
      serviceAccountName: "dagster-worker-sa"
      imagePullPolicy: IfNotPresent
      runContainerConfig:
        resources:
          requests:
            cpu: "1000m"
            memory: "2Gi"
          limits:
            cpu: "4000m"
            memory: "8Gi"
        securityContext:
          allowPrivilegeEscalation: false
          runAsNonRoot: true
          runAsUser: 1001

dagsterWebserver:
  enabled: true
  replicaCount: 2
  service:
    type: ClusterIP
    port: 80
  resources:
    requests:
      cpu: "500m"
      memory: "1Gi"
    limits:
      cpu: "1500m"
      memory: "2Gi"
```

---

## 8. Platform Architecture Auditing & Hardening Guide

Use this audit guide to identify scaling risks, enforce production patterns, and validate the health of your orchestration deployment.

### Architecture Audit Checklist

1. **DAG/Asset Parsing Performance**
   * [ ] Dag-bag parsing runtime takes less than 30 seconds total across the cluster.
   * [ ] Zero external network calls (HTTP calls, database connections) exist within file-level DAG/Asset scope.
   * [ ] Memory consumption of scheduler processes stays flat over 24 hours without steep growth curves.

2. **Resource Boundaries & Reliability**
   * [ ] All tasks/assets run with explicit memory and CPU `requests` and `limits`.
   * [ ] Tasks that transform data frames in memory (Pandas, Polars) use external scratch targets or execute in dedicated push-down engines.
   * [ ] Celery worker slots are pinned to safe concurrent task limits: `total_worker_slots <= (worker_pod_memory_limit / peak_task_memory_consumption)`.

3. **State Management & Data Integrity**
   * [ ] Upstream tasks and assets can be cleared and re-run without manual intervention.
   * [ ] Intermediate files and dynamic extraction artifacts use immutable, timestamp-partitioned paths in object storage.
   * [ ] Custom XCom serialization routes payloads larger than 64KB away from the metadata database and into object storage.

### Systematic Remediation Runbook

When an orchestrator node hits an out-of-memory condition or suffers from scheduler starvation:

```
[ Incident: Scheduler Starvation / Worker OOM 137 ]
                       │
                       ▼
         Identify the Failure Domain
                       │
      ┌────────────────┴────────────────┐
      ▼                                 ▼
[ Scheduler CPU/Mem Spikes ]      [ Task Process Dies (137) ]
      │                                 │
      ▼                                 ▼
Profile DAG-parsing latency       Check worker memory limit
Run: airflow dags report          Inspect: kubectl describe pod
      │                                 │
      ▼                                 ▼
Locate top-level network calls    Trace payload size in memory
Move external queries into        Route large in-memory data
tasks or behind functions         frames to pushdown engines
```

1. **Investigate the Failure Pattern**:
   ```bash
   # Check pod lifecycle terminations and exit codes
   kubectl get pods -n data-orchestration -l tier=airflow-worker --sort-by='.status.startTime'
   
   # Identify tasks terminated with OOM status 137
   kubectl get events -n data-orchestration --field-selector reason=OOMKilled
   ```

2. **Profile Top-Level DAG Execution Times**:
   ```bash
   # Run parsing benchmarks across the Airflow dag-bag
   airflow dags report
   ```
   *Action*: Any DAG file with a parsing duration exceeding 0.75 seconds must be audited to strip out global database engines, external HTTP queries, or broad package imports located outside task function scopes.

3. **Verify Scheduler DB Connection Pool Saturation**:
   ```sql
   -- Run on Metadata Postgres Instance
   SELECT application_name, count(*) 
   FROM pg_stat_activity 
   WHERE datname = 'airflow_metadata' 
   GROUP BY application_name;
   ```
   *Action*: If the active connection count approaches `max_connections`, disable connection pooling inside temporary short-lived pods by setting `AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED=False`, and provision a connection proxy (such as PgBouncer) between the orchestrator components and the metadata database.

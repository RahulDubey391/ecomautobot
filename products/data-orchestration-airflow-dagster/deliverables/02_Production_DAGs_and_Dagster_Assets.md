# Module 2: Copy-Paste Airflow DAGs, Dagster Assets & Dynamic Generators

This module delivers drop-in, enterprise-grade orchestration pipelines for Apache Airflow (2.8+) and Dagster (1.6+). Each pipeline is pre-configured with operational guardrails: dynamic configuration parsing, schema validation, zero-trust secrets handling, declarative dataset tracking, deterministic backfilling, and multi-tenant resource isolation.

---

## 1. Dynamic DAG Factory via YAML & Pydantic Meta-Schemas

Dynamic generation prevents repetitive code ("DAG copy-pasting") while decoupling infrastructure logic from business-level pipeline definitions. This factory uses Pydantic v2 to validate pipeline contracts at parse time, failing fast during CI/CD checks rather than at orchestration runtime.

### 1.1 Pipeline Configuration Specification (`pipelines.yaml`)

```yaml
version: "1.0"
defaults:
  owner: "data-platform-team"
  retries: 3
  retry_delay_seconds: 180
  execution_timeout_minutes: 60
  sla_hours: 4
  alert_channel: "#alerts-data-platform"

pipelines:
  - pipeline_id: "customer_analytics_ingest"
    schedule_interval: "0 2 * * *"
    catchup: false
    tags: ["core", "analytics", "tier-1"]
    pool: "ingestion_pool"
    queue: "k8s_heavy_worker"
    source_table: "raw_customers"
    target_table: "stg_customers"
    watermark_column: "updated_at"
    batch_size: 50000

  - pipeline_id: "billing_events_processing"
    schedule_interval: "30 * * * *"
    catchup: false
    tags: ["billing", "finance", "tier-0"]
    pool: "finance_pool"
    queue: "k8s_medium_worker"
    source_table: "raw_invoices"
    target_table: "stg_invoices"
    watermark_column: "invoice_timestamp"
    batch_size: 100000
```

### 1.2 Pydantic Validation Schema (`schema.py`)

```python
from datetime import timedelta
from typing import List, Optional
from pydantic import BaseModel, Field, field_validator


class PipelineConfig(BaseModel):
    pipeline_id: str = Field(..., pattern=r"^[a-z0-9_]+$")
    schedule_interval: str = Field(..., min_length=1)
    catchup: bool = False
    tags: List[str] = Field(default_factory=list)
    pool: str = Field(default="default_pool")
    queue: str = Field(default="default")
    source_table: str = Field(...)
    target_table: str = Field(...)
    watermark_column: str = Field(...)
    batch_size: int = Field(gt=0, le=500000)
    retries: Optional[int] = Field(default=None)
    retry_delay_seconds: Optional[int] = Field(default=None)
    execution_timeout_minutes: Optional[int] = Field(default=None)

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, tags: List[str]) -> List[str]:
        if not tags:
            raise ValueError("Every pipeline must have at least one categorization tag.")
        return [t.lower().strip() for t in tags]


class DefaultsConfig(BaseModel):
    owner: str = Field(..., min_length=2)
    retries: int = Field(default=2, ge=0)
    retry_delay_seconds: int = Field(default=300, gt=0)
    execution_timeout_minutes: int = Field(default=120, gt=0)
    sla_hours: int = Field(default=6, gt=0)
    alert_channel: str = Field(..., pattern=r"^#[a-zA-Z0-9_\-]+$")


class RootPipelinesConfig(BaseModel):
    version: str = Field(..., pattern=r"^\d+\.\d+$")
    defaults: DefaultsConfig
    pipelines: List[PipelineConfig]
```

### 1.3 Airflow Dynamic DAG Factory Loader (`dynamic_dag_generator.py`)

Place this file directly in `$AIRFLOW_HOME/dags/`. It parses the YAML config, validates it via Pydantic, and generates standard `DAG` instances inside the global namespace.

```python
import os
import yaml
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.models.baseoperator import chain
from schema import RootPipelinesConfig, PipelineConfig, DefaultsConfig


CONFIG_PATH = os.path.join(os.path.dirname(__file__), "pipelines.yaml")


def load_and_validate_configs(path: str) -> RootPipelinesConfig:
    with open(path, "r", encoding="utf-8") as f:
        raw_dict = yaml.safe_load(f)
    return RootPipelinesConfig(**raw_dict)


def execute_extraction(pipeline_cfg: dict, **context):
    logical_date = context["logical_date"].isoformat()
    print(f"Extracting batch from {pipeline_cfg['source_table']} using watermark "
          f"{pipeline_cfg['watermark_column']} for execution date: {logical_date}")
    print(f"Batch size: {pipeline_cfg['batch_size']} records.")


def execute_transformation(pipeline_cfg: dict, **context):
    print(f"Transforming records for target: {pipeline_cfg['target_table']}.")


def create_dag(pipeline: PipelineConfig, defaults: DefaultsConfig) -> DAG:
    effective_retries = pipeline.retries if pipeline.retries is not None else defaults.retries
    effective_retry_delay = (
        pipeline.retry_delay_seconds
        if pipeline.retry_delay_seconds is not None
        else defaults.retry_delay_seconds
    )
    effective_timeout = (
        pipeline.execution_timeout_minutes
        if pipeline.execution_timeout_minutes is not None
        else defaults.execution_timeout_minutes
    )

    default_args = {
        "owner": defaults.owner,
        "depends_on_past": False,
        "retries": effective_retries,
        "retry_delay": timedelta(seconds=effective_retry_delay),
        "execution_timeout": timedelta(minutes=effective_timeout),
        "sla": timedelta(hours=defaults.sla_hours),
    }

    dag = DAG(
        dag_id=pipeline.pipeline_id,
        default_args=default_args,
        schedule_interval=pipeline.schedule_interval,
        start_date=datetime(2024, 1, 1),
        catchup=pipeline.catchup,
        tags=pipeline.tags,
        max_active_runs=1,
    )

    with dag:
        start = EmptyOperator(task_id="start")

        extract = PythonOperator(
            task_id="extract_source_records",
            python_callable=execute_extraction,
            op_kwargs={"pipeline_cfg": pipeline.model_dump()},
            pool=pipeline.pool,
            queue=pipeline.queue,
        )

        transform = PythonOperator(
            task_id="transform_and_stage",
            python_callable=execute_transformation,
            op_kwargs={"pipeline_cfg": pipeline.model_dump()},
            pool=pipeline.pool,
            queue=pipeline.queue,
        )

        end = EmptyOperator(task_id="end")

        chain(start, extract, transform, end)

    return dag


# Dynamic instantiation within global scope
config_payload = load_and_validate_configs(CONFIG_PATH)

for pipeline_definition in config_payload.pipelines:
    generated_dag = create_dag(pipeline_definition, config_payload.defaults)
    globals()[generated_dag.dag_id] = generated_dag
```

---

## 2. Cross-DAG Orchestration via Airflow Datasets (Data-Aware Scheduling)

Airflow 2.4+ replaced fragile polling `ExternalTaskSensor` architectures with event-driven, dataset-aware scheduling. Datasets decouple upstream producers from downstream consumers, preventing schedule alignment drift and thread exhaustion.

```
Upstream Pipeline A (Producer) ───► Emits Dataset (postgres://warehouse/orders) ───┐
                                                                                   ├──► Downstream Analytics (Consumer)
Upstream Pipeline B (Producer) ───► Emits Dataset (s3://data-lake/clickstream) ───┘     Evaluates: Orders AND Clickstream
```

### 2.1 Producer DAGs (`producer_datasets.py`)

```python
from datetime import datetime, timedelta
from airflow import DAG, Dataset
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Define globally resolvable Dataset URIs
DATASET_ORDERS_RAW = Dataset("postgres://warehouse-prod.internal:5432/public/orders")
DATASET_CLICKSTREAM = Dataset("s3://prod-analytics-lakehouse/events/clickstream/v1")

default_args = {
    "owner": "transactional-data-team",
    "retries": 1,
    "retry_delay": timedelta(seconds=60),
}

with DAG(
    dag_id="producer_orders_ingestion",
    default_args=default_args,
    schedule_interval="0 */2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["producer", "orders"],
) as dag_orders:

    def ingest_orders_data():
        print("Extracting transactional logs and loading into Postgres orders table...")

    task_ingest_orders = PythonOperator(
        task_id="ingest_orders_records",
        python_callable=ingest_orders_data,
        outlets=[DATASET_ORDERS_RAW],  # Emits update on successful completion
    )

with DAG(
    dag_id="producer_clickstream_lake",
    default_args=default_args,
    schedule_interval="30 */2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["producer", "clickstream"],
) as dag_clickstream:

    def sync_clickstream_s3():
        print("Flushing buffer queue to S3 bucket...")

    task_sync_clickstream = PythonOperator(
        task_id="sync_clickstream_to_s3",
        python_callable=sync_clickstream_s3,
        outlets=[DATASET_CLICKSTREAM],  # Emits update on successful completion
    )
```

### 2.2 Consumer DAG with Boolean Dataset Logic (`consumer_dataset.py`)

This consumer only triggers when **both** the transactional database and the clickstream logs have updated.

```python
from datetime import datetime, timedelta
from airflow import DAG, Dataset
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

# Dataset References matching upstream definitions
DATASET_ORDERS_RAW = Dataset("postgres://warehouse-prod.internal:5432/public/orders")
DATASET_CLICKSTREAM = Dataset("s3://prod-analytics-lakehouse/events/clickstream/v1")

default_args = {
    "owner": "bi-analytics-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# The schedule argument receives an expression of datasets
with DAG(
    dag_id="consumer_customer_360_aggregation",
    default_args=default_args,
    schedule=[DATASET_ORDERS_RAW, DATASET_CLICKSTREAM],  # Logical AND dependency
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["consumer", "customer360", "data-aware"],
) as dag:

    start_consolidation = EmptyOperator(task_id="start_consolidation")

    def build_customer_360(**context):
        triggering_events = context.get("triggering_dataset_events", {})
        print("Pipeline triggered by Dataset Events:")
        for uri, events in triggering_events.items():
            print(f"Source Dataset: {uri} with {len(events)} event triggers.")

    run_aggregations = PythonOperator(
        task_id="aggregate_customer_signals",
        python_callable=build_customer_360,
    )

    start_consolidation >> run_aggregations
```

---

## 3. Production Dagster Asset Pipeline: Multi-Partitioning & dbt Core

Dagster models data platforms as declarative Software-Defined Assets (SDAs). The architecture below deploys daily-partitioned tabular data ingestion paired with a native `dagster-dbt` integration layer using Snowflake/DuckDB backends.

### 3.1 Project File Tree

```
dagster_project/
├── __init__.py
├── definitions.py
├── assets/
│   ├── __init__.py
│   ├── ingestion.py
│   └── dbt_assets.py
└── dbt_warehouse/
    ├── dbt_project.yml
    ├── profiles.yml
    └── models/
        ├── staging/
        └── marts/
```

### 3.2 Partitioned Ingestion Assets (`assets/ingestion.py`)

```python
import pandas as pd
import numpy as np
from datetime import datetime
from dagster import (
    asset,
    DailyPartitionsDefinition,
    AssetExecutionContext,
    Output,
    MetadataValue,
)

START_DATE = "2024-01-01"
daily_partition = DailyPartitionsDefinition(start_date=START_DATE)


@asset(
    partitions_def=daily_partition,
    group_name="ingestion_bronze",
    compute_kind="python",
)
def raw_daily_user_events(context: AssetExecutionContext) -> Output[pd.DataFrame]:
    """Simulates multi-partition ingestion from external SaaS event streams."""
    partition_date_str = context.partition_key  # Formatted as YYYY-MM-DD
    context.log.info(f"Extracting user events for partition: {partition_date_str}")

    # Generate synthetic partition-bounded data frame
    np.random.seed(int(datetime.strptime(partition_date_str, "%Y-%m-%d").timestamp()))
    record_count = np.random.randint(1000, 5000)

    data = {
        "event_id": [f"evt_{partition_date_str}_{i}" for i in range(record_count)],
        "user_id": np.random.randint(10000, 99999, size=record_count),
        "event_type": np.random.choice(["page_view", "click", "add_to_cart", "purchase"], size=record_count),
        "event_timestamp": [partition_date_str + "T12:00:00Z"] * record_count,
        "revenue": np.random.exponential(scale=25.0, size=record_count),
    }

    df = pd.DataFrame(data)

    return Output(
        value=df,
        metadata={
            "record_count": MetadataValue.int(len(df)),
            "partition": MetadataValue.string(partition_date_str),
            "preview": MetadataValue.md(df.head(5).to_markdown()),
        },
    )


@asset(
    partitions_def=daily_partition,
    group_name="staging_silver",
    compute_kind="pandas",
)
def stg_user_events(
    context: AssetExecutionContext, 
    raw_daily_user_events: pd.DataFrame
) -> Output[pd.DataFrame]:
    """Cleans schema, strips invalid records, and prepares structured staging partition."""
    partition_date = context.partition_key
    
    # Strip null records or zero-revenue anomalies for conversions
    filtered_df = raw_daily_user_events.dropna().copy()
    filtered_df["revenue"] = filtered_df["revenue"].round(2)
    filtered_df["processed_at"] = datetime.utcnow().isoformat()

    return Output(
        value=filtered_df,
        metadata={
            "clean_records": MetadataValue.int(len(filtered_df)),
            "dropped_records": MetadataValue.int(len(raw_daily_user_events) - len(filtered_df)),
            "partition_key": MetadataValue.string(partition_date),
        },
    )
```

### 3.3 dbt Core Runtime Integration (`assets/dbt_assets.py`)

This integration automatically parses the compiled `manifest.json` produced by dbt, mapping dbt model topologies to first-class Dagster assets.

```python
import os
from pathlib import Path
from dagster import AssetExecutionContext
from dagster_dbt import DbtCliResource, dbt_assets, DagsterDbtTranslator, DagsterDbtTranslatorSettings

DBT_PROJECT_DIR = Path(__file__).joinpath("..", "..", "dbt_warehouse").resolve()
DBT_MANIFEST_PATH = DBT_PROJECT_DIR.joinpath("target", "manifest.json")

dbt_resource = DbtCliResource(project_dir=os.fspath(DBT_PROJECT_DIR))


class CustomizedDagsterDbtTranslator(DagsterDbtTranslator):
    """Customizes how dbt models map to Dagster Asset Keys and groups."""
    def get_group_name(self, dbt_resource_props: dict) -> str:
        fqn = dbt_resource_props.get("fqn", [])
        if "marts" in fqn:
            return "analytics_gold"
        return "analytics_silver"


if DBT_MANIFEST_PATH.exists():
    @dbt_assets(
        manifest=DBT_MANIFEST_PATH,
        dagster_dbt_translator=CustomizedDagsterDbtTranslator(
            settings=DagsterDbtTranslatorSettings(enable_asset_checks=True)
        ),
    )
    def my_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
        dbt_cli_invocation = dbt.cli(["build"], context=context)
        yield from dbt_cli_invocation.stream()
else:
    # Fallback to allow initialization before the initial manifest compilation
    my_dbt_assets = []
```

### 3.4 Complete Definitions Wiring (`definitions.py`)

```python
from dagster import Definitions, load_assets_from_modules
from assets import ingestion, dbt_assets

all_ingestion_assets = load_assets_from_modules([ingestion])
dbt_loaded_assets = [dbt_assets.my_dbt_assets] if dbt_assets.my_dbt_assets else []

defs = Definitions(
    assets=[*all_ingestion_assets, *dbt_loaded_assets],
    resources={
        "dbt": dbt_assets.dbt_resource,
    },
)
```

---

## 4. Multi-Tenant Pipeline Isolation Architecture

Enterprise production clusters require strict security boundaries, isolated compute budgets, and distinct failure domains between departments.

### Multi-Tenant Architecture Matrix

| Dimension | Airflow Isolation Model | Dagster Isolation Model | Production Failure Boundary |
| :--- | :--- | :--- | :--- |
| **Code Execution** | Celery / K8s Executors using isolated pod execution context | Micro-kernel: Independent Code Locations (gRPC servers) | Worker crashes/OOM never kill webserver or scheduler |
| **Worker Concurrency**| Concurrency Pools & Celery Named Queues | Run Queues & Concurrency Limits tagged by Asset/Key | Resource exhaustion throttled before starvation occurs |
| **Secrets Access** | HashiCorp Vault backend with dynamic engine namespaces | Environment-scoped EnvironmentVariables provider | Cross-tenant credentials completely inaccessible |
| **Access Control** | Role-Based Access Control (RBAC) via DAG-level permissions | Role assignments per workspace and code location | Prohibits unauthorized manual runs or backfills |

### 4.1 Airflow Multi-Tenant Isolation Configuration

#### 4.1.1 Custom Worker Isolation via KubernetesExecutor (`airflow_isolated_pod.py`)

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

default_args = {
    "owner": "risk-analysis",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Strict Pod Security Context
security_context = k8s.V1SecurityContext(
    allow_privilege_escalation=False,
    run_as_non_root=True,
    run_as_user=10001,
    read_only_root_filesystem=True,
    capabilities=k8s.V1Capabilities(drop=["ALL"]),
)

pod_resources = k8s.V1ResourceRequirements(
    requests={"cpu": "2000m", "memory": "4Gi"},
    limits={"cpu": "4000m", "memory": "8Gi"},
)

with DAG(
    dag_id="isolated_tenant_risk_engine",
    default_args=default_args,
    schedule_interval="0 4 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["tenant:risk", "security:isolated"],
) as dag:

    run_isolated_risk_model = KubernetesPodOperator(
        task_id="execute_risk_quant_model",
        name="risk-quant-runner",
        namespace="airflow-tenant-risk",  # Dedicated namespace with NetworkPolicies applied
        image="internal-registry.company.io/risk/quant-model:v2.4.1",
        cmds=["python", "run_risk_simulation.py"],
        arguments=["--pricing-date", "{{ ds }}"],
        container_resources=pod_resources,
        container_security_context=security_context,
        labels={"tenant": "risk", "tier": "critical"},
        get_logs=True,
        is_delete_operator_pod=True,
        in_cluster=True,
    )
```

### 4.2 Dagster Isolated Code Locations (`workspace.yaml`)

Dagster decouples dependencies using independent microservices (Code Locations) communicating over gRPC. A dependency conflict or crash in the `marketing-analytics` location never impacts the `finance-settlement` engine.

```yaml
load_from:
  # Tenant: Financial Core Operations
  - grpc_server:
      host: "finance-code-location.dagster-finance.svc.cluster.local"
      port: 4000
      location_name: "finance_operations"

  # Tenant: Marketing Platform (Runs on isolated node group via separate deployment)
  - grpc_server:
      host: "marketing-code-location.dagster-marketing.svc.cluster.local"
      port: 4000
      location_name: "marketing_analytics"

  # Python Virtual Environment isolation for shared multi-tenant hosts
  - python_file:
      relative_path: "shared_reporting/definitions.py"
      working_directory: "shared_reporting"
      location_name: "shared_reporting"
```

---

## 5. Industrial DAG Checklist & Runbook

Every pipeline entering production must pass these 10 criteria during automated CI checks:

```
[ ] 1. Idempotency Verified: Pipeline can rerun across any arbitrary execution date 
       without creating duplicate records or mutating upstream states.
[ ] 2. Static Start Date: start_date is set to a static past anchor (e.g., datetime(2024, 1, 1)), 
       never dynamic via datetime.now() or days_ago().
[ ] 3. Explicit Timeouts: execution_timeout defined on EVERY task; dagrun_timeout 
       defined at the DAG/Job level to kill runaway processes.
[ ] 4. Retries & Backoff: Retry count minimum 2, with retry_delay set along with 
       retry_exponential_backoff=True to protect downstream databases from thundering herds.
[ ] 5. Concurrency Pools Bound: Heavy tasks bound to explicitly configured pools 
       to prevent worker pool resource starvation.
[ ] 6. Zero Business Logic in Top-Level Scope: Global Python code contains ONLY declarations; 
       no network calls, DB queries, or file reads inside DAG root scripts.
[ ] 7. Dedicated Namespace/Queues: Tenant jobs isolated to custom Kubernetes namespaces 
       or designated Celery worker queues.
[ ] 8. Dynamic Catchup Disabled: catchup=False unless historically verified and 
       safeguarded with max_active_runs=1.
[ ] 9. Actionable Alert Handlers: Failure alerts include deep links to orchestrator task logs, 
       run metadata, and the on-call runbook link.
[ ] 10. Metric and Metadata Visibility: Tasks emit row counts, run time, and watermark 
       metadata to the orchestrator UI on every run.
```

---

## 6. Self-Healing Airflow Failure Engine

This drop-in module injects comprehensive failure callbacks into any pipeline. It assembles stack traces, identifies execution context, calculates partition drifts, and delivers rich payloads directly to incident channels.

```python
import os
import json
import urllib.request
from typing import Dict, Any
from airflow.models import TaskInstance


def send_slack_webhook(webhook_url: str, payload: Dict[str, Any]):
    """Dispatches payload to chat hooks using Python core libraries."""
    req = urllib.request.Request(
        webhook_url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as response:
        if response.status != 200:
            raise RuntimeError(f"Failed to post to webhook. Status: {response.status}")


def enterprise_failure_alert(context: Dict[str, Any]):
    """Production-grade on_failure_callback. Gathers execution context, logs, and stack trace."""
    ti: TaskInstance = context.get("task_instance")
    dag_id = context.get("dag").dag_id
    task_id = ti.task_id
    execution_date = context.get("logical_date").isoformat()
    log_url = ti.log_url
    exception = context.get("exception", "No exception message provided")

    webhook_url = os.environ.get("ALERT_WEBHOOK_URL")
    if not webhook_url:
        print("ALERT_WEBHOOK_URL not configured. Alert dropped.")
        return

    payload = {
        "text": f":rotating_light: *Pipeline Incident Alert: {dag_id}*",
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": f"Pipeline Failure: {dag_id}",
                    "emoji": True,
                },
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Task:*\n`{task_id}`"},
                    {"type": "mrkdwn", "text": f"*Execution Date:*\n`{execution_date}`"},
                    {"type": "mrkdwn", "text": f"*Host:*\n`{ti.hostname}`"},
                    {"type": "mrkdwn", "text": f"*Duration:*\n`{ti.duration:.2f}s`"},
                ],
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Error Trace:*\n```{str(exception)[:1000]}```",
                },
            },
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "View Task Logs"},
                        "url": log_url,
                        "style": "danger",
                    }
                ],
            },
        ],
    }

    try:
        send_slack_webhook(webhook_url, payload)
    except Exception as e:
        print(f"Failed to deliver slack alert payload: {e}")
```

### 6.1 Hardened Production DAG Implementation

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

default_args = {
    "owner": "mission-critical",
    "depends_on_past": True,
    "wait_for_downstream": True,
    "email_on_failure": False,
    "retries": 3,
    "retry_delay": timedelta(seconds=60),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": enterprise_failure_alert,
}

with DAG(
    dag_id="resilient_core_financial_settlement",
    default_args=default_args,
    schedule_interval="0 1 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["finance", "sla-critical", "resilient"],
) as dag:

    def perform_critical_calculation():
        # Business logic goes here
        print("Performing idempotent multi-currency reconciliation...")

    start_task = EmptyOperator(task_id="pipeline_start")

    calculate_task = PythonOperator(
        task_id="calculate_settlement",
        python_callable=perform_critical_calculation,
        pool="finance_pool",
    )

    end_task = EmptyOperator(task_id="pipeline_end")

    start_task >> calculate_task >> end_task
```

---

## 7. Operational Troubleshooting Runbook

### Common Orchestration Failures & Root Causes

```
┌─────────────────────────────────┐
│     Airflow Task Failure        │
└────────────────┬────────────────┘
                 │
                 ├──► Task Stuck in "Queued" State
                 │    ├── Pool slots fully saturated? ──────► Check Admin -> Pools (Scale pool capacity)
                 │    ├── Celery Worker offline? ───────────► Check Celery Flower / Worker logs
                 │    └── Celery Queue mismatch? ───────────► Verify task 'queue' argument vs worker assignment
                 │
                 ├──► DAG Parse Timeouts / High CPU
                 │    ├── Dynamic top-level DB connections? ─► Move DB connection inside python_callable
                 │    └── Too many files in dags/? ─────────► Add .airflowignore & compile dynamic DAGs
                 │
                 └──► Dagster Compute Failure
                      ├── Out Of Memory (OOMKilled)? ───────► Adjust K8s resource requests/limits in RunLauncher
                      └── Unhandled Asset Partition Gap? ───► Trigger Asset Backfill with --from / --to range
```

### Production Incident Mitigation Commands

**Kill runaway Airflow task runs directly on workers:**
```bash
# Locate and terminate runaway worker processes by DAG ID
ps aux | grep "airflow run resilient_core_financial_settlement" | awk '{print $2}' | xargs kill -9
```

**Clear stuck tasks for an execution interval via CLI:**
```bash
airflow tasks clear resilient_core_financial_settlement \
    --start-date 2024-03-01T00:00:00 \
    --end-date 2024-03-01T23:59:59 \
    --only-failed \
    --yes
```

**Execute an asset partition backfill in Dagster via CLI:**
```bash
dagster asset backfill \
    --asset raw_daily_user_events \
    --from 2024-03-01 \
    --to 2024-03-15 \
    --workspace workspace.yaml

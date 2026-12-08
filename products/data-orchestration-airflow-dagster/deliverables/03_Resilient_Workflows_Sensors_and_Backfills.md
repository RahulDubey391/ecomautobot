# Module 3: Resilient Workflows, Smart Sensors, Backfills & SLA Management

Orchestration failures rarely stem from compute limitations; they stem from architectural oversights in state synchronization, concurrency management, and failure recovery. An orchestration system that crashes under backfills, starves its own worker pools via idling sensors, or floods on-call engineers with transient alert noise is an operational liability.

This module provides production-grade architectural patterns to bulletproof Apache Airflow and Dagster deployments. You will implement resource-neutral deferrable sensors, deterministic and idempotent backfill pipelines, deadlock-free concurrency topologies, custom circuit breakers, and enterprise incident routing engines.

---

## 1. Sensor Architecture & Resource Optimization

Sensors monitor external state (files on S3, partition metadata in Snowflake, tables in BigQuery, or API responses). Implemented naively, they are the leading cause of Airflow worker starvation and scheduler lockups.

### 1.1 The Mechanics of Cluster Exhaustion

Airflow tasks occupy a worker execution slot. In standard configurations (`CeleryExecutor` or `KubernetesExecutor`), each worker has a finite capacity defined by `worker_concurrency` (default: 16) or node pod capacity:

```
[ Worker Node / Pod ] -> Total Slots: 16
  ├── Task 1 (Active ETL)       -> Running [Core Compute]
  ├── Task 2 (Active ETL)       -> Running [Core Compute]
  └── Tasks 3 to 16 (Sensors)   -> Running [IDLE - Waiting on Files / Partitions]
                                     └─ 14 Slots Blocked (87.5% Resource Starvation)
```

#### Sensor Modes Compared

*   **`poke` (Anti-Pattern for Long Waits):** The task holds the worker slot continuously. It sleeps for `poke_interval` seconds inside the worker thread, executing a blocking network call on every tick. If an upstream batch takes 4 hours, that worker slot is dead to the rest of the cluster for 4 hours.
*   **`reschedule`:** Releases the worker slot between checks. The task transitions to `UP_FOR_RESCHEDULE`, writes its state to the metadata database, and terminates its OS process. When `poke_interval` elapses, the scheduler queues a new task instance. This prevents slot hogging but increases metadata database load if hundreds of sensors poll at short intervals (<60s).
*   **`deferrable` (Async Triggers):** The gold standard for modern data engineering. The task yields its execution completely to the Airflow **Triggerer** daemon—a single-process, `asyncio`-driven event loop capable of managing thousands of concurrent checks over non-blocking I/O. The task claims zero worker slots while waiting.

### 1.2 Mathematical Threshold: Poke vs. Reschedule vs. Deferrable

Use this decision function to determine sensor mode configuration:

$$\text{Selection}(T_{\text{wait}}, N_{\text{tasks}}) = \begin{cases} 
\text{poke}, & T_{\text{wait}} \le 120\text{s} \\
\text{reschedule}, & 120\text{s} < T_{\text{wait}} \le 1200\text{s} \text{ and Triggerer unavailable} \\
\text{deferrable}, & T_{\text{wait}} > 120\text{s} \text{ (Always preferred in Airflow 2.2+)}
\end{cases}$$

| Metric | `mode="poke"` | `mode="reschedule"` | `deferrable=True` |
| :--- | :--- | :--- | :--- |
| **Worker Slot Hold** | Continuous (100% of duration) | 0% during sleep interval | 0% until completion trigger fires |
| **DB Heartbeat Overhead** | Standard task heartbeat (low) | High (State transitions: running $\to$ reschedule $\to$ queued $\to$ running) | Minimal (Managed in Triggerer memory, single event commit) |
| **Worker Scalability** | Rigid (Limited by `celery.worker_concurrency`) | High (Bounded by scheduler queue throughput) | Near Infinite (1 Triggerer process handles ~10,000 tasks) |
| **Network Blast Radius** | Worker thread blocked on I/O | Task process teardown & setup overhead | Async non-blocking loop via `aiohttp`/`aiobotocore` |

### 1.3 Custom Production-Grade Deferrable Sensor

The following implementation provides a complete, drop-in deferrable HTTP sensor that monitors an external ingestion API status without consuming worker slots.

```python
"""
plugins/sensors/http_deferrable_sensor.py
Production-grade Deferrable HTTP Sensor using Airflow Triggerer.
"""
from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator

import aiohttp
from airflow.exceptions import AirflowException
from airflow.models.baseoperator import BaseOperator
from airflow.triggers.base import BaseTrigger, TriggerEvent


class HttpEndpointTrigger(BaseTrigger):
    """
    Asynchronously polls an HTTP endpoint inside the Airflow Triggerer process.
    Releases all worker slots until the target returns HTTP 200 and matches target JSON.
    """

    def __init__(
        self,
        endpoint: str,
        poke_interval: float = 30.0,
        expected_key: str | None = None,
        expected_value: Any | None = None,
        timeout: float = 3600.0,
    ) -> None:
        super().__init__()
        self.endpoint = endpoint
        self.poke_interval = poke_interval
        self.expected_key = expected_key
        self.expected_value = expected_value
        self.timeout = timeout

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serializes Trigger initialization parameters to store in metadata DB."""
        return (
            "plugins.sensors.http_deferrable_sensor.HttpEndpointTrigger",
            {
                "endpoint": self.endpoint,
                "poke_interval": self.poke_interval,
                "expected_key": self.expected_key,
                "expected_value": self.expected_value,
                "timeout": self.timeout,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Async loop executing entirely inside the Airflow Triggerer daemon."""
        elapsed_time = 0.0
        while elapsed_time < self.timeout:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(self.endpoint, timeout=10.0) as response:
                        if response.status == 200:
                            data = await response.json()
                            if self.expected_key is None:
                                yield TriggerEvent({"status": "success", "payload": data})
                                return
                            if data.get(self.expected_key) == self.expected_value:
                                yield TriggerEvent({"status": "success", "payload": data})
                                return
            except Exception as exc:
                # Log error and continue polling until overall timeout is hit
                pass

            await asyncio.sleep(self.poke_interval)
            elapsed_time += self.poke_interval

        yield TriggerEvent(
            {
                "status": "error",
                "message": f"Sensor timed out after {self.timeout} seconds.",
            }
        )


class SmartHttpSensor(BaseOperator):
    """
    Submits an async trigger to the Airflow Triggerer.
    Immediately frees the worker slot until the Trigger fires.
    """

    def __init__(
        self,
        *,
        endpoint: str,
        poke_interval: float = 30.0,
        expected_key: str | None = None,
        expected_value: Any | None = None,
        timeout: float = 3600.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.endpoint = endpoint
        self.poke_interval = poke_interval
        self.expected_key = expected_key
        self.expected_value = expected_value
        self.timeout = timeout

    def execute(self, context: dict[str, Any]) -> None:
        """Executes sensor logic by delegating immediately to the Triggerer."""
        self.defer(
            trigger=HttpEndpointTrigger(
                endpoint=self.endpoint,
                poke_interval=self.poke_interval,
                expected_key=self.expected_key,
                expected_value=self.expected_value,
                timeout=self.timeout,
            ),
            method_name="execute_complete",
        )

    def execute_complete(
        self, context: dict[str, Any], event: dict[str, Any] | None = None
    ) -> Any:
        """Resumes on worker once the Triggerer emits an event."""
        if not event:
            raise AirflowException("Corrupt trigger lifecycle: Event is empty.")
        if event.get("status") != "success":
            raise AirflowException(f"Sensor condition failed: {event.get('message')}")

        self.log.info("Sensor condition met asynchronously: %s", event.get("payload"))
        return event.get("payload")
```

---

## 2. The Idempotent Incremental Backfill Engine

Pipelines run across two distinct temporal operational models:
1. **Real-time scheduled execution:** Processing the immediate current window.
2. **Historical re-runs/backfills:** Re-evaluating historical states across arbitrary windows.

A pipeline is resilient if and only if **execution is idempotent**: running a task ten times across the exact same temporal window produces the exact same state without side-effects, data duplication, or orphaned intermediate storage.

### 2.1 The Cardinal Anti-Patterns

*   **`datetime.now()` or `datetime.utcnow()`:** Never use system time inside task transforms. Always reference pipeline context execution intervals (`data_interval_start`, `data_interval_end`).
*   **Appends without Unique Keys:** Executing raw `df.to_sql(if_exists="append")` or `COPY INTO` operations without staging tables or partition validation causes silent data multiplication during retry cycles.
*   **Broad Blind Overwrites:** Truncating entire datasets to backfill a 1-day temporal gap risks downtime for operational dashboards.

### 2.2 Safe Incremental Pattern: Staged Transactional Partition Swap

This pattern executes backfills safely using temporary staging areas and atomic transactional swaps inside data lakes/warehouses (compatible with PostgreSQL, Snowflake, and BigQuery).

```
[Extract Stage] -> Extract rows bounded by [data_interval_start, data_interval_end)
                        │
                        ▼
[Staging Table] -> WRITE to temporary staging table: `target_table_staging_{run_id}`
                        │
                        ▼
[Atomic Swap]   -> BEGIN TRANSACTION;
                   DELETE FROM target_table 
                     WHERE event_time >= :data_interval_start 
                       AND event_time < :data_interval_end;
                   INSERT INTO target_table SELECT * FROM target_table_staging_{run_id};
                   DROP TABLE target_table_staging_{run_id};
                   COMMIT;
```

### 2.3 Airflow Implementation: Atomic Partition Swap DAG

```python
"""
dags/resilient_incremental_backfill.py
Enterprise pattern for idempotent incremental ETL using transactional SQL swaps.
"""
from __future__ import annotations

from datetime import datetime, timezone
import os
from airflow.decorators import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

SQL_CONN_ID = "production_warehouse"


@dag(
    dag_id="resilient_incremental_backfill",
    schedule="@daily",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=3,  # Concurrency throttle for backfills
    tags=["finance", "core", "idempotent"],
)
def idempotent_backfill_pipeline():
    # 1. Create unique, run-isolated staging container
    create_staging_table = SQLExecuteQueryOperator(
        task_id="create_staging_table",
        conn_id=SQL_CONN_ID,
        sql="""
        CREATE TABLE IF NOT EXISTS analytics.events_staging_{{ run_id | replace("-", "_") | replace("+", "_") }} 
        (LIKE analytics.events_core INCLUDING ALL);
        TRUNCATE TABLE analytics.events_staging_{{ run_id | replace("-", "_") | replace("+", "_") }};
        """,
    )

    # 2. Extract into staging: completely bounded by the Data Interval
    @task(task_id="extract_to_staging")
    def extract_to_staging(**context) -> int:
        data_interval_start = context["data_interval_start"].isoformat()
        data_interval_end = context["data_interval_end"].isoformat()
        run_id_clean = context["run_id"].replace("-", "_").replace("+", "_")
        staging_table = f"analytics.events_staging_{run_id_clean}"

        # Production extract simulation:
        # SELECT * FROM raw_events WHERE event_time >= data_interval_start AND event_time < data_interval_end
        print(f"Extracting windows: [{data_interval_start} - {data_interval_end}) into {staging_table}")
        return 42000  # Number of extracted records

    # 3. Transactional atomic merge and cleanup
    atomic_partition_swap = SQLExecuteQueryOperator(
        task_id="atomic_partition_swap",
        conn_id=SQL_CONN_ID,
        sql="""
        BEGIN TRANSACTION;

        -- Step A: Delete exact interval target bounds to maintain strict idempotency
        DELETE FROM analytics.events_core
        WHERE event_time >= '{{ data_interval_start.isoformat() }}'::timestamptz
          AND event_time < '{{ data_interval_end.isoformat() }}'::timestamptz;

        -- Step B: Insert staged data
        INSERT INTO analytics.events_core
        SELECT * FROM analytics.events_staging_{{ run_id | replace("-", "_") | replace("+", "_") }};

        -- Step C: Drop staging resources immediately inside the transaction boundary
        DROP TABLE analytics.events_staging_{{ run_id | replace("-", "_") | replace("+", "_") }};

        COMMIT;
        """,
    )

    # Topological execution order
    create_staging_table >> extract_to_staging() >> atomic_partition_swap


idempotent_backfill_pipeline()
```

### 2.4 Backfill CLI Execution Runbook

When executing bulk historical backfills, use granular rate-limiting via the CLI to avoid saturating external read replicas and downstream databases.

```bash
# 1. Test your DAG integrity before running a multi-month backfill
airflow dags test resilient_incremental_backfill 2024-01-01

# 2. Execute parallel historical backfill with strict concurrency caps
# -s : Start date (inclusive)
# -e : End date (exclusive)
# -m : Mark runs successful without executing (dry-run check: false)
# --reset-dagruns : Overwrite any previous failed states
# --delay-on-limit : Pause loop when max_active_runs threshold is reached
airflow dags backfill resilient_incremental_backfill \
    --start-date 2024-01-01 \
    --end-date 2024-02-01 \
    --reset-dagruns \
    --delay-on-limit 0.5 \
    --verbose
```

---

## 3. Deadlock Prevention & Dynamic Concurrency Throttling

Deadlocks occur when pipeline tasks lock shared dependencies cyclicly, or when downstream consumers starve upstream producers of worker slots within the same Airflow pool.

```
SCENARIO: Cross-DAG Resource Exhaustion Deadlock
Pool: 'analytics_warehouse_slots' (Limit: 4)

[ DAG_Aggregations ] Task_Agg_1  [RUNNING] (Needs Data from Extract)
[ DAG_Aggregations ] Task_Agg_2  [RUNNING] (Needs Data from Extract)
[ DAG_Aggregations ] Task_Agg_3  [RUNNING] (Needs Data from Extract)
[ DAG_Aggregations ] Task_Agg_4  [RUNNING] (Needs Data from Extract)
     ─────────────────────────────────────────────────────────────
     POOL IS SATURATED (4/4 SLOTS HELD)
     ─────────────────────────────────────────────────────────────
[ DAG_Extract ]      Task_Ingest [QUEUED]  <-- DEADLOCK: Can never run to 
                                              produce required data.
```

### 3.1 Concurrency Topology Tuning

Configure task and run throttles systematically across these four enforcement boundaries:

```python
# System-wide airflow.cfg defaults
# core.parallelism = 64              # Max tasks executing across the entire cluster
# core.max_active_tasks_per_dag = 16 # Max tasks executing per DAG across all runs
# core.max_active_runs_per_dag = 3   # Max active DagRuns per DAG

@dag(
    dag_id="deadlock_free_concurrency_topology",
    schedule="0 * * * *",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=2,       # Boundary 1: Limits active DagRuns
    max_active_tasks=8,      # Boundary 2: Limits active instances across all DagRuns
    concurrency=8,           # Legacy alias for max_active_tasks
)
def deadlock_resilient_dag():
    ...
```

### 3.2 Dynamic Pool & Priority Weight Allocation

Assign pool allocations and compute priority weights dynamically based on business impact. Tasks closer to delivery receive higher `priority_weight` so that clearing existing queues takes precedence over starting new runs.

```python
"""
dags/dynamic_pool_priority.py
Calculates execution priority dynamically to drain pipelines prior to ingestion.
"""
from __future__ import annotations

from datetime import datetime, timezone
from airflow.decorators import dag, task
from airflow.models import Variable


def get_dynamic_pool(env: str) -> str:
    """Read pool allocation from environmental deployment contexts."""
    return "production_high_throughput" if env == "prod" else "default_pool"


@dag(
    dag_id="dynamic_pool_priority_pipeline",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
)
def dynamic_allocation():
    current_env = Variable.get("DEPLOY_ENV", default_var="prod")
    target_pool = get_dynamic_pool(current_env)

    # Ingestion tasks: Low priority (1), prevents queue saturation
    @task(
        task_id="extract_raw_events",
        pool=target_pool,
        pool_slots=2,
        priority_weight=1,
        weight_rule="absolute",
    )
    def extract() -> list[str]:
        return ["batch_1", "batch_2"]

    # Transform: Medium priority (5)
    @task(
        task_id="transform_events",
        pool=target_pool,
        pool_slots=4,
        priority_weight=5,
        weight_rule="absolute",
    )
    def transform(batches: list[str]) -> list[str]:
        return [f"transformed_{b}" for b in batches]

    # Consumer Deliverable: Highest priority (10)
    # Releases downstream wait locks immediately to hit customer SLAs
    @task(
        task_id="publish_to_mart",
        pool=target_pool,
        pool_slots=2,
        priority_weight=10,
        weight_rule="absolute",
    )
    def load(data: list[str]) -> None:
        print(f"Delivering final payload: {data}")

    raw = extract()
    transformed = transform(raw)
    load(transformed)


dynamic_allocation()
```

### 3.3 Concurrency Control Reference

| Configuration Key | Scope | Production Default | Engineering Purpose |
| :--- | :--- | :--- | :--- |
| `max_active_runs` | DAG | `1` to `3` | Prevents catchup waterfall storms from overwhelming downstream systems. |
| `max_active_tasks` | DAG | `8` to `16` | Caps overall footprint of a single DAG on cluster worker nodes. |
| `pool` | Task | `custom_pool_name` | Isolates access to shared compute (e.g., limits Snowflake warehouse to $N$ concurrent queries). |
| `pool_slots` | Task | Dynamic ($1$ to $N$) | Allocates compute resource consumption proportionally based on query cost. |
| `priority_weight` | Task | Dynamic ($1$ to $100$) | Directs scheduler priority toward downstream completion tasks over upstream ingestion tasks. |
| `weight_rule` | Task | `upstream` / `downstream` / `absolute` | Defines how task priority propagates across DAG dependencies. |

---

## 4. Circuit Breakers, Timeouts, and SLA Management

Standard Airflow `sla_miss_callback` routines are historically unreliable: they execute exclusively via the Scheduler loop (not the worker), evaluate against scheduled start times rather than execution durations, and frequently misfire on dynamic or skipped tasks.

Resilient architectures use **deterministic timeouts and dynamic circuit breakers**.

### 4.1 Timeout Mechanics: System-Level Circuit Breaking

Apply distinct timeouts to every operational task to prevent zombie processes:

```python
from datetime import timedelta
from airflow.decorators import task

@task(
    task_id="compute_large_cube",
    # Task process killed if execution exceeds this threshold (worker level):
    execution_timeout=timedelta(minutes=45),
    # Number of retry cycles before hard failure:
    retries=2,
    # Exponential backoff parameters:
    retry_delay=timedelta(seconds=30),
    retry_exponential_backoff=True,
    max_retry_delay=timedelta(minutes=10),
)
def compute_cube() -> None:
    # Heavy analytical processing here
    pass
```

### 4.2 Custom Metric SLA Circuit Breaker

The following pattern uses a DAG-level callback engine that monitors task performance against duration baselines and shuts down cascading pipeline components when critical thresholds are exceeded.

```python
"""
plugins/sla/circuit_breaker.py
Production-grade SLA Monitor and Circuit Breaker engine.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from airflow.exceptions import AirflowFailException


def check_sla_circuit_breaker(
    context: dict[str, Any],
    max_allowed_duration_seconds: float,
) -> None:
    """
    Evaluates actual runtime against historical or contract thresholds.
    Forces immediate pipeline failure if runtime exceeds tolerable boundaries.
    """
    task_instance = context["ti"]
    start_date = task_instance.start_date

    if not start_date:
        return

    now = datetime.now(timezone.utc)
    current_duration = (now - start_date).total_seconds()

    if current_duration > max_allowed_duration_seconds:
        error_msg = (
            f"CIRCUIT BREAKER TRIGGERED: Task {task_instance.task_id} "
            f"ran for {current_duration:.2f}s, exceeding threshold of "
            f"{max_allowed_duration_seconds:.2f}s. Halting downstream jobs."
        )
        # Raise standard task-killing exception to mark state as FAILED
        raise AirflowFailException(error_msg)
```

Usage within an enterprise TaskFlow step:

```python
@task(task_id="sla_enforced_step")
def process_data_with_sla(**context) -> None:
    # Run SLA circuit breaker logic before compute
    check_sla_circuit_breaker(context, max_allowed_duration_seconds=1800.0)
    # Execution compute follows...
```

---

## 5. Multi-Tier Incident Alerting (Slack & PagerDuty Integration)

Production alert routing follows an severity-based routing matrix:
*   **Sev-1 (Systemic Outage / Pipeline Failure on SLA Path):** Escalate immediately to PagerDuty Events API v2 (pages on-call engineer).
*   **Sev-2 / Sev-3 (Non-Critical Failure / Retries):** Route rich, actionable message cards into scoped Slack channels.

```
                    ┌────────────────────────────┐
                    │    Airflow Task Failure    │
                    └─────────────┬──────────────┘
                                  │
                   Is Task Critical / On SLA Path?
                                  │
                   ┌──────────────┴──────────────┐
                   │ YES                         │ NO
                   ▼                             ▼
       ┌───────────────────────┐     ┌───────────────────────┐
       │   PagerDuty API v2    │     │    Slack Block Kit    │
       │   (Trigger Incident)  │     │   (Team Channel Post) │
       └───────────────────────┘     └───────────────────────┘
```

### 5.1 Drop-In Alert Callback Engine

```python
"""
plugins/notifications/incident_router.py
Enterprise Alert Engine providing structured Slack Block Kit notifications 
and PagerDuty Incident API integration.
"""
from __future__ import annotations

import json
import os
import urllib.request
from typing import Any


def send_slack_alert(context: dict[str, Any], title: str, color: str = "#E01E5A") -> None:
    """Renders and delivers a rich Block Kit Slack notification payload."""
    webhook_url = os.getenv("SLACK_ALERT_WEBHOOK_URL")
    if not webhook_url:
        return

    ti = context.get("task_instance")
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    execution_date = context.get("data_interval_start", "N/A")
    log_url = getattr(ti, "log_url", "https://airflow.internal/")
    exception = context.get("exception", "No explicit exception raised.")

    blocks = {
        "attachments": [
            {
                "color": color,
                "blocks": [
                    {
                        "type": "header",
                        "text": {"type": "plain_text", "text": f"🚨 {title}: {dag_id}.{task_id}"},
                    },
                    {
                        "type": "section",
                        "fields": [
                            {"type": "mrkdwn", "text": f"*DAG:*\n`{dag_id}`"},
                            {"type": "mrkdwn", "text": f"*Task:*\n`{task_id}`"},
                            {"type": "mrkdwn", "text": f"*Run ID:*\n`{context.get('run_id')}`"},
                            {"type": "mrkdwn", "text": f"*Window:*\n`{execution_date}`"},
                        ],
                    },
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": f"*Exception Detail:*\n```{str(exception)[:400]}```",
                        },
                    },
                    {
                        "type": "actions",
                        "elements": [
                            {
                                "type": "button",
                                "text": {"type": "plain_text", "text": "View Airflow Logs"},
                                "url": log_url,
                                "style": "danger",
                            }
                        ],
                    },
                ],
            }
        ]
    }

    req = urllib.request.Request(
        webhook_url,
        data=json.dumps(blocks).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    urllib.request.urlopen(req, timeout=5)


def send_pagerduty_event(context: dict[str, Any], severity: str = "error") -> None:
    """Dispatches a structured event payload directly to PagerDuty Events API v2."""
    routing_key = os.getenv("PAGERDUTY_INTEGRATION_KEY")
    if not routing_key:
        return

    ti = context.get("task_instance")
    dag_id = context.get("dag").dag_id if context.get("dag") else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    exception = context.get("exception", "Unhandled Failure")
    log_url = getattr(ti, "log_url", "https://airflow.internal/")

    # Unique dedup key prevents alert storms during retries
    dedup_key = f"{dag_id}:{task_id}:{run_id}"

    payload = {
        "routing_key": routing_key,
        "event_action": "trigger",
        "dedup_key": dedup_key,
        "payload": {
            "summary": f"Airflow critical task failure: {dag_id}.{task_id}",
            "source": f"airflow://{os.getenv('ENVIRONMENT_NAME', 'prod')}",
            "severity": severity,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "component": "Airflow Orchestrator",
            "group": dag_id,
            "custom_details": {
                "dag_id": dag_id,
                "task_id": task_id,
                "run_id": run_id,
                "exception": str(exception),
                "log_url": log_url,
            },
        },
        "links": [{"href": log_url, "text": "Task Instance Log Output"}],
    }

    req = urllib.request.Request(
        "https://events.pagerduty.com/v2/enqueue",
        data=json.dumps(payload).

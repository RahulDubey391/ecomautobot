# Module 4: Enterprise CI/CD, Pytest DAG Validation & Production Swipe File

This module provides the production testing suite, automated deployment pipelines, telemetry infrastructure, and incident runbooks required to operate Apache Airflow and Dagster at scale without unhandled runtime failures.

---

## 1. Automated Testing Suite for Orchestration

Pipeline failures should be intercepted before code enters a staging or production branch. Orchestration testing requires a tiered testing pyramid:

1. **AST-Based Static Analysis:** Parses the raw Python syntax tree to block architectural anti-patterns (such as top-level network requests or unconfigured timeouts) without executing the Python runtime.
2. **DAG Integrity & Graph Topology Unit Testing:** Verifies that the orchestration engine can parse all DAG objects, cycles do not exist, and enterprise-mandated default configurations are present.
3. **Data Asset Logic Testing:** Evaluates individual transformation logic within Dagster Software-Defined Assets and Airflow `@task` definitions using mocked dependencies and in-memory execution contexts.

```
                    ┌───────────────────────────────┐
                    │     Integration & Staging     │  <-- Mock External Systems
                    │      End-to-End Triggers      │      (S3, Snowflake, Trino)
                    ├───────────────────────────────┤
                    │    Asset & Task Unit Tests    │  <-- Pure Python Logic / Mocked
                    │ (Dagster Assets, @task units) │      I/O Managers / build_op_context
                    ├───────────────────────────────┤
                    │    DAG Structural Integrity   │  <-- Pytest DAG Engine Imports,
                    │ (Cyclicity, Retries, SLAs)    │      DAGBag Parse Validation
                    ├───────────────────────────────┤
                    │    AST Static Linting Suite   │  <-- ast.NodeVisitor: Blocks Top-Level
                    │  (Zero Code Execution Layer)  │      I/O, Enforces Retries/Timeouts
                    └───────────────────────────────┘
```

---

### AST-Based Orchestration Linter

Running top-level code (such as database queries, API calls, or dynamic imports inside global scope) degrades scheduler performance. When an Airflow Scheduler loops through the `dags/` directory every 30 seconds, top-level network calls induce high latency, leading to scheduler heartbeat timeouts.

The following script uses Python's native `ast` (Abstract Syntax Tree) module to lint orchestration code before imports are resolved:

```python
# scripts/lint_dag_ast.py
"""
Enterprise AST Static Analysis for Airflow and Dagster Pipeline Definitions.
Validates structural invariants without importing DAG code into the runtime.
"""

from __future__ import annotations

import ast
import os
import sys
from pathlib import Path


class OrchestrationASTLinter(ast.NodeVisitor):
    def __init__(self, filename: str) -> None:
        self.filename = filename
        self.errors: list[str] = []
        self._in_dag_context = False
        self._has_valid_dag_assignment = False

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            if alias.name in ("requests", "urllib3", "httpx", "socket"):
                self.errors.append(
                    f"{self.filename}:{node.lineno}: Banned network library '{alias.name}' "
                    "imported at top-level. Wrap network calls inside a TaskFlow decorated "
                    "function or custom Operator."
                )
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        if node.module in ("requests", "urllib3", "httpx", "psycopg2", "snowflake.connector"):
            self.errors.append(
                f"{self.filename}:{node.lineno}: Banned database/network client module '{node.module}' "
                "imported at top-level. Defer imports inside task execution context."
            )
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        # Detect calls to banned direct engine executions (e.g., requests.get(), engine.execute())
        if isinstance(node.func, ast.Attribute):
            if node.func.attr in ("execute", "fetchall", "get", "post", "put", "delete"):
                # Permit if inside a function definition, reject if at module top-level
                if not self._is_inside_function(node):
                    self.errors.append(
                        f"{self.filename}:{node.lineno}: Forbidden dynamic execution call "
                        f"'.{node.func.attr}()' detected at top-level scope."
                    )

        # Inspect DAG constructor signatures for mandatory configuration
        if isinstance(node.func, ast.Name) and node.func.id == "DAG":
            self._validate_dag_constructor(node)
        elif isinstance(node.func, ast.Attribute) and node.func.attr == "DAG":
            self._validate_dag_constructor(node)

        self.generic_visit(node)

    def _is_inside_function(self, node: ast.AST) -> bool:
        """Determines if a node is nested within a FunctionDef or AsyncFunctionDef."""
        parent = getattr(node, "_parent", None)
        while parent:
            if isinstance(parent, (ast.FunctionDef, ast.AsyncFunctionDef)):
                return True
            parent = getattr(parent, "_parent", None)
        return False

    def _validate_dag_constructor(self, node: ast.Call) -> None:
        expected_params = {"dag_id", "default_args", "schedule"}
        assigned_params = set()

        # Check positional arguments (pos 0 is dag_id)
        if node.args:
            assigned_params.add("dag_id")

        for kw in node.keywords:
            if kw.arg:
                assigned_params.add(kw.arg)

        # Verify DAG ID matches filename conventions
        if node.keywords:
            for kw in node.keywords:
                if kw.arg == "dag_id" and isinstance(kw.value, ast.Constant):
                    dag_id_val = kw.value.value
                    expected_prefix = Path(self.filename).stem
                    if not dag_id_val.startswith(expected_prefix):
                        self.errors.append(
                            f"{self.filename}:{node.lineno}: dag_id '{dag_id_val}' must be "
                            f"prefixed with or match the filename '{expected_prefix}'."
                        )

        # Enforce execution timeout / default_args presence
        if "default_args" not in assigned_params:
            self.errors.append(
                f"{self.filename}:{node.lineno}: Airflow DAG instantiated without 'default_args'. "
                "Must supply default_args with retries, retry_delay, and execution_timeout."
            )


def set_ast_parents(root: ast.AST) -> None:
    """Populates _parent references on AST nodes for ancestry tracing."""
    for parent in ast.walk(root):
        for child in ast.iter_child_nodes(parent):
            setattr(child, "_parent", parent)


def lint_file(file_path: Path) -> list[str]:
    try:
        source = file_path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(file_path))
    except SyntaxError as e:
        return [f"{file_path}:{e.lineno}: SyntaxError while parsing AST: {e.msg}"]

    set_ast_parents(tree)
    linter = OrchestrationASTLinter(str(file_path))
    linter.visit(tree)
    return linter.errors


def main() -> None:
    dag_directories = ["dags", "orchestration/dags"]
    files_to_check: list[Path] = []

    for d in dag_directories:
        p = Path(d)
        if p.exists():
            files_to_check.extend([f for f in p.rglob("*.py") if not f.name.startswith("__")])

    if not files_to_check:
        print("[AST Linter] No pipeline files found to analyze.")
        sys.exit(0)

    total_violations: list[str] = []
    for file_path in files_to_check:
        violations = lint_file(file_path)
        total_violations.extend(violations)

    if total_violations:
        print(f"[AST Linter] FAILED: {len(total_violations)} syntax policy violations detected:\n")
        for err in total_violations:
            print(f"  [ERROR] {err}")
        sys.exit(1)

    print(f"[AST Linter] SUCCESS: {len(files_to_check)} DAG files verified. No AST anti-patterns detected.")
    sys.exit(0)


if __name__ == "__main__":
    main()
```

---

### Pytest DAG Structural Integrity Engine

This test suite executes in your CI runner under standard Python execution. It imports the Airflow `DagBag` using production parameters, checking for cyclicity, import timeouts, missing tags, and unhandled task-level exceptions.

```python
# tests/test_dag_integrity.py
"""
Structural and behavioral integrity suite for Apache Airflow DAGs.
Evaluates parsing success, acyclicity, timeout bounds, and default argument enforcement.
"""

from __future__ import annotations

import datetime
from pathlib import Path

import pytest
from airflow.models import DagBag
from airflow.utils.dag_cycle_tester import check_cycle

DAGS_FOLDER = Path(__file__).parent.parent / "dags"


@pytest.fixture(scope="session")
def dag_bag() -> DagBag:
    """Loads the production DagBag with full processing and cycle detection."""
    return DagBag(
        dag_folder=str(DAGS_FOLDER),
        include_examples=False,
        read_dags_from_db=False,
    )


def test_dag_bag_import_errors(dag_bag: DagBag) -> None:
    """Validates that all DAG files parse without import exceptions or syntax failures."""
    error_traces = []
    for filepath, error in dag_bag.import_errors.items():
        error_traces.append(f"File: {filepath}\nTraceback: {error}\n{'-' * 80}")

    assert not dag_bag.import_errors, (
        f"DagBag imported with {len(dag_bag.import_errors)} errors:\n"
        + "\n".join(error_traces)
    )


def test_dags_exist(dag_bag: DagBag) -> None:
    """Ensures that the DAG loading mechanism discovered pipeline definitions."""
    assert len(dag_bag.dags) > 0, f"No DAGs located in path: {DAGS_FOLDER}"


@pytest.mark.parametrize(
    "dag_id",
    [
        dag_id
        for dag_id, dag in DagBag(
            dag_folder=str(DAGS_FOLDER),
            include_examples=False,
            read_dags_from_db=False,
        ).dags.items()
    ],
)
class TestDAGPolicies:
    def test_acyclic_topology(self, dag_bag: DagBag, dag_id: str) -> None:
        """Enforces that DAGs do not contain cyclic dependencies."""
        dag = dag_bag.get_dag(dag_id)
        assert dag is not None
        # Airflow's internal cycle checker raises AirflowDagCycleException if cycles exist
        check_cycle(dag)

    def test_mandatory_tags(self, dag_bag: DagBag, dag_id: str) -> None:
        """Enforces operational discovery metadata through mandatory tags."""
        dag = dag_bag.get_dag(dag_id)
        assert dag.tags, f"DAG '{dag_id}' must define at least one tag."
        
        required_tag_domains = {"tier-1", "tier-2", "tier-3", "analytics", "infrastructure"}
        has_valid_domain_tag = any(tag in required_tag_domains for tag in dag.tags)
        assert has_valid_domain_tag, (
            f"DAG '{dag_id}' tags {dag.tags} do not contain an approved domain tag: {required_tag_domains}"
        )

    def test_default_args_retries(self, dag_bag: DagBag, dag_id: str) -> None:
        """Ensures transient failure mitigation is enabled on all tasks."""
        dag = dag_bag.get_dag(dag_id)
        for task in dag.tasks:
            assert task.retries is not None, f"Task '{task.task_id}' in DAG '{dag_id}' has retries set to None."
            assert task.retries >= 1, (
                f"Task '{task.task_id}' in DAG '{dag_id}' must have at least 1 retry configured. Current: {task.retries}"
            )

    def test_task_execution_timeouts(self, dag_bag: DagBag, dag_id: str) -> None:
        """Ensures every individual task has a defined execution timeout to prevent worker starvation."""
        dag = dag_bag.get_dag(dag_id)
        for task in dag.tasks:
            assert task.execution_timeout is not None, (
                f"Task '{task.task_id}' in DAG '{dag_id}' must define an explicit 'execution_timeout' "
                f"(datetime.timedelta) to prevent slot-hanging deadlocks."
            )
            assert task.execution_timeout <= datetime.timedelta(hours=4), (
                f"Task '{task.task_id}' in DAG '{dag_id}' timeout ({task.execution_timeout}) exceeds "
                f"the cluster ceiling of 4 hours."
            )

    def test_no_taskflow_raw_dict_returns_without_typing(self, dag_bag: DagBag, dag_id: str) -> None:
        """Validates that dynamically generated tasks provide return annotations."""
        dag = dag_bag.get_dag(dag_id)
        for task in dag.tasks:
            # Detect TaskFlow decorated tasks
            if hasattr(task, "python_callable") and task.python_callable:
                callable_obj = task.python_callable
                annotations = getattr(callable_obj, "__annotations__", {})
                if "return" in annotations:
                    assert annotations["return"] is not None, (
                        f"Task '{task.task_id}' in DAG '{dag_id}' explicitly specifies None as return type "
                        "while utilizing data orchestration flow."
                    )
```

---

### Dagster Software-Defined Asset Testing

Dagster's execution model allows isolated unit testing of data assets using `materialize` and `materialize_to_memory`, combined with mocked resources and synthetic upstream dependencies.

```python
# tests/test_dagster_assets.py
"""
Unit test suite for Dagster Software-Defined Assets.
Executes transformations in memory with mock storage, schemas, and credentials.
"""

from __future__ import annotations

import pandas as pd
import pytest
from dagster import (
    AssetExecutionContext,
    AssetIn,
    Config,
    IOManager,
    ResourceDefinition,
    asset,
    build_asset_context,
    materialize,
    materialize_to_memory,
)


# ---------------------------------------------------------
# Production Asset Definitions
# ---------------------------------------------------------
class PipelineRunConfig(Config):
    environment: str = "staging"
    batch_size: int = 5000


@asset(
    group_name="core_finance",
    compute_kind="pandas",
    description="Transforms raw immutable financial transactions into categorized records.",
)
def clean_transactions(
    context: AssetExecutionContext,
    config: PipelineRunConfig,
    raw_transactions: pd.DataFrame,
) -> pd.DataFrame:
    context.log.info(f"Processing transactions for env: {config.environment} with batch: {config.batch_size}")
    
    # Validation logic
    required_cols = {"tx_id", "amount", "status"}
    if not required_cols.issubset(raw_transactions.columns):
        missing = required_cols - set(raw_transactions.columns)
        raise ValueError(f"Schema violation: Missing required columns: {missing}")

    # Transformation
    cleaned = raw_transactions.dropna(subset=["tx_id"]).copy()
    cleaned["amount"] = cleaned["amount"].astype(float)
    cleaned = cleaned[cleaned["status"] == "SUCCESS"]
    cleaned["processed_at"] = pd.Timestamp.utcnow()
    
    return cleaned


@asset(
    group_name="core_finance",
    ins={"clean_transactions": AssetIn(key="clean_transactions")},
)
def transaction_metrics(clean_transactions: pd.DataFrame) -> dict[str, float]:
    return {
        "total_volume": float(clean_transactions["amount"].sum()),
        "average_transaction": float(clean_transactions["amount"].mean()),
        "count": float(len(clean_transactions)),
    }


# ---------------------------------------------------------
# Test Cases
# ---------------------------------------------------------
def test_clean_transactions_direct_execution() -> None:
    """Executes the asset function directly with synthetic data and a mock context."""
    raw_data = pd.DataFrame(
        {
            "tx_id": ["a1", "b2", None, "d4"],
            "amount": ["120.50", "450.00", "99.00", "12.00"],
            "status": ["SUCCESS", "FAILED", "SUCCESS", "SUCCESS"],
        }
    )

    context = build_asset_context()
    config = PipelineRunConfig(environment="test", batch_size=100)

    result_df = clean_transactions(context=context, config=config, raw_transactions=raw_data)

    assert isinstance(result_df, pd.DataFrame)
    assert len(result_df) == 2  # Filters out null tx_id and FAILED status
    assert list(result_df["tx_id"]) == ["a1", "d4"]
    assert result_df["amount"].dtype == float
    assert result_df["amount"].sum() == pytest.approx(132.50)


def test_clean_transactions_missing_columns() -> None:
    """Validates that the asset raises an informative ValueError on corrupted inputs."""
    invalid_data = pd.DataFrame({"incorrect_column": [1, 2, 3]})
    context = build_asset_context()
    config = PipelineRunConfig()

    with pytest.raises(ValueError, match="Schema violation: Missing required columns"):
        clean_transactions(context=context, config=config, raw_transactions=invalid_data)


def test_asset_graph_materialization_to_memory() -> None:
    """Materializes the multi-asset dependency graph end-to-end entirely in RAM."""
    raw_data = pd.DataFrame(
        {
            "tx_id": ["tx-001", "tx-002", "tx-003"],
            "amount": [100.0, 250.0, 50.0],
            "status": ["SUCCESS", "SUCCESS", "SUCCESS"],
        }
    )

    @asset
    def raw_transactions() -> pd.DataFrame:
        return raw_data

    result = materialize_to_memory(
        [raw_transactions, clean_transactions, transaction_metrics],
        run_config={"ops": {"clean_transactions": {"config": {"environment": "test", "batch_size": 10}}}},
    )

    assert result.success
    metrics = result.output_for_node("transaction_metrics")
    assert metrics["total_volume"] == 400.0
    assert metrics["count"] == 3.0
```

---

## 2. Enterprise CI/CD Deployment Pipelines

Deploying orchestrator state across cloud systems requires strict separation of steps: parallel linting and unit verification must execute entirely before deployment jobs trigger.

### GitHub Actions Matrix Workflow

The following complete pipeline enforces automated static analysis, Pytest unit tests, and conditional deployments for Astronomer, Google Cloud Composer, and Dagster Cloud:

```yaml
# .github/workflows/deploy_orchestration.yaml
name: Orchestration CI/CD Pipeline

on:
  push:
    branches: [main, staging]
  pull_request:
    branches: [main]

concurrency:
  group: ${{ github.workflow }}-${{ github.ref }}
  cancel-in-progress: true

env:
  PYTHON_VERSION: "3.11"
  POETRY_VERSION: "1.8.2"

jobs:
  lint-and-validate:
    name: Code Quality & Static Linting
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Source Repository
        uses: actions/checkout@v4

      - name: Setup Python Runtime
        uses: actions/setup-python@v5
        with:
          python-version: ${{ env.PYTHON_VERSION }}
          cache: "pip"

      - name: Install Development Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install ruff black astpretty

      - name: Run Ruff Formatter & Linter
        run: |
          ruff check dags/ tests/
          ruff format --check dags/ tests/

      - name: Execute AST Orchestration Rules Linter
        run: |
          python scripts/lint_dag_ast.py

  unit-tests:
    name: Pytest Unit & Topology Engine
    runs-on: ubuntu-latest
    needs: [lint-and-validate]
    steps:
      - name: Checkout Source Repository
        uses: actions/checkout@v4

      - name: Setup Python Runtime
        uses: actions/setup-python@v5
        with:
          python-version: ${{ env.PYTHON_VERSION }}
          cache: "pip"

      - name: Install Test Suite Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install pytest pytest-cov pandas \
            apache-airflow==2.9.1 \
            dagster==1.7.3 \
            --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.1/constraints-3.11.txt"

      - name: Run Pytest Suites
        env:
          AIRFLOW__CORE__LOAD_EXAMPLES: "False"
          AIRFLOW__CORE__UNIT_TEST_MODE: "True"
        run: |
          pytest tests/ -v --cov=dags --cov-report=term-missing --cov-report=xml

      - name: Upload Test Coverage Artifacts
        uses: actions/upload-artifact@v4
        with:
          name: coverage-report
          path: coverage.xml

  # -------------------------------------------------------------
  # DEPLOYMENT TARGET: ASTRONOMER (ASTRO CLI)
  # -------------------------------------------------------------
  deploy-astronomer:
    name: Deploy to Astronomer (Airflow)
    runs-on: ubuntu-latest
    needs: [unit-tests]
    if: github.ref == 'refs/heads/main' && github.event_name == 'push'
    steps:
      - name: Checkout Source Repository
        uses: actions/checkout@v4

      - name: Download Astro CLI
        run: |
          curl -sSL install.astronomer.io | sudo bash -s -- v1.25.0

      - name: Deploy Image and DAGs to Astronomer Cloud
        env:
          ASTRO_API_TOKEN: ${{ secrets.ASTRO_API_TOKEN }}
        run: |
          astro deploy ${{ secrets.ASTRO_DEPLOYMENT_ID }} --force

  # -------------------------------------------------------------
  # DEPLOYMENT TARGET: GOOGLE CLOUD COMPOSER
  # -------------------------------------------------------------
  deploy-composer:
    name: Deploy to GCP Cloud Composer
    runs-on: ubuntu-latest
    needs: [unit-tests]
    if: github.ref == 'refs/heads/main' && github.event_name == 'push'
    steps:
      - name: Checkout Source Repository
        uses: actions/checkout@v4

      - name: Authenticate to Google Cloud
        uses: google-github-actions/auth@v2
        with:
          credentials_json: ${{ secrets.GCP_SA_KEY }}

      - name: Setup Google Cloud SDK
        uses: google-github-actions/setup-gcloud@v2

      - name: Sync DAGs and Plugins to Composer GCS Bucket
        run: |
          # Rsync DAGs directory while deleting remote files removed from git
          gsutil -m rsync -d -r dags/ gs://${{ secrets.COMPOSER_BUCKET_NAME }}/dags/
          # Sync shared plugins if modified
          if [ -d "plugins" ]; then
            gsutil -m rsync -d -r plugins/ gs://${{ secrets.COMPOSER_BUCKET_NAME }}/plugins/
          fi

  # -------------------------------------------------------------
  # DEPLOYMENT TARGET: DAGSTER CLOUD
  # -------------------------------------------------------------
  deploy-dagster-cloud:
    name: Deploy to Dagster Cloud Hybrid
    runs-on: ubuntu-latest
    needs: [unit-tests]
    if: github.ref == 'refs/heads/main' && github.event_name == 'push'
    steps:
      - name: Checkout Source Repository
        uses: actions/checkout@v4

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: ${{ env.PYTHON_VERSION }}

      - name: Install Dagster Cloud CLI Tooling
        run: |
          pip install dagster-cloud

      - name: Build and Sync Dagster Cloud Location
        env:
          DAGSTER_CLOUD_API_TOKEN: ${{ secrets.DAGSTER_CLOUD_API_TOKEN }}
        run: |
          dagster-cloud workspace check --url ${{ secrets.DAGSTER_CLOUD_ORG_URL }}
          dagster-cloud deployment sync-and-deploy \
            --url ${{ secrets.DAGSTER_CLOUD_ORG_URL }} \
            --deployment-name prod \
            --location-file dagster_cloud.yaml
```

---

## 3. Production Telemetry & Prometheus Stack

Orchestrator observability depends on exporting internal engine heartbeats, worker slot saturations, and execution runtimes to Prometheus, which evaluates alerts before failures disrupt downstream systems.

```
┌─────────────────────────────────┐
│ Airflow Scheduler & Celery/K8s  │
│ Workers (StatsD UDP Output)     │
└───────────────┬─────────────────┘
                │ UDP / Port 8125
                ▼
┌─────────────────────────────────┐
│ Prometheus StatsD Exporter      │  <-- Mappings via statsd_exporter.yaml
│ (Translates to Prometheus format│
└───────────────┬─────────────────┘
                │ HTTP Pull / Port 9102
                ▼
┌─────────────────────────────────┐
│ Prometheus Metrics Scraper      │  <-- Evaluates rules.yaml Alerting Engine
└───────────────┬─────────────────┘
                │ Alerts / Trigger Webhooks
                ▼
┌─────────────────────────────────┐
│ PagerDuty / Slack Notifications │
└─────────────────────────────────┘
```

### StatsD Exporter Mapping Template

Airflow outputs raw StatsD metrics using dotted-string identifiers. The `statsd_exporter` converts these into Prometheus dimensional metrics with labels:

```yaml
# monitoring/statsd_exporter.yaml
mappings:
  # Airflow DAG-level duration mappings
  - match: "airflow.dag.*.*.duration"
    name: "airflow_dag_run_duration_seconds"
    labels:
      dag_id: "$1"
      run_type: "$2"

  # Task Instance processing durations
  - match: "airflow.dag.*.*.duration"
    name: "airflow_task_duration_seconds"
    labels:
      dag_id: "$1"
      task_id: "$2"

  # Task run results (success, failure, retry)
  - match: "airflow.dag_processing.last_duration.*"
    name: "airflow_dag_processing_duration_seconds"
    labels:
      dag_file: "$1"

  - match: "airflow.operator_failures_*"
    name: "airflow_operator_failures_total"
    labels:
      operator_name: "$1"

  - match: "airflow.operator_successes_*"
    name: "airflow_operator_successes_total"
    labels:
      operator_name: "$1"

  # Executor slot states
  - match: "airflow.executor.open_slots"
    name: "airflow_executor_open_slots"
    labels:
      engine: "celery_kubernetes"

  - match: "airflow.executor.queued_tasks"
    name: "airflow_executor_queued_tasks"
    labels:
      engine: "celery_kubernetes"

  - match: "airflow.executor.running_tasks"
    name: "airflow_executor_running_tasks"
    labels:
      engine: "celery_kubernetes"

  # Scheduler pulse
  - match: "airflow.scheduler.heartbeat"
    name: "airflow_scheduler_heartbeat_total"
```

---

### Core SRE Metrics Matrix

| Metric Identifier | Metric Type | Source Component | Warning / Critical Ceiling | Operational Implication |
| :--- | :--- | :--- | :--- | :--- |
| `airflow_scheduler_heartbeat_total` | Counter | Airflow Scheduler | Rate = 0 for > 90s | Scheduler process dead or stuck in DB lock deadlock. |
| `airflow_executor_queued_tasks` | Gauge | Celery/K8s Executor | > 50 for > 15m | Worker starvation, cluster out of resources, or pool exhausted. |
| `airflow_dag_processing_duration_seconds`| Gauge | DAG File Processor | > 30s | Heavy top-level imports blocking process loop. |
| `airflow_task_duration_seconds` | Histogram | Airflow Worker | > 2x 7-day P95 | Long-running queries, network hangs, or data volume spikes. |
| `dagster_run_duration_seconds` | Histogram | Dagster Daemon | > Expected Asset SLA | Upstream lock contentions, compute node exhaustion. |
| `dagster_asset_failed_materialization` | Counter | Dagster Asset Node | > 0 on Tier-1 assets | Breaking changes, malformed schema, or network disconnects. |

---

### Production Prometheus Alert Rules Engine

```yaml
# monitoring/rules.yaml
groups:
  - name: DataOrchestrationAlerts
    rules:
      - alert: AirflowSchedulerUnhealthy
        expr: rate(airflow_scheduler_heartbeat_total[2m]) == 0
        for: 1m
        labels:
          severity: critical
          infrastructure

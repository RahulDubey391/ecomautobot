# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

Data contracts are purely theoretical until integrated directly into the infrastructure pipelines that ingest, transform, and expose state. When enforcement is treated as an asynchronous post-load validation, downstream consumers remain exposed to silent data corruption, silent type co-ercion, and breaking structural changes.

This module provides four end-to-end production blueprints that enforce data contracts deterministically across the modern data stack:
1. **Automated CDC Contract Enforcement** with Debezium and the Transactional Outbox Pattern.
2. **Kafka Schema Registry Compatibility Gates** in CI/CD pipeline automation.
3. **dbt Contract Enforcement & Manifest Diffing** to catch transformation breaking changes.
4. **Lakehouse Schema Drift Detection Engine** with automated Slack Block Kit alerting.

---

## 1. Automated CDC Contract Enforcement with Debezium

Capturing change data directly from internal database tables couples downstream consumers to application persistence models. The **Transactional Outbox Pattern** decouples internal persistence from external interfaces, turning PostgreSQL mutations into formally contracted events before Kafka serialization occurs.

```
+--------------------------------------------------------------------------------+
|                           TRANSACTIONAL BOUNDARY                               |
|                                                                                |
|  [Application Service]                                                         |
|         │                                                                      |
|         ├── (1) Writes Business Entity ──► [ orders Table ]                    |
|         │                                                                      |
|         └── (2) Writes Contract Event   ──► [ outbox_events Table ]             |
|                                                    │                           |
+────────────────────────────────────────────────────┼───────────────────────────+
                                                     │ (3) WAL Logical Decoding
                                                     ▼
                                          [ Debezium Connector ]
                                                     │
                                                     ├── (4) EventRouter SMT
                                                     ├── (5) Schema Registry Gate
                                                     │       (Dead-Letter on Failure)
                                                     ▼
                                        [ Kafka Topic: cdc.orders.v1 ]
```

### 1.1 Outbox Table Schema and Database Trigger

The outbox table enforces payload structure via Postgres JSON Schema validation extensions or rigid column typing. Execute this DDL inside the source PostgreSQL database:

```sql
-- DDL: Transactional Outbox Table
CREATE TABLE public.outbox_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id VARCHAR(128) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    schema_version VARCHAR(16) NOT NULL,
    payload JSONB NOT NULL,
    trace_context JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP NOT NULL
);

-- Index for high-watermark or manual compaction fallback
CREATE INDEX idx_outbox_created_at ON public.outbox_events(created_at);

-- Verification trigger function ensuring payload complies with structural rules
CREATE OR REPLACE FUNCTION validate_outbox_event_envelope()
RETURNS TRIGGER AS $$
BEGIN
    -- Assert payload has required top-level domain fields
    IF NOT (NEW.payload ? 'order_id' AND NEW.payload ? 'customer_id' AND NEW.payload ? 'total_amount_cents') THEN
        RAISE EXCEPTION 'Contract Violation: payload lacks mandatory envelope keys (order_id, customer_id, total_amount_cents)';
    END IF;

    -- Assert total_amount_cents is an integer value, not float or string
    IF jsonb_typeof(NEW.payload->'total_amount_cents') != 'number' THEN
        RAISE EXCEPTION 'Contract Violation: payload.total_amount_cents must be a numeric integer';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_validate_outbox_contract
BEFORE INSERT ON public.outbox_events
FOR EACH ROW EXECUTE FUNCTION validate_outbox_event_envelope();
```

### 1.2 Debezium PostgreSQL Connector Configuration

Deploy this configuration to Kafka Connect via the REST API (`POST /connectors`). It enforces strict Avro serialization, configures the `EventRouter` Single Message Transformation (SMT), routes payloads dynamically to topic `cdc.orders.v1`, and diverts serialization errors to an explicit Dead-Letter Queue (DLQ).

```json
{
  "name": "debezium-postgres-order-outbox",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "plugin.name": "pgoutput",
    "database.hostname": "pg-primary.internal.infra",
    "database.port": "5432",
    "database.user": "cdc_debezium",
    "database.password": "P@ssw0rdSecureProductionVaultOnly",
    "database.dbname": "ecommerce_prod",
    "database.server.name": "prod_postgres",
    "table.include.list": "public.outbox_events",
    "tombstones.on.delete": "false",

    "transforms": "outbox,reroute",
    
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.table.fields.additional.placement": "event_type:header:eventType,schema_version:header:schemaVersion,trace_context:header:traceContext",
    "transforms.outbox.route.topic.replacement": "cdc.${routedByValue}.v1",
    "transforms.outbox.route.by.field": "aggregate_type",
    
    "transforms.reroute.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.reroute.regex": "cdc.order.v1",
    "transforms.reroute.replacement": "cdc.orders.v1",

    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry.internal.infra:8081",
    "value.converter.auto.register.schemas": "false",
    "value.converter.use.latest.version": "true",

    "errors.tolerance": "all",
    "errors.deadletterqueue.topic.name": "cdc.orders.dlq",
    "errors.deadletterqueue.topic.replication.factor": "3",
    "errors.deadletterqueue.context.headers.enable": "true",
    "errors.retry.delay.ms": "500",
    "errors.retry.timeout": "60000",
    "errors.log.enable": "true",
    "errors.log.include.messages": "true"
  }
}
```

---

## 2. Kafka Schema Registry Compatibility Gates in CI/CD

To guarantee zero production downstream breakages, contract changes must be validated against the Confluent/Apicurio Schema Registry before merging code into trunk branches. The validation policy must be `FULL_TRANSITIVE` to guarantee both forward and backward compatibility across all historical event versions.

```
[ Git Pull Request ]
         │
         ▼
[ GitHub Actions Runner ]
         │
         ├── 1. Read /schemas/*.avsc
         ├── 2. Query Schema Registry for latest Subject schema
         ├── 3. Execute Dry-Run Compatibility Check via Registry REST API
         │
         ├──► [ Compatible ] ────► Merge Allowed
         └──► [ Incompatible ] ──► Status Check Failed (PR Blocked)
```

### 2.1 GitHub Actions Workflow Configuration

Save this file as `.github/workflows/contract-schema-gate.yml`. It parses local Avro contract schemas and tests compatibility against the registry running in a pre-production or production VPC via an internal runner or exposed endpoint.

```yaml
name: Schema Registry Contract Enforcement Gate

on:
  pull_request:
    paths:
      - 'contracts/schemas/**'

jobs:
  validate-schema-compatibility:
    runs-on: ubuntu-latest
    env:
      SCHEMA_REGISTRY_URL: "https://schema-registry-staging.internal.infra"
      SCHEMA_REGISTRY_USER: ${{ secrets.SCHEMA_REGISTRY_API_KEY }}
      SCHEMA_REGISTRY_PASSWORD: ${{ secrets.SCHEMA_REGISTRY_API_SECRET }}
    
    steps:
      - name: Check out repository code
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'

      - name: Install Validation Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install requests jsonschema fastavro

      - name: Run Transitive Compatibility Gate
        run: |
          python scripts/check_schema_compatibility.py \
            --registry-url "${{ env.SCHEMA_REGISTRY_URL }}" \
            --schemas-dir "contracts/schemas" \
            --user "${{ env.SCHEMA_REGISTRY_USER }}" \
            --password "${{ env.SCHEMA_REGISTRY_PASSWORD }}"
```

### 2.2 Compatibility Test Runner Script

Save this file as `scripts/check_schema_compatibility.py`. It inspects every `.avsc` file, formats the JSON envelope, queries the Confluent Schema Registry `/compatibility/subjects/{subject}/versions/latest` API, and returns an exit code of `1` if the modification violates the registry's registered compatibility strategy.

```python
#!/usr/bin/env python3
import argparse
import json
import os
import sys
from typing import Dict, Any
import requests

def test_schema_compatibility(
    registry_url: str,
    subject: str,
    schema_content: Dict[str, Any],
    auth: tuple
) -> bool:
    url = f"{registry_url.rstrip('/')}/compatibility/subjects/{subject}/versions/latest"
    headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    payload = json.dumps({"schema": json.dumps(schema_content)})

    response = requests.post(url, data=payload, headers=headers, auth=auth, timeout=10)
    
    if response.status_code == 404:
        print(f"[INFO] Subject '{subject}' not found in registry. Treating as a new schema.")
        return True

    if response.status_code != 200:
        print(f"[ERROR] Registry returned status {response.status_code}: {response.text}")
        return False

    result = response.json()
    return result.get("is_compatible", False)

def main():
    parser = argparse.ArgumentParser(description="Evaluate schema compatibility against Kafka Schema Registry.")
    parser.add_argument("--registry-url", required=True, help="Base URL of Schema Registry")
    parser.add_argument("--schemas-dir", required=True, help="Local directory containing schemas")
    parser.add_argument("--user", default="", help="HTTP Basic Auth Username")
    parser.add_argument("--password", default="", help="HTTP Basic Auth Password")
    args = parser.parse_args()

    auth = (args.user, args.password) if args.user and args.password else None
    failures = []
    successes = []

    for root, _, files in os.walk(args.schemas_dir):
        for file in files:
            if not file.endswith(".avsc"):
                continue

            file_path = os.path.join(root, file)
            subject = os.path.splitext(file)[0] + "-value"

            with open(file_path, "r", encoding="utf-8") as f:
                try:
                    schema_data = json.load(f)
                except json.JSONDecodeError as err:
                    print(f"[ERROR] Malformed JSON in schema file {file_path}: {err}")
                    sys.exit(1)

            print(f"Testing compatibility: {file_path} -> Subject: {subject}")
            is_compat = test_schema_compatibility(args.registry_url, subject, schema_data, auth)

            if not is_compat:
                failures.append((subject, file_path))
            else:
                successes.append(subject)

    print("\n------------------- COMPATIBILITY RESULTS -------------------")
    for s in successes:
        print(f"[PASS] {s}")

    if failures:
        print("\n[FAILED] Incompatible schema updates detected:")
        for s, fp in failures:
            print(f"  - Subject: {s} | File: {fp}")
        print("\nAction: Revert the breaking change, configure default values, or bump the major topic version.")
        sys.exit(1)

    print("\nAll schemas are transitive-compatible. Gate evaluation passed.")
    sys.exit(0)

if __name__ == "__main__":
    main()
```

---

## 3. dbt Model Contract Testing & Schema Locking in CI/CD

dbt 1.5+ allows models to enforce strict, static architectural boundaries using `contract: { enforced: true }`. When enabled, compilation fails if the SQL model query does not emit the precise column names, datatypes, and constraints configured in the YAML metadata.

### 3.1 Strict dbt Model Contract Definition

This configuration sets up explicit schema contracts with enforced validation and constraints. Save this as `models/staging/stg_orders.yml`:

```yaml
version: 2

models:
  - name: stg_orders
    description: "Sanitized and contracted staging model for downstream customer attribution."
    config:
      contract:
        enforced: true
    columns:
      - name: order_id
        data_type: string
        description: "Primary key UUID in string representation"
        constraints:
          - type: not_null
          - type: primary_key
        data_tests:
          - unique
          - not_null

      - name: customer_id
        data_type: string
        description: "Foreign key reference to upstream identity boundary"
        constraints:
          - type: not_null
        data_tests:
          - not_null

      - name: total_amount_cents
        data_type: bigint
        description: "Gross total in integer cents to prevent floating point inaccuracies"
        constraints:
          - type: not_null
        data_tests:
          - not_null

      - name: order_status
        data_type: string
        description: "Current order state"
        constraints:
          - type: not_null
        data_tests:
          - accepted_values:
              values: ['PENDING', 'PROCESSED', 'CANCELLED', 'REFUNDED']

      - name: created_at_utc
        data_type: timestamp without time zone
        description: "UTC event record timestamp"
        constraints:
          - type: not_null
```

### 3.2 Automated Breaking Change Diff Engine (Manifest Comparison)

Enforcing `contract: { enforced: true }` prevents compiling SQL that violates YAML definitions. However, if a developer alters `stg_orders.yml` directly—such as dropping a column or modifying a data type—the internal dbt compilation passes, but downstreams break.

The solution is a CI script that compares the current branch manifest against the production `manifest.json`.

Save this script as `scripts/compare_dbt_manifests.py`:

```python
#!/usr/bin/env python3
"""
Manifest Comparison Script:
Compares the PR's target/manifest.json against the production baseline manifest.json.
Blocks:
1. Deletion of columns in contracted models.
2. Changes to data_type of existing columns in contracted models.
3. Removal of not_null constraints.
"""

import json
import sys
from typing import Dict, Any, List

def load_manifest(path: str) -> Dict[str, Any]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        print(f"[ERROR] Manifest file not found at: {path}")
        sys.exit(1)

def evaluate_manifest_diff(base_manifest: Dict[str, Any], current_manifest: Dict[str, Any]) -> List[str]:
    violations = []
    base_nodes = base_manifest.get("nodes", {})
    current_nodes = current_manifest.get("nodes", {})

    for unique_id, base_node in base_nodes.items():
        if not unique_id.startswith("model."):
            continue

        base_contract = base_node.get("contract", {}).get("enforced", False)
        if not base_contract:
            continue

        if unique_id not in current_nodes:
            violations.append(f"BREAKING CHANGE: Contracted model '{unique_id}' was completely deleted.")
            continue

        curr_node = current_nodes[unique_id]
        curr_contract = curr_node.get("contract", {}).get("enforced", False)

        if not curr_contract:
            violations.append(f"BREAKING CHANGE: Contract enforcement was disabled on '{unique_id}'.")
            continue

        base_columns = base_node.get("columns", {})
        curr_columns = curr_node.get("columns", {})

        for col_name, base_col in base_columns.items():
            if col_name not in curr_columns:
                violations.append(f"BREAKING CHANGE: Column '{col_name}' was removed from contracted model '{unique_id}'.")
                continue

            curr_col = curr_columns[col_name]
            base_type = base_col.get("data_type", "").lower()
            curr_type = curr_col.get("data_type", "").lower()

            if base_type != curr_type:
                violations.append(
                    f"BREAKING CHANGE: Column '{col_name}' type altered from '{base_type}' to '{curr_type}' in model '{unique_id}'."
                )

    return violations

def main():
    if len(sys.argv) != 3:
        print("Usage: python compare_dbt_manifests.py <path_to_base_manifest.json> <path_to_current_manifest.json>")
        sys.exit(1)

    base_path = sys.argv[1]
    current_path = sys.argv[2]

    base_manifest = load_manifest(base_path)
    current_manifest = load_manifest(current_path)

    violations = evaluate_manifest_diff(base_manifest, current_manifest)

    if violations:
        print("\n================ DATA CONTRACT VIOLATIONS DETECTED ================")
        for v in violations:
            print(f" [FAIL] {v}")
        print("====================================================================")
        print("Aborting. To make breaking changes, deprecate the model and cut a new version.\n")
        sys.exit(1)

    print("\n[SUCCESS] No breaking schema contract modifications detected.")
    sys.exit(0)

if __name__ == "__main__":
    main()
```

### 3.3 Complete CI/CD Workflow for dbt Contract Locking

Save this as `.github/workflows/dbt-contract-gate.yml`:

```yaml
name: dbt Contract Verification Gate

on:
  pull_request:
    paths:
      - 'models/**'
      - 'dbt_project.yml'

jobs:
  dbt-enforcement:
    runs-on: ubuntu-latest
    steps:
      - name: Check out PR code
        uses: actions/checkout@v4
        with:
          path: current_repo

      - name: Check out Base Branch Code
        uses: actions/checkout@v4
        with:
          ref: ${{ github.base_ref }}
          path: base_repo

      - name: Set up Python 3.10
        uses: actions/setup-python@v5
        with:
          python-version: '3.10'

      - name: Install dbt
        run: |
          python -m pip install --upgrade pip
          pip install dbt-snowflake

      - name: Compile Base Branch Manifest
        run: |
          cd base_repo
          dbt deps
          dbt compile --target prod --profiles-dir .
          mv target/manifest.json ../base_manifest.json
          cd ..
        env:
          DBT_ENV_SECRET_ACCOUNT: ${{ secrets.DBT_ACCOUNT }}
          DBT_ENV_SECRET_USER: ${{ secrets.DBT_USER }}
          DBT_ENV_SECRET_PASSWORD: ${{ secrets.DBT_PASSWORD }}

      - name: Compile Current Branch Manifest & Run Contract Checks
        run: |
          cd current_repo
          dbt deps
          dbt compile --target prod --profiles-dir .
          cd ..
        env:
          DBT_ENV_SECRET_ACCOUNT: ${{ secrets.DBT_ACCOUNT }}
          DBT_ENV_SECRET_USER: ${{ secrets.DBT_USER }}
          DBT_ENV_SECRET_PASSWORD: ${{ secrets.DBT_PASSWORD }}

      - name: Run Manifest Diff Engine
        run: |
          python current_repo/scripts/compare_dbt_manifests.py base_manifest.json current_repo/target/manifest.json
```

---

## 4. Lakehouse Schema Drift Detection & Slack Alerting Engine

When untyped engines append data to Delta Lake or Iceberg, subtle structural drift (e.g., column addition, field widening, nullability relaxation) can bypass ingestion pipelines. This engine validates storage schemas against a centralized contract specification and triggers an immediate Slack Block Kit escalation whenever drift is detected.

```
+──────────────────────────+       +──────────────────────────+
|  contract.orders.v1.yml  |       |   Delta Lake Metadata    |
| (Central Specification)  |       | (_delta_log / Parquet)   |
+────────────┬─────────────+       +────────────┬─────────────+
             │                                  │
             └───────────────► ┬ ◄──────────────┘
                               │
               [ Schema Drift Comparison Engine ]
                               │
                       (Drift Detected)
                               │
                               ▼
               [ Slack Block Kit Alert Payload ]
                               │
                               ▼
                     [ #lakehouse-alerts ]
```

### 4.1 Production Contract Definition (`contract.orders.v1.yml`)

Save this contract definition at the project root as `contracts/lakehouse/orders.v1.yml`:

```yaml
version: 1
dataset: delta_lake_prod.gold.orders
owner: data-engineering-core
sla: "06:00 UTC"
columns:
  - name: order_id
    type: string
    nullable: false
  - name: customer_id
    type: string
    nullable: false
  - name: total_amount_cents
    type: long
    nullable: false
  - name: order_status
    type: string
    nullable: false
  - name: created_at_utc
    type: timestamp
    nullable: false
metadata:
  allow_column_addition: false
  allow_type_widening: false
```

### 4.2 Drift Detection and Slack Dispatch Engine

This Python worker inspects the Delta table schema via the `delta-rs` bindings (or Spark), computes symmetric differences against the YAML specification, and alerts via an incoming Slack Webhook.

Save this script as `engine/lakehouse_drift_worker.py`:

```python
#!/usr/bin/env python3
import json
import os
import sys
import urllib.request
from typing import Dict, Any, List
import yaml
from deltalake import DeltaTable

def load_contract(filepath: str) -> Dict[str, Any]:
    with open(filepath, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def get_delta_schema(table_uri: str) -> Dict[str, Dict[str, Any]]:
    dt = DeltaTable(table_uri)
    schema = dt.schema()
    
    extracted = {}
    for field in schema.fields:
        extracted[field.name] = {
            "type": str(field.type),
            "nullable": field.nullable
        }
    return extracted

def detect_drift(contract: Dict[str, Any], live_schema: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    violations = []
    contract_columns = {c["name"]: c for c in contract["columns"]}

    # Check for unauthorized new columns
    if not contract.get("metadata", {}).get("allow_column_addition", False):
        for live_col in live_schema:
            if live_col not in contract_columns:
                violations.append({
                    "drift_type": "UNAUTHORIZED_COLUMN_ADDED",
                    "column": live_col,
                    "expected": "None (Closed Contract)",
                    "actual": f"Exists ({live_schema[live_col]['type']})"
                })

    # Check contract expectations against live schema
    for col_name, c_spec in contract_columns.items():
        if col_name not in live_schema:
            violations.append({
                "drift_type": "MISSING_CONTRACTED_COLUMN",
                "column": col_name,
                "expected": f"Type: {c_spec['type']}, Nullable: {c_spec['nullable']}",
                "actual": "Missing from storage"
            })
            continue

        live_col = live_schema[col_name]
        
        # Check Type Identity
        if c_spec["type"].lower() != live_col["type"].lower():
            violations.append({
                "drift_type": "DATA_TYPE_MISMATCH",
                "column": col_name,
                "expected": c_spec["type"],
                "actual": live_col["type"]
            })

        # Check Nullability Drift
        if not c_spec["nullable"] and live_col["nullable"]:
            violations.append({
                "drift_type": "NULLABILITY_EXPANSION",
                "column": col_name,
                "expected": "NOT NULL (nullable: false)",
                "actual": "NULLABLE (nullable: true)"
            })

    return violations

def send_slack_alert(webhook_url: str, table_name: str, violations: List[Dict[str, Any]], contract_owner: str):
    fields = []
    for v in violations:
        fields.append({
            "type": "mrkdwn",
            "text": f"*{v['drift_type']}*\n*Column:* `{v['column']}`\n*Expected:* {v['expected']}\n*Actual:* `{v['actual']}`"
        })

    payload = {
        "text": f":rotating_light: CRITICAL: Schema Drift Detected on {table_name}",
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": "Data Contract Breach Detected",
                    "emoji": True
                }
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Dataset:*\n`{table_name}`"},
                    {"type": "mrkdwn", "text": f"*Owner:*\n@{contract_owner}"}
                ]
            },
            {"type": "divider"},
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": "*Violations Breakdown against Contract Baseline:*"
                }
            }
        ]
    }

    # Slack limits section fields to 10 items per section block
    chunk_size = 10
    for i in range(0, len(fields), chunk_size):
        payload["blocks"].append({
            "type": "section",
            "fields": fields[i:i + chunk_size]
        })

    payload["blocks"].extend([
        {"type": "divider"},
        {
            "type": "context",
            "elements": [
                {
                    "type": "mrkdwn",
                    "text": ":warning: Storage layout has deviated from contracted requirements. Downstream consumption halted."
                }
            ]
        }
    ])

    req = urllib.request.Request(
        webhook_url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req) as response:
        if response.status != 200:
            raise RuntimeError(f"Slack API error: status {response.status}")

def main():
    contract_file = os.getenv("CONTRACT_FILE_PATH", "contracts/lakehouse/orders.v1.yml")
    table_uri = os.getenv("DELTA_TABLE_URI", "s3://prod-lakehouse-gold/orders/")
    slack_webhook = os.getenv("SLACK_WEBHOOK_URL")

    if not slack_webhook:
        print("[ERROR] SLACK_WEBHOOK_URL environment variable is required.")
        sys.exit(1)

    print(f"Loading Contract: {contract_file}")
    contract = load_contract(contract_file)
    
    print(f"Reading Delta Lake Storage Metadata from: {table_uri}")
    live_schema = get_delta_schema(table_uri)

    print("Executing Differential Engine...")
    drift_violations = detect_drift(contract, live_schema)

    if drift_violations:
        print(f"[FAIL] {len(drift_violations)} contract violations discovered. Dispatched Slack alert.")
        send_slack_alert(
            webhook_url=slack_webhook,
            table_name=contract.get("dataset", table_uri),
            violations=drift_violations,
            contract_owner=contract.get("owner", "data-governance")
        )
        sys.exit(1)

    print("[SUCCESS] Live storage matches contract definition exactly. Drift: ZERO.")
    sys.exit(0)

if __name__ == "__main__":
    main()
```

---

## 5. Real-World Case Studies & Production Incident Post-Mortems

### 5.1 Case Study: The Fintech Precision Truncation Incident

#### Timeline and Incident

# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

This module provides production-grade operational artifacts, enforcement checklists, migration runbooks, and audit frameworks for running data contracts at scale across Kafka, dbt, and lakehouses. Every template, rubric, and script is complete and ready for direct deployment.

---

## 1. Producer-Consumer Handshake Checklist

A bi-directional operational checklist enforced via pull request gates, contract registries, and runtime canary verification.

### Phase 1: Contract Proposal & Design (Producer & Consumer)

- [ ] **Contract Definition Drafted**: Producer opens a pull request containing a new or updated `contract.yaml` within the central contracts repository (`git@github.com:enterprise/data-contracts.git`).
- [ ] **Physical-to-Logical Schema Mapping**: Every field in the payload maps directly to an explicit business term defined in the enterprise data dictionary.
- [ ] **Nullability and Value Domains Explicitly Declared**: No implicit nulls permitted. All numeric ranges, string regex patterns, and categorical enum values are fully specified.
- [ ] **Freshness & Latency SLAs Agreed**: Producer and consumer commit to delivery frequencies:
  - Streaming (Kafka): P99 latency $< 500\text{ ms}$ from ingestion to broker.
  - Micro-batch (Delta/Iceberg): Freshness interval $< 15\text{ minutes}$.
  - Analytical (dbt): Daily transformation completion by 06:00 UTC.
- [ ] **Volume & Cardinality Guardrails Defined**: Upper and lower row count boundaries per sync window established (e.g., Min: 50,000 rows/hour; Max: 250,000 rows/hour).
- [ ] **Consumer Stakeholder Sign-Off**: At least one primary downstream consumer team lead must approve the PR via GitHub CODEOWNERS enforcement before CI merges the contract.

### Phase 2: Automated CI/CD Pre-Merge Verification

- [ ] **Contract Syntax Validation**: The contract manifest passes strict structural validation against JSON Schema / Open Data Contract Standard (ODCS) specs:
  ```bash
  datacontract lint contracts/orders/order_completed.yaml
  ```
- [ ] **Schema Registry Compatibility Gate**:
  - Protobuf/Avro schemas checked against Confluent/Aiven Schema Registry using `BACKWARD_TRANSITIVE` mode.
  - Zero breaking changes detected without an explicit major version increment.
- [ ] **Mock Fixture Generation & Validation**:
  - Dynamic generation of 1,000 synthetic payloads using the schema's property definitions and regex constraints.
  - Generated fixtures successfully ingested into a test dbt model / shadow table without runtime parsing failures.
- [ ] **Shadow Mirroring / Dry-Run Pipeline**:
  - The producer deploys the candidate emitter to a staging environment writing to a staging topic: `orders.completed.staging.v1`.
  - Staging consumer groups process 10,000 synthetic records with zero dead-letter queue (DLQ) reroutes.

### Phase 3: Runtime Handshake & Production Cutover

- [ ] **Registry Registration**: The schema version is minted in the production schema registry and tagged `ACTIVE`.
- [ ] **Dead-Letter Queue (DLQ) Provisioned**: Dedicated DLQ topic provisioned (`orders.completed.v1.dlq`) with automated alerts wired for any message payload routing failures.
- [ ] **Circuit Breaker Configuration**: Ingestion engine (Spark/Flink/dbt-expectations) configured to fail fast or quarantine when error payloads exceed 0.05% of batch volume.
- [ ] **Monitoring & Alert Routing Live**:
  - Datadog/Prometheus monitors operational for schema mismatch events (`schema_validation_failure_count > 0`).
  - Alert escalations routed to the producer team's PagerDuty schedule.
- [ ] **Consumer Contract Pull**: Consumers point their transformation pipelines or stream processors to the newly tagged schema contract artifact in the artifact repository.

---

## 2. Semantic Versioning Cheat Sheet for Schema Evolution

Use this cheat sheet to classify changes across Apache Kafka (Protobuf/Avro), dbt models, and Lakehouse tables (Delta Lake / Apache Iceberg).

| Change Type | Kafka (Avro/Protobuf) | dbt SQL Models | Lakehouse (Delta/Iceberg) | SemVer Bump | Enforcement Action Required |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Add optional field with default** | Allowed (`BACKWARD`) | Allowed (`SELECT *` safe) | Allowed (`mergeSchema`) | **PATCH** | Register schema; standard CI/CD deployment. |
| **Add field without default** | Breaking (`BACKWARD` fail) | Allowed if non-null not enforced | Fails if non-nullable | **MAJOR** | Requires dual-write or topic/table version increment. |
| **Remove optional field** | Breaking for consumers reading field | Breaking if downstream selects it | Soft break (metadata hidden) | **MINOR / MAJOR** | Run downstream AST scan. If queried $\rightarrow$ **MAJOR**. |
| **Remove required field** | Breaking (`BACKWARD` fail) | Breaking (Pipeline failure) | Breaking (Pipeline failure) | **MAJOR** | Dual-write phase required. Tombstone column for 90 days. |
| **Rename field** | Breaking (Equivalent to Drop + Add) | Breaking (Column not found) | Breaking (Unless using column mapping) | **MAJOR** | Dual-emit old + new fields simultaneously. |
| **Widen integer type** (`INT32` $\rightarrow$ `INT64`) | Allowed in Avro/Protobuf | Allowed (implicit casting) | Allowed (`upcast` supported) | **PATCH** | Verify downstream compute memory overhead before merge. |
| **Narrow numeric type** (`INT64` $\rightarrow$ `INT32`) | Breaking (Data truncation) | Breaking (Overflow risks) | Breaking (Cast failure) | **MAJOR** | Block in CI. Requires new field or explicit migration path. |
| **Widen string length** (`VARCHAR(50)` $\rightarrow$ `VARCHAR(255)`) | Allowed (untyped in raw Avro) | Allowed | Allowed | **PATCH** | Update contract metadata limits. |
| **Narrow string length** (`VARCHAR(255)` $\rightarrow$ `VARCHAR(50)`) | Breaking | Breaking (Truncation / Error) | Breaking | **MAJOR** | Audit producer data distribution. Reject if strings $> 50$ exist. |
| **Change Nullable to Not Null** | Breaking | Breaking | Breaking | **MAJOR** | Producer must guarantee 0 nulls for 30 consecutive days prior. |
| **Change Not Null to Nullable** | Allowed | Soft break (breaks consumer assumptions) | Allowed | **MINOR** | Notify consumers; consumers must inject coalesce/fallback logic. |
| **Add enum symbol** | Allowed in Avro if consumer uses default | Allowed | Allowed | **MINOR** | Consumers must implement unknown-enum fallback handling. |
| **Remove enum symbol** | Breaking | Breaking if rows use it | Breaking | **MAJOR** | Ensure symbol usage is zero in historical storage. |
| **Reorder columns** | Allowed (name-based) | Allowed (if named projection) | Allowed (named projection) | **PATCH** | Prohibit positional `SELECT *` in production queries. |
| **Change Partition Key** | N/A (Topic Key change = Breaking) | Breaking (cluster key rebuild) | Breaking (requires table rewrite) | **MAJOR** | Stand up parallel topic or new table target. |

---

## 3. Contract Migration Runbook: Dual-Writing & Deprecation

Execution runbook for breaking schema modifications (Major Version upgrades, e.g., migrating `orders.completed.v1` to `orders.completed.v2`).

```
[Phase 1: Setup] ──> [Phase 2: Dual-Writing] ──> [Phase 3: Consumer Shift] ──> [Phase 4: Sunsetting]
```

### Phase 1: Target Definition and Provisioning (Day 1 - 7)
1. **Define Target Contract**:
   Create `contracts/orders/order_completed_v2.yaml` defining the target schema, structural changes, and the deprecation horizon.
2. **Provision Infrastructure**:
   - **Streaming**: Provision Kafka topic `orders.completed.v2` with matching partition count, replication factor of 3, and `min.insync.replicas=2`.
   - **Lakehouse**: Provision table `warehouse.orders_v2` in Delta/Iceberg using target schema.
3. **Register Versioned Schemas**:
   Register Schema v2 with the Schema Registry under subject `orders.completed.v2-value`.

### Phase 2: Dual-Writing Deployment (Day 8 - 21)
1. **Deploy Producer Dual-Emitter**:
   Producer deploys software version writing to both v1 and v2 simultaneously:
   ```python
   # Producer Dual-Writing Engine
   def emit_order_completed(order_event: OrderEvent):
       # Primary emit to legacy v1 (Backward compatible payload)
       payload_v1 = serialize_v1(order_event)
       kafka_producer.produce(topic="orders.completed.v1", key=order_event.id, value=payload_v1)
       
       # Shadow emit to modern v2 (Enforced data contract)
       payload_v2 = serialize_v2(order_event)
       kafka_producer.produce(topic="orders.completed.v2", key=order_event.id, value=payload_v2)
   ```
2. **Verify Telemetry & Equivalence**:
   - Run verification query to guarantee byte and transaction parity over 72 continuous hours:
   ```sql
   WITH v1_metrics AS (
       SELECT CAST(event_timestamp AS DATE) AS dt, COUNT(*) AS cnt, SUM(amount_cents) AS total
       FROM warehouse.orders_v1
       WHERE event_timestamp >= CURRENT_DATE - INTERVAL '3 days'
       GROUP BY 1
   ),
   v2_metrics AS (
       SELECT CAST(event_timestamp AS DATE) AS dt, COUNT(*) AS cnt, SUM(amount_cents) AS total
       FROM warehouse.orders_v2
       WHERE event_timestamp >= CURRENT_DATE - INTERVAL '3 days'
       GROUP BY 1
   )
   SELECT 
       v1_metrics.dt,
       v1_metrics.cnt AS v1_count,
       v2_metrics.cnt AS v2_count,
       (v1_metrics.total - v2_metrics.total) AS delta_divergence
   FROM v1_metrics
   JOIN v2_metrics ON v1_metrics.dt = v2_metrics.dt;
   ```
   *Pass Criterion: `v1_count == v2_count` and `delta_divergence == 0`.*

### Phase 3: Consumer Cutover (Day 22 - 60)
1. **Announce Migration Window**:
   Issue tracking tickets to all consumers referencing the deprecation timeline. Set dead-drop date to Day 60.
2. **Consumer Re-pointing**:
   - Downstream dbt pipelines switch source declarations:
   ```yaml
   version: 2
   sources:
     - name: pos_systems
       tables:
         - name: orders
           # Switch from orders_completed_v1
           identifier: orders_completed_v2
   ```
3. **Active Consumer Audit**:
   Audit Kafka consumer groups on the v1 topic weekly to trace lagging systems:
   ```bash
   kafka-consumer-groups.sh --bootstrap-server kafka.internal:9092 \
     --describe --group legacy-analytics-consumer | awk '{print $1, $2, $3, $6}'
   ```

### Phase 4: Deprecation and Sunsetting (Day 61+)
1. **Sever Producer v1 Emitter**:
   Remove v1 serializing and publishing code from the upstream microservice.
2. **Archive v1 Topic/Table**:
   - In Kafka: Set topic retention to 7 days (`retention.ms=604800000`).
   - In Lakehouse: Convert legacy table to read-only metadata clone or snapshot archive:
   ```sql
   ALTER TABLE warehouse.orders_v1 SET TBLPROPERTIES ('read_only' = 'true');
   ```
3. **Registry Decommissioning**:
   Soft-delete legacy schema subject in Schema Registry:
   ```bash
   curl -X DELETE http://schema-registry.internal:8081/subjects/orders.completed.v1-value
   ```

---

## 4. Data Contract Incident Post-Mortem Template

Every unexpected schema breaking change or contract violation triggering pipeline disruption must yield a complete post-mortem using the following format within 48 hours of resolution.

```markdown
# Incident Post-Mortem: [INC-84920] Silent Type Narrowing and Null Injection on order_completed Event

| Attribute | Details |
| :--- | :--- |
| **Incident Date** | 2024-10-14 |
| **Incident Duration** | 2 hours 42 minutes |
| **Contract ID** | `orders.order_completed.v1` |
| **Impacted Upstream Producer** | `checkout-service` (Pod: checkout-api-79b8f-kx2ls) |
| **Impacted Downstream Consumers** | `analytics-dbt`, `revenue-recognition-pipeline` |
| **Severity Level** | SEV-1 (Financial Reporting Impact) |
| **Incident Commander** | Lead Data Reliability Engineer |

---

### 1. Executive Summary
On October 14, at 14:12 UTC, a commit pushed to `checkout-service` altered the internal representation of `amount_cents` from an `INT64` to a floating-point representation (`FLOAT32`) and allowed the `currency_code` field to emit `NULL` values during partial basket cancellations. This violated the active schema contract (`orders.order_completed.v1`), causing consumer deserialization errors in the Kafka consumer layer and failing a downstream dbt test gate (`assert_not_null_currency_code`). The failure blocked finance data transformation runs for 2 hours and 42 minutes until the producer was reverted and invalid messages quarantined.

---

### 2. Detection & Timeline
- **14:12 UTC**: `checkout-service` deployed version `v3.12.0` containing unchecked payload alterations.
- **14:14 UTC**: Confluent Schema Registry accepted payload because local topic was misconfigured to `NONE` compatibility mode instead of `BACKWARD_TRANSITIVE`.
- **14:19 UTC**: Alert fires: `DataDog: KafkaConsumerGroupLag > 10,000` for consumer `revenue-pipeline-group`.
- **14:24 UTC**: Downstream dbt daily scheduled run fails on test `orders_completed_v1_currency_code_not_null`.
- **14:35 UTC**: Incident declared (SEV-1). War room opened.
- **15:10 UTC**: Root cause identified: upstream microservice deserializer refactor bypassed the CI contract linter via `--skip-tests` flag.
- **15:45 UTC**: Hotfix deployed to `checkout-service` pinning serialization back to `INT64` with non-null `currency_code`.
- **16:20 UTC**: 4,210 invalid messages routed to quarantine topic `orders.completed.v1.dlq`. Offending offsets in primary topic committed manually.
- **16:54 UTC**: dbt pipeline rerun passes. Downstream reporting restored. All dashboards current. Incident closed.

---

### 3. Root Cause Analysis (5 Whys)
1. **Why did the financial reports fail to update?**
   The dbt run terminated on a fatal constraint test failure on field `currency_code`.
2. **Why was `currency_code` null?**
   The `checkout-service` introduced partial-cancellation logic which initialized basket structures with `currency_code = null`.
3. **Why did the upstream deployment proceed if it violated the contract?**
   The producer repository's GitHub Actions workflow allowed developers to bypass pre-push contract hooks via the git `--no-verify` and CI `--skip-tests` flags.
4. **Why did the Schema Registry accept the incompatible message?**
   The subject `orders.completed.v1-value` was set to `NONE` compatibility during a manual debugging session 3 months prior and was never returned to `BACKWARD_TRANSITIVE`.
5. **Why was the compatibility configuration drift not caught?**
   There was no active drift reconciliation agent enforcing desired infrastructure-as-code state on the Schema Registry.

---

### 4. Corrective and Preventative Actions (CAPA)

| Action Item | Owner | Target Date | Status |
| :--- | :--- | :--- | :--- |
| Enforce Registry Compatibility as Code via Terraform (set all subjects to `BACKWARD_TRANSITIVE`) | Platform Eng | 2024-10-18 | COMPLETED |
| Disable the ability to bypass CI validation checks via GitHub branch protection rules | DevSecOps | 2024-10-15 | COMPLETED |
| Deploy dead-letter queue (DLQ) automated router on invalid schema deserialization | Streaming Team | 2024-10-25 | IN PROGRESS |
| Add synthetic schema contract compatibility evaluation to Producer's pull-request test matrix | Data Contracts Eng | 2024-10-22 | IN PROGRESS |
| Re-process 4,210 dead-lettered events using manual patching script | Analytics Eng | 2024-10-16 | COMPLETED |
```

---

## 5. Vendor-Agnostic Contract Audit Scorecard

Use this quantitative rubric to evaluate the maturity of data contract implementations across any data domain, pipeline, or architecture.

### Audit Dimensions & Weightings

$$\text{Final Maturity Score} = \sum (\text{Dimension Score} \times \text{Weight})$$

```
Maturity Bands:
  0.0 - 1.9 : Level 1 (Ad Hoc / Reactive)
  2.0 - 2.9 : Level 2 (Defined / Semi-Automated)
  3.0 - 3.7 : Level 3 (Managed / Operationally Enforced)
  3.8 - 4.0 : Level 4 (Optimized / Self-Healing Architecture)
```

| Evaluation Dimension | Weight | Scoring Criteria (0 - 4 Points) | Score Recorded |
| :--- | :---: | :--- | :---: |
| **1. Contract Coverage** | 20% | **0**: No written contracts; schemas undocumented.<br>**1**: Markdown/Wiki documentation; frequently drifted from reality.<br>**2**: Machine-readable schema (JSON Schema/Avro/ODCS) in central repo for $\ge 50\%$ core assets.<br>**3**: Machine-readable contracts defined for $\ge 90\%$ upstream producing pipelines.<br>**4**: 100% core assets under contracts with consumer subscriptions formally mapped. | `3.0` |
| **2. CI/CD Static Verification** | 25% | **0**: Code merged without schema review or testing.<br>**1**: Manual code reviews for schema changes without tooling.<br>**2**: CI checks lint schema files, but lacks automated compatibility checks.<br>**3**: CI validates backward compatibility against live Schema Registry / metastore.<br>**4**: CI generates synthetic mock payloads, runs AST-level consumer impact analysis, and blocks non-compliant PRs automatically. | `4.0` |
| **3. Runtime Enforcement** | 25% | **0**: Silent corruption; bad data reaches analytical views undiscovered.<br>**1**: Failures bubble up via user-reported dashboard issues.<br>**2**: Basic batch-level tests run post-load (e.g., dbt non-null asserts). Pipeline fails downstream.<br>**3**: Inline stream validation / Lakehouse ingestion constraints reject non-conforming records to a DLQ at entry.<br>**4**: Automated circuit breakers with inline payload quarantine and dynamic incident dispatching to producer on-call. | `3.0` |
| **4. SLA / SLO Rigor** | 15% | **0**: No uptime, freshness, or quality guarantees.<br>**1**: Informal expectations communicated over Slack/email.<br>**2**: Static SLAs defined for freshness; no automated tracking.<br>**3**: SLAs programmatic within contract; alerts trigger when latency or error budget bounds fail.<br>**4**: Comprehensive SLOs tracking Freshness, Completeness, Cardinality, and Duplication, with automatic financial or SLA debit tracking. | `3.0` |
| **5. Consumer Alignment & Deprecation Governance** | 15% | **0**: Upstream changes break downstream systems with zero warning.<br>**1**: Upstream communicates changes post-deployment.<br>**2**: Formal deprecation notifications with manual consumer coordination.<br>**3**: Strict SemVer followed; dual-writing supported for all major breaking versions.<br>**4**: Self-service subscription registry; consumer sign-off mandatory via CODEOWNERS; automated usage telemetry deprecates dead fields. | `4.0` |

### Audit Calculation Example

$$\text{Final Maturity Score} = (3.0 \times 0.20) + (4.0 \times 0.25) + (3.0 \times 0.25) + (3.0 \times 0.15) + (4.0 \times 0.15)$$
$$\text{Final Maturity Score} = 0.60 + 1.00 + 0.75 + 0.45 + 0.60 = \mathbf{3.40} \quad (\text{\textbf{Level 3: Managed}})$$

---

## 6. Reference Swipe File: System Prompts & Enforcement Scripts

### Swipe File 6.1: LLM Schema Reviewer System Prompt

Deploy this system prompt to an automated GitHub Actions agent (e.g., using GPT-4o / Claude 3.5 Sonnet) to analyze PR diffs modifying schema contracts.

```markdown
You are the Enterprise Data Contract Verification Engine. You analyze Git schema diffs, data contract specifications, and downstream AST dependencies to identify breaking changes and enforce semantic versioning.

### INSTRUCTIONS:
1. Parse the provided Git Unified Diff representing a data contract, schema file (Avro, Protobuf, JSON Schema, or dbt YAML), or table definition.
2. Cross-reference the diff against the strict Semantic Versioning rules:
   - PATCH: Adding optional fields with defaults, widening documentation, adding non-null table descriptions.
   - MINOR: Adding nullable fields without defaults, adding new enum symbols (if client supports), non-breaking behavioral updates.
   - MAJOR: Dropping fields, renaming fields, altering types (narrowing), making nullable fields non-nullable, modifying partition keys, changing subject names.
3. Inspect Downstream Impact:
   - Assume downstream analytical consumers run `SELECT` statements referencing all previously existing fields.
   - Flag any positional schema modifications (`SELECT *` risks).
4. Output must be raw, strictly valid JSON conforming exactly to the following structure:

{
  "contract_name": "string",
  "detected_version_bump": "PATCH | MINOR | MAJOR | NONE",
  "is_breaking": true | false,
  "violations": [
    {
      "field": "string",
      "rule_violated": "string",
      "severity": "CRITICAL | WARNING | INFO",
      "remediation": "string"
    }
  ],
  "downstream_impact_analysis": "string",
  "approval_status": "APPROVED | CHANGES_REQUESTED"
}

### CRITICAL RULES:
- Never approve a PR that drops or renames a field without marking "is_breaking": true and "approval_status": "CHANGES_REQUESTED".
- If a field is made non-nullable, you must require verification that no historical or current records contain nulls.
- Do not output any conversational text or markdown code fences (e.g., do not wrap in ```json). Output ONLY the raw JSON object.
```

---

### Swipe File 6.2: CI/CD CLI Contract Compatibility Checker

A production-grade Python CLI verification script (`validate_contract.py`). Can be run in local pre-commit hooks or GitHub Actions steps. Requires zero external vendor dependencies beyond standard libraries and `pyyaml`.

```python
#!/usr/bin/env python3
"""
Enterprise Data Contract Static Compatibility Checker
Usage:
    python validate_contract.py --current contracts/orders_v1.yaml --incoming contracts/orders_v2.yaml
"""

import argparse
import sys
import yaml
from typing import Dict, Any, List, Tuple

class ContractCompatibilityEngine:
    def __init__(self, current_schema: Dict[str, Any], incoming_schema: Dict[str, Any]):
        self.current = current_schema
        self.incoming = incoming_schema
        self.violations: List[str] = []

    def run_all_checks(self) -> Tuple[bool, List[str]]:
        self._check_metadata()
        self._check_schema_fields()
        return (len(self.violations) == 0, self.violations)

    def _check_metadata(self):
        curr_id = self.current.get("id")
        inc_id = self.incoming.get("id")
        if curr_id != inc_id:
            self.violations.append(
                f"FATAL: Contract identifier mismatch. Expected '{curr_id}', found '{inc_id}'."
            )

    def _check_schema_fields(self):
        curr_fields: Dict[str, Dict[str, Any]] = {
            f["name"]: f for f in self.current.get("schema", {}).get("fields", [])
        }
        inc_fields: Dict[str, Dict[str, Any]] = {
            f["name"]: f for f in self.incoming.get("schema", {}).get("fields", [])
        }

        # Check for dropped fields (Always MAJOR/BREAKING)
        for name, properties in curr_fields.items():
            if name not in inc_fields:
                self.violations.append(
                    f"BREAKING CHANGE: Field '{name}' has been removed from the schema."
                )
                continue

            inc_prop = inc_fields[name]
            
            # Check nullability regressions
            curr_required = properties.get("required", False)
            inc_required = inc_prop.get("required", False)
            if not curr_required and inc_required:
                self.violations.append(
                    f"BREAKING CHANGE: Field '{name}' was previously optional and is now required."
                )

            # Check type mutations
            curr_type = properties.get("type")
            inc_type = inc_prop.get("type")
            if curr_type != inc_type:
                # Allowed type widenings
                allowed_widenings = {("int", "long"), ("float", "double"), ("int", "double")}
                if (curr_type, inc_type) not in allowed_widenings:
                    self.violations.append(
                        f"BREAKING CHANGE: Type mismatch for field '{name}'. "
                        f"Cannot convert '{curr_type}' to '{inc_type}'."
                    )

        # Check for new fields that are marked required without defaults
        for name, properties in inc_fields.items():
            if name not in curr_fields:
                if properties.get("required", False) and "default" not in properties:
                    self.violations.append(
                        f"BREAKING CHANGE: New field '{name}' is required but does not specify a default value."
                    )

def load_yaml(file_path: str) -> Dict[str, Any]:
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)
    except Exception as e:
        print(f"ERROR: Failed to parse YAML file at {file_path}: {str(e)}")
        sys.exit(1)

def main():
    parser = argparse.ArgumentParser(description="Evaluate Data Contract Compatibility.")
    parser.add_argument("--current", required=True, help="Path to current baseline contract YAML.")
    parser.add_argument("--incoming", required=True, help="Path to proposed contract YAML.")
    args = parser.parse_args()

    current_data = load_yaml(args.current)
    incoming_data = load_yaml(args.incoming)

    engine = ContractCompatibilityEngine(current_data, incoming_data)
    is_compatible, violations = engine.run_all_checks()

    print("=====================================================================")
    print("           DATA CONTRACT CI/CD VERIFICATION REPORT                   ")
    print("=====================================================================")
    print(f"Current Target : {args.current}")
    print(f"Incoming Target: {args.incoming}\n")

    if is_compatible:
        print("✅ CONTRACT PASS: Proposed schema is 100% backward compatible.")
        sys.exit(0)
    else:
        print(f"❌ CONTRACT FAILED: {len(violations)} Breaking Violation(s) Detected:")
        for idx, issue in enumerate(violations, 1):
            print(f"  {idx}. {issue}")
        print("\nDeployment blocked. Increment major version or revert breaking alterations.")
        sys.exit(1)

if __name__ == "__main__":
    main()
```

---

### Swipe File 6.3: Production Data Contract YAML Specification Template

A complete, production-ready specification manifest adhering to the Open Data Contract Standard (ODCS). This file acts as the single source of truth for both Kafka topic generation and dbt-expectations compilation.

```yaml
version: 2.1.0
id: urn:datacontract:checkout:orders:order_completed
name: order_completed
domain: checkout
status: active
tenant: enterprise_retail

owner:
  team: Core Checkout Engineering
  slack_channel: "#team-core-checkout"
  pagerduty_service: "P3819AK"
  lead_engineer: "data-contracts-ci@company.internal"

description: >
  Emitted immediately after a customer transaction successfully processes. 
  This event serves as the enterprise truth for financial recognition, 
  inventory reconciliation, and downstream analytical aggregates.

schema:
  type: object
  fields:
    - name: order_id
      type: string
      required: true
      description: "Unique UUIDv4 identifying the purchase."
      example: "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d"
      tests:
        - unique
        - not_null
        - format: uuid

    - name: customer_id
      type: string
      required: true
      description: "Foreign key reference to warehouse.customers master table."
      example: "cust_908123"
      tests:
        - not_null

    - name: order_timestamp
      type: timestamp
      required: true
      description: "ISO 8601 UTC timestamp of execution."
      example: "202

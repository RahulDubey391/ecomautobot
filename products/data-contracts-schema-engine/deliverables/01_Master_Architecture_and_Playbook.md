# Module 1: Complete Architecture & Core Playbook

## 1. System Architecture: Contract-First Platform Topology

Modern enterprise architectures fail when analytical schemas are treated as implicit byproducts of application databases. A contract-first platform topology decouples production services from analytical engines by establishing an explicit, versioned, and machine-enforceable contract boundary at the point of ingestion and emission.

```
+---------------------------------------------------------------------------------------------------+
| PRODUCER DOMAIN (Transactional Boundary)                                                          |
|                                                                                                   |
|  +--------------------+       +-----------------------+       +--------------------------------+  |
|  | Microservice / App | ----> | Outbox / CDC Table    | ----> | Debezium / Kafka Connect       |  |
|  | (PostgreSQL/MySQL) |       | (Draft Events)        |       | (Contract Header Interceptor)  |  |
|  +--------------------+       +-----------------------+       +--------------------------------+  |
|            |                                                                  |                   |
|     (Pre-commit CI)                                                    (Contract Check)           |
|            v                                                                  v                   |
|  +---------------------------------------------------------------------------------------------+  |
|  | Enterprise Contract Registry (Git-backed API / Schema Registry / ODCS Catalog)              |  |
|  +---------------------------------------------------------------------------------------------+  |
+-------------------------------------------------------------------------------|-------------------+
                                                                                |
                                                                                v
+---------------------------------------------------------------------------------------------------+
| STREAMING & ENFORCEMENT RUNTIME (Streaming Boundary)                                              |
|                                                                                                   |
|                                  +------------------------------------+                           |
|                                  | Kafka Broker / Redpanda Cluster    |                           |
|                                  | - Topic: order.events.v2           |                           |
|                                  +------------------------------------+                           |
|                                         |                      |                                  |
|                                   [Valid Schema]        [Invalid Schema]                          |
|                                         |                      |                                  |
|                                         v                      v                                  |
|                        +------------------+         +---------------------+                       |
|                        | Validated Stream |         | Dead Letter Queue   |                       |
|                        +------------------+         | (Quarantine Engine) |                       |
|                                 |                   +---------------------+                       |
+---------------------------------|-----------------------------------------------------------------+
                                  |
                                  v
+---------------------------------------------------------------------------------------------------+
| ANALYTICAL & CONSUMER DOMAIN (Lakehouse Boundary)                                                 |
|                                                                                                   |
|       +-------------------------------------------------------------------+                       |
|       | Ingestion Engine (Spark Streaming / Flink / Kafka Connect Iceberg) |                       |
|       +-------------------------------------------------------------------+                       |
|                                         |                                                         |
|                     +-------------------+-------------------+                                     |
|                     |                                       |                                     |
|                     v                                       v                                     |
|       +---------------------------+       +---------------------------------------+               |
|       | Apache Iceberg / Delta    |       | Contract-Driven dbt Transformations   |               |
|       | Base Table (Enforced DDL) |       | (Circuit Breakers / Data Tests)       |               |
|       +---------------------------+       +---------------------------------------+               |
|                     |                                       |                                     |
|                     +-------------------+-------------------+                                     |
|                                         |                                                         |
|                                         v                                                         |
|       +-------------------------------------------------------------------+                       |
|       | Downstream Consumption: Trino, Snowflake, BI, Feature Stores       |                       |
|       +-------------------------------------------------------------------+                       |
+---------------------------------------------------------------------------------------------------+
```

### Decoupled Responsibility Matrix

| Layer | System Component | Primary Responsibility | Enforcement Tooling | Failure Mode Consequence |
| :--- | :--- | :--- | :--- | :--- |
| **Producer Boundary** | Microservice DB & CDC Pipeline | Emits state changes matching registered contracts; ensures schema conformance before emission. | Pre-commit Git hooks, CI contract linter, Debezium Schema SMT. | Commit rejected at CI; event blocked from entering CDC pipeline. |
| **Control Plane** | Contract Registry | Central source of truth for schema, SLA, semantics, and permission definitions. | ODCS Specification, GitHub Actions, Buf / Confluent Schema Registry. | Schema registration rejected on incompatibility. |
| **Streaming Runtime** | Event Brokers (Kafka/Redpanda) | Rejects or reroutes messages that fail byte-level serialization against contract versions. | Confluent Wire Format Decoders, Schema Registry Serializers. | Route to `dead_letter_queue`; alert fired via PagerDuty. |
| **Ingestion Runtime** | Stream-to-Lakehouse Writers | Enforces type stability, handles partition routing, rejects uncontracted drift. | Spark Structured Streaming, Flink Iceberg Sink with schema evolution checks. | Ingestion job circuit break; zero data corruption on table. |
| **Transformation** | dbt / SQL Mesh Models | Validates runtime business semantics, statistical bounds, and consumer-facing contracts. | dbt test, dbt contract enforcement (`enforced: true`), Great Expectations. | Pipeline run termination; alerts sent downstream before BI updates. |

---

## 2. Production Data Contract Specification

This production-grade specification complies with the Open Data Contract Standard (ODCS) v3.0.0. It defines the core entity, physical schemas across systems, data quality expectations, security classifications, and SLA parameters.

```yaml
version: 3.0.0
id: urn:datacontract:checkout:orders_completed
name: orders_completed
domain: checkout
status: active
tenant: enterprise-production
dataset_type: event_stream

ownership:
  team: checkout-core-engineering
  technical_owner: lead-engineer-checkout@company.internal
  business_owner: head-of-checkout@company.internal
  slack_channel: "#team-checkout-data-ops"
  escalation_policy: urn:pagerduty:escalation:checkout-high-priority

infrastructure:
  kafka:
    cluster: prod-kafka-us-east-1
    topic: checkout.orders.completed.v2
    partitions: 32
    replication_factor: 3
    cleanup_policy: delete
    retention_ms: 604800000
    serialization:
      format: avro
      registry_url: https://schema-registry.prod.company.internal
      subject: checkout.orders.completed.v2-value
  lakehouse:
    catalog: production_iceberg
    database: raw_checkout
    table: orders_completed_v2
    storage_location: s3://company-production-lakehouse/raw/checkout/orders_completed_v2/
    table_format: iceberg
    format_version: 2
    partitioning:
      - identity: order_date
        source: completed_at
        granularity: day

schema:
  type: record
  namespace: com.company.checkout.orders
  name: OrderCompletedEvent
  description: Emitted when an order transitions to COMPLETED status following payment capture.
  fields:
    - name: order_id
      type: string
      logical_type: uuid
      description: Primary unique identifier for the completed order.
      required: true
      primary_key: true
      pii: false
      classification: public

    - name: customer_id
      type: string
      logical_type: uuid
      description: Unique identifier linking the transaction to a registered customer.
      required: true
      primary_key: false
      pii: true
      classification: confidential_pii
      masking: hash_sha256

    - name: order_status
      type: string
      description: Current status of the order. Must strictly be COMPLETED for this topic.
      required: true
      enum:
        - COMPLETED
      pii: false

    - name: currency_code
      type: string
      description: ISO 4217 three-letter currency code.
      required: true
      length: 3
      enum:
        - USD
        - EUR
        - GBP
        - CAD

    - name: net_amount
      type: decimal
      precision: 18
      scale: 4
      description: Monetary value of the order before taxes and shipping in base currency units.
      required: true
      constraints:
        minimum: 0.0001
        maximum: 1000000.0000

    - name: tax_amount
      type: decimal
      precision: 18
      scale: 4
      description: Calculated tax applied to the order.
      required: true
      constraints:
        minimum: 0.0000
        maximum: 500000.0000

    - name: completed_at
      type: timestamp
      logical_type: timestamp_millis
      description: UTC timestamp indicating the exact millisecond payment capture was confirmed.
      required: true
      pii: false

    - name: line_items
      type: array
      description: Collection of products included in the transaction.
      required: true
      items:
        type: record
        name: OrderLineItem
        fields:
          - name: line_item_id
            type: string
            logical_type: uuid
            required: true
          - name: sku
            type: string
            required: true
            pattern: "^[A-Z]{3}-[0-9]{5}$"
          - name: quantity
            type: integer
            required: true
            constraints:
              minimum: 1
              maximum: 1000
          - name: unit_price
            type: decimal
            precision: 18
            scale: 4
            required: true
            constraints:
              minimum: 0.0001

service_level_agreements:
  freshness:
    maximum_ingestion_delay_seconds: 120
    schedule_interval: streaming
    measurement_window: 15m
  completeness:
    allowed_missing_records_percentage: 0.0000
    primary_key_uniqueness_percentage: 100.0000
  data_quality:
    circuit_break_threshold: strict
    rules:
      - name: check_order_math
        type: custom_sql
        expression: "net_amount + tax_amount > 0"
        severity: critical
      - name: line_items_not_empty
        type: row_condition
        expression: "ARRAY_LENGTH(line_items) > 0"
        severity: critical
  schema_evolution:
    compatibility_mode: FULL
    deprecation_period_days: 90
    breaking_change_procedure: major_version_topic_switch
```

---

## 3. Producer-Consumer Operational SLA Framework

Data contracts require operational guarantees supported by mathematical definitions, monitoring mechanisms, and clear escalation protocols.

### SLA Metric Definitions & Calculation Formulas

```
+--------------------------------------------------------------------------------------------------------------------------+
| Freshness SLA (End-to-End Latency)                                                                                       |
|                                                                                                                          |
|   Formula:  L_e2e = T_ingest_lakehouse - T_event_completed_at                                                            |
|   Target:   P99(L_e2e) <= 120 seconds over a rolling 1-hour window.                                                       |
|   Alert:    FIRE IF P95(L_e2e) > 90s for 10 consecutive minutes.                                                         |
+--------------------------------------------------------------------------------------------------------------------------+
| Completeness SLA (Record Loss & Duplication)                                                                             |
|                                                                                                                          |
|   Formula:  Loss_Rate = (COUNT(App_DB_Txns) - COUNT(Lakehouse_Rows)) / COUNT(App_DB_Txns)                              |
|             Duplication_Rate = (COUNT(Lakehouse_Rows) - COUNT(DISTINCT order_id)) / COUNT(Lakehouse_Rows)               |
|   Target:   Loss_Rate = 0.0000% ; Duplication_Rate = 0.0000%                                                             |
|   Alert:    FIRE IF Loss_Rate > 0.0000% within a 60-minute batch reconciliation run.                                     |
+--------------------------------------------------------------------------------------------------------------------------+
| Schema Conformance SLA (Drift & Rejection Rate)                                                                          |
|                                                                                                                          |
|   Formula:  R_drift = COUNT(DLQ_Schema_Error_Records) / COUNT(Total_Broker_Emitted_Records)                              |
|   Target:   R_drift = 0.0000%                                                                                            |
|   Alert:    FIRE CRITICAL IF COUNT(DLQ_Schema_Error_Records) > 0.                                                        |
+--------------------------------------------------------------------------------------------------------------------------+
```

### SLA Matrix and Breach Escalation Protocols

| SLA Tier | Metric | Threshold | Evaluation Window | Escalation Channel | Automated Action |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Tier 1 (Critical)** | Schema Rejection | > 0 records in DLQ | Real-time (10s) | PagerDuty (Producer On-Call) + `#checkout-alerts` | Block CI/CD pipeline, stop auto-scaling of ingestion consumer, trigger DLQ capture. |
| **Tier 1 (Critical)** | Primary Key Drift | Uniqueness < 100% | Hourly Batch | PagerDuty (Platform On-Call) | Circuit breaker trips dbt transformations; downstream views lock to last known good state. |
| **Tier 2 (High)** | Freshness | P99 > 120s | 15 Minutes | Slack (`#team-checkout-data-ops`) | Auto-scale Kafka Connect worker pods; spin up compute cluster nodes. |
| **Tier 2 (High)** | Data Validity | SQL rule violation > 0.01% | Micro-batch (5m) | Slack (`#team-checkout-data-ops`) | Quarantine invalid record partition; continue valid batch processing. |
| **Tier 3 (Medium)** | SLA Metadata Lag | Field missing docs | Static (CI Check) | GitHub Pull Request comments | Block pull request merge until all fields have valid descriptions and classifications. |

### SLA Breach Escalation Flowchart

```
                 +--------------------------+
                 | Violation Detected       |
                 +--------------------------+
                               |
            +------------------+------------------+
            |                                     |
     [Critical SLA]                          [High SLA]
            |                                     |
            v                                     v
+------------------------+             +------------------------+
| PagerDuty Incident     |             | Slack Ops Notification |
| Triggered Immediately  |             | Logged to Metrics Host |
+------------------------+             +------------------------+
            |                                     |
            v                                     v
+------------------------+             +------------------------+
| Automated Mitigation:  |             | Automated Mitigation:  |
| - Trip Ingestion Valve |             | - Auto-scale Ingestion |
| - Preserve DLQ State   |             | - Log Payload Warnings |
+------------------------+             +------------------------+
            |                                     |
            v                                     v
+------------------------+             +------------------------+
| On-Call Remediates:    |             | Producer Domain Resolves|
| - Rollback Deployment  |             | within 1 Business Day   |
| - Drain & Replay DLQ   |             +------------------------+
+------------------------+
```

---

## 4. Schema Evolution & Compatibility Matrix

Schema evolution defines how contract updates impact producers and consumers without causing outages. The framework uses the Apache Avro and Iceberg type systems as its baseline.

### Schema Evolution Rules

1. **BACKWARD Compatibility**: New schema can read data written by older schema. Consumers update *before* producers.
2. **FORWARD Compatibility**: Old schema can read data written by newer schema. Producers update *before* consumers.
3. **FULL Compatibility**: New schema can read old data, and old schema can read new data. Systems update in any sequence.
4. **NONE**: No schema rules enforced. Forbidden in production.

### Operational Schema Evolution Matrix

| Schema Change Operation | Primitive / Complex Format | Avro Engine Impact | Iceberg Engine Impact | Allowed in BACKWARD? | Allowed in FORWARD? | Allowed in FULL? | Required Strategy / Mitigation |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Add Optional Field** | Any type with `default` | Safe (uses default) | Safe (appends column as null) | **YES** | **YES** | **YES** | Must specify explicit default value (e.g., `default: null`). |
| **Add Required Field** | Any type without `default` | Fatal (missing data error) | Fatal (fails append schema check) | **NO** | **YES** | **NO** | Disallowed in streaming; use optional field, populate data, then enforce via check. |
| **Drop Optional Field** | Field with `default` | Safe (ignores field) | Safe (marks column dropped) | **YES** | **NO** | **NO** | Requires full deprecation cycle (90 days) before actual removal. |
| **Drop Required Field** | Field without `default` | Fatal (older reader cannot populate) | Fatal | **YES** | **NO** | **NO** | Must upgrade readers to ignore field before dropping from writer. |
| **Rename Field** | Any field | Fatal (treated as drop + add) | Safe (Iceberg uses field IDs) | **NO** | **NO** | **NO** | Add new field with alias, double-write, migrate consumers, drop old field. |
| **Type Promotion: INT to LONG** | Primitive Numeric | Safe | Safe | **YES** | **NO** | **NO** | Consumers must be on LONG schema prior to producer widening. |
| **Type Promotion: FLOAT to DOUBLE** | Primitive Numeric | Safe | Safe | **YES** | **NO** | **NO** | Backward compatible type widening only. |
| **Type Narrowing: LONG to INT** | Primitive Numeric | Fatal (runtime overflow) | Fatal (type mismatch) | **NO** | **NO** | **NO** | Strict breaking change: Requires a new major topic/table version (`v3`). |
| **Add Enum Symbol** | Enum type | Fatal (unknown symbol for reader) | Safe (if stored as string) | **NO** | **YES** | **NO** | Use string types instead of strict enums, or enforce FULL via wildcard fallback. |

---

## 5. Multi-Layer Enforcement Pipeline

A resilient data platform does not rely on a single validation layer. Enforcement occurs at every infrastructure boundary:

```
[ Developer PR ] 
       │
       ▼
 [ Layer 1: CI/CD ] ──(Fails validation)──> Reject PR
       │
       ▼ (Passes)
[ Transactional App DB ] 
       │
       ▼
 [ Layer 2: Outbox CDC ] ──(Fails schema check)──> Block App Commit
       │
       ▼ (Passes)
[ Kafka Ingress ] 
       │
       ▼
 [ Layer 3: Wire Format Validation ] ──(Serialization error)──> Route to DLQ
       │
       ▼ (Passes)
[ Lakehouse Stream Ingestion ] 
       │
       ▼
 [ Layer 4: Lakehouse Engine ] ──(Type/constraint violation)──> Circuit Breaker Trip
       │
       ▼ (Passes)
[ Validated Lakehouse Table ]
```

### Layer 1: CI/CD Static Contract Verification

The CI/CD pipeline intercepts pull requests touching data models or contracts, validating syntactical correctness and enforcing backward/full compatibility against the schema registry.

```yaml
# .github/workflows/data_contract_enforcement.yml
name: Data Contract CI/CD Enforcement

on:
  pull_request:
    paths:
      - 'contracts/**'
      - 'schemas/**'
      - 'models/**'

jobs:
  lint-and-validate-contracts:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Code Repository
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Set up Python Environment
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Linting & Enforcement Dependencies
        run: |
          pip install datacontract-cli[all]==0.10.4 yamllint==1.35.1

      - name: Lint Contract Syntax
        run: |
          yamllint -c .yamllint.yml contracts/

      - name: Validate Contract Definitions
        run: |
          for contract in contracts/**/*.contract.yaml; do
            echo "Validating schema integrity for $contract"
            datacontract lint "$contract"
          done

      - name: Check Schema Evolution Compatibility
        env:
          SCHEMA_REGISTRY_URL: ${{ secrets.PROD_SCHEMA_REGISTRY_URL }}
          SCHEMA_REGISTRY_USER: ${{ secrets.PROD_SCHEMA_REGISTRY_USER }}
          SCHEMA_REGISTRY_PASSWORD: ${{ secrets.PROD_SCHEMA_REGISTRY_PASSWORD }}
        run: |
          python scripts/validate_registry_compatibility.py \
            --contracts-dir contracts/ \
            --compatibility-mode FULL
```

Here is the supporting production validation script referenced above:

```python
#!/usr/bin/env python3
"""
scripts/validate_registry_compatibility.py
Validates candidate Avro schemas extracted from contracts against a production Confluent Schema Registry.
"""
import os
import sys
import json
import argparse
import glob
import yaml
import requests
from requests.auth import HTTPBasicAuth

def check_compatibility(registry_url, subject, schema_str, auth):
    url = f"{registry_url}/compatibility/subjects/{subject}/versions/latest"
    headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    payload = json.dumps({"schema": schema_str})
    
    response = requests.post(url, headers=headers, data=payload, auth=auth, timeout=10)
    
    if response.status_code == 404:
        print(f"[NEW SUBJECT] Subject '{subject}' does not exist. Initial version will be registered.")
        return True
    
    if response.status_code != 200:
        print(f"[ERROR] Registry returned status {response.status_code}: {response.text}")
        return False
        
    result = response.json()
    return result.get("is_compatible", False)

def main():
    parser = argparse.ArgumentParser(description="Enforce schema compatibility against Schema Registry.")
    parser.add_argument("--contracts-dir", required=True, help="Path to data contracts folder")
    parser.add_argument("--compatibility-mode", default="FULL", help="Target mode: FULL, BACKWARD, FORWARD")
    args = parser.parse_args()

    registry_url = os.environ.get("SCHEMA_REGISTRY_URL")
    user = os.environ.get("SCHEMA_REGISTRY_USER")
    password = os.environ.get("SCHEMA_REGISTRY_PASSWORD")
    
    if not registry_url:
        print("[CRITICAL] SCHEMA_REGISTRY_URL environment variable is missing.")
        sys.exit(1)

    auth = HTTPBasicAuth(user, password) if user and password else None
    contract_files = glob.glob(os.path.join(args.contracts_dir, "**/*.contract.yaml"), recursive=True)
    
    failures = 0
    for contract_file in contract_files:
        with open(contract_file, "r") as f:
            data = yaml.safe_load(f)
            
        subject = data.get("infrastructure", {}).get("kafka", {}).get("serialization", {}).get("subject")
        if not subject:
            continue
            
        # Extract native schema portion
        schema_dict = {
            "type": data["schema"]["type"],
            "name": data["schema"]["name"],
            "namespace": data["schema"]["namespace"],
            "fields": data["schema"]["fields"]
        }
        schema_json = json.dumps(schema_dict)
        
        print(f"[CHECKING] Subject: {subject} from {contract_file}")
        is_compat = check_compatibility(registry_url, subject, schema_json, auth)
        
        if not is_compat:
            print(f"[REJECTED] Incompatible change detected for contract: {contract_file} against {subject}")
            failures += 1
        else:
            print(f"[PASSED] Schema compatible for: {subject}")

    if failures > 0:
        print(f"[FAILED] {failures} schema(s) broke evolution compatibility rules.")
        sys.exit(1)

    print("[SUCCESS] All schemas passed compatibility checks.")
    sys.exit(0)

if __name__ == "__main__":
    main()
```

### Layer 2: CDC Transactional Outbox Pattern

To prevent invalid formats from persisting in write-ahead logs, the transactional application implements a guaranteed outbox model containing an explicit contract identifier and payload validation:

```sql
-- PostgreSQL Transactional Outbox Table Schema
CREATE TABLE event_outbox (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(128) NOT NULL,
    aggregate_id VARCHAR(128) NOT NULL,
    contract_urn VARCHAR(256) NOT NULL,
    contract_version VARCHAR(32) NOT NULL,
    payload JSONB NOT NULL,
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP WITH TIME ZONE NULL
);

CREATE INDEX idx_outbox_unprocessed ON event_outbox(created_at) WHERE processed_at IS NULL;

-- Business Transaction with Embedded Contract Attestation
CREATE OR REPLACE FUNCTION record_completed_order(
    p_order_id UUID,
    p_customer_id UUID,
    p_net_amount NUMERIC(18,4),
    p_tax_amount NUMERIC(18,4),
    p_currency VARCHAR(3),
    p_line_items JSONB
) RETURNS VOID AS $$
DECLARE
    v_payload JSONB;
BEGIN
    -- 1. Mutate Local Relational State
    INSERT INTO orders (id, customer_id, status, total_amount, updated_at)
    VALUES (p_order_id, p_customer_id, 'COMPLETED', (p_net_amount + p_tax_amount), CURRENT_TIMESTAMP);

    -- 2. Build Contract Compliant Payload
    v_payload := jsonb_build_object(
        'order_id', p_order_id,
        'customer_id', p_customer_id,
        'order_status', 'COMPLETED',
        'currency_code', p_currency,
        'net_amount', p_net_amount,
        'tax_amount', p_tax_amount,
        'completed_at', clock_timestamp(),
        'line_items', p_line_items
    );

    -- 3. Validate Constraint Logic Within Database Transaction
    IF (p_net_amount <= 0) THEN
        RAISE EXCEPTION 'Constraint check failed: net_amount must be greater than zero.';
    END IF;

    -- 4. Insert into Outbox for CDC Capture
    INSERT INTO event_outbox (
        aggregate_type,
        aggregate_id,
        contract_urn,
        contract_version,
        payload
    ) VALUES (
        'Order',
        p_order_id::text,
        'urn:datacontract:checkout:orders_completed',
        '2.0.0',
        v_payload
    );
END;
$$ LANGUAGE plpgsql;
```

### Layer 3: Broker Interceptor and Serialization Guard

The producer must use the Confluent Kafka Avro Serializer configured with strict registration controls. The client will refuse to publish if the schema is unregistered or incompatible.

```properties
# Producer Configuration (producer.properties)
bootstrap.servers=prod-kafka-us-east-1.company.internal:9092
client.id=checkout-order-producer

# Serializer Declarations
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer

# Strict Schema Registry Controls
schema.registry.url=https://schema-registry.prod.company.internal
auto.register.schemas=false
use.latest.version=true
normalize.schemas=true

# Idempotency and Durability Settings
acks=all
enable.idempotence=true
max.in.flight.requests.per.connection=5
retries=2147483647
```

### Layer 4: Lakehouse Ingestion & dbt Run-Time Circuit Breakers

When data reaches the analytical boundary, run-time SQL circuit breakers prevent processing uncontracted schema drifts or malformed values.

```sql
-- dbt Model: models/staging/checkout/stg_checkout__orders_completed.sql
{{ 
  config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge',
    on_schema_change='fail',
    tblproperties={
      'write.format.default': 'parquet',
      'format-version': '2',
      'write.merge.isolation-level': 'serializable'
    }
  ) 
}}

WITH source_data AS (
    SELECT * 
    FROM {{ source('raw_checkout', 'orders_completed_v2') }}
    {% if is_incremental() %}
      WHERE completed_at > (SELECT MAX(completed_at) FROM {{ this }})
    {% endif %}
),

validated_data AS (
    SELECT
        CAST(order_id AS STRING) AS order_id,
        CAST(customer_id AS STRING) AS customer_id,
        CAST(order_status AS STRING) AS order_status,
        CAST(currency_code AS STRING) AS currency_code,
        CAST(net_amount AS DECIMAL(18, 4)) AS net_amount,
        CAST(tax_amount AS DECIMAL(18, 4)) AS tax_amount,
        CAST(completed_at AS TIMESTAMP) AS completed_at,
        line_items
    FROM source_data
)

SELECT * FROM validated_data
```

```yaml
# dbt Model Contract: models/staging/checkout/stg_checkout__orders_completed.yml
version: 2

models:
  - name: stg_checkout__orders_completed
    description: "Orders completed table strictly enforced by enterprise contract."
    config:
      contract:
        enforced: true
    columns:
      - name: order_id
        data_type: string
        constraints:
          - type: not_null
          - type: unique
        tests:
          - unique
          - not_null

      - name: customer_id
        data_type: string

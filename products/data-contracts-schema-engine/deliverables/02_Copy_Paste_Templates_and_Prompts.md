# Module 2: Ready-to-Use Templates, Prompts & Configurations

---

## 1. Open Data Contract Standard (ODCS v3.0.0) Master Templates

### 1.1 Core Transactional Lakehouse Contract: `orders_completed`
This contract enforces strict column typing, zero-regression nullability, business SLAs, and column-level masking rules for transactional checkout payloads deployed to Apache Iceberg, Delta Lake, or Snowflake.

```yaml
version: 3.0.0
kind: DataContract
id: urn:datacontract:checkout:orders_completed
name: orders_completed
status: active
domain: checkout
dataset:
  system: iceberg
  catalog: prod_data_catalog
  database: sales
  table: orders_completed
  type: table

lifecycle:
  status: production
  migration_period_days: 30
  deprecation_date: null

owner:
  team: checkout-platform
  channel: "#team-checkout-eng"
  contact: checkout-eng-leads@internal.enterprise.io
  escalation_policy: https://pagerduty.internal/services/PCHECKOUT

servicelevels:
  freshness:
    max_delay: 15m
    cron: "*/15 * * * *"
    timestamp_field: order_processed_timestamp
  frequency: streaming
  retention:
    period: 7y
  availability:
    uptime: 99.99%

schema:
  - name: order_id
    type: string
    required: true
    unique: true
    description: "UUIDv4 transaction ID emitted directly by checkout gateway."
    business_logic: "Generated upon stripe charge initiation."
    tests:
      - rule: not_null
      - rule: unique
      - rule: pattern
        pattern: "^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"

  - name: customer_id
    type: string
    required: true
    unique: false
    description: "Upstream internal Identity platform UUID."
    classification: pii
    tests:
      - rule: not_null

  - name: customer_email
    type: string
    required: true
    unique: false
    description: "Primary buyer email address."
    classification: pii
    masking:
      strategy: sha256
      exempt_roles:
        - "compliance_audit_role"
        - "fraud_investigation_lead"
    tests:
      - rule: not_null
      - rule: pattern
        pattern: "^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\\.[a-zA-Z0-9-.]+$"

  - name: order_status
    type: string
    required: true
    unique: false
    description: "State-machine status for the finalized checkout session."
    tests:
      - rule: not_null
      - rule: values
        allowed_values: ["SETTLED", "PENDING_CAPTURE", "CHARGEBACK_HOLD"]

  - name: gross_amount_cents
    type: long
    required: true
    unique: false
    description: "Gross value of the purchase before discounts/taxes, stored in minor units (cents)."
    tests:
      - rule: not_null
      - rule: min
        value: 1
      - rule: max
        value: 100000000

  - name: discount_amount_cents
    type: long
    required: true
    unique: false
    description: "Calculated discount applied to checkout, in minor units (cents)."
    tests:
      - rule: not_null
      - rule: min
        value: 0

  - name: net_amount_cents
    type: long
    required: true
    unique: false
    description: "Net settlement value after discounts and adjustments."
    business_logic: "gross_amount_cents - discount_amount_cents"
    tests:
      - rule: not_null
      - rule: expression
        sql: "net_amount_cents = (gross_amount_cents - discount_amount_cents)"

  - name: currency_code
    type: string
    required: true
    unique: false
    description: "Three-letter ISO-4217 standard currency code."
    tests:
      - rule: not_null
      - rule: values
        allowed_values: ["USD", "CAD", "EUR", "GBP", "AUD"]

  - name: line_items
    type: array
    required: true
    unique: false
    description: "Nested collection of physical and digital items included in order."
    items:
      type: object
      required: true
      schema:
        - name: sku
          type: string
          required: true
          unique: false
          tests:
            - rule: not_null
        - name: quantity
          type: integer
          required: true
          unique: false
          tests:
            - rule: min
              value: 1
        - name: unit_price_cents
          type: long
          required: true
          unique: false
          tests:
            - rule: min
              value: 0

  - name: order_processed_timestamp
    type: timestamp_tz
    required: true
    unique: false
    description: "ISO-8601 UTC timestamp tracking exact backend ledger write time."
    tests:
      - rule: not_null
      - rule: max_relative_delay
        interval_minutes: 30

quality:
  engine: great_expectations
  suites:
    - name: checks_hourly_financial_integrity
      schedule: "0 * * * *"
      assertions:
        - name: prevent_excessive_refunds
          type: expect_table_row_count_to_be_between
          kwargs:
            min_value: 100
            max_value: 2000000
        - name: column_pair_gross_net_correlation
          type: expect_column_pair_values_a_to_be_greater_than_b
          kwargs:
            column_A: gross_amount_cents
            column_B: net_amount_cents
            or_equal: true
```

---

### 1.2 High-Throughput Streaming Event Contract: `clickstream_beacon`
Contract covering real-time telemetry pipelines entering Apache Kafka or Redpanda before persistence into streaming storage engines.

```yaml
version: 3.0.0
kind: DataContract
id: urn:datacontract:telemetry:clickstream_beacon
name: clickstream_beacon
status: active
domain: user_experience
dataset:
  system: kafka
  topic: prod.telemetry.events.v1
  cluster: production-us-east-1
  format: protobuf
  schema_registry: https://schema-registry.internal.enterprise.io

lifecycle:
  status: production
  migration_period_days: 60
  deprecation_date: null

owner:
  team: web-analytics
  channel: "#help-web-analytics"
  contact: data-collection@internal.enterprise.io
  escalation_policy: https://pagerduty.internal/services/PTELEMETRY

servicelevels:
  freshness:
    max_delay: 2s
  frequency: real_time
  retention:
    period: 14d
  availability:
    uptime: 99.999%

schema:
  - name: beacon_id
    type: string
    required: true
    unique: true
    description: "Client-side assigned UUID to deduplicate events at the ingestion tier."
    tests:
      - rule: not_null

  - name: event_name
    type: string
    required: true
    description: "Action type captured on the browser/mobile client."
    tests:
      - rule: not_null
      - rule: values
        allowed_values:
          - "PAGE_VIEW"
          - "BUTTON_CLICK"
          - "MODAL_DISMISS"
          - "CHECKOUT_INITIATED"
          - "SEARCH_QUERY"

  - name: session_id
    type: string
    required: true
    description: "Ephemeral user session identifier."
    tests:
      - rule: not_null

  - name: anonymous_id
    type: string
    required: true
    description: "First-party cookie identifier assigned to unrecognized visitors."
    tests:
      - rule: not_null

  - name: context
    type: object
    required: true
    description: "Device, user-agent, and runtime application attributes."
    schema:
      - name: user_agent
        type: string
        required: true
      - name: screen_resolution
        type: string
        required: false
      - name: client_ip
        type: string
        required: true
        classification: pii
        masking:
          strategy: truncate_subnet
      - name: library_version
        type: string
        required: true

  - name: payload_json
    type: string
    required: true
    description: "Stringified JSON envelope containing strictly scoped payload."

  - name: client_timestamp_utc
    type: timestamp_tz
    required: true
    description: "Client machine time event fired."

  - name: ingestion_timestamp_utc
    type: timestamp_tz
    required: true
    description: "Kafka edge ingress broker receipt timestamp."

quality:
  engine: custom_streaming
  rules:
    - name: prevent_future_dated_events
      type: expression
      sql: "client_timestamp_utc <= CURRENT_TIMESTAMP + INTERVAL '5' MINUTE"
    - name: check_payload_json_well_formed
      type: json_parseable
      column: payload_json
```

---

### 1.3 dbt Dimensional Model Contract: `dim_customers`
Contract enforcing strict SQL-level compilation schemas and upstream dbt Mesh constraints across team boundaries.

```yaml
version: 3.0.0
kind: DataContract
id: urn:datacontract:analytics:dim_customers
name: dim_customers
status: active
domain: core_analytics
dataset:
  system: snowflake
  database: ANALYTICS_PROD
  schema: CORE
  table: DIM_CUSTOMERS
  type: table

dbt_model_reference:
  model_name: dim_customers
  access: public
  contract_enforced: true

owner:
  team: analytics-core
  channel: "#analytics-modeling"
  contact: bi-core@internal.enterprise.io

servicelevels:
  freshness:
    max_delay: 2h
    cron: "0 */2 * * *"
  availability:
    uptime: 99.95%

schema:
  - name: customer_key
    type: integer
    required: true
    unique: true
    description: "Deterministic surrogate key generated via MD5 hashing upstream identity keys."
    tests:
      - rule: not_null
      - rule: unique

  - name: customer_id
    type: string
    required: true
    unique: true
    description: "Natural key from production user database."
    tests:
      - rule: not_null

  - name: customer_lifecycle_tier
    type: string
    required: true
    description: "Classification segment derived from historical spending profiles."
    tests:
      - rule: not_null
      - rule: values
        allowed_values: ["TIER_1_ENTERPRISE", "TIER_2_MID_MARKET", "TIER_3_SMB", "SELF_SERVE"]

  - name: is_opted_in_marketing
    type: boolean
    required: true
    description: "Flag noting if customer allowed outbound promotional outreach under GDPR."
    tests:
      - rule: not_null

  - name: lifetime_spend_cents
    type: long
    required: true
    description: "Aggregated gross spend over customer tenure."
    tests:
      - rule: not_null
      - rule: min
        value: 0

  - name: first_order_at
    type: timestamp_tz
    required: false
    description: "Timestamp of initial order settlement. Nullable for signups with zero spend."

  - name: latest_order_at
    type: timestamp_tz
    required: false
    description: "Timestamp of most recent transaction."

  - name: effective_start_date
    type: date
    required: true
    description: "SCD Type 2 interval validity start."
    tests:
      - rule: not_null

  - name: effective_end_date
    type: date
    required: false
    description: "SCD Type 2 interval validity end (null denotes currently active state)."

  - name: is_active_record
    type: boolean
    required: true
    description: "Flag indicating current valid record for queries joining without date bounds."
    tests:
      - rule: not_null
```

---

## 2. Schema Definitions & Serialization Equivalents

### 2.1 JSON Schema (Draft 2020-12): Strict Ingestion Validator
This production JSON schema explicitly enforces `unevaluatedProperties: false` to detect uncontracted payload drift at the API gateway layer.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://specs.internal.enterprise.io/schemas/checkout/orders_completed.v1.json",
  "title": "OrdersCompletedEvent",
  "description": "Validation target for Checkout gateway payloads before message bus ingestion.",
  "type": "object",
  "unevaluatedProperties": false,
  "required": [
    "order_id",
    "customer_id",
    "customer_email",
    "order_status",
    "gross_amount_cents",
    "discount_amount_cents",
    "net_amount_cents",
    "currency_code",
    "line_items",
    "order_processed_timestamp"
  ],
  "properties": {
    "order_id": {
      "type": "string",
      "format": "uuid"
    },
    "customer_id": {
      "type": "string",
      "minLength": 8,
      "maxLength": 64
    },
    "customer_email": {
      "type": "string",
      "format": "email"
    },
    "order_status": {
      "type": "string",
      "enum": [
        "SETTLED",
        "PENDING_CAPTURE",
        "CHARGEBACK_HOLD"
      ]
    },
    "gross_amount_cents": {
      "type": "integer",
      "minimum": 1,
      "maximum": 100000000
    },
    "discount_amount_cents": {
      "type": "integer",
      "minimum": 0
    },
    "net_amount_cents": {
      "type": "integer",
      "minimum": 0
    },
    "currency_code": {
      "type": "string",
      "pattern": "^[A-Z]{3}$"
    },
    "line_items": {
      "type": "array",
      "minItems": 1,
      "items": {
        "type": "object",
        "unevaluatedProperties": false,
        "required": [
          "sku",
          "quantity",
          "unit_price_cents"
        ],
        "properties": {
          "sku": {
            "type": "string",
            "minLength": 3,
            "maxLength": 50
          },
          "quantity": {
            "type": "integer",
            "minimum": 1
          },
          "unit_price_cents": {
            "type": "integer",
            "minimum": 0
          }
        }
      }
    },
    "order_processed_timestamp": {
      "type": "string",
      "format": "date-time"
    }
  }
}
```

---

### 2.2 Google Protocol Buffers (v3): Wire-Level Compact Event
Enforces backward-compatibility guarantees using field indexes and reserved tag boundaries to guarantee deserialization stability across polyglot microservices.

```protobuf
syntax = "proto3";

package enterprise.checkout.v1;

import "google/protobuf/timestamp.proto";

option go_package = "github.com/enterprise/gen/go/checkout/v1;checkoutv1";
option java_multiple_files = true;
option java_package = "com.enterprise.checkout.v1";

enum OrderStatus {
  ORDER_STATUS_UNSPECIFIED = 0;
  ORDER_STATUS_SETTLED = 1;
  ORDER_STATUS_PENDING_CAPTURE = 2;
  ORDER_STATUS_CHARGEBACK_HOLD = 3;
}

message LineItem {
  string sku = 1;
  int32 quantity = 2;
  int64 unit_price_cents = 3;

  // Reserved fields prevent re-allocation hazards on field retirement
  reserved 4 to 10;
  reserved "internal_tax_code";
}

message OrderCompletedEvent {
  string order_id = 1;
  string customer_id = 2;
  string customer_email = 3;
  OrderStatus order_status = 4;
  int64 gross_amount_cents = 5;
  int64 discount_amount_cents = 6;
  int64 net_amount_cents = 7;
  string currency_code = 8;
  repeated LineItem line_items = 9;
  google.protobuf.Timestamp order_processed_timestamp = 10;

  // Safely reserve indexes for fields dropped during major schema refactors
  reserved 11 to 20;
  reserved "ip_address", "billing_session_token";
}
```

---

### 2.3 Apache Avro (1.11+) Schema Specification
Standard serialization contract for Confluent Schema Registry implementations, leveraging logical typing for nanosecond-resolution analytical timestamps.

```json
{
  "type": "record",
  "name": "OrderCompletedEvent",
  "namespace": "com.enterprise.checkout.events",
  "doc": "Contract representation of finalized consumer transactions.",
  "fields": [
    {
      "name": "order_id",
      "type": {
        "type": "string",
        "logicalType": "uuid"
      },
      "doc": "Unique order identifier."
    },
    {
      "name": "customer_id",
      "type": "string",
      "doc": "Foreign key pointing to enterprise customer identity."
    },
    {
      "name": "customer_email",
      "type": "string",
      "doc": "Validated primary checkout email address."
    },
    {
      "name": "order_status",
      "type": {
        "type": "enum",
        "name": "AvroOrderStatus",
        "symbols": ["SETTLED", "PENDING_CAPTURE", "CHARGEBACK_HOLD"]
      },
      "doc": "Processing state of order."
    },
    {
      "name": "gross_amount_cents",
      "type": "long",
      "doc": "Gross transaction total prior to deductions."
    },
    {
      "name": "discount_amount_cents",
      "type": "long",
      "default": 0,
      "doc": "Total price deductions applied."
    },
    {
      "name": "net_amount_cents",
      "type": "long",
      "doc": "Calculated total settled by acquiring bank."
    },
    {
      "name": "currency_code",
      "type": "string",
      "doc": "ISO 4217 currency identifier."
    },
    {
      "name": "line_items",
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "AvroLineItem",
          "fields": [
            { "name": "sku", "type": "string" },
            { "name": "quantity", "type": "int" },
            { "name": "unit_price_cents", "type": "long" }
          ]
        }
      },
      "doc": "Array of products in this transaction."
    },
    {
      "name": "order_processed_timestamp",
      "type": {
        "type": "long",
        "logicalType": "timestamp-micros"
      },
      "doc": "Microsecond precision epoch timestamp of commit."
    }
  ]
}
```

---

## 3. CI/CD Enforcement & Breaking Change Blockers

### 3.1 GitHub Actions Workflow: Automated Contract Breaking Change Blocker
Saves to `.github/workflows/data_contract_enforcement.yml`. Blocks Pull Requests if schema edits violate backward compatibility, changes field nullability, or mutates standard ODCS metadata.

```yaml
name: "Data Contract Compatibility Enforcement"

on:
  pull_request:
    paths:
      - "contracts/**"
      - "proto/**"
      - "models/**"

permissions:
  contents: read
  pull-requests: write

jobs:
  validate-contracts:
    name: "Evaluate Breaking Contract Changes"
    runs-on: ubuntu-latest
    steps:
      - name: "Checkout Base (Target Branch)"
        uses: actions/checkout@v4
        with:
          ref: ${{ github.base_ref }}
          path: "base-repo"

      - name: "Checkout Head (Feature Branch)"
        uses: actions/checkout@v4
        with:
          path: "head-repo"

      - name: "Set up Python Environment"
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: "pip"

      - name: "Install Linting & Validation Dependencies"
        run: |
          python -m pip install --upgrade pip
          pip install datacontract-cli jsonschema deepdiff pyyaml

      - name: "Validate ODCS Syntax (Head Branch)"
        run: |
          cd head-repo
          for contract in $(find contracts -name "*.yaml" -o -name "*.yml"); do
            echo "Linting syntax for: $contract"
            datacontract lint "$contract"
          done

      - name: "Run Breaking Change Detection Engine"
        id: diff-engine
        run: |
          python - << 'EOF'
          import sys
          import os
          import yaml
          from deepdiff import DeepDiff

          base_dir = "base-repo/contracts"
          head_dir = "head-repo/contracts"
          breaking_errors = []

          for root, _, files in os.walk(head_dir):
              for file in files:
                  if not (file.endswith(".yaml") or file.endswith(".yml")):
                      continue
                  head_path = os.path.join(root, file)
                  rel_path = os.path.relpath(head_path, head_dir)
                  base_path = os.path.join(base_dir, rel_path)

                  if not os.path.exists(base_path):
                      print(f"INFO: New contract detected at {rel_path}. Allowed.")
                      continue

                  with open(base_path, 'r') as b_file, open(head_path, 'r') as h_file:
                      base_data = yaml.safe_load(b_file)
                      head_data = yaml.safe_load(h_file)

                  base_fields = {item['name']: item for item in base_data.get('schema', [])}
                  head_fields = {item['name']: item for item in head_data.get('schema', [])}

                  # 1. Detect Deleted Fields
                  deleted_fields = set(base_fields.keys()) - set(head_fields.keys())
                  if deleted_fields:
                      breaking_errors.append(f"[{rel_path}] Breaking Change: Dropped fields: {deleted_fields}")

                  # 2. Detect Type Modifications and Tightened Nullability
                  for field_name, base_prop in base_fields.items():
                      if field_name in head_fields:
                          head_prop = head_fields[field_name]
                          
                          # Type change verification
                          if base_prop.get('type') != head_prop.get('type'):
                              breaking_errors.append(
                                  f"[{rel_path}] Type Mutation: Field '{field_name}' changed from {base_prop.get('type')} to {head_prop.get('type')}"
                              )
                          
                          # Nullability tightening (required: false -> true)
                          if not base_prop.get('required', False) and head_prop.get('required', False):
                              breaking_errors.append(
                                  f"[{rel_path}] Nullability Violation: Field '{field_name}' transitioned from Optional to Required."
                              )

          if breaking_errors:
              print("\n".join(breaking_errors))
              with open("breaking_violations.txt", "w") as out:
                  out.write("\n".join(breaking_errors))
              sys.exit(1)
          else:
              print("No breaking contract changes detected.")
          EOF

      - name: "Run Protobuf Buf Breaking Change Suite"
        uses: bufbuild/buf-setup-action@v1
        with:
          github_token: ${{ secrets.GITHUB_TOKEN }}
        if: hashFiles('head-repo/proto/**') != ''

      - name: "Execute Buf Compatibility Linter"
        if: hashFiles('head-repo/proto/**') != ''
        run: |
          cd head-repo
          buf lint proto
          buf breaking proto --against "../base-repo/proto"

      - name: "Post Failure Diagnostic to PR"
        if: failure()
        uses: actions/github-script@v7
        with:
          script: |
            let details = "Contract validation encountered critical breaking changes or syntax violations.";
            const fs = require('fs');
            if (fs.existsSync('breaking_violations.txt')) {
              details = fs.readFileSync('breaking_violations.txt', 'utf8');
            }
            github.rest.issues.createComment({
              issue_number: context.issue.number,
              owner: context.repo.owner,
              repo: context.repo.repo,
              body: `### ❌ Data Contract Breaking Changes Detected\n\n\`\`\`text\n${details}\n\`\`\`\n\nMerge blocked. Please execute an RFC process or increment target version according to the evolution policy.`
            });
```

---

### 3.2 Local Pre-Commit Hook Configuration
Saves to `.pre-commit-config.yaml` to enforce strict schema governance locally on developer machines before commits reach the remote origin.

```yaml
repos:
  - repo: https://github.com/pre-commit/pre-commit-hooks
    rev: v4.6.0
    hooks:
      - id: check-yaml
        files: ^contracts/
      - id: check-json
        files: ^schemas/
      - id: end-of-file-fixer
      - id: trailing-whitespace

  - repo: https://github.com/python-jsonschema/check-jsonschema
    rev: 0.28.1
    hooks:
      - id: check-jsonschema
        name: "Validate Local JSON Schemas"
        files: ^schemas/.*\.json$
        args: ["--check-metaschema"]

  - repo: https://github.com/bufbuild/buf
    rev: v1.30.0
    hooks:
      - id: buf-lint
        args: ["proto"]
      - id: buf-format
        args: ["-w", "proto"]

  - repo: local
    hooks:
      - id: lint-odcs-contracts
        name: "ODCS Local Contract Validation"
        entry: datacontract lint
        language: python
        additional_dependencies: ["datacontract-cli==0.10.7"]
        files: ^contracts/.*\.ya?ml$
        pass_filenames: true

      - id: block-raw-column-drops
        name: "Check dbt Raw Column Dropping"
        entry: python -c "import sys, re; files=sys.argv[1:]; violations=[f for f in files if re.search(r'--\s*drop-contract-field', open(f).read())]; sys.exit(1 if violations else 0)"
        language: python
        files: ^models/.*\.sql$
```

---

## 4. Great Expectations Contract Test Suite Generation

### 4.1 Automated Expectation Suite Generator: `generate_ge_contract_suite.py`
This CLI parses an ODCS v3.0 YAML specification and converts all fields, regular expressions, data ranges, and integrity constraints into an automated, executable Great Expectations Python validation suite.

```python
#!/usr/bin/env python3
"""
Production ODCS to Great Expectations Suite Compiler.
Compiles Open Data Contract Standard v3 contracts into runnable validation suites.
"""

import sys
import yaml
import json
from pathlib import Path
from typing import Dict, Any, List


class ContractToGESuiteCompiler:
    def __init__(self, contract_path: str):
        self.contract_path = Path(contract_path)
        if not self.contract_path.exists():
            raise FileNotFoundError(f"Contract not found: {contract_path}")
        
        with open(self.contract_path, "r") as stream:
            self.contract: Dict[str, Any] = yaml.safe_load(stream)
            
        self.dataset_id = self.contract.get("id", "unnamed_contract")
        self.expectations: List[Dict[str, Any]] = []

    def _map_datatype(

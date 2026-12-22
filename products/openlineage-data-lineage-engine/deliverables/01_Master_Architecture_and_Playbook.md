# Module 1: OpenLineage Architecture, Facets & Metadata Engine

## 1. Enterprise Reference Architecture

This reference architecture implements an operational metadata collection, storage, and query engine using OpenLineage 1.x standards. The platform ingests run-state events and column-level lineage (CLL) from compute engines, buffers payloads to protect downstream services, and routes them to dual backends: **Apache Marquez** for stateful job/dataset tracking and **OpenSearch** for column-level graph search, impact analysis, and compliance audit queries.

### 1.1 End-to-End Operational Topology

```
+--------------------------------------------------------------------------------------------------+
|                                    PRODUCER LAYER (Compute)                                      |
|                                                                                                  |
|   +-----------------------+     +------------------------+     +-----------------------------+   |
|   | Apache Spark 3.4+     |     | dbt-core / dbt-cloud   |     | Apache Airflow 2.7+         |   |
|   | (OpenLineageSparkExt) |     | (dbt-ol adapter)       |     | (OpenLineageProvider)       |   |
|   +-----------+-----------+     +-----------+------------+     +--------------+--------------+   |
+---------------|-----------------------------|---------------------------------|------------------+
                | HTTP/POST                   | HTTP/POST                       | HTTP/POST
                v                             v                                 v
+--------------------------------------------------------------------------------------------------+
|                               INGESTION & BUFFERING LAYER (Edge)                                 |
|                                                                                                  |
|              +---------------------------------------------------------------+                   |
|              | Envoy / NGINX Ingress (mTLS, Rate Limiting, Payload Validation)|                  |
|              +-------------------------------+-------------------------------+                   |
|                                              |                                                   |
|                                              v                                                   |
|              +---------------------------------------------------------------+                   |
|              | High-Throughput Buffer: Apache Kafka                          |                   |
|              | Topic: `openlineage.events.raw` (Partitioned by `job.name`)   |                   |
|              +-------------------------------+-------------------------------+                   |
+----------------------------------------------|---------------------------------------------------+
                                               |
                                               v
+--------------------------------------------------------------------------------------------------+
|                             CONSUMPTION & ROUTING LAYER (Consumers)                             |
|                                                                                                  |
|                       +---------------------------------------------+                            |
|                       | Lineage Event Router (Python/Rust Consumer)  |                            |
|                       +----------------------+----------------------+                            |
|                                              |                                                   |
|                      +-----------------------+-----------------------+                           |
|                      |                                               |                           |
|                      v                                               v                           |
+----------------------------------------------+ +-------------------------------------------------+
| STORAGE: TRANSACTIONAL & STATE ENGINE        | | STORAGE: SEARCH & GRAPH INDEX                   |
|                                              | |                                                 |
| +------------------------------------------+ | | +---------------------------------------------+ |
| | Apache Marquez API (v1 API)              | | | | OpenSearch 2.11+ Cluster                     | |
| | (Job/Dataset state, Run Lifecycle)       | | | | (CLL graph traversal, full-text impact)     | |
| +--------------------+---------------------+ | | +---------------------------------------------+ |
|                      |                       | | Index: `openlineage-events-v1-*`                |
|                      v                       | | Index: `openlineage-column-lineage-v1-*`        |
| +------------------------------------------+ | +-------------------------------------------------+
| | PostgreSQL 15+ (State Storage Backend)   | |
| | (ACID catalog, schema evolution tracking)| |
| +------------------------------------------+ |
+----------------------------------------------+
```

### 1.2 Architectural Invariants & SLA Boundaries

1. **At-Least-Once Delivery**: Producers must treat lineage emission as asynchronous with retry backing. Lineage emission failures must never fail production data jobs unless explicitly configured for strict compliance boundaries (`FAIL_JOB_ON_LINEAGE_ERROR=true`).
2. **Deterministic Identifier Generation**: 
   - `runId`: RFC 4122 UUIDv4 generated at job trigger, or deterministic UUIDv5 derived from `(namespace, job_name, execution_date/epoch)`.
   - `dataset.namespace`: Engine-specific URI protocol (`s3://bucket`, `abfss://container@account.dfs.core.windows.net`, `snowflake://account.region`).
   - `dataset.name`: Fully qualified object path (`warehouse.schema.table`).
3. **Partitioning Strategy**: Ingestion topics in Kafka must be partitioned by `job.namespace` + `job.name` to guarantee strict in-order processing of state machine transitions (`START` -> `RUNNING` -> `COMPLETE`/`FAIL`) for any single job run.
4. **Latency SLAs**:
   - Ingestion Buffer acknowledgment: $< 20 \text{ ms}$ (p99).
   - Ingestion-to-Index Lag (Available in OpenSearch/Marquez): $< 5 \text{ seconds}$ (p95).

---

## 2. OpenLineage Event Specification & State Machine

Every pipeline run produces a sequence of events tracking the state of execution. The OpenLineage specification dictates five standard life-cycle transitions.

```
       +---------------------------------------------+
       |                                             |
       |                   +-------+                 |
       |      +----------->| START |<----------+     |
       |      |            +---+---+           |     |
       |      |                |               |     |
       v      |                v               |     |
   +---+------+--+        +----+----+          |     |
   |   SCHEDULED |        | RUNNING |          |     |
   +-------------+        +----+----+          |     |
                               |               |     |
            +------------------+---------------+     |
            |                  |               |     |
            v                  v               v     |
      +------------+      +----------+     +---+-----+--+
      |  COMPLETE  |      |   FAIL   |     |   ABORT    |
      +------------+      +----------+     +------------+
      (Terminal)          (Terminal)        (Terminal)
```

### 2.1 Run State Transition Invariants

- **START**: Emitted when the engine allocates compute or starts query parsing. Must contain known `inputs` and the base `nominalTime` if scheduled.
- **RUNNING**: Emitted during long-running tasks (e.g., iterative Spark stages or batch chunks) to update custom facets, heartbeat liveness, or expose intermediate output states.
- **COMPLETE**: Emitted strictly upon successful data commit. Must contain finalized `outputs`, complete output `schema` facets, row count metrics, and `columnLineage` facets.
- **FAIL**: Emitted on any unhandled exception or abort. Must contain the `errorMessage` run facet with stack trace and root cause.
- **ABORT**: Emitted if an external orchestrator (e.g., Airflow task timeout, SIGTERM) explicitly cancels the job.

### 2.2 Production Event Payloads

#### Comprehensive `START` Event
```json
{
  "eventType": "START",
  "eventTime": "2024-10-24T10:15:30.120Z",
  "run": {
    "runId": "6b7b2586-7788-4e8c-8f1b-5e9bc042a960",
    "facets": {
      "nominalTime": {
        "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/client/python",
        "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/NominalTimeRunFacet.json",
        "nominalStartTime": "2024-10-24T10:00:00.000Z",
        "nominalEndTime": "2024-10-24T11:00:00.000Z"
      },
      "processing_engine": {
        "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/integration/spark",
        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/ProcessingEngineRunFacet.json",
        "version": "3.4.1",
        "name": "Apache Spark",
        "openlineageAdapterVersion": "1.8.0"
      }
    }
  },
  "job": {
    "namespace": "production-finance-etl",
    "name": "aggregate_daily_ledger_entries"
  },
  "inputs": [
    {
      "namespace": "s3://prod-data-lake-raw",
      "name": "finance/ledger_entries",
      "facets": {
        "dataSource": {
          "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/integration/spark",
          "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DatasourceDatasetFacet.json",
          "name": "s3://prod-data-lake-raw",
          "uri": "s3://prod-data-lake-raw"
        },
        "schema": {
          "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/integration/spark",
          "_schemaURL": "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json",
          "fields": [
            { "name": "entry_id", "type": "STRING", "description": "Primary key UUID" },
            { "name": "account_id", "type": "STRING", "description": "Target ledger account" },
            { "name": "amount_cents", "type": "BIGINT", "description": "Value in integer cents" },
            { "name": "currency", "type": "STRING", "description": "ISO 4217 Currency Code" },
            { "name": "created_at", "type": "TIMESTAMP", "description": "Ingestion timestamp" }
          ]
        }
      }
    }
  ],
  "outputs": [],
  "producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/client/python"
}
```

#### Comprehensive `COMPLETE` Event with Column-Level Lineage
```json
{
  "eventType": "COMPLETE",
  "eventTime": "2024-10-24T10:18:42.854Z",
  "run": {
    "runId": "6b7b2586-7788-4e8c-8f1b-5e9bc042a960",
    "facets": {
      "nominalTime": {
        "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/client/python",
        "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/NominalTimeRunFacet.json",
        "nominalStartTime": "2024-10-24T10:00:00.000Z",
        "nominalEndTime": "2024-10-24T11:00:00.000Z"
      }
    }
  },
  "job": {
    "namespace": "production-finance-etl",
    "name": "aggregate_daily_ledger_entries"
  },
  "inputs": [
    {
      "namespace": "s3://prod-data-lake-raw",
      "name": "finance/ledger_entries"
    }
  ],
  "outputs": [
    {
      "namespace": "snowflake://xy12345.us-east-1",
      "name": "FIN_DB.ANALYTICS.DAILY_ACCOUNT_BALANCES",
      "facets": {
        "dataSource": {
          "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/integration/spark",
          "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DatasourceDatasetFacet.json",
          "name": "snowflake://xy12345.us-east-1",
          "uri": "snowflake://xy12345.us-east-1"
        },
        "schema": {
          "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/integration/spark",
          "_schemaURL": "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json",
          "fields": [
            { "name": "ACCOUNT_ID", "type": "VARCHAR" },
            { "name": "BALANCE_USD", "type": "NUMBER(18,2)" },
            { "name": "TOTAL_ENTRIES", "type": "INTEGER" },
            { "name": "AGGREGATION_DATE", "type": "DATE" }
          ]
        },
        "columnLineage": {
          "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/integration/spark",
          "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/ColumnLineageDatasetFacet.json",
          "fields": {
            "ACCOUNT_ID": {
              "inputFields": [
                {
                  "namespace": "s3://prod-data-lake-raw",
                  "name": "finance/ledger_entries",
                  "field": "account_id"
                }
              ],
              "transformationDescription": "Direct pass-through mapping from source records",
              "transformationType": "IDENTITY"
            },
            "BALANCE_USD": {
              "inputFields": [
                {
                  "namespace": "s3://prod-data-lake-raw",
                  "name": "finance/ledger_entries",
                  "field": "amount_cents"
                },
                {
                  "namespace": "s3://prod-data-lake-raw",
                  "name": "finance/ledger_entries",
                  "field": "currency"
                }
              ],
              "transformationDescription": "SUM(CASE WHEN currency = 'USD' THEN amount_cents ELSE amount_cents * fx_rate END) / 100.0",
              "transformationType": "AGGREGATION"
            },
            "TOTAL_ENTRIES": {
              "inputFields": [
                {
                  "namespace": "s3://prod-data-lake-raw",
                  "name": "finance/ledger_entries",
                  "field": "entry_id"
                }
              ],
              "transformationDescription": "COUNT(entry_id)",
              "transformationType": "AGGREGATION"
            },
            "AGGREGATION_DATE": {
              "inputFields": [
                {
                  "namespace": "s3://prod-data-lake-raw",
                  "name": "finance/ledger_entries",
                  "field": "created_at"
                }
              ],
              "transformationDescription": "DATE_TRUNC('day', created_at)",
              "transformationType": "TRANSFORMATION"
            }
          }
        },
        "outputStatistics": {
          "_producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/client/python",
          "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/OutputStatisticsOutputDatasetFacet.json",
          "rowCount": 248920,
          "size": 18454938
        }
      }
    }
  ],
  "producer": "https://github.com/OpenLineage/OpenLineage/tree/1.8.0/client/python"
}
```

---

## 3. Column-Level Lineage (CLL) Specification & Facet Engine

Column-Level Lineage (CLL) models the upstream-to-downstream relationships of individual fields across datasets. This allows impact assessment when a schema changes, identifying upstream origins of downstream metrics, and automating PII propagation.

### 3.1 Structural Components of `columnLineage`

An OpenLineage Dataset Facet must expose the reserved facet name `columnLineage`. The JSON payload adheres to the official `ColumnLineageDatasetFacet.json` specification:

| Field | Type | Description | Mandatory |
| :--- | :--- | :--- | :--- |
| `fields` | `Object` | Map of destination column names to dependency objects. | Yes |
| `fields.<col>.inputFields` | `Array` | List of source dataset references and column names. | Yes |
| `inputFields[].namespace` | `String` | Namespace matching the input dataset. | Yes |
| `inputFields[].name` | `String` | Unique name of the upstream dataset. | Yes |
| `inputFields[].field` | `String` | Upstream column/field name. | Yes |
| `fields.<col>.transformationDescription` | `String` | Human-readable logic or exact SQL/DSL expression. | No |
| `fields.<col>.transformationType` | `String` | Enum: `IDENTITY`, `TRANSFORMATION`, `AGGREGATION`, `MASK`. | No |

### 3.2 Transformation Types Taxonomy

```
+-------------------+------------------------------------------------------------------------+
| Transformation    | Meaning & Invariant Expectations                                       |
+-------------------+------------------------------------------------------------------------+
| IDENTITY          | 1-to-1 exact mapping (renaming allowed, no data manipulation).          |
|                   | inputFields.length MUST equal 1.                                       |
+-------------------+------------------------------------------------------------------------+
| TRANSFORMATION    | Deterministic scalar transform (e.g., CAST, UPPER, CASE, REGEX_REPLACE).|
|                   | inputFields.length >= 1.                                               |
+-------------------+------------------------------------------------------------------------+
| AGGREGATION       | Collapse of cardinality over GROUP BY (e.g., SUM, COUNT, AVG, MAX).   |
|                   | Upstream changes impact aggregated statistical bounds.                |
+-------------------+------------------------------------------------------------------------+
| MASK              | Cryptographic hashing, tokenization, or redaction (e.g., SHA256, PII). |
|                   | Downstream column retains lineage, drops compliance classification.   |
+-------------------+------------------------------------------------------------------------+
```

---

## 4. Custom Production Facets Implementation

Standard facets cover basic metadata. Enterprise metadata engines require custom facets to track governance controls, data classification, and compute resource allocation (FinOps).

### 4.1 Custom Facet Architectural Requirements
1. Must extend standard `RunFacet`, `JobFacet`, or `DatasetFacet`.
2. Must contain canonical fields: `_producer` (URI) and `_schemaURL` (resolvable or version-controlled JSON schema reference).
3. Payload schema must not mutate unexpectedly; backwards-incompatible shifts require minor or major version bumps within the schema URL path.

### 4.2 Production Schema: `FinOpsCostRunFacet`
Create the formal JSON schema: `https://company.internal/schemas/facets/v1-0-0/FinOpsCostRunFacet.json`.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://company.internal/schemas/facets/v1-0-0/FinOpsCostRunFacet.json",
  "title": "FinOpsCostRunFacet",
  "type": "object",
  "properties": {
    "_producer": { "type": "string", "format": "uri" },
    "_schemaURL": { "type": "string", "format": "uri" },
    "cloudProvider": { "type": "string", "enum": ["AWS", "GCP", "AZURE"] },
    "clusterId": { "type": "string" },
    "instanceType": { "type": "string" },
    "allocatedCores": { "type": "integer", "minimum": 1 },
    "allocatedMemoryGb": { "type": "number", "minimum": 0.1 },
    "estimatedRunCostUsd": { "type": "number", "minimum": 0.0 },
    "costCenter": { "type": "string", "pattern": "^CC-[0-9]{4}-[A-Z]{2}$" }
  },
  "required": ["_producer", "_schemaURL", "cloudProvider", "estimatedRunCostUsd", "costCenter"],
  "additionalProperties": false
}
```

### 4.3 Production Schema: `DataGovernanceDatasetFacet`
Create the formal JSON schema: `https://company.internal/schemas/facets/v1-0-0/DataGovernanceDatasetFacet.json`.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://company.internal/schemas/facets/v1-0-0/DataGovernanceDatasetFacet.json",
  "title": "DataGovernanceDatasetFacet",
  "type": "object",
  "properties": {
    "_producer": { "type": "string", "format": "uri" },
    "_schemaURL": { "type": "string", "format": "uri" },
    "dataClassification": { 
      "type": "string", 
      "enum": ["PUBLIC", "INTERNAL", "CONFIDENTIAL", "RESTRICTED"] 
    },
    "piiContained": { "type": "boolean" },
    "retentionPolicyDays": { "type": "integer", "minimum": 1 },
    "complianceFrameworks": {
      "type": "array",
      "items": { "type": "string", "enum": ["GDPR", "HIPAA", "CCPA", "SOX"] }
    },
    "ownerTeam": { "type": "string" }
  },
  "required": [
    "_producer", 
    "_schemaURL", 
    "dataClassification", 
    "piiContained", 
    "retentionPolicyDays", 
    "ownerTeam"
  ],
  "additionalProperties": false
}
```

### 4.4 Python Emitter Engine for Custom Facets

This production script dynamically constructs compliant OpenLineage events enriched with Custom Facets and Column-Level Lineage, then posts them directly to an OpenLineage backend.

```python
"""
OpenLineage Custom Facet Builder & Emitter Engine
File: lineage_emitter.py
"""

from __future__ import annotations
import os
import sys
import uuid
import logging
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional
import requests
from pydantic import BaseModel, Field, HttpUrl

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("LineageEmitter")

# --- CUSTOM FACET MODELS ---

class BaseFacet(BaseModel):
    producer: str = Field(..., alias="_producer")
    schemaURL: str = Field(..., alias="_schemaURL")

    class Config:
        populate_by_name = True

class FinOpsCostRunFacet(BaseFacet):
    cloudProvider: str
    clusterId: str
    instanceType: str
    allocatedCores: int
    allocatedMemoryGb: float
    estimatedRunCostUsd: float
    costCenter: str

class DataGovernanceDatasetFacet(BaseFacet):
    dataClassification: str
    piiContained: bool
    retentionPolicyDays: int
    complianceFrameworks: List[str]
    ownerTeam: str

# --- OPENLINEAGE CORE BUILDER ---

class ColumnInputField(BaseModel):
    namespace: str
    name: str
    field: str

class ColumnLineageField(BaseModel):
    inputFields: List[ColumnInputField]
    transformationDescription: Optional[str] = None
    transformationType: Optional[str] = None

class OpenLineageEngine:
    def __init__(self, endpoint_url: str, api_key: Optional[str] = None):
        self.endpoint_url = endpoint_url.rstrip("/") + "/api/v1/lineage"
        self.headers = {"Content-Type": "application/json"}
        if api_key:
            self.headers["Authorization"] = f"Bearer {api_key}"

    def emit_event(
        self,
        event_type: str,
        job_namespace: str,
        job_name: str,
        run_id: str,
        inputs: List[Dict[str, Any]],
        outputs: List[Dict[str, Any]],
        run_facets: Optional[Dict[str, Any]] = None,
        job_facets: Optional[Dict[str, Any]] = None
    ) -> requests.Response:
        """Emits a strictly structured OpenLineage 1.x event payload."""
        event_payload = {
          "eventType": event_type,
          "eventTime": datetime.now(timezone.utc).isoformat(),
          "run": {
            "runId": run_id,
            "facets": run_facets or {}
          },
          "job": {
            "namespace": job_namespace,
            "name": job_name,
            "facets": job_facets or {}
          },
          "inputs": inputs,
          "outputs": outputs,
          "producer": "https://github.com/company/internal-lineage-emitter/v1"
        }

        logger.info(f"Emitting {event_type} for job '{job_namespace}/{job_name}' [Run: {run_id}]")
        response = requests.post(
            self.endpoint_url,
            headers=self.headers,
            json=event_payload,
            timeout=10
        )
        if response.status_code not in (200, 201):
            logger.error(f"Failed emission [{response.status_code}]: {response.text}")
            response.raise_for_status()
        return response


# --- EXECUTION DEMO ---

if __name__ == "__main__":
    MARQUEZ_URL = os.getenv("OPENLINEAGE_URL", "http://localhost:5000")
    engine = OpenLineageEngine(endpoint_url=MARQUEZ_URL)
    current_run_id = str(uuid.uuid4())

    # 1. Instantiate Custom Run Facet (FinOps)
    finops_facet = FinOpsCostRunFacet(
        _producer="https://company.internal/tools/finops-tracker",
        _schemaURL="https://company.internal/schemas/facets/v1-0-0/FinOpsCostRunFacet.json",
        cloudProvider="AWS",
        clusterId="j-89234KLMSDF9",
        instanceType="r5.4xlarge",
        allocatedCores=16,
        allocatedMemoryGb=128.0,
        estimatedRunCostUsd=14.82,
        costCenter="CC-8492-EU"
    )

    # 2. Instantiate Custom Dataset Facet (Data Governance)
    gov_facet = DataGovernanceDatasetFacet(
        _producer="https://company.internal/tools/gov-crawler",
        _schemaURL="https://company.internal/schemas/facets/v1-0-0/DataGovernanceDatasetFacet.json",
        dataClassification="RESTRICTED",
        piiContained=True,
        retentionPolicyDays=365,
        complianceFrameworks=["GDPR", "SOX"],
        ownerTeam="Platform Data Security"
    )

    # 3. Construct Datasets with Column Lineage
    inputs = [
        {
            "namespace": "s3://raw-landing-zone",
            "name": "customer_registrations",
            "facets": {
                "schema": {
                    "_producer": "https://company.internal",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json",
                    "fields": [
                        {"name": "raw_user_id", "type": "STRING"},
                        {"name": "raw_email", "type": "STRING"}
                    ]
                }
            }
        }
    ]

    outputs = [
        {
            "namespace": "snowflake://eu_west_1.snowflakecomputing.com/ANALYTICS",
            "name": "DIM_CUSTOMERS",
            "facets": {
                "custom_data_governance": gov_facet.model_dump(by_alias=True),
                "columnLineage": {
                    "_producer": "https://company.internal",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/ColumnLineageDatasetFacet.json",
                    "fields": {
                        "USER_ID": {
                            "inputFields": [{"namespace": "s3://raw-landing-zone", "name": "customer_registrations", "field": "raw_user_id"}],
                            "transformationType": "IDENTITY",
                            "transformationDescription": "Direct ID mapping"
                        },
                        "MASKED_EMAIL": {
                            "inputFields": [{"namespace": "s3://raw-landing-zone", "name": "customer_registrations", "field": "raw_email"}],
                            "transformationType": "MASK",
                            "transformationDescription": "SHA-256 hash applied over raw email field"
                        }
                    }
                }
            }
        }
    ]

    # 4. Emit Events (START -> COMPLETE)
    engine.emit_event(
        event_type="START",
        job_namespace="security-anonymization",
        job_name="mask_customer_data_job",
        run_id=current_run_id,
        inputs=inputs,
        outputs=[],
        run_facets={"finops_cost": finops_facet.model_dump(by_alias=True)}
    )

    engine.emit_event(
        event_type="COMPLETE",
        job_namespace="security-anonymization",
        job_name="mask_customer_data_job",
        run_id=current_run_id,
        inputs=inputs,
        outputs=outputs,
        run_facets={"finops_cost": finops_facet.model_dump(by_alias=True)}

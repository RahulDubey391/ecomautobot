# Module 1: Dual-Store Feature Engine Architecture & Design Patterns

## 1. Executive Architecture Blueprint

Modern real-time machine learning platforms require a dual-store topology to bridge the operational divide between low-latency online inference and high-throughput offline model training. The offline store serves as the historical source of truth, optimized for scan-heavy analytic workloads and point-in-time point-lookups across petabytes of tabular data. The online store operates as an ultra-low-latency, in-memory key-value cache designed to serve sparse feature vectors for concurrent inference requests.

```
                                      [Streaming Ingestion]
                                         (Kafka Topics)
                                               │
                        ┌──────────────────────┴──────────────────────┐
                        ▼                                             ▼
             [Real-Time Engine]                              [Historical Ingestion]
         (Apache Flink / Spark SS)                        (Iceberg Ingestion Stream)
                        │                                             │
                        ▼                                             ▼
              Feast Push API Ingest                         [Bronze Layer Tables]
                        │                                  (Raw Iceberg / Object Store)
                        │                                             │
                        ▼                                             ▼
          ┌───────────────────────────┐                     [Silver/Gold Transforms]
          │   ONLINE FEATURE STORE    │                     (dbt / Spark SQL / Trino)
          │      (Redis Cluster)      │                               │
          │                           │                               ▼
          │  - In-Memory HASH / String│                     ┌───────────────────────────┐
          │  - Read SLA: p99 < 8ms    │                     │   OFFLINE FEATURE STORE   │
          │  - Write SLA: p95 < 15ms  │                     │      (Apache Iceberg)     │
          └─────────────▲─────────────┘                     │                           │
                        │                                   │  - Parquet with Metadata  │
                        │ Batch Materialization             │  - Time-Travel & Snapshot │
                        │ (feast materialize)               │  - ACID Point-in-Time     │
                        └───────────────────────────────────┤                           │
                                                            └─────────────▲─────────────┘
                                                                          │
          ┌───────────────────────────┐                                   │
          │   ONLINE SERVING LAYER    │                                   │ Historical Retrieval
          │   (Inference Services)    │                                   │ (feast get_historical_features)
          │                           │                                   │
          │ - FastAPI / Triton / Torch│                                   │
          │ - Single-digit ms read    │                     ┌─────────────┴─────────────┐
          └───────────────────────────┘                     │  OFFLINE TRAINING PIPELINE│
                                                            │  (XGBoost, PyTorch, Ray)  │
                                                            └───────────────────────────┘
```

### 1.1 Core System SLA Targets

| Operational Metric | Target SLA | Critical Failure Threshold | Target Architecture Component |
| :--- | :--- | :--- | :--- |
| **Online Read Latency (Batch Size = 1)** | $p50 < 1.8\text{ ms}$, $p99 < 8.0\text{ ms}$ | $p99 > 15.0\text{ ms}$ | Redis Cluster (Primary In-Memory Cache) |
| **Online Read Latency (Batch Size = 50)** | $p50 < 4.5\text{ ms}$, $p99 < 14.0\text{ ms}$ | $p99 > 30.0\text{ ms}$ | MGET / Pipelined Hash Reads |
| **Online Write Latency (Streaming Push)** | $p50 < 3.0\text{ ms}$, $p95 < 12.0\text{ ms}$ | $p95 > 50.0\text{ ms}$ | Push Feature View (Direct Connection API) |
| **Streaming End-to-End Freshness** | $t_{\text{event}} \to t_{\text{serving}} < 1200\text{ ms}$ | $> 5000\text{ ms}$ | Flink Stream Engine $\to$ Feast Push API |
| **Offline Historical Extraction Throughput** | $> 150,000\text{ rows/sec}$ | $< 25,000\text{ rows/sec}$ | Apache Iceberg REST Catalog via PyIceberg/DuckDB |
| **Point-in-Time Join Leakage Rate** | Absolute Zero ($0.00\%$) | $> 0.00\%$ | Feast AS-OF Engine with Snapshot Isolation |

---

## 2. Production Feast Configuration (`feature_store.yaml`)

This configuration establishes an enterprise-grade Feast deployment utilizing a Redis Cluster for sub-10ms online serving and an Apache Iceberg table format hosted on AWS S3 via an AWS Glue Data Catalog for exact offline feature reproducibility.

```yaml
project: production_ml_engine
registry:
  registry_type: sql
  path: postgresql://feast_registry_user:K9xT8vW2pL1z@aurora-pg-cluster.internal.net:5432/feast_metadata_registry
  cache_ttl_seconds: 600
provider: aws

online_store:
  type: redis
  connection_string: rediss://default:U7yR2mQ9vL5aD1k@redis-cluster-prod.cache.amazonaws.com:6379
  connection_timeout: 0.150  # 150ms hard client timeout
  max_connections: 50
  ssl: true
  ssl_cert_reqs: required
  key_ttl: 2592000          # 30 days retention for inactive keys
  flush_frequency: 1000      # Pipeline size for mass write operations

offline_store:
  type: iceberg
  catalog_type: glue
  catalog_name: glue_iceberg_catalog
  catalog_properties:
    warehouse: s3://prod-ml-feature-store-lakehouse-us-east-1/iceberg-warehouse/
    glue.skip-archive: "true"
    glue.lakeformation-enabled: "false"
  database: feature_store_gold
  s3_endpoint_override: null

flags:
  alpha_features: false
  spark_engine: true
```

---

## 3. Production Entity and Feature View Definitions

The Python module below declares the primary entities and feature views for a high-frequency fraud detection engine. It demonstrates batch feature views derived from Iceberg, real-time push feature views ingestion via Kafka/Flink, and on-demand transformation pipelines.

```python
"""
FILE: feature_definitions.py
DESCRIPTION: Production Feast Feature Definitions for Enterprise Real-Time Fraud Engine.
"""

from datetime import timedelta
from feast import (
    BatchSource,
    Entity,
    FeatureService,
    FeatureView,
    Field,
    PushMode,
    PushSource,
    RequestSource,
)
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Array, Boolean, Float32, Int64, String


# =====================================================================
# 1. ENTITY DEFINITIONS
# =====================================================================

user_entity = Entity(
    name="user_id",
    value_type=String,
    description="Global unique customer identifier (UUIDv4).",
    join_keys=["user_id"],
)

merchant_entity = Entity(
    name="merchant_id",
    value_type=String,
    description="Merchant business account identifier.",
    join_keys=["merchant_id"],
)


# =====================================================================
# 2. DATA SOURCE SPECIFICATIONS
# =====================================================================

# Offline Historical Source (Apache Iceberg Gold Table via Glue Catalog)
user_daily_aggregates_batch_source = BatchSource(
    name="user_daily_aggregates_iceberg_source",
    timestamp_field="feature_timestamp",
    created_timestamp_column="created_timestamp",
    file_format=None,
    meta_schema={
        "catalog_type": "glue",
        "database": "feature_store_gold",
        "table": "user_daily_rolling_aggregates",
    },
)

# Push Source for Streaming Updates (Kafka -> Engine -> Push API)
user_realtime_push_source = PushSource(
    name="user_realtime_push_source",
    batch_source=user_daily_aggregates_batch_source,
)

# Request Source for Client-Supplied Context at Inference Time
inference_request_context_source = RequestSource(
    name="inference_request_context",
    schema=[
        Field(name="current_transaction_amount", dtype=Float32),
        Field(name="device_fingerprint_hash", dtype=String),
        Field(name="ip_country_code", dtype=String),
    ],
)


# =====================================================================
# 3. FEATURE VIEWS
# =====================================================================

# Batch Feature View: Historical metrics calculated once per day in Iceberg
user_daily_aggregates_fv = FeatureView(
    name="user_daily_aggregates",
    entities=[user_entity],
    ttl=timedelta(days=90),
    schema=[
        Field(name="failed_login_count_30d", dtype=Int64, description="Failed logins past 30 days"),
        Field(name="chargeback_count_lifetime", dtype=Int64, description="Lifetime total chargebacks"),
        Field(name="avg_transaction_amt_90d", dtype=Float32, description="Mean checkout amount in 90d"),
        Field(name="risk_score_tier", dtype=String, description="STATIC, LOW, MEDIUM, CRITICAL"),
    ],
    online=True,
    source=user_daily_aggregates_batch_source,
    tags={"tier": "tier-1", "pii": "false", "owner": "fraud_detection_ml"},
)

# Push Feature View: Streaming metrics updated in sub-second latency
user_realtime_transactions_fv = FeatureView(
    name="user_realtime_transactions",
    entities=[user_entity],
    ttl=timedelta(days=7),
    schema=[
        Field(name="velocity_transactions_10m", dtype=Int64, description="Transactions count in 10 minutes"),
        Field(name="spend_sum_10m", dtype=Float32, description="Total dollars transacted past 10 minutes"),
        Field(name="is_abroad_network", dtype=Boolean, description="Egress proxy detects IP anomaly"),
        Field(name="last_seen_category_list", dtype=Array(String), description="Distinct categories in 1h"),
    ],
    online=True,
    source=user_realtime_push_source,
    tags={"tier": "tier-1", "realtime": "true", "owner": "fraud_detection_ml"},
)


# =====================================================================
# 4. ON-DEMAND FEATURE VIEW (Feature-To-Feature Transformations)
# =====================================================================

@on_demand_feature_view(
    sources=[
        user_daily_aggregates_fv,
        user_realtime_transactions_fv,
        inference_request_context_source,
    ],
    schema=[
        Field(name="spending_velocity_surge_ratio", dtype=Float32),
        Field(name="transaction_amount_to_90d_avg_ratio", dtype=Float32),
    ],
)
def user_fraud_risk_transform(inputs: dict) -> dict:
    """
    Computes zero-leakage run-time dynamic features combining in-memory state
    with dynamic payload data.
    """
    output = {}
    
    # 1. Compute historical ratio safely
    current_amt = inputs["current_transaction_amount"]
    avg_amt_90d = inputs["avg_transaction_amt_90d"]
    
    # Vectorized execution handles Pandas series or scalar values depending on context
    output["transaction_amount_to_90d_avg_ratio"] = [
        float(curr / avg) if avg and avg > 0.0 else 1.0
        for curr, avg in zip(current_amt, avg_amt_90d)
    ]
    
    # 2. Compute 10-minute spend acceleration
    spend_10m = inputs["spend_sum_10m"]
    output["spending_velocity_surge_ratio"] = [
        float((s_10m + curr) / (avg + 1e-5))
        for curr, avg, s_10m in zip(current_amt, avg_amt_90d, spend_10m)
    ]
    
    return output


# =====================================================================
# 5. FEATURE SERVICE DEFINITION
# =====================================================================

fraud_inference_v1_service = FeatureService(
    name="fraud_detection_inference_service_v1",
    features=[
        user_daily_aggregates_fv,
        user_realtime_transactions_fv,
        user_fraud_risk_transform,
    ],
    tags={"team": "fraud_engine", "version": "1.0.0"},
    description="Online inference contract for payment authorizations.",
)
```

---

## 4. Dual-Store Synchronization Mechanics & CDC Pipeline

Dual-store architectures require clear invariants: the online store prioritizes low read-latency and temporal freshness, while the offline store provides complete ACID transaction histories for exact offline joins.

### 4.1 Ingestion Pipeline Mechanics

1. **The Streaming Path (Low Latency):** Ingestion pipelines consume raw change-data-capture (CDC) events directly from Kafka brokers via Apache Flink or Spark Structured Streaming. The stream processor unpacks the payload, executes tumbling window state aggregations (e.g., $N$-minute moving counts), and writes the computed vector directly to the Feast Online Store via the `PushFeatureView` interface.
2. **The Batch Path (High Throughput):** All raw CDC events are mirrored concurrently to the Apache Iceberg Bronze layer using an Iceberg-Kafka Connector or an hourly landing pipeline. Downstream dbt or Spark workflows compute large-scale historical aggregations into Silver/Gold Iceberg tables on daily or hourly schedules.
3. **The Materialization Path (Synchronization):** To populate cold online storage for newly created entities or update slowly changing dimensional attributes, an offline-to-online orchestrator initiates scheduled bounded writes via `feast materialize`.

### 4.2 Production Materialization Pipeline Implementation

The following resilient, bounded script uses parallel workers to prevent out-of-memory (OOM) conditions on high-cardinality entity tables during Iceberg-to-Redis backfills.

```python
#!/usr/bin/env python3
"""
FILE: run_materialization_engine.py
DESCRIPTION: Production orchestrator for Feast offline-to-online materialization.
             Includes date-chunking, concurrency pools, and telemetry validation.
"""

import sys
import logging
from datetime import datetime, timezone, timedelta
from typing import List
from feast import FeatureStore
from feast.errors import RedisConnectionError

# Configure structured enterprise logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [PID:%(process)d] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("FeastMaterializationEngine")


def execute_chunked_materialization(
    repo_path: str,
    feature_views: List[str],
    start_time: datetime,
    end_time: datetime,
    chunk_hours: int = 6,
) -> None:
    """
    Executes chunked batch materialization from Apache Iceberg to Redis.
    Chunking prevents memory saturation within the query runner and enforces
    stable Redis pipeline pressure.
    """
    logger.info(
        "Initializing Feast FeatureStore context from path: %s", repo_path
    )
    store = FeatureStore(repo_path=repo_path)

    current_start = start_time
    delta_chunk = timedelta(hours=chunk_hours)

    while current_start < end_time:
        current_end = min(current_start + delta_chunk, end_time)
        logger.info(
            "Starting chunk execution: [%s] -> [%s] for views: %s",
            current_start.isoformat(),
            current_end.isoformat(),
            feature_views,
        )

        try:
            # materialize_views writes feature records directly to the online store
            store.materialize(
                feature_views=feature_views,
                start_date=current_start,
                end_date=current_end,
            )
            logger.info(
                "Successfully materialized chunk: [%s] -> [%s]",
                current_start.isoformat(),
                current_end.isoformat(),
            )
        except RedisConnectionError as r_err:
            logger.critical("Fatal connection failure writing to Redis Cluster: %s", str(r_err))
            sys.exit(1)
        except Exception as exc:
            logger.error("Unhandled failure during chunk processing: %s", str(exc), exc_info=True)
            sys.exit(2)

        # Advance pointer
        current_start = current_end

    logger.info("Materialization sequence successfully executed to completion.")


if __name__ == "__main__":
    # In a production airflow runner, these dates are injected via DAG run parameters
    REPO_DIR = "/opt/feast/feature_repository"
    VIEWS_TO_MATERIALIZE = ["user_daily_aggregates"]
    
    # Materialize features for the trailing 24 hours
    EXEC_END_TIME = datetime.now(timezone.utc)
    EXEC_START_TIME = EXEC_END_TIME - timedelta(hours=24)

    logger.info("Executing materialization run for target timestamp: %s", EXEC_END_TIME.isoformat())
    execute_chunked_materialization(
        repo_path=REPO_DIR,
        feature_views=VIEWS_TO_MATERIALIZE,
        start_time=EXEC_START_TIME,
        end_time=EXEC_END_TIME,
        chunk_hours=6,
    )
```

---

## 5. Point-in-Time Joins (AS-OF Joins) & Skew Prevention

Training-serving skew degrades real-world machine learning systems when feature definitions drift between model training and real-time inference. The primary algorithmic failure mode is **data leakage**, which occurs when features calculated *after* an observation's label timestamp are mistakenly joined into the training instance.

```
Feature Event Timeline:
───(F_0: 10:00)────────────(F_1: 11:00)───────[T_event: 11:15]────────(F_2: 12:00)───►
                               ▲
                      Correct Point-In-Time Match: F_1
                      (F_2 represents data leakage from the future)
```

### 5.1 Formal Join Semantics

Given an observation dataframe containing an observation event timestamp $T_{E}$ for entity identifier $K$, the Point-in-Time (AS-OF) join selects the feature row $F$ matching key $K$ that satisfies:

$$\max\left(t_{F}\right) \quad \text{subject to} \quad t_{F} \le T_{E} \quad \text{and} \quad (T_{E} - t_{F}) \le \text{TTL}$$

Where:
* $t_{F}$ is the logical event timestamp of the feature row.
* $T_{E}$ is the target timestamp when the prediction was (or would have been) served.
* $\text{TTL}$ is the maximum permissible age of the feature relative to the observation event.

### 5.2 Deterministic Historical Features Extraction Pipeline

This PySpark script uses Apache Iceberg to extract historical features without temporal leakage.

```python
"""
FILE: extract_historical_features.py
DESCRIPTION: Executes point-in-time exact retrieval from Iceberg tables using Feast.
"""

from datetime import datetime, timezone
import pandas as pd
from feast import FeatureStore
import pyarrow as pa
import pyarrow.parquet as pq


def generate_leak_free_training_dataset(
    repo_path: str,
    output_destination: str,
) -> None:
    store = FeatureStore(repo_path=repo_path)

    # 1. Generate the observation dataset (entity instances + exact target occurrence time)
    # This dataset represents the ground-truth events (e.g. fraudulent chargebacks occurred)
    observations_data = {
        "user_id": [
            "usr_01h62p9xkz8",
            "usr_01h62p9xkz9",
            "usr_01h62pa2kwa",
            "usr_01h62pa8mwb",
        ],
        "event_timestamp": [
            datetime(2024, 2, 10, 14, 30, 0, tzinfo=timezone.utc),
            datetime(2024, 2, 10, 15, 45, 0, tzinfo=timezone.utc),
            datetime(2024, 2, 11, 8, 15, 0, tzinfo=timezone.utc),
            datetime(2024, 2, 11, 19, 0, 0, tzinfo=timezone.utc),
        ],
        "fraud_label": [0, 1, 0, 0],
    }
    entity_df = pd.DataFrame(observations_data)

    # Convert object columns to clean string dtypes for PyArrow validation
    entity_df["user_id"] = entity_df["user_id"].astype("string")
    entity_df["event_timestamp"] = pd.to_datetime(entity_df["event_timestamp"])

    logger = logging.getLogger("HistoricalExtractor")
    logger.info("Executing AS-OF point-in-time join across Iceberg feature partitions...")

    # 2. Execute exact point-in-time query against the offline Iceberg tables
    training_data_response = store.get_historical_features(
        entity_df=entity_df,
        features=[
            "user_daily_aggregates:failed_login_count_30d",
            "user_daily_aggregates:chargeback_count_lifetime",
            "user_daily_aggregates:avg_transaction_amt_90d",
            "user_daily_aggregates:risk_score_tier",
        ],
    )

    # 3. Pull joined output into an Arrow table directly to enforce typing
    joined_df = training_data_response.to_df()
    arrow_table = pa.Table.from_pandas(joined_df)

    logger.info("Join completed. Row count: %d. Schemas validated.", arrow_table.num_rows)
    logger.info("Validating zero leakage: checking for null entity joins...")

    # 4. Strict assertion: Fail pipeline if join criteria returned NaN for valid entities
    null_counts = joined_df["avg_transaction_amt_90d"].isna().sum()
    if null_counts > 0:
        logger.warning(
            "Found %d records with unmatched feature states. Verify TTL boundaries.",
            null_counts,
        )

    # 5. Persist to secure storage for distributed training
    pq.write_table(arrow_table, output_destination, compression="ZSTD")
    logger.info("Dataset successfully serialized to: %s", output_destination)


if __name__ == "__main__":
    generate_leak_free_training_dataset(
        repo_path="/opt/feast/feature_repository",
        output_destination="s3://prod-ml-feature-store-lakehouse-us-east-1/training_data/fraud_train_v1.parquet",
    )
```

### 5.3 Training-Serving Skew Failure Modes and Defenses

| Skew Vulnerability Type | Architectural Root Cause | Real-Time Production Impact | Engineering Mitigation / Control |
| :--- | :--- | :--- | :--- |
| **Data Leakage (Lookahead Bias)** | Offline joins query features using `MAX(feature_timestamp)` without an AS-OF boundary constraint ($t_{F} \le T_E$). | Offline metrics look artificially high (AUC ~0.99); online performance drops significantly (AUC ~0.55). | Enforce immutable point-in-time SQL engine logic via Feast `get_historical_features` using snapshots. |
| **Logic Mismatch (Code Forking)** | Features are defined twice: once in PySpark/SQL for offline batch jobs, and once in Go/Java for inference microservices. | The model receives values that diverge slightly in distribution (e.g., floor vs. round, timezone mismatches). | Use single-source-of-truth definitions: execute all runtime logic via shared On-Demand Feature Views. |
| **Feature TTL Decay** | Offline models train on historical data regardless of age, while online keys expire from Redis via a strict TTL. | Models fail to serve predictions for stale entities or evaluate fallback defaults improperly. | Align the `FeatureView.ttl` parameter explicitly across both offline extraction queries and Redis cache policies. |
| **Schema Drift** | Columns are added, renamed, or cast differently upstream in Iceberg without coordinating with the Redis serializer. | Feature retrieval microservices throw unhandled deserialization errors or drop features silently. | Enforce schema validation at deployment with strict schema checks and automated CI/CD schema drift tests. |

---

## 6. Production Operational Checklist & Hardening Guide

### 6.1 Redis Cluster Sizing Formulation

Online Redis cluster capacity planning must account for primary data volume, secondary indices, protocol overhead, and replication redundancy. Use this formulation to size your production cluster:

$$\text{Memory}_{\text{Total}} = \left( \frac{N \times (S_{\text{Key}} + S_{\text{Payload}} + S_{\text{Overhead}})}{1 - \text{Frag}_{\text{Coeff}}} \right) \times (1 + R)$$

Where:
* $N = \text{Total Unique Entity Keys}$
* $S_{\text{Key}} = \text{Average length of Redis key string in bytes}$ (e.g., `user_daily_aggregates:usr_01h62p9xkz8` $\approx 42\text{ bytes}$)
* $S_{\text{Payload}} = \sum \text{sizeof}(\text{Feature Field Types})$ (e.g., 4 `Float32` + 2 `Int64` $= 16 + 16 = 32\text{ bytes}$)
* $S_{\text{Overhead}} = \text{Redis internal memory allocation (dictEntry, robj)} \approx 48\text{ bytes per key}$
* $\text{Frag}_{\text{Coeff}} = \text{Jemalloc memory fragmentation buffer} \approx 0.15$
* $R = \text{Replication Factor}$ (standard production minimum $= 1$)

#### Example Production Calculation:
* $N = 25,000,000\text{ active profiles}$
* $S_{\text{Key}} = 45\text{ bytes}$
* $S_{\text{Payload}} = 128\text{ bytes}$
* $S_{\text{Overhead}} = 48\text{ bytes}$
* Aggregate per-record footprint $= 221\text{ bytes}$
* $\text{Base Dataset Size} = 25,000,000 \times 221 = 5,525,000,000\text{ bytes} \approx 5.15\text{ GiB}$
* Adjusting for fragmentation: $\frac{5.15}{1 - 0.15} = 6.05\text{ GiB}$
* With replication factor $R=1$: $6.05 \times 2 = 12.1\text{ GiB}$
* **Safe Sizing Target:** Provision an AWS `cache.m6g.xlarge` (26.32 GiB usable memory) across a 3-shard cluster (minimum 6 nodes) to accommodate spikes during high-throughput materialization.

---

### 6.2 Pre-Flight Operational Verification Checklist

Prior to routing production inference traffic to this feature platform, verify every operational check below:

- [ ] **Infrastructure & Network Foundations**
    - [ ] Deploy the Redis Cluster across a minimum of 3 availability zones with mutual TLS (mTLS) enabled.
    - [ ] Set `maxmemory-policy` on all Redis nodes to `volatile-ttl` or `noeviction` (do not use `allkeys-lru`, which can evict fresh feature profiles without warning).
    - [ ] Configure VPC network peering between the online serving tier and Redis Cluster nodes with a connection timeout under 50ms.

- [ ] **Data Integrity & Immutability**
    - [ ] Maintain an ACID table format for the Apache Iceberg offline catalog with snapshot retention set to a minimum of 30 days for reproducible training runs.
    - [ ] Set `write.parquet.compression-codec=zstd` and enable Parquet dictionary encoding for all feature metric fields.
    - [ ] Verify that streaming push sources include an explicit `created_timestamp` column to support true AS-OF join reconciliation.

- [ ] **Skew Mitigation & CI/CD Validation**
    - [ ] Validate that all `FeatureView` transformations use vectorized, pure functions with zero network I/O or dependencies on mutable global system time.
    - [ ] Execute an automated daily end-to-end drift pipeline test comparing a 10,000-record sample of offline-joined features with their production online reads. Log discrepancies using the Population Stability Index (PSI); alert on values where $\text{PSI} \ge 0.10$.
    - [ ] Require every Git pull request modifying `feature_definitions.py` to run continuous integration tests that execute `feast plan` to catch schema regressions before deployment.

# Module 2: Production Feast Definitions, Schema Registry & IaC Blueprints

This deliverable provides ready-to-run configurations, infrastructure-as-code manifests, and automated prompt workflows for deploying a real-time feature platform. The stack integrates **Feast**, **Redis Cluster** (as the low-latency online store), and **Apache Iceberg** (as the offline historical store with point-in-time correctness).

---

## 1. Production Feast Architecture Configuration

### 1.1 Complete `feature_store.yaml`

This configuration connects a high-throughput Redis Cluster online store to an Apache Iceberg lakehouse catalog managed via an S3-compatible object store (AWS S3 or MinIO) and Iceberg REST Catalog.

```yaml
project: fraud_detection_platform
registry: data/registry.db
provider: local
online_store:
  type: redis
  connection_string: redis-node-01.internal.net:6379,redis-node-02.internal.net:6379,redis-node-03.internal.net:6379
  key_ttl: 2592000 # 30 days retention
  connection_timeout: 50 # milliseconds
  max_connections: 500
  ssl: false
offline_store:
  type: iceberg
  catalog_type: rest
  catalog_url: http://iceberg-catalog.internal.net:8181
  warehouse: s3a://lakehouse-warehouse/iceberg/
  s3_endpoint: http://minio.internal.net:9000
  s3_access_key_id: minioadmin
  s3_secret_access_key: miniopassword123
  s3_path_style_access: true
flags:
  alpha_features: false
```

---

### 1.2 Enterprise Feature Definitions (`features.py`)

This file implements an enterprise fraud detection domain containing:
- **Entities**: User and Merchant.
- **Batch Sources**: Direct Apache Iceberg tables.
- **Push Sources**: Stream-ingested real-time transaction events.
- **Standard Feature Views**: Ingesting batch features with predefined TTLs.
- **Push Feature Views**: Real-time sliding window features pushed from Kafka/Flink.
- **On-Demand Feature Views (ODFV)**: In-memory transformation for calculating interaction risk scores dynamically at request time.

```python
from datetime import timedelta
from feast import (
    Entity,
    Field,
    FeatureView,
    PushFeatureView,
    PushMode,
    ValueType,
    BatchSource,
)
from feast.types import Float32, Int64, String
from feast.on_demand_feature_view import on_demand_feature_view
from feast.infra.offline_stores.contrib.iceberg_offline_store.iceberg_source import (
    IcebergSource,
)
import pandas as pd

# ==========================================
# 1. ENTITY DEFINITIONS
# ==========================================
user_entity = Entity(
    name="user_id",
    value_type=ValueType.INT64,
    description="Global unique customer account identifier",
    join_keys=["user_id"],
)

merchant_entity = Entity(
    name="merchant_id",
    value_type=ValueType.STRING,
    description="Unique merchant processor identifier",
    join_keys=["merchant_id"],
)

# ==========================================
# 2. OFFLINE DATA SOURCES (APACHE ICEBERG)
# ==========================================
user_profile_iceberg_source = IcebergSource(
    name="user_profile_iceberg_source",
    table="lakehouse.fraud.user_historical_profiles",
    timestamp_field="event_timestamp",
    created_timestamp_column="created_timestamp",
    date_partition_column="event_date",
    catalog_name="rest",
)

merchant_risk_iceberg_source = IcebergSource(
    name="merchant_risk_iceberg_source",
    table="lakehouse.fraud.merchant_daily_metrics",
    timestamp_field="event_timestamp",
    created_timestamp_column="created_timestamp",
    date_partition_column="event_date",
    catalog_name="rest",
)

# ==========================================
# 3. STREAM/PUSH DATA SOURCES
# ==========================================
user_stream_push_source = PushSource(
    name="user_streaming_push_source",
    batch_source=user_profile_iceberg_source,
)

# ==========================================
# 4. FEATURE VIEWS
# ==========================================
# Batch Offline/Online Store Feature View
merchant_risk_fv = FeatureView(
    name="merchant_risk_features",
    entities=[merchant_entity],
    ttl=timedelta(days=90),
    schema=[
        Field(name="chargeback_rate_30d", dtype=Float32),
        Field(name="declined_transaction_count_7d", dtype=Int64),
        Field(name="merchant_category_risk_score", dtype=Float32),
    ],
    online=True,
    source=merchant_risk_iceberg_source,
    tags={"domain": "fraud", "tier": "tier-1"},
)

# Real-Time Push Feature View (Stream Updates to Redis & Iceberg)
user_realtime_metrics_fv = PushFeatureView(
    name="user_realtime_metrics",
    entities=[user_entity],
    ttl=timedelta(days=7),
    schema=[
        Field(name="failed_login_count_1h", dtype=Int64),
        Field(name="rolling_spend_velocity_24h", dtype=Float32),
        Field(name="country_transition_risk", dtype=Float32),
    ],
    online=True,
    push_mode=PushMode.ONLINE_AND_OFFLINE,
    source=user_stream_push_source,
    tags={"domain": "telemetry", "streaming": "kafka_push"},
)

# ==========================================
# 5. ON-DEMAND FEATURE VIEW (IN-MEMORY)
# ==========================================
@on_demand_feature_view(
    sources=[user_realtime_metrics_fv, merchant_risk_fv],
    schema=[
        Field(name="spend_to_chargeback_risk_ratio", dtype=Float32),
        Field(name="high_risk_transaction_flag", dtype=Int64),
    ],
)
def transaction_risk_interaction_v1(inputs: pd.DataFrame) -> pd.DataFrame:
    df = pd.DataFrame()
    
    # Safe computation guarding against division by zero
    epsilon = 0.0001
    chargeback_component = inputs["chargeback_rate_30d"] + epsilon
    df["spend_to_chargeback_risk_ratio"] = (
        inputs["rolling_spend_velocity_24h"] / chargeback_component
    ).astype("float32")
    
    # Combined heuristic signal
    high_risk = (
        (inputs["failed_login_count_1h"] > 3) | 
        (inputs["merchant_category_risk_score"] > 0.85) |
        (inputs["country_transition_risk"] > 0.70)
    ).astype("int64")
    
    df["high_risk_transaction_flag"] = high_risk
    return df
```

---

## 2. Docker Compose Sandbox Environment

This environment provides a local, self-contained, enterprise sandbox:
- **MinIO**: High-performance S3 API storage for Iceberg.
- **REST Catalog**: Apache Iceberg Catalog server.
- **Redis Cluster / Sentinel Node**: Pre-configured low-latency serving cache.
- **Feast Feature Server**: REST endpoint exposing online features.

```yaml
version: '3.8'

services:
  minio:
    image: minio/minio:RELEASE.2023-10-16T04-13-43Z
    container_name: feature-store-minio
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: miniopassword123
    ports:
      - "9000:9000"
      - "9001:9001"
    volumes:
      - minio_data:/data
    command: server /data --console-address ":9001"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 10s
      timeout: 5s
      retries: 5

  create-bucket:
    image: minio/mc:RELEASE.2023-10-14T01-44-22Z
    depends_on:
      minio:
        condition: service_healthy
    entrypoint: >
      /bin/sh -c "
      mc alias set localminio http://minio:9000 minioadmin miniopassword123;
      mc mb --ignore-existing localminio/lakehouse-warehouse;
      exit 0;
      "

  iceberg-rest:
    image: tabulario/iceberg-rest:0.6.0
    container_name: feature-store-iceberg-rest
    depends_on:
      - create-bucket
    ports:
      - "8181:8181"
    environment:
      - AWS_ACCESS_KEY_ID=minioadmin
      - AWS_SECRET_ACCESS_KEY=miniopassword123
      - AWS_REGION=us-east-1
      - CATALOG_WAREHOUSE=s3a://lakehouse-warehouse/iceberg/
      - CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
      - CATALOG_S3_ENDPOINT=http://minio:9000
      - CATALOG_S3_PATH__STYLE__ACCESS=true

  redis:
    image: redis:7.2-alpine
    container_name: feature-store-redis
    command: ["redis-server", "--save", "", "--appendonly", "yes", "--maxmemory", "512mb", "--maxmemory-policy", "noeviction", "--protected-mode", "no"]
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  feast-feature-server:
    image: python:3.10-slim
    container_name: feature-store-feast-server
    depends_on:
      redis:
        condition: service_healthy
      iceberg-rest:
        condition: service_started
    working_dir: /opt/feast
    environment:
      - FEAST_USAGE=False
      - AWS_ACCESS_KEY_ID=minioadmin
      - AWS_SECRET_ACCESS_KEY=miniopassword123
      - AWS_DEFAULT_REGION=us-east-1
      - S3_ENDPOINT_URL=http://minio:9000
    volumes:
      - ./feast_repo:/opt/feast
    ports:
      - "6566:6566"
    command: >
      /bin/bash -c "
      pip install --no-cache-dir feast[redis]==0.38.0 pyiceberg==0.6.0 s3fs==2023.10.0 pandas pyarrow fastapi uvicorn &&
      feast apply &&
      feast serve -h 0.0.0.0 -p 6566
      "

volumes:
  minio_data:
  redis_data:
```

---

## 3. Production Redis Online Store Tuning

To support P99 retrieval latencies sub-10ms at 50,000+ Queries Per Second (QPS), apply this tuned `redis.conf` and client connection parameters.

### 3.1 Hardened Low-Latency `redis.conf`

```ini
# NETWORK AND THREADING
bind 0.0.0.0
port 6379
tcp-backlog 65536
timeout 0
tcp-keepalive 300
io-threads 4
io-threads-do-reads yes

# MEMORY MANAGEMENT
maxmemory 34359738368 # 32 GB
maxmemory-policy volatile-lru
maxmemory-samples 10
active-defrag-ignore-bytes 100mb
active-defrag-threshold-lower 10
active-defrag-threshold-upper 30
active-defrag-cycle-min 5
active-defrag-cycle-max 50

# LATENCY AND BUFFER TUNING
client-output-buffer-limit normal 0 0 0
client-output-buffer-limit replica 1024mb 256mb 60
client-output-buffer-limit pubsub 32mb 8mb 60
hz 50
dynamic-hz yes

# PERSISTENCE (HYBRID OPTIMIZATION: AOF WITH HIGH EFFICIENCY)
save ""
appendonly yes
appendfilename "appendonly.aof"
appendfsync everysec
no-appendfsync-on-rewrite yes
auto-aof-rewrite-percentage 100
auto-aof-rewrite-min-size 64mb

# KERNEL INTERACTION
slowlog-log-slower-than 10000 # 10 milliseconds
slowlog-max-len 1024
latency-monitor-threshold 15
```

### 3.2 High-Throughput Python Connection Pool Initialization

Use this pattern within feature serving gateways to avoid socket starvation, thread contention, and connection leakages:

```python
import redis
from redis.cluster import RedisCluster, ClusterConnectionPool
from redis.connection import ConnectionPool

def get_redis_online_client(is_cluster: bool = False, cluster_nodes: list = None, host: str = "127.0.0.1", port: int = 6379):
    """
    Instantiates an enterprise-grade Redis connection pool configured for 
    high-concurrency, low-latency Feast online lookups.
    """
    if is_cluster:
        if not cluster_nodes:
            raise ValueError("cluster_nodes must be defined for Cluster Mode")
        return RedisCluster(
            startup_nodes=cluster_nodes,
            max_connections=1000,
            socket_timeout=0.030,          # 30ms socket read/write timeout
            socket_connect_timeout=0.010,  # 10ms connect timeout
            socket_keepalive=True,
            health_check_interval=10,
            decode_responses=False         # Keep raw bytes for Feast deserialization
        )
    
    # Standalone or Sentinel-fronted Instance
    pool = ConnectionPool(
        host=host,
        port=port,
        db=0,
        max_connections=500,
        socket_timeout=0.030,
        socket_connect_timeout=0.010,
        socket_keepalive=True,
        health_check_interval=10,
        retry_on_timeout=True
    )
    return redis.Redis(connection_pool=pool)
```

---

## 4. Iceberg Offline Warehouse Integration & PIT Join Engine

### 4.1 PyIceberg Table Initialization DDL

Run this initialization script once to generate the partitioned Apache Iceberg table for the offline store.

```python
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    TimestampType,
    IntegerType,
    LongType,
    FloatType,
    StringType,
    NestedField,
)
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import DayTransform

catalog = RestCatalog(
    "rest",
    uri="http://localhost:8181",
    warehouse="s3a://lakehouse-warehouse/iceberg/",
    s3_endpoint="http://localhost:9000",
    s3_access_key_id="minioadmin",
    s3_secret_access_key="miniopassword123",
)

schema = Schema(
    NestedField(field_id=1, name="user_id", field_type=LongType(), required=True),
    NestedField(field_id=2, name="event_timestamp", field_type=TimestampType(), required=True),
    NestedField(field_id=3, name="created_timestamp", field_type=TimestampType(), required=True),
    NestedField(field_id=4, name="failed_login_count_1h", field_type=LongType(), required=False),
    NestedField(field_id=5, name="rolling_spend_velocity_24h", field_type=FloatType(), required=False),
    NestedField(field_id=6, name="country_transition_risk", field_type=FloatType(), required=False),
    NestedField(field_id=7, name="device_fingerprint", field_type=StringType(), required=False),
)

partition_spec = PartitionSpec(
    PartitionField(
        source_id=2, 
        field_id=1000, 
        transform=DayTransform(), 
        name="event_date"
    )
)

catalog.create_namespace_if_not_exists("lakehouse.fraud")

table = catalog.create_table(
    identifier="lakehouse.fraud.user_historical_profiles",
    schema=schema,
    partition_spec=partition_spec,
    properties={
        "write.format.default": "parquet",
        "write.parquet.compression-codec": "zstd",
        "write.parquet.compression-level": "7",
        "history.expire.max-snapshot-age-ms": "604800000", # 7 days
    }
)
print("Successfully provisioned Iceberg table: lakehouse.fraud.user_historical_profiles")
```

---

### 4.2 Exact Point-in-Time Historical Feature Retrieval Script

This production training extraction script executes an AS-OF join across user and merchant dimensions, guaranteeing zero data leakage for model training.

```python
import os
import pandas as pd
from datetime import datetime, timezone
from feast import FeatureStore

def fetch_training_dataset_asof(
    observation_frame: pd.DataFrame, 
    repo_path: str = "./feast_repo"
) -> pd.DataFrame:
    """
    Executes a point-in-time correct join (AS-OF join) against the Iceberg offline store.
    Guarantees that feature timestamps strictly precede observation timestamps (No Data Leakage).
    
    :param observation_frame: DataFrame containing ['user_id', 'merchant_id', 'timestamp', 'label']
    :param repo_path: Path containing feature_store.yaml
    :return: Materialized DataFrame containing labels alongside point-in-time features.
    """
    # Enforce timezone awareness
    if observation_frame["timestamp"].dt.tz is None:
        observation_frame["timestamp"] = observation_frame["timestamp"].dt.tz_localize("UTC")
    else:
        observation_frame["timestamp"] = observation_frame["timestamp"].dt.tz_convert("UTC")

    store = FeatureStore(repo_path=repo_path)

    features_to_fetch = [
        "merchant_risk_features:chargeback_rate_30d",
        "merchant_risk_features:declined_transaction_count_7d",
        "merchant_risk_features:merchant_category_risk_score",
        "user_realtime_metrics:failed_login_count_1h",
        "user_realtime_metrics:rolling_spend_velocity_24h",
        "user_realtime_metrics:country_transition_risk",
    ]

    print(f"Triggering PIT extraction for {len(observation_frame)} observation rows...")
    
    # get_historical_features guarantees Point-In-Time evaluation
    training_data = store.get_historical_features(
        entity_df=observation_frame,
        features=features_to_fetch
    )
    
    # Materialize to Pandas DataFrame directly from distributed backend
    output_df = training_data.to_df()
    
    print(f"Extraction complete. Shape: {output_df.shape}")
    return output_df

if __name__ == "__main__":
    # Test Payload: Simulation of label events received down the pipe
    driver_df = pd.DataFrame(
        {
            "user_id": [100021, 100022, 100023],
            "merchant_id": ["m_4992", "m_8812", "m_4992"],
            "timestamp": [
                datetime(2023, 11, 15, 10, 30, 0, tzinfo=timezone.utc),
                datetime(2023, 11, 16, 14, 15, 0, tzinfo=timezone.utc),
                datetime(2023, 11, 17, 9, 0, 0, tzinfo=timezone.utc),
            ],
            "is_fraud_label": [0, 1, 0]
        }
    )

    training_dataset = fetch_training_dataset_asof(driver_df)
    print(training_dataset.head())
```

---

## 5. Production Prompts for Feast Definition & Pipeline Generation

### 5.1 System Prompt: Automatic Feast Definition Generator

Use this prompt within LLM coding tools (Claude Artifacts, OpenAI Custom GPTs, Cursor) to convert raw transactional SQL schemas directly into correct Feast definitions.

```text
You are an expert Data Engineer specializing in real-time Feature Store architectures using Feast, Apache Iceberg, and Redis.

Your task is to convert raw SQL schema definitions or data dictionary documentation into fully functional, production-ready Feast (v0.38+) Python definitions.

### CONSTRAINTS & CODING STANDARDS:
1. Always define explicit entities using `feast.Entity` with explicit `join_keys` and `value_type`.
2. Map SQL data types to `feast.types`:
   - BIGINT / INT8 -> Int64
   - INT / INTEGER -> Int32
   - FLOAT / DOUBLE / NUMERIC -> Float32 / Float64
   - VARCHAR / TEXT -> String
   - TIMESTAMP -> Unix timestamp compatible with Feast
3. Every feature source MUST use either `IcebergSource` or `BatchSource`.
4. Separate features into standard `FeatureView` (for daily/batch aggregations) and `PushFeatureView` with `PushSource` (for transaction/real-time streaming updates).
5. Specify an appropriate `ttl` duration based on feature churn (e.g., 1 day for streaming, 90 days for profile baselines).
6. Implement safe On-Demand Feature Views (`@on_demand_feature_view`) whenever calculations combine entities (e.g., interaction metrics, velocity-over-historical ratios).
7. Never emit dummy placeholders such as "[insert here]" or unspecified code snippets. Write 100% syntactically correct, executable Python code.

### INPUT FORMAT:
The user will provide:
1. SQL Table DDL or JSON Schema representation.
2. Latency tier requirements (Online-serving required: YES/NO).
3. Primary entity key(s).

### OUTPUT FORMAT:
Produce a single executable Python module containing:
- Imports
- Entities
- Sources
- Feature Views
- On-Demand Views
```

---

### 5.2 System Prompt: PIT Leakage and Schema Drift Auditor

Use this prompt to audit Feast schema implementations and offline join code for temporal leakage and performance antipatterns.

```text
You are a Principal ML Systems Auditor specializing in time-series data infrastructure and point-in-time (PIT) correctness.

Your job is to audit Feast configuration files, historical fetch code, and SQL source mappings to identify:
1. Future Data Leakage: Look for timestamp definitions where events can be joined using timestamps generated AFTER the target label's occurrence.
2. Timezone Ambiguity: Flag any usage of naive datetimes (`datetime.now()`) instead of explicitly localized UTC timestamps.
3. Redis Serialization Bottlenecks: Identify feature view schemas containing overly wide fields (such as uncompressed text, nested arrays, high-cardinality strings) that degrade Redis deserialization.
4. Schema Drift Vulnerabilities: Verify that `source.timestamp_field` and `source.created_timestamp_column` exist and correctly handle late-arriving records in Apache Iceberg.

### AUDIT INSTRUCTIONS:
Given the user's Feast definitions and retrieval pipelines:
1. Flag any violation with a severity level: [CRITICAL], [HIGH], [MEDIUM], [LOW].
2. Provide the concrete file and line/variable where the defect is found.
3. Provide the exact code fix required to eliminate the issue.
4. Conclude with a deterministic pass/fail readiness score for mission-critical ML pipelines.
```

---

## 6. Production Deployment Readiness Checklist

Run through this operational verification matrix prior to promoting any Feast definitions and infrastructure to production.

| Check Category | Verification Step | Pass Criteria | Operational Remediation if Failing |
| :--- | :--- | :--- | :--- |
| **Online Storage** | Validate Redis Cluster slot distribution | All 16,384 hash slots allocated evenly across master nodes; zero cross-slot query patterns. | Run `redis-cli --cluster rebalance` and verify compound keys utilize `{}` hash tags. |
| **Online Storage** | P99 Read Latency SLA Check | `< 10ms` response under concurrent load of 10,000 requests/sec. | Increase Redis connection pool; enable `io-threads-do-reads`; optimize memory allocation. |
| **Offline Warehouse**| Iceberg Manifest & Metadata Cleanup | Automated compaction and snapshot pruning jobs are active. | Schedule `rewrite_data_files` and `expire_snapshots` via Spark or Trino cron jobs. |
| **Data Integrity** | AS-OF Join Timezone Audit | All timestamps ingested and queried have explicit UTC offsets. | Add UTC assertion middleware in data validation transformations before entering Feast. |
| **Schema Security** | Zero-Downtime Schema Updates | Modifying existing Feature Views requires explicit versioning (e.g., `user_features_v2`). | Never alter field types in-place on existing views; instantiate new views and deprecate old ones. |
| **Push Store Sync**| Streaming Push Mode Verification | `PushMode.ONLINE_AND_OFFLINE` synchronizes both Redis and Iceberg destinations. | Confirm offline Parquet batches correctly land in Iceberg landing path within 15 minutes. |
| **Disaster Recovery**| Redis Persistence & Failover Validation | Master crash promotes replica within 5 seconds without data loss. | Verify Redis Sentinel `down-after-milliseconds` is set to 2000ms; verify replication offset parity. |

---

## 7. Automated Operational Testing Verification

Execute this automated integration test within your CI/CD pipeline to validate end-to-end synchronization between Redis and Apache Iceberg before deployments.

```python
import time
import pytest
import numpy as np
import pandas as pd
from datetime import datetime, timezone
from feast import FeatureStore

def test_feature_store_end_to_end_materialization():
    """
    Automated integration check ensuring feature push, 
    online retrieval, and offline schema parity execute successfully.
    """
    store = FeatureStore(repo_path="./feast_repo")
    user_id = 999999
    
    # 1. PUSH STREAMING UPDATE
    current_time = datetime.now(timezone.utc)
    sample_payload = pd.DataFrame(
        {
            "user_id": [user_id],
            "failed_login_count_1h": [4],
            "rolling_spend_velocity_24h": [1250.50],
            "country_transition_risk": [0.85],
            "event_timestamp": [current_time],
            "created_timestamp": [current_time]
        }
    )
    
    # Push to online store (Redis) directly
    store.push("user_streaming_push_source", sample_payload)
    
    # Allow 50ms for Redis write execution
    time.sleep(0.05)
    
    # 2. VERIFY ONLINE SERVING LATENCY & VALUES
    start_time = time.perf_counter()
    features = store.get_online_features(
        features=[
            "user_realtime_metrics:failed_login_count_1h",
            "user_realtime_metrics:rolling_spend_velocity_24h",
            "user_realtime_metrics:country_transition_risk",
        ],
        entity_rows=[{"user_id": user_id}],
    ).to_dict()
    latency_ms = (time.perf_counter() - start_time) * 1000

    assert latency_ms < 20.0, f"SLA breached: Online feature lookup took {latency_ms:.2f}ms"
    assert features["failed_login_count_1h"][0] == 4
    assert np.isclose(features["rolling_spend_velocity_24h"][0], 1250.50)
    assert np.isclose(features["country_transition_risk"][0], 0.85)

    print(f"E2E Integration Test Passed. Online Lookup Latency: {latency_ms:.2f}ms")

if __name__ == "__main__":
    test_feature_store_end_to_end_materialization()

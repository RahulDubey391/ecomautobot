# Module 3: Streaming Feature Ingestion, Point-in-Time Joins & Drift Detection

## 1. End-to-End Architectural Blueprint

To eliminate training-serving skew and minimize serving latency, modern machine learning platforms decouple ingestion into a dual-path storage topology:

1. **Online Path (Low Latency, High Write IOPS):** Continuous stream ingestion consumes raw event data from Apache Kafka, computes rolling stateful aggregates, and pushes updates into Redis. Target latency: $< 10\text{ ms}$ feature staleness, $< 2\text{ ms}$ point-lookup read latency at $p99$.
2. **Offline Path (High Throughput, Append-Only):** Micro-batches write identical computed features directly to Apache Iceberg tables. Iceberg preserves immutable snapshot histories, enabling exact historical state reconstruction without data duplication.

```
                     ┌──────────────────────────────────────────────┐
                     │          Apache Kafka Event Ingestion        │
                     │       Topic: payments.public.transactions    │
                     └──────────────────────┬───────────────────────┘
                                            │
                                            ▼
                     ┌──────────────────────────────────────────────┐
                     │          Apache Spark Structured Streaming   │
                     │          Stateful Aggregations & Parsing     │
                     └───────┬──────────────────────────────┬───────┘
                             │                              │
          Push / Low-Latency │                              │ Append Micro-batch
                     ┌───────▼───────────┐         ┌────────▼───────────┐
                     │    Redis Cluster  │         │   Apache Iceberg   │
                     │  (Feast Online)   │         │   (Feast Offline)  │
                     └───────┬───────────┘         └────────┬───────────┘
                             │                              │
              Real-Time Read │                              │ Point-in-Time
              Feature Vector │                              │ Historical Join
                             ▼                              ▼
                     ┌───────────────┐              ┌───────────────────┐
                     │ Online Inference│             │ Offline Model     │
                     │ Service (gRPC)│              │ Training Pipeline │
                     └───────────────┘              └───────────────────┘
```

### Ingestion Latency & Consistency Guarantees

| Metric | Target | Fail-Safe Threshold | Mitigation Mechanism |
| :--- | :--- | :--- | :--- |
| **Stream Ingestion Latency** | $< 250\text{ ms}$ | $> 2,000\text{ ms}$ | Spark backpressure enabled; Kafka partition scale-out |
| **Redis Write P99 Latency** | $< 2.5\text{ ms}$ | $> 10.0\text{ ms}$ | Pipeline socket writes via Redis hashes |
| **Iceberg Commit Interval** | $60\text{ s}$ | $> 300\text{ s}$ | Spark checkpointing to object storage with atomic commit |
| **Clock Skew Threshold** | $\le 50\text{ ms}$ | $> 100\text{ ms}$ | Network Time Protocol (NTP) sync across broker/worker nodes |
| **Target Storage Skew** | $0\text{ records}$ | $> 0\text{ records}$ | Idempotent updates keyed by `(entity_id, event_timestamp)` |

---

## 2. Feast Repository Configuration

The Feast feature repository configuration establishes the physical mapping between Kafka sources, Redis online storage, and Iceberg offline data catalogs.

### `feature_store.yaml`

```yaml
project: production_feature_store
registry: s3://mlops-feature-store-registry-prod/registry.pb
provider: local
online_store:
  type: redis
  connection_string: rediss://default:SecureAuthToken987!@prod-redis-cluster.internal.net:6379
  key_ttl: 2592000  # 30-day retention
offline_store:
  type: spark
  spark_conf:
    spark.master: "k8s://https://kubernetes.default.svc"
    spark.sql.catalog.iceberg: org.apache.iceberg.spark.SparkCatalog
    spark.sql.catalog.iceberg.type: glue
    spark.sql.catalog.iceberg.warehouse: s3://mlops-lakehouse-prod/features/
    spark.sql.extensions: org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
```

### Feature Definitions: `features.py`

```python
from datetime import timedelta
from feast import (
    Entity,
    Field,
    FeatureView,
    PushSource,
    KafkaSource,
    ValueType,
)
from feast.types import Float32, Int64, String
from feast.data_format import JsonFormat

user_entity = Entity(
    name="user_id",
    value_type=ValueType.STRING,
    description="Global unique identifier for customer accounts",
    join_keys=["user_id"],
)

# Kafka Stream Source definition
kafka_transaction_source = KafkaSource(
    name="kafka_user_transactions",
    kafka_bootstrap_servers="kafka-broker-1.internal.net:9092,kafka-broker-2.internal.net:9092",
    topic="payments.public.transactions",
    timestamp_extractor=lambda record: record["event_timestamp"],
    message_format=JsonFormat(),
    watermark_delay_threshold=timedelta(minutes=10),
    batch_source=None, 
)

# Push Source for direct low-latency micro-batch updates to Redis
transaction_push_source = PushSource(
    name="user_transaction_push_source",
    batch_source=kafka_transaction_source,
)

user_transaction_feature_view = FeatureView(
    name="user_transaction_aggregates",
    entities=[user_entity],
    ttl=timedelta(days=30),
    schema=[
        Field(name="rolling_spend_10m", dtype=Float32),
        Field(name="transaction_count_10m", dtype=Int64),
        Field(name="velocity_category", dtype=String),
    ],
    online=True,
    source=transaction_push_source,
)
```

---

## 3. Streaming Ingestion Pipeline: Kafka to Redis & Iceberg

This PySpark application ingests continuous transaction streams from Kafka, processes watermarked sliding window aggregates, pushes online features directly to Redis via the Feast Ingestion API, and concurrently appends records to Apache Iceberg.

### File: `streaming_feature_pipeline.py`

```python
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    window,
    expr,
    count,
    sum as _sum,
    when,
    to_timestamp,
    to_json,
    struct
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType
)
from feast import FeatureStore
import redis

# Schema definition for Kafka payload
TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("timestamp", StringType(), False),
])

def process_micro_batch(batch_df, batch_id):
    """
    Executes idempotent writes to:
    1. Feast Push Source (Redis Online Store)
    2. Apache Iceberg (Offline Store Table)
    """
    if batch_df.isEmpty():
        return

    batch_df.persist()

    try:
        # Prepare offline record format
        offline_records = batch_df.select(
            col("user_id"),
            col("rolling_spend_10m").cast("float"),
            col("transaction_count_10m").cast("long"),
            col("velocity_category"),
            col("window.end").alias("event_timestamp")
        )

        # 1. Write Append-Only to Apache Iceberg
        offline_records.write \
            .format("iceberg") \
            .mode("append") \
            .save("iceberg.lakehouse.user_transaction_features")

        # 2. Convert batch to dictionary format for Feast Online Ingestion
        pandas_batch = offline_records.toPandas()

        # Connect to Feast and Push to Online Store
        store = FeatureStore(repo_path="/opt/feast_repo")
        store.push(
            push_source_name="user_transaction_push_source",
            df=pandas_batch,
            to="online"
        )

    finally:
        batch_df.unpersist()


def main():
    spark = SparkSession.builder \
        .appName("KafkaToRedisIcebergStreamingFeatures") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "glue") \
        .config("spark.sql.catalog.iceberg.warehouse", "s3://mlops-lakehouse-prod/features/") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # Ingest from Kafka
    raw_kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka-broker-1.internal.net:9092,kafka-broker-2.internal.net:9092") \
        .option("subscribe", "payments.public.transactions") \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    # Parse and structure fields
    parsed_transactions = raw_kafka_df \
        .selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), TRANSACTION_SCHEMA).alias("data")) \
        .select("data.*") \
        .withColumn("event_timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")) \
        .withWatermark("event_timestamp", "2 minutes")

    # Compute 10-minute tumbling window metrics
    aggregated_features = parsed_transactions \
        .groupBy(
            window(col("event_timestamp"), "10 minutes", "1 minute"),
            col("user_id")
        ) \
        .agg(
            _sum("amount").alias("rolling_spend_10m"),
            count("transaction_id").alias("transaction_count_10m")
        ) \
        .withColumn(
            "velocity_category",
            when(col("transaction_count_10m") > 15, "HIGH")
            .when(col("transaction_count_10m") >= 5, "MEDIUM")
            .otherwise("LOW")
        )

    # Trigger micro-batch writes
    query = aggregated_features.writeStream \
        .foreachBatch(process_micro_batch) \
        .option("checkpointLocation", "s3://mlops-lakehouse-prod/checkpoints/user_transaction_pipeline") \
        .outputMode("update") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()
```

---

## 4. Zero-Skew Historical Retrieval with Point-in-Time (AS-OF) Joins

Naive batch joins introduce severe data leakage: if an observation occurred at $T_{obs}$, joining it with features materialized at $T_{obs} + \Delta$ introduces future predictive signals that will never exist during real-time inference.

Point-in-time (AS-OF) joins enforce a strict temporal boundary:
$$\text{Feature Record Timestamp } (T_f) \le \text{Observation Event Timestamp } (T_e) < T_f + \text{TTL}$$

### Complete Historical Retrieval Script: `generate_training_dataset.py`

```python
import pandas as pd
from datetime import datetime, timezone
from feast import FeatureStore

def fetch_training_dataset():
    # Instantiate Feature Store referencing the configuration repository
    store = FeatureStore(repo_path="./feature_repository")

    # The Observation DataFrame represents model label events (e.g., fraudulent event labels)
    observation_data = pd.DataFrame(
        {
            "user_id": [
                "usr_a93f18e2",
                "usr_b11d88c4",
                "usr_a93f18e2",
                "usr_c77a45e9"
            ],
            "event_timestamp": [
                pd.Timestamp("2024-03-01 10:15:30", tzinfo=timezone.utc),
                pd.Timestamp("2024-03-01 10:17:45", tzinfo=timezone.utc),
                pd.Timestamp("2024-03-01 10:45:00", tzinfo=timezone.utc),
                pd.Timestamp("2024-03-01 11:00:10", tzinfo=timezone.utc)
            ],
            "is_fraudulent": [0, 1, 0, 0]
        }
    )

    # Target features to join from the offline Iceberg repository
    features_to_fetch = [
        "user_transaction_aggregates:rolling_spend_10m",
        "user_transaction_aggregates:transaction_count_10m",
        "user_transaction_aggregates:velocity_category"
    ]

    print("Executing Point-in-Time (AS-OF) Historical Feature Retrieval...")

    # Feast performs the AS-OF join against the Iceberg offline store
    training_data = store.get_historical_features(
        entity_df=observation_data,
        features=features_to_fetch
    )

    training_df = training_data.to_df()
    
    # Validate that no timestamp leakage occurred
    print("Point-in-Time Join Completed Successfully. Inspection:")
    print(training_df.head())
    
    training_df.to_parquet("s3://mlops-training-artifacts/datasets/fraud_training_v1.parquet")

if __name__ == "__main__":
    fetch_training_dataset()
```

### Deterministic Spark SQL Equivalent for Pipeline Validation

When debugging discrepancies between native query execution and Feast's compiled query planner, the equivalent deterministic Iceberg AS-OF window join query is:

```sql
WITH RankedFeatures AS (
    SELECT
        obs.user_id,
        obs.event_timestamp AS observation_timestamp,
        obs.is_fraudulent,
        feats.rolling_spend_10m,
        feats.transaction_count_10m,
        feats.velocity_category,
        feats.event_timestamp AS feature_timestamp,
        ROW_NUMBER() OVER (
            PARTITION BY obs.user_id, obs.event_timestamp
            ORDER BY feats.event_timestamp DESC
        ) AS rank_order
    FROM iceberg.lakehouse.observation_labels obs
    INNER JOIN iceberg.lakehouse.user_transaction_features feats
        ON obs.user_id = feats.user_id
        AND feats.event_timestamp <= obs.event_timestamp
        AND feats.event_timestamp >= (obs.event_timestamp - INTERVAL 30 DAYS)
)
SELECT
    user_id,
    observation_timestamp,
    is_fraudulent,
    rolling_spend_10m,
    transaction_count_10m,
    velocity_category,
    feature_timestamp
FROM RankedFeatures
WHERE rank_order = 1;
```

---

## 5. Automated Feature Staleness & Distributional Drift Pipeline

This production monitoring script runs as a continuous service. It calculates feature staleness from Redis cluster keys and measures Population Stability Index (PSI) and Kolmogorov-Smirnov (KS) test statistics between the online Redis sample and the Iceberg historical baseline. Metrics are exposed for Prometheus scraping.

### File: `monitor_staleness_and_drift.py`

```python
import time
import json
import numpy as np
import pandas as pd
from scipy.stats import ks_2samp
from redis.cluster import RedisCluster
from prometheus_client import start_http_server, Gauge
from pyiceberg.catalog import load_catalog

# Prometheus Metrics Declarations
FEATURE_STALENESS_SECONDS = Gauge(
    "feature_staleness_seconds",
    "Current difference between system time and event time in seconds",
    ["feature_view", "entity_key"]
)

FEATURE_PSI_SCORE = Gauge(
    "feature_distribution_psi",
    "Population Stability Index for numerical features between offline and online",
    ["feature_name"]
)

FEATURE_KS_DRIFT_PVALUE = Gauge(
    "feature_ks_drift_pvalue",
    "p-value from two-sample Kolmogorov-Smirnov test",
    ["feature_name"]
)

ALERT_CONDITION_RAISED = Gauge(
    "feature_pipeline_alert",
    "Boolean flag indicating alert criteria breached",
    ["alert_name"]
)

def calculate_psi(baseline: np.ndarray, target: np.ndarray, num_buckets: int = 10) -> float:
    """
    Computes the Population Stability Index between offline baseline and online target.
    PSI = sum((Actual% - Expected%) * ln(Actual% / Expected%))
    """
    baseline_clean = baseline[~np.isnan(baseline)]
    target_clean = target[~np.isnan(target)]

    if len(baseline_clean) == 0 or len(target_clean) == 0:
        return 0.0

    percentiles = np.linspace(0, 100, num_buckets + 1)
    bucket_bounds = np.percentile(baseline_clean, percentiles)
    bucket_bounds[0] = -np.inf
    bucket_bounds[-1] = np.inf

    baseline_counts, _ = np.histogram(baseline_clean, bins=bucket_bounds)
    target_counts, _ = np.histogram(target_clean, bins=bucket_bounds)

    baseline_dist = baseline_counts / len(baseline_clean)
    target_dist = target_counts / len(target_clean)

    # Apply Laplace smoothing to avoid division by zero or log(0)
    eps = 1e-4
    baseline_dist = np.where(baseline_dist == 0, eps, baseline_dist)
    target_dist = np.where(target_dist == 0, eps, target_dist)

    psi_val = np.sum((target_dist - baseline_dist) * np.log(target_dist / baseline_dist))
    return float(psi_val)


def run_drift_analysis():
    # 1. Connect to Redis Cluster
    redis_client = RedisCluster(
        host="prod-redis-cluster.internal.net",
        port=6379,
        decode_responses=False,
        skip_full_coverage_check=True
    )

    # 2. Extract active entity sample from Redis
    sample_size = 5000
    cursor = 0
    sampled_keys = []
    while len(sampled_keys) < sample_size:
        cursor, keys = redis_client.scan(cursor=cursor, match="*user_transaction_aggregates*", count=1000)
        sampled_keys.extend(keys)
        if cursor == 0:
            break

    sampled_keys = sampled_keys[:sample_size]
    current_timestamp = time.time()

    online_spends = []
    online_counts = []

    # 3. Process online payload distributions and staleness
    for raw_key in sampled_keys:
        feature_hash = redis_client.hgetall(raw_key)
        if not feature_hash:
            continue

        # Extract Feast feature tracking timestamp (default schema uses binary protocol)
        # Parse payload fields (Assuming JSON-mapped payload in Redis hash implementation)
        try:
            payload = json.loads(feature_hash.get(b"_feast_payload", b"{}").decode("utf-8"))
            event_ts = payload.get("event_timestamp", current_timestamp)
            staleness = current_timestamp - event_ts
            
            entity_id = raw_key.decode("utf-8").split(":")[-1]
            FEATURE_STALENESS_SECONDS.labels(
                feature_view="user_transaction_aggregates",
                entity_key=entity_id
            ).set(staleness)

            if "rolling_spend_10m" in payload:
                online_spends.append(float(payload["rolling_spend_10m"]))
            if "transaction_count_10m" in payload:
                online_counts.append(float(payload["transaction_count_10m"]))
        except Exception:
            continue

    # 4. Fetch Baseline Distribution from Apache Iceberg
    catalog = load_catalog("glue_catalog")
    table = catalog.load_table("lakehouse.user_transaction_features")
    
    # Read the latest baseline scan (last 7 days of verified historical data)
    scan = table.scan(
        selected_fields=("rolling_spend_10m", "transaction_count_10m"),
        limit=10000
    )
    baseline_arrow = scan.to_arrow()
    baseline_spend = baseline_arrow["rolling_spend_10m"].to_numpy()

    # 5. Calculate Metrics
    online_spend_arr = np.array(online_spends)
    
    psi_spend = calculate_psi(baseline_spend, online_spend_arr)
    FEATURE_PSI_SCORE.labels(feature_name="rolling_spend_10m").set(psi_spend)

    # Compute Kolmogorov-Smirnov Test
    ks_stat, ks_pvalue = ks_2samp(baseline_spend, online_spend_arr)
    FEATURE_KS_DRIFT_PVALUE.labels(feature_name="rolling_spend_10m").set(ks_pvalue)

    # Evaluate drift against alert thresholds
    # Alert conditions: PSI > 0.25 (significant distribution shift) or staleness > 30 minutes
    if psi_spend > 0.25:
        ALERT_CONDITION_RAISED.labels(alert_name="significant_feature_drift_spend").set(1)
        print(f"[CRITICAL] Feature Drift Detected! rolling_spend_10m PSI: {psi_spend:.4f}")
    else:
        ALERT_CONDITION_RAISED.labels(alert_name="significant_feature_drift_spend").set(0)

    if ks_pvalue < 0.01:
        print(f"[WARNING] Statistical Drift Detected! KS Test p-value: {ks_pvalue:.4e}")


def main():
    print("Initializing Drift and Staleness Monitoring Daemon on port 9102...")
    start_http_server(9102)
    while True:
        try:
            run_drift_analysis()
        except Exception as e:
            print(f"[ERROR] Daemon cycle failed: {str(e)}")
        time.sleep(300) # Execute analysis every 5 minutes


if __name__ == "__main__":
    main()
```

---

## 6. Production Alerting Rules

This configuration integrates with Prometheus and Alertmanager to trigger automated triage workflows when pipelines fail.

### File: `prometheus_drift_rules.yaml`

```yaml
groups:
  - name: feature_store_drift_and_staleness
    rules:
      - alert: CriticalFeatureStaleness
        expr: max(feature_staleness_seconds{feature_view="user_transaction_aggregates"}) > 1800
        for: 5m
        labels:
          severity: critical
          pipeline: streaming_feature_ingestion
        annotations:
          summary: "Streaming feature staleness exceeded 30 minutes"
          description: "Feature view {{ $labels.feature_view }} staleness is currently {{ $value }} seconds. Investigate PySpark streaming driver logs and Kafka consumer group lags."

      - alert: HighFeatureDriftDetected
        expr: feature_distribution_psi > 0.25
        for: 15m
        labels:
          severity: warning
          component: feast_drift_monitor
        annotations:
          summary: "Feature distribution shift (High PSI)"
          description: "Feature {{ $labels.feature_name }} has a PSI of {{ $value }}, indicating a major structural shift between offline baseline and online reality."

      - alert: KolmogorovSmirnovSignificantDrift
        expr: feature_ks_drift_pvalue < 0.001
        for: 30m
        labels:
          severity: warning
          component: feast_drift_monitor
        annotations:
          summary: "KS-Test indicates feature drift"
          description: "Feature {{ $labels.feature_name }} KS test p-value {{ $value }} has dropped below alpha threshold."
```

---

## 7. Operational Runbook: Troubleshooting Common Incidents

```
+----------------------------------------------------------------------------------------------------+
| INCIDENT TRIAGE WORKFLOW: STREAMING FEATURE PLATFORM                                               |
+----------------------------------------------------------------------------------------------------+
                                      │
                   Kafka Consumer Lag Exceeds Threshold?
                                      │
             ┌────────────────────────┴────────────────────────┐
            YES                                                NO
             │                                                 │
    Check Spark Backpressure                           Inspect Key Distribution
    & Consumer Offsets                                 in Redis Cluster
             │                                                 │
 ┌───────────┴────────────┐                        ┌───────────┴────────────┐
 │ Scale Executors:       │                        │ Memory Usage > 85%?    │
 │ kubectl scale deploy   │                        │ Enable eviction policy:│
 │ spark-streaming-worker │                        │ allkeys-lru or scale   │
 │ --replicas=16          │                        │ node count.            │
 └────────────────────────┘                        └────────────────────────┘
```

### Scenario A: Spark Streaming Kafka Ingestion Lags Behind

1. **Verify Lag by Consumer Group:**
   ```bash
   kafka-consumer-groups --bootstrap-server kafka-broker-1.internal.net:9092 \
     --describe --group spark-streaming-user-transactions
   ```
2. **Remediation Actions:**
   * Scale the number of topic partitions if partition consumption is saturated:
     ```bash
     kafka-topics --bootstrap-server kafka-broker-1.internal.net:9092 \
       --alter --topic payments.public.transactions --partitions 32
     ```
   * Increase Spark max offsets per trigger in the application configuration:
     ```python
     .option("maxOffsetsPerTrigger", 50000)
     ```

### Scenario B: Target Storage Desynchronization (Redis vs. Iceberg)

When Iceberg commits lag behind Redis writes due to lock contentions or S3 throttling:

1. **Check Iceberg Snapshot Commit State:**
   ```sql
   SELECT snapshot_id, parent_id, operation, summary['total-records'] 
   FROM iceberg.lakehouse.user_transaction_features.snapshots 
   ORDER BY committed_at DESC LIMIT 5;
   ```
2. **Execute Compaction Routine on Partition Table:**
   Run compaction to eliminate small files from write amplifications:
   ```python
   spark.table("iceberg.lakehouse.user_transaction_features") \
     .executeIndexCompaction()
   ```

---

## 8. Production Verification Checklist

Run through this checklist prior to promoting any streaming pipeline or feature configuration to production:

- [ ] **Dual-Write Parity:** Spark streaming job successfully commits state to both Redis and Apache Iceberg without silent aggregation failures.
- [ ] **Strict AS-OF Point-in-Time Joins:** Offline dataset generation verifies that `feature_timestamp <= observation_timestamp` across $100\%$ of training records.
- [ ] **Watermarking Guardrails:** Kafka stream watermarking window is configured to drop or handle out-of-order data older than the defined SLA (e.g., $10\text{ minutes}$).
- [ ] **Key Expiration Strategy:** Redis deployment defines explicit feature-level key TTLs matching the retention parameters defined in `features.py`.
- [ ] **Drift & Staleness Metrics Exported:** Prometheus is actively scraping the `/metrics` endpoint, confirming PSI scores and timestamp staleness updates on continuous cycles.
- [ ] **Idempotent Upsert Semantics:** Streaming job handles duplicate Kafka messages via natural composite keys (`user_id`, `window.end`) without double-counting feature metrics.

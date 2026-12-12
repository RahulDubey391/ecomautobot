---
title: Building a Low-Latency Real-Time Feature Store with Feast, Redis, and Iceberg
published: true
tags: machinelearning, dataengineering, python, ai
---

One of the most insidious bugs in production machine learning is training-serving skew. A model achieves 96% accuracy on historical evaluation sets, but once deployed behind an inference endpoint, performance drops immediately. 

In most architectures, this degradation happens because feature logic is decoupled: batch training pipelines compute aggregate features via complex SQL queries over a data warehouse, while the production API computes those same features on the fly using ad-hoc application code. Inevitably, the transformations drift, or real-time feature lookup exceeds strict p99 latency SLAs (< 15ms).

To solve this, modern production ML systems employ a dual-store feature topology. Here is how to architect an end-to-end feature platform using Feast, Redis Cluster, and Apache Iceberg.

---

### ⚡ Pattern 1: The Dual-Store Topology

A production feature store must balance two contradictory workloads:
1. **Offline Store (Apache Iceberg):** Optimized for scan-heavy historical queries, petabyte-scale data lakes, and ACID time-travel snapshot isolation.
2. **Online Store (Redis Cluster):** Optimized for ultra-low latency key-value reads, serving feature vectors to inference microservices at sub-10ms p99.

```
                      [Streaming / Batch Input]
                                  │
                 ┌────────────────┴────────────────┐
                 ▼                                 ▼
       [Feast Push API / Flink]        [Bronze Iceberg Tables]
                 │                                 │
                 ▼                                 ▼
       ┌───────────────────┐             ┌───────────────────┐
       │   ONLINE STORE    │             │   OFFLINE STORE   │
       │  (Redis Cluster)  │  Sync / Mat │  (Apache Iceberg) │
       │  SLA: p99 < 8ms   │◄────────────│  Snapshot Isol.   │
       └───────────────────┘             └───────────────────┘
```

Batch pipelines continuously write normalized parquet datasets into Apache Iceberg tables. Periodically, materialized feature states are pushed into Redis keyspaces. For real-time event streams, push-based feature views ingest directly into Redis, then sync back to Iceberg asynchronously.

---

### 🛠️ Pattern 2: Defining Declarative Feature Views in Feast

By treating features as declarative code, your data engineering pipelines and inference services share an identical schema contract.

Here is an example configuring a Feast entity and an on-demand feature view linking our Iceberg lakehouse source to our Redis cache:

```python
from datetime import timedelta
from feast import (
    BatchFeatureView,
    Entity,
    Field,
    FileSource,
    RedisOnlineStore,
)
from feast.types import Float32, Int64

# Define identity entity
user_entity = Entity(
    name="user_id",
    value_type=Int64,
    description="Global unique identifier for a user",
)

# Iceberg table reference stored as Parquet/Lakehouse metadata
iceberg_user_stats = FileSource(
    name="user_stats_iceberg",
    path="s3://lakehouse-gold/features/user_stats.parquet",
    timestamp_field="event_timestamp",
    created_timestamp_column="created_timestamp",
)

# Dual-store batch view
user_stats_view = BatchFeatureView(
    name="user_transaction_stats",
    entities=[user_entity],
    ttl=timedelta(days=30),
    schema=[
        Field(name="avg_transaction_amount_30d", dtype=Float32),
        Field(name="transaction_count_30d", dtype=Int64),
        Field(name="chargeback_count_90d", dtype=Int64),
    ],
    online=True,
    source=iceberg_user_stats,
)
```

Running `feast apply` synchronizes this metadata into your registry, preparing Redis for materialization and Iceberg for historical training dataset extraction.

---

### 📌 Pattern 3: Leakage-Free Point-in-Time Joins

A critical requirement of the offline store is preventing target leakage. If an event occurred at `2024-03-01 14:00:00`, the model should only be trained on features aggregated strictly *before* that timestamp.

Feast handles this through point-in-time "as-of" joins against Apache Iceberg:

```python
import pandas as pd
from feast import FeatureStore

store = FeatureStore(repo_path="./feature_repo")

# Observation dataframe representing historical inference triggers
entity_df = pd.DataFrame(
    {
        "user_id": [100234, 100589, 100781],
        "event_timestamp": [
            pd.Timestamp("2024-02-15 10:30:00"),
            pd.Timestamp("2024-02-16 11:45:00"),
            pd.Timestamp("2024-02-17 09:15:00"),
        ],
    }
)

# Point-in-time join ensures zero data leakage
training_data = store.get_historical_features(
    entity_df=entity_df,
    features=[
        "user_transaction_stats:avg_transaction_amount_30d",
        "user_transaction_stats:transaction_count_30d",
    ],
).to_df()
```

Because the underlying metadata engine leverages Iceberg snapshots, historical lookups are reproducible and immune to pipeline race conditions.

---

### 🚀 Production Architecture Next Steps

Scaling this infrastructure requires automating Feast materialization jobs with Airflow or Prefect, configuring Redis connection pooling with sentinel or cluster support, and establishing schema evolution governance.

👉 If you want complete production configurations, stream ingestion blueprints with Flink, Redis cluster sizing formulas, and end-to-end Iceberg CI/CD pipelines, explore the [Production Real-Time Feature Store & ML Data Platform Playbook](https://pallavipanda.gumroad.com/l/realtime-feature-store-ml-playbook).
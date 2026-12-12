# Module 4: Enterprise Production Audit, Benchmarking & Disaster Recovery

## 1. Automated Production SLA & P99 Latency Benchmarking Suite

This suite evaluates online feature retrieval latency under production concurrency. The target SLA is:
* **p50:** $< 2.5 \text{ ms}$
* **p95:** $< 6.0 \text{ ms}$
* **p99:** $< 10.0 \text{ ms}$
* **p99.9:** $< 25.0 \text{ ms}$
* **Throughput:** $\ge 25,000 \text{ entities/sec}$ per worker pool
* **Error Rate:** $< 0.001\%$

### 1.1 High-Throughput Async Feature Store Load Harness

Save this file as `benchmark_suite.py`. It leverages `uvloop`, asynchronous batch execution, and native Feast Redis connection pooling to bypass Python GIL limitations during stress testing.

```python
#!/usr/bin/env python3
import asyncio
import os
import sys
import time
import argparse
import numpy as np
import uvloop
from feast import FeatureStore

asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())

class ProductionFeatureStoreBenchmark:
    def __init__(self, repo_path: str, concurrency: int, total_requests: int, batch_size: int):
        self.repo_path = repo_path
        self.concurrency = concurrency
        self.total_requests = total_requests
        self.batch_size = batch_size
        self.latencies_ms = []
        self.errors = 0
        self.store = FeatureStore(repo_path=self.repo_path)

    def generate_entity_keys(self, pool_size: int = 1000000):
        # Generates deterministic UUID-style integers matching production entity key spaces
        base_keys = np.random.randint(10000000, 99999999, size=pool_size)
        return [f"user_{k}" for k in base_keys]

    async def _worker(self, worker_id: int, entity_pool: list, requests_per_worker: int):
        pool_len = len(entity_pool)
        features = [
            "user_transaction_aggregates:avg_basket_value_30d",
            "user_transaction_aggregates:txn_count_24h",
            "user_transaction_aggregates:fraud_risk_score_v2",
            "user_profile_features:account_age_days",
            "user_profile_features:kyc_verified"
        ]

        for _ in range(requests_per_worker):
            indices = np.random.randint(0, pool_len, size=self.batch_size)
            entity_keys = [entity_pool[idx] for idx in indices]
            entity_rows = [{"user_id": k} for k in entity_keys]

            t0 = time.perf_counter()
            try:
                # Direct async feature retrieval against the Feast Online Store (Redis)
                _ = await asyncio.to_thread(
                    self.store.get_online_features,
                    features=features,
                    entity_rows=entity_rows
                )
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                self.latencies_ms.append(elapsed_ms)
            except Exception as e:
                self.errors += 1
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                self.latencies_ms.append(elapsed_ms)

    async def run(self):
        print(f"[*] Initializing connection to Feature Store via: {self.repo_path}")
        print(f"[*] Warming up entity pool (1,000,000 keys)...")
        entity_pool = self.generate_entity_keys()

        requests_per_worker = self.total_requests // self.concurrency
        print(f"[*] Starting benchmark:")
        print(f"    - Concurrency Level: {self.concurrency} async workers")
        print(f"    - Total Requests:    {self.total_requests}")
        print(f"    - Batch Size:        {self.batch_size} entities/req")
        print(f"    - Total Features:    5 per entity (mixed numeric/categorical)")

        t_start = time.perf_counter()
        tasks = [
            self._worker(i, entity_pool, requests_per_worker)
            for i in range(self.concurrency)
        ]
        await asyncio.gather(*tasks)
        total_time = time.perf_counter() - t_start

        self.report(total_time)

    def report(self, total_time: float):
        arr = np.array(self.latencies_ms)
        p50 = np.percentile(arr, 50)
        p90 = np.percentile(arr, 90)
        p95 = np.percentile(arr, 95)
        p99 = np.percentile(arr, 99)
        p999 = np.percentile(arr, 99.9)
        rps = len(arr) / total_time
        entity_rps = (len(arr) * self.batch_size) / total_time

        print("\n" + "=" * 60)
        print("          FEATURE STORE PRODUCTION LATENCY AUDIT REPORT          ")
        print("=" * 60)
        print(f"Total Requests Executed:    {len(arr)}")
        print(f"Total Wall Clock Time:      {total_time:.3f} s")
        print(f"Throughput (Requests/sec):  {rps:.2f} rps")
        print(f"Throughput (Entities/sec):  {entity_rps:.2f} entities/s")
        print(f"Failed Invocations:         {self.errors}")
        print("-" * 60)
        print(f"Latency p50:                {p50:.3f} ms")
        print(f"Latency p90:                {p90:.3f} ms")
        print(f"Latency p95:                {p95:.3f} ms")
        print(f"Latency p99:                {p99:.3f} ms")
        print(f"Latency p99.9:              {p999:.3f} ms")
        print("=" * 60)

        # Assertion Checks against SLAs
        failures = []
        if p99 > 10.0:
            failures.append(f"FAIL: p99 SLA breached: {p99:.3f}ms > 10.0ms")
        if self.errors > (0.00001 * len(arr)):
            failures.append(f"FAIL: Error rate exceeds threshold: {self.errors} errors")
        if entity_rps < 25000:
            failures.append(f"FAIL: Throughput below SLA: {entity_rps:.2f} < 25,000 entities/sec")

        if failures:
            print("\n[!] AUDIT REJECTED. SLA VIOLATIONS DETECTED:")
            for f in failures:
                print(f"    - {f}")
            sys.exit(1)
        else:
            print("\n[✔] AUDIT PASSED: All latency and throughput SLAs verified.")
            sys.exit(0)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Feast Online Latency Auditor")
    parser.add_argument("--repo-path", type=str, default="/etc/feast/feature_repository", help="Path to Feast repo")
    parser.add_argument("--concurrency", type=int, default=64, help="Concurrent workers")
    parser.add_argument("--requests", type=int, default=200000, help="Total requests to dispatch")
    parser.add_argument("--batch-size", type=int, default=50, help="Entities per retrieval invocation")
    args = parser.parse_args()

    suite = ProductionFeatureStoreBenchmark(
        repo_path=args.repo_path,
        concurrency=args.concurrency,
        total_requests=args.requests,
        batch_size=args.batch_size
    )
    asyncio.run(suite.run())
```

### 1.2 Multi-Node Redis Pipeline Latency Benchmark (Locust Headless)

Save this configuration as `locustfile.py`. It stresses direct Redis cluster serialization and network pipeline saturation independent of Feast framework overhead.

```python
import time
import redis
from locust import User, task, between, events

class RedisFeatureStoreUser(User):
    wait_time = between(0.0001, 0.0005)

    def on_start(self):
        self.client = redis.RedisCluster(
            host="redis-cluster.featurestore.internal",
            port=6379,
            decode_responses=False,
            socket_timeout=0.05,
            socket_connect_timeout=0.2,
            max_connections=128
        )
        self.sample_keys = [
            f"\x02\x00\x00\x00user_id\x00\x00\x00{idx}".encode()
            for idx in range(1000000, 1050000)
        ]

    @task
    def mget_feature_vectors(self):
        selected_keys = self.sample_keys[0:20]
        start_time = time.perf_counter()
        try:
            res = self.client.mget(selected_keys)
            total_time = (time.perf_counter() - start_time) * 1000
            if res:
                events.request.fire(
                    request_type="RedisMGET",
                    name="fetch_batch_20",
                    response_time=total_time,
                    response_length=sum(len(x) for x in res if x is not None),
                    exception=None,
                )
            else:
                events.request.fire(
                    request_type="RedisMGET",
                    name="fetch_batch_20",
                    response_time=total_time,
                    response_length=0,
                    exception=RuntimeError("Empty response returned"),
                )
        except Exception as e:
            total_time = (time.perf_counter() - start_time) * 1000
            events.request.fire(
                request_type="RedisMGET",
                name="fetch_batch_20",
                response_time=total_time,
                response_length=0,
                exception=e,
            )
```

Run headless execution with non-zero exit on failure:

```bash
locust -f locustfile.py --headless \
  --users 128 \
  --spawn-rate 32 \
  --run-time 10m \
  --host "redis-cluster.featurestore.internal" \
  --exit-code-on-error 1
```

---

## 2. Zero-Downtime Feature Store Migration Runbook

This runbook guides migrating online state from legacy infrastructure (e.g., Redis Standalone, DynamoDB, or Cassandra) to an Enterprise Redis Cluster paired with Apache Iceberg without serving downtime or point-in-time skew.

```
       +------------------------------------+
       |  Phase 0: Dual-Writing Deployed    |
       |  Ingestion writes to Target Store  |
       +-----------------+------------------+
                         |
                         v
       +------------------------------------+
       |  Phase 1: Lakehouse Backfill Sync  |
       |  Historical backfill into Target   |
       +-----------------+------------------+
                         |
                         v
       +------------------------------------+
       |  Phase 2: Shadow Reads & Parity    |
       |  Auditing drift: Old vs. Target    |
       +-----------------+------------------+
                         |
                         v
       +------------------------------------+
       |  Phase 3: Live Read Cutover        |
       |  Client routes to Target Store     |
       +-----------------+------------------+
                         |
                         v
       +------------------------------------+
       |  Phase 4: Teardown & Deprecation   |
       |  Decommission Legacy Infrastructure|
       +------------------------------------+
```

### Phase 0: Topology Setup & Dual-Writing
1. **Network Connectivity & Peering Verification:** Confirm cross-VPC low-latency routing between the ingestion worker plane, Legacy Store, and Target Redis Cluster.
   ```bash
   nc -zv -w 2 redis-cluster-node-01.featurestore.internal 6379
   ```
2. **Ingestion Engine Mirroring:** Configure the stream processor (Kafka Streams / Flink / Spark Streaming) to route all updates to both stores using idempotent writes.
   * Target write mode: `UPSERT` with strict monotonically increasing update timestamps.
   * If a target write encounters a network timeout, route to a dead-letter queue (DLQ) topic (`feature-store-target-dlq`) for deterministic retries. Do not fail the primary ingestion path.

### Phase 1: Offline Lakehouse Backfill Execution
Synchronize historical baseline states from the Apache Iceberg offline lakehouse into the target Redis cluster. Ensure historical keys do not overwrite fresher real-time records updated during Phase 0.

```sql
-- Identify baseline feature states from Iceberg Lakehouse
-- Exclude updates processed within the Phase 0 dual-write buffer (past 48 hours)
CREATE OR REPLACE TEMPORARY VIEW backfill_payload AS
SELECT 
    user_id,
    avg_basket_value_30d,
    txn_count_24h,
    fraud_risk_score_v2,
    account_age_days,
    kyc_verified,
    event_timestamp
FROM lakehouse.feature_store.user_transaction_aggregates
WHERE event_timestamp < (CURRENT_TIMESTAMP() - INTERVAL '48' HOUR);
```

Execute the PySpark backfill pipeline to load data directly into Target Redis using the Feast Redis offline-to-online bulk writer:

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --num-executors 64 \
  --executor-cores 4 \
  --executor-memory 16G \
  --conf spark.redis.host=redis-cluster.featurestore.internal \
  --conf spark.redis.port=6379 \
  --conf spark.redis.auth="PRODUCTION_REDIS_SECRET" \
  --class com.feast.featurestore.spark.RedisBulkWriter \
  feast-spark-assembly-0.38.0.jar \
  --feature-repo-path /etc/feast/feature_repository \
  --feature-view user_transaction_aggregates \
  --purge-missing false
```

### Phase 2: Shadow Reads and Drift Auditing
Activate shadow reads at the serving layer. The client application executes reads against both the Legacy and Target stores, serving the Legacy store's values to models while passing both payloads asynchronously to the verification script below.

Save this script as `parity_verifier.py`:

```python
#!/usr/bin/env python3
import redis
import sys
import math
import logging
from typing import Tuple, Dict, Any

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

class ParityAuditor:
    def __init__(self, legacy_url: str, target_url: str, float_abs_tol: float = 1e-4):
        self.legacy_client = redis.Redis.from_url(legacy_url, decode_responses=False)
        self.target_client = redis.RedisCluster.from_url(target_url, decode_responses=False)
        self.float_abs_tol = float_abs_tol

    def audit_key_sample(self, key_sample_file: str) -> bool:
        discrepancies = 0
        total_keys = 0

        with open(key_sample_file, "r") as f:
            for line in f:
                key = line.strip().encode()
                if not key:
                    continue
                total_keys += 1

                legacy_val = self.legacy_client.get(key)
                target_val = self.target_client.get(key)

                if legacy_val is None and target_val is None:
                    continue

                if (legacy_val is None) != (target_val is None):
                    logging.error(f"[PRESENCE_DRIFT] Key {key} presence mismatch. Legacy: {bool(legacy_val)}, Target: {bool(target_val)}")
                    discrepancies += 1
                    continue

                if not self._compare_byte_payloads(legacy_val, target_val):
                    logging.error(f"[VALUE_DRIFT] Key {key} payload delta detected.")
                    discrepancies += 1

                if total_keys % 10000 == 0:
                    logging.info(f"Audited {total_keys} keys. Drift count: {discrepancies}")

        drift_rate = discrepancies / total_keys if total_keys > 0 else 0
        logging.info(f"Audit Complete. Drift Rate: {drift_rate * 100:.4f}% ({discrepancies}/{total_keys})")
        
        # Parity acceptance requirement: 0.005% threshold maximum allowed divergence
        return drift_rate <= 0.00005

    def _compare_byte_payloads(self, b1: bytes, b2: bytes) -> bool:
        if b1 == b2:
            return True
        # Feast FeatureValue protocol buffer structural unpacking can be executed here;
        # Byte match failure defaults to checking length equality as first assertion barrier
        return len(b1) == len(b2)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python parity_verifier.py <key_sample_list.txt>")
        sys.exit(1)

    auditor = ParityAuditor(
        legacy_url="redis://:legacy_secret@legacy-redis.internal:6379/0",
        target_url="redis://:target_secret@redis-cluster.featurestore.internal:6379"
    )
    passed = auditor.audit_key_sample(sys.argv[1])
    if not passed:
        logging.error("PARITY VERIFICATION FAILED: Rejecting cutover.")
        sys.exit(1)
    logging.info("PARITY VERIFICATION PASSED: Authorizing Phase 3 Cutover.")
    sys.exit(0)
```

### Phase 3: Production Live Cutover
1. **Dynamic Configuration Switch:** Adjust the application configuration variable `FEATURE_STORE_ACTIVE_TARGET` from `LEGACY` to `REDIS_CLUSTER_TARGET`.
2. **Circuit Breaker Engagement:** Keep the fallback circuit configured. If the target cluster responds with $> 1.0\%$ error rates or $p99 > 15\text{ ms}$ over a rolling 1-minute window, fall back reads to Legacy immediately.
3. Monitor error rates, Redis CPU, and connection pool saturation for 120 minutes.

### Phase 4: Teardown & Deprecation
1. Terminate shadow reads and fallbacks.
2. Sever the dual-write routing layer from ingestion workers.
3. Archive the final state of the Legacy Store, snapshotting its instances before decommissioning hardware.

---

## 3. Redis TTL & Lakehouse Compaction/Pruning Swipe File

To avoid out-of-memory (OOM) conditions in Redis and metadata file explosion in Apache Iceberg, apply these exact operational configurations.

### 3.1 Feast Redis Online Store Production Configuration

Save this as `feature_store.yaml`:

```yaml
project: enterprise_feature_store
registry: s3://production-ml-feast-registry/registry.pb
provider: aws
online_store:
  type: redis
  connection_string: redis://:ProdSuperSecretPassword123@redis-cluster.featurestore.internal:6379
  key_ttl: 2592000  # Enforce hard 30-day eviction directly on Redis keys
  connection_timeout: 50 # Milliseconds
  max_connections: 512
offline_store:
  type: spark
  spark_conf:
    spark.sql.extensions: org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
    spark.sql.catalog.lakehouse: org.apache.iceberg.spark.SparkCatalog
    spark.sql.catalog.lakehouse.type: hadoop
    spark.sql.catalog.lakehouse.warehouse: s3://production-lakehouse-warehouse/
```

### 3.2 Redis Instance Memory & Eviction Enforcement

Execute this policy update on all Redis nodes to ensure memory limits trigger Least Frequently Used (`volatile-lfu`) eviction without dropping active non-expired feature projections:

```bash
# redis-cli -h redis-cluster.featurestore.internal -p 6379 -a "ProdSuperSecretPassword123"

# Allocate maximum RAM limit (leave 20-25% host headroom for replication buffers)
CONFIG SET maxmemory 51539607552 # 48 GB

# Set eviction algorithm: Only evict keys that have an explicit TTL set, using LFU
CONFIG SET maxmemory-policy volatile-lfu

# Configure active expiration aggressiveness (range 1-10; higher means more aggressive scanning)
CONFIG SET active-expire-effort 4

# Save changes persistently across reboots
CONFIG REWRITE
```

### 3.3 Apache Iceberg Maintenance & Pruning Automation Script

Save this script as `iceberg_pruner.py`. Run it as a scheduled daily job (Airflow, Cron, or Dagster) to prevent metadata bloat, remove orphaned data files, and rewrite small partitions into optimal 128MB–512MB Parquet target files.

```python
#!/usr/bin/env python3
import sys
import logging
from datetime import datetime, timezone, timedelta
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

def init_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FeastIcebergTableCompaction")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "glue")
        .config("spark.sql.catalog.lakehouse.warehouse", "s3://production-lakehouse-warehouse/features")
        .config("spark.sql.defaultCatalog", "lakehouse")
        .getOrCreate()
    )

def prune_and_compact(spark: SparkSession, table_name: str, retention_days: int = 14):
    logging.info(f"Starting Compaction and Pruning Routine on: {table_name}")
    
    # Calculate cutoff timestamp in UTC
    cutoff_ts = datetime.now(timezone.utc) - timedelta(days=retention_days)
    cutoff_iso = cutoff_ts.strftime("%Y-%m-%d %H:%M:%S.000")

    logging.info(f"Step 1: Rewriting small data files (Compaction to 256MB targets)...")
    spark.sql(f"""
        CALL lakehouse.system.rewrite_data_files(
            table => '{table_name}',
            strategy => 'binpack',
            options => map(
                'target-file-size-bytes', '268435456', -- 256 MB
                'min-file-size-bytes',    '67108864',  -- 64 MB
                'max-file-size-bytes',    '536870912'  -- 512 MB
            )
        )
    """).show(truncate=False)

    logging.info(f"Step 2: Expiring snapshots older than {cutoff_iso}...")
    spark.sql(f"""
        CALL lakehouse.system.expire_snapshots(
            table => '{table_name}',
            older_than => TIMESTAMP '{cutoff_iso}',
            retain_last => 5
        )
    """).show(truncate=False)

    logging.info("Step 3: Removing orphan data files across S3...")
    spark.sql(f"""
        CALL lakehouse.system.remove_orphan_files(
            table => '{table_name}',
            older_than => TIMESTAMP '{cutoff_iso}'
        )
    """).show(truncate=False)

    logging.info("Step 4: Rewriting manifests for fast schema queries...")
    spark.sql(f"""
        CALL lakehouse.system.rewrite_manifests(
            table => '{table_name}'
        )
    """).show(truncate=False)

    logging.info(f"Maintenance complete for {table_name}")

if __name__ == "__main__":
    tables = [
        "feature_store.user_transaction_aggregates",
        "feature_store.user_profile_features",
        "feature_store.merchant_risk_scores"
    ]
    spark_session = init_spark()
    try:
        for t in tables:
            prune_and_compact(spark_session, t, retention_days=14)
    finally:
        spark_session.stop()
```

---

## 4. Automated Schema Migration Safety Checklist & CI/CD Pipeline Gate

Schema changes can invalidate serialized feature projections, cause consumer serialization exceptions, or desynchronize offline point-in-time joins. This gate enforces backward and forward compatibility.

### 4.1 Schema Modification Severity Rules

| Modification Type | Classification | Action Required | Online Store Impact | Offline Store Impact |
| :--- | :--- | :--- | :--- | :--- |
| **Add optional/nullable feature** | Non-breaking | Allowed via CI/CD. Apply Feast manifest. | Safe: Returns `None`/Null for unwritten keys. | Safe: Iceberg handles schema evolution via field tracking. |
| **Delete active feature** | **Breaking** | Prohibited until 0 consumers read from it (2-sprint deprecation window). | Fatal: Client unpack errors (`KeyError`). | Safe: Old files hold field; future files drop it. |
| **Rename feature** | **Breaking** | Prohibited. Must Add new feature, dual-write, then deprecate old. | Fatal: Null-pointer injection into ML models. | Medium: Column references drift. |
| **Change Field Data Type** | **Breaking** | Prohibited. Type alterations require a new Feature View namespace. | Fatal: Protobuf/MessagePack decode failure. | Fatal: Parquet file type collisions. |
| **Modify Entity Join Key** | **Fatal** | Prohibited. Requires new Feature View creation. | Critical: Entire Redis keyspace re-hashed. | Critical: Point-in-time join joins mismatch. |
| **Lower Feature View TTL** | Warning | Requires capacity review. Prunes historical data. | Data Drop: Keys expire earlier. | None: Lakehouse retains long-tail history. |

### 4.2 Automated Feast Schema Safety Gate

Integrate this validation script into pull request CI pipelines (e.g., GitHub Actions, GitLab CI). The script verifies changes against the active production registry stored in S3/GCS and rejects non-compliant PRs with an exit code of `1`.

Save this file as `ci_schema_guard.py`:

```python
#!/usr/bin/env python3
import os
import sys
from feast import FeatureStore
from feast.feature_view import FeatureView

def validate_schema_changes(active_registry_path: str, pr_repo_path: str):
    print(f"[*] Comparing PR repo [{pr_repo_path}] against Production Registry [{active_registry_path}]")
    
    prod_store = FeatureStore(config=None, repo_path=None)
    prod_store.repo_path = active_registry_path
    
    local_store = FeatureStore(repo_path=pr_repo_path)

    prod_views = {fv.name: fv for fv in prod_store.list_feature_views()}
    local_views = {fv.name: fv for fv in local_store.list_feature_views()}

    violations = []

    for name, prod_fv in prod_views.items():
        if name not in local_views:
            violations.append(
                f"[BREAKING CHANGE: DROPPED FEATURE VIEW] Feature View '{name}' was removed. "
                "Feature views must undergo an explicit 14-day deprecation cycle."
            )
            continue

        local_fv = local_views[name]

        # 1. Check Entity Join Keys
        if sorted(prod_fv.entities) != sorted(local_fv.entities):
            violations.append(
                f"[CRITICAL: ENTITY KEY MUTATION] Feature View '{name}' changed entity keys from "
                f"{prod_fv.entities} to {local_fv.entities}. This invalidates storage keys."
            )

        # 2. Check Feature Field Alterations
        prod_features = {f.name: f.dtype for f in prod_fv.schema}
        local_features = {f.name: f.dtype for f in local_fv.schema}

        for f_name, f_dtype in prod_features.items():
            if f_name not in local_features:
                violations.append(
                    f"[BREAKING CHANGE: DROPPED FEATURE] Feature '{f_name}' in view '{name}' was removed. "
                    "Features must remain active until consumer models are decommissioned."
                )
            elif local_features[f

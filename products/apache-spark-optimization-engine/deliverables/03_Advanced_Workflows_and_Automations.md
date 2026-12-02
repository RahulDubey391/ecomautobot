# Module 3: Advanced Workflows, Skew Mitigation & Structured Streaming Blueprints

---

## 1. Zero-Skew Distributed Joins Architecture

Data skew is the primary driver of non-deterministic job runtimes, straggler tasks, and executor `OutOfMemoryError: Container killed by YARN for exceeding memory limits` errors. When a join key exhibits non-uniform distribution, Spark's default hash partitioner assigns all records with identical hash codes to a single shuffle partition, creating a catastrophic load imbalance across the cluster.

```
Standard Hash Join (Skewed):
Key "A" (90% of data)  ---> [Hash Partition 1] ---> Executor 1 (OOM Crash / 12 hr straggler)
Key "B" (5% of data)   ---> [Hash Partition 2] ---> Executor 2 (Idle in 10s)
Key "C" (5% of data)   ---> [Hash Partition 3] ---> Executor 3 (Idle in 10s)

Dynamic Salted Join Architecture:
Key "A" + Salt(0..3)  ---> [Partitions 1-4]    ---> Executors 1-4 (Evenly balanced load)
Dim Table Key "A"     ---> Replicated x4        ---> Matches salted partitions deterministically
```

### 1.1 Native Adaptive Query Execution (AQE) Skew Mitigation

Spark 3.x provides native skew join handling via AQE. When enabled, the driver monitors shuffle map stage metrics and identifies skewed partitions based on size thresholds. If a partition exceeds both the median partition size multiplied by a factor and an absolute size threshold, Spark splits the skewed partition into smaller sub-partitions and matches them against the corresponding slice of the joined table.

#### Production AQE Skew Join Engine Configurations

```properties
# Enable Adaptive Query Execution
spark.sql.adaptive.enabled=true
spark.sql.adaptive.skewJoin.enabled=true

# Partition is considered skewed if its size in bytes exceeds:
# median size * spark.sql.adaptive.skewJoin.skewedPartitionFactor
spark.sql.adaptive.skewJoin.skewedPartitionFactor=4.0

# Absolute size threshold below which a partition is never considered skewed (128 MB)
spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes=134217728

# Target size of the split sub-partitions when mitigating skew (64 MB)
spark.sql.adaptive.advisoryPartitionSizeInBytes=67108864

# Force shuffle partition coalescing to eliminate small-file overhead downstream
spark.sql.adaptive.coalescePartitions.enabled=true
spark.sql.adaptive.coalescePartitions.minPartitionSize=16777216
spark.sql.adaptive.coalescePartitions.initialPartitionNum=1200
```

#### AQE Failure Modes

AQE skew handling fails under three conditions:
1. **Dynamic Skew with Extreme Cardinality Collapse**: When a single partition contains 100M+ rows with the *exact same* key, Spark cannot split that key across multiple tasks natively without splitting the row group inside a single key. If the engine cannot find a boundary within the key, the partition remains unsplit.
2. **Sort-Merge Join Conversions**: If AQE converts a Sort-Merge Join (SMJ) to a Shuffled Hash Join (SHJ) dynamically, native skew join handling is deactivated because SHJ builds an in-memory hash map of the smaller relation on the executor, which triggers an OOM if that partition is skewed.
3. **Multi-Way Joins**: When chaining three or more large tables on the same skewed key, intermediate stage boundaries can lead to inaccurate runtime statistics, causing Spark to schedule non-skew-handled joins downstream.

---

### 1.2 Dynamic Salting Implementation Blueprint

To overcome AQE limitations on extreme single-key skew (e.g., `null` values or platform default IDs such as `user_id = 0` or `organization_id = "UNKNOWN"`), implement a two-phase dynamic salting engine.

```python
"""
Dynamic Salting Framework for PySpark SortMerge / ShuffledHash Joins.
Author: The Production Apache Spark Tuning Engine
"""

from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from typing import List


def execute_dynamically_salted_join(
    skewed_df: DataFrame,
    uniform_df: DataFrame,
    join_keys: List[str],
    salt_cardinality: int = 16,
    join_type: str = "inner"
) -> DataFrame:
    """
    Executes a memory-stable distributed join against extreme key skew.
    
    1. Salts the skewed DataFrame by appending an integer random column in [0, salt_cardinality - 1].
    2. Replicates the uniform DataFrame by exploding an array of [0 .. salt_cardinality - 1].
    3. Joins on [join_keys + salt_key].
    4. Drops the ephemeral salt key to return the exact target schema.
    
    :param skewed_df: Primary large table exhibiting severe stragglers (Fact table).
    :param uniform_df: Secondary table to join against (Dimension or smaller Fact).
    :param join_keys: Array of column names to join on.
    :param salt_cardinality: Split factor (Default: 16 partitions per skewed key).
    :param join_type: 'inner', 'left', 'right', 'full'
    :return: Salt-mitigated DataFrame with identical schema to a standard join.
    """
    SALT_COL = "__engine_internal_salt_key__"
    
    # Verify join keys exist in both frames
    for k in join_keys:
        if k not in skewed_df.columns or k not in uniform_df.columns:
            raise KeyError(f"Join key '{k}' must exist in both input DataFrames.")

    # Phase 1: Apply dynamic random salt to the skewed DataFrame
    salted_skewed_df = skewed_df.withColumn(
        SALT_COL,
        F.floor(F.rand(seed=42) * salt_cardinality).cast("int")
    )
    
    # Phase 2: Explode uniform DataFrame to duplicate rows for all possible salt keys
    salt_array = F.array([F.lit(i) for i in range(salt_cardinality)])
    exploded_uniform_df = uniform_df.withColumn(
        SALT_COL,
        F.explode(salt_array)
    )
    
    # Phase 3: Construct composite join condition
    composite_conditions = [
        salted_skewed_df[k] == exploded_uniform_df[k] for k in join_keys
    ]
    composite_conditions.append(salted_skewed_df[SALT_COL] == exploded_uniform_df[SALT_COL])
    
    join_expression = composite_conditions[0]
    for cond in composite_conditions[1:]:
        join_expression = join_expression & cond
        
    # Phase 4: Execute Distributed Join
    joined_df = salted_skewed_df.join(
        exploded_uniform_df,
        on=join_expression,
        how=join_type
    )
    
    # Phase 5: Resolve duplicate join key references and clean internal metadata
    # Disambiguate identical column names across DataFrames
    selected_cols = []
    for col_name in skewed_df.columns:
        selected_cols.append(salted_skewed_df[col_name])
    for col_name in uniform_df.columns:
        if col_name not in join_keys:
            selected_cols.append(exploded_uniform_df[col_name])
            
    final_df = joined_df.select(*selected_cols)
    
    return final_df
```

#### Selective Salting Optimization (Hybrid Memory Path)

Replicating every row of `uniform_df` by `salt_cardinality` introduces unnecessary network I/O if only a small fraction of keys are skewed. The hybrid pattern isolates the top $N$ skewed keys, salts only those rows, and performs a standard join on the uniform rows:

```python
def execute_selective_salting(
    spark_session,
    fact_df: DataFrame,
    dim_df: DataFrame,
    join_key: str,
    skew_sample_fraction: float = 0.05,
    skew_threshold_multiplier: float = 8.0,
    salt_factor: int = 32
) -> DataFrame:
    """
    Identifies keys exceeding skew_threshold_multiplier * average frequency,
    isolates and salts ONLY those keys, joins the uniform paths natively,
    and returns the unified DataFrame.
    """
    # 1. Sample and identify skewed keys dynamically
    freq = (
        fact_df.select(join_key)
        .sample(withReplacement=False, fraction=skew_sample_fraction, seed=1337)
        .groupBy(join_key)
        .count()
    )
    avg_count = freq.select(F.avg("count")).collect()[0][0] or 1.0
    skew_cutoff = avg_count * skew_threshold_multiplier
    
    skewed_keys_rows = freq.filter(F.col("count") > skew_cutoff).select(join_key).collect()
    skewed_keys = [r[0] for r in skewed_keys_rows]
    
    if not skewed_keys:
        # No skew detected, execute standard join directly
        return fact_df.join(dim_df, on=join_key, how="inner")
    
    # 2. Split fact table into skewed and non-skewed subsets
    skewed_filter = F.col(join_key).isin(skewed_keys)
    fact_skewed = fact_df.filter(skewed_filter)
    fact_uniform = fact_df.filter(~skewed_filter)
    
    # 3. Apply salting only to the skewed segment
    fact_skewed_salted = fact_skewed.withColumn(
        "__salt", F.floor(F.rand() * salt_factor).cast("int")
    )
    
    dim_skewed = dim_df.filter(skewed_filter).withColumn(
        "__salt", F.explode(F.array([F.lit(i) for i in range(salt_factor)]))
    )
    
    joined_skewed = fact_skewed_salted.join(
        dim_skewed,
        on=[join_key, "__salt"],
        how="inner"
    ).drop("__salt")
    
    # 4. Standard join for uniform segment
    joined_uniform = fact_uniform.join(dim_df.filter(~skewed_filter), on=join_key, how="inner")
    
    # 5. Union segments
    return joined_skewed.unionByName(joined_uniform)
```

---

## 2. RocksDB-Backed Stateful Structured Streaming & Watermarking

The default Spark Structured Streaming state store provider is the in-memory JVM `HDFSStateStoreProvider`. It retains state objects inside the executor JVM heap and commits snapshots to object storage during micro-batch completion. 

### 2.1 Failure Vectors of JVM Heap State Stores

* **Unbounded GC Pressure**: As distinct stateful keys scale into the millions, executor Full GC pauses exceed cluster heartbeat timeouts (`spark.network.timeout`, default 120s), causing executors to be declared dead by the driver and restarting the micro-batch in an infinite crash loop.
* **Heap Fragmentation**: Complex state schemas create millions of small, long-lived JVM objects that escape the young generation into the tenured space, causing concurrent mode failures (CMS) or G1GC evacuation failures.
* **Checkpoint Latency**: In-memory state requires full serialization to write delta and snapshot files to the checkpoint directory every micro-batch, causing checkpoint latency to scale linearly with heap size.

### 2.2 Enterprise RocksDB Configuration Profile

RocksDB shifts state storage to executor off-heap memory. State entries are serialized into an off-heap embedded C++ RocksDB instance, eliminating JVM GC pressure and decoupling state size from Java heap sizing.

```properties
# State Store Provider Engine Selection
spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider

# Memory Bounds (Prevents Executor Off-Heap OOM / Linux cgroups OOM Killer)
# Total off-heap memory dedicated to RocksDB per executor across all running tasks
spark.sql.streaming.stateStore.rocksdb.memory.offHeapRatio=0.4
spark.sql.streaming.stateStore.rocksdb.maxMemoryMB=4096

# RocksDB Block Cache & MemTable Allocations
spark.sql.streaming.stateStore.rocksdb.blockCacheSizeMB=2048
spark.sql.streaming.stateStore.rocksdb.writeBufferSizeMB=512
spark.sql.streaming.stateStore.rocksdb.maxWriteBufferNumber=4

# Compression Engine (Balance CPU vs I/O throughput)
spark.sql.streaming.stateStore.rocksdb.compression=lz4

# Compaction Tuning for High-Volume Checkpoints
spark.sql.streaming.stateStore.rocksdb.compaction.style=level
spark.sql.streaming.stateStore.rocksdb.maxBackgroundJobs=4

# Checkpoint State Snapshot Cleaning
spark.sql.streaming.stateStore.minDeltasForSnapshot=10
spark.sql.streaming.minBatchesToRetain=100
```

### 2.3 Off-Heap Memory Formula for RocksDB Workers

To prevent the YARN NodeManager or Kubernetes cgroups agent from terminating executors running RocksDB, you must expand `spark.executor.memoryOverhead`:

$$\text{MemoryOverhead} \ge \max\left(384\,\text{MB},\, \text{ExecutorMemory} \times 0.10\right) + \text{OffHeapRocksDBTarget} + \text{PySparkBufferPool}$$

For an executor configured with `spark.executor.memory = 16g` and `rocksdb.maxMemoryMB = 4096`:

```properties
spark.executor.memory=16g
# Native overhead calculation: 16384 MB * 0.10 = 1638 MB.
# Additional RocksDB allocation: 4096 MB.
# Total overhead = 1638 MB + 4096 MB = 5734 MB -> Round up to 6144 MB (6 GB).
spark.executor.memoryOverhead=6144m
```

---

### 2.4 Production Stateful Pattern: Deduplication with Late-Data Watermarking

Below is a complete, copy-pasteable PySpark structured streaming pipeline implementing arbitrary stateful deduplication over event-time windows with aggressive late-data eviction.

```python
"""
Production RocksDB Stateful Engine: Arbitrary Event-Time Stateful Processor
Author: The Production Apache Spark Tuning Engine
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    TimestampType, DoubleType, LongType
)
import pyspark.sql.functions as F

def build_streaming_engine() -> SparkSession:
    """Builds a tuned SparkSession with RocksDB off-heap state enabled."""
    return (
        SparkSession.builder
        .appName("Production-RocksDB-Stateful-Engine")
        .config("spark.sql.streaming.stateStore.providerClass", 
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.sql.streaming.stateStore.rocksdb.memory.offHeapRatio", "0.4")
        .config("spark.sql.streaming.stateStore.rocksdb.maxMemoryMB", "4096")
        .config("spark.sql.streaming.stateStore.rocksdb.blockCacheSizeMB", "2048")
        .config("spark.sql.streaming.stateStore.rocksdb.writeBufferSizeMB", "512")
        .config("spark.sql.streaming.stateStore.rocksdb.compression", "lz4")
        .config("spark.sql.streaming.stateStore.minDeltasForSnapshot", "10")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )

def run_stateful_pipeline():
    spark = build_streaming_engine()
    
    # Production Schema Definition
    event_schema = StructType([
        StructField("transaction_id", StringType(), False),
        StructField("account_id", StringType(), False),
        StructField("event_time", TimestampType(), False),
        StructField("amount", DoubleType(), False),
        StructField("merchant_category", StringType(), True)
    ])
    
    # 1. Ingestion stream reading from Kafka
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka-broker-1:9092,kafka-broker-2:9092")
        .option("subscribe", "financial.transactions.v1")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", "500000")
        .option("failOnDataLoss", "false")
        .load()
    )
    
    # 2. Deserialization and schema casting
    parsed_stream = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), event_schema).alias("data"))
        .select("data.*")
    )
    
    # 3. Watermarking & Stateful Processing
    # Define a 3-hour watermark. Data arriving older than (max_event_time - 3 hours) is dropped.
    watermarked_stream = (
        parsed_stream
        .withWatermark("event_time", "3 hours")
    )
    
    # Stateful deduplication on transaction_id + event_time window
    # RocksDB manages historical keys within the 3-hour window off-heap
    deduplicated_stream = (
        watermarked_stream
        .dropDuplicates(["transaction_id", "event_time"])
    )
    
    # Stateful aggregation: Running total volume and transaction count per account within a sliding window
    aggregated_stream = (
        deduplicated_stream
        .groupBy(
            F.window(F.col("event_time"), "1 hour", "15 minutes"),
            F.col("account_id")
        )
        .agg(
            F.sum("amount").alias("total_volume"),
            F.count("transaction_id").alias("tx_count"),
            F.max("event_time").alias("latest_event_time")
        )
        .select(
            F.col("account_id"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("total_volume"),
            F.col("tx_count"),
            F.col("latest_event_time")
        )
    )
    
    # 4. Sinks: Production Delta Lake Writer with RocksDB state checkpoints
    checkpoint_dir = "s3a://production-data-lake-checkpoints/financial_stream_state/"
    output_dir = "s3a://production-data-lake-storage/gold/financial_aggregates/"
    
    query = (
        aggregated_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime="30 seconds")
        .start(output_dir)
    )
    
    query.awaitTermination()

if __name__ == "__main__":
    run_stateful_pipeline()
```

---

## 3. Cloud Autoscaling Policies: AWS EMR & Databricks

Autoscaling distributed data systems is fundamentally different from autoscaling stateless web tiers. Aggressive downscaling destroys performance: when an autoscaling policy terminates an executor hosting un-replicated shuffle data, downstream stages encounter `FetchFailedExceptions`, triggering stage invalidation, DAG recomputation, and cluster-wide compute storms.

```
Autoscaling Downscale Race Condition:
1. Executor 14 completes map stage -> writes 8 GB shuffle blocks to local NVMe.
2. EMR/Databricks detects Executor 14 CPU load < 10% -> Terminates VM.
3. Downstream Reduce stage queries Executor 14 for shuffle blocks.
4. Org.apache.spark.shuffle.FetchFailedException: Connection refused.
5. Catalyst invalidates Map stage -> Full DAG recomputed -> SLAs breached.
```

### 3.1 AWS EMR Managed Scaling Configuration

AWS EMR Managed Scaling continuously evaluates cluster metrics across Spark and YARN. To prevent shuffle thrashing, configure instance fleets with aggressive upscaling, conservative downscaling, and graceful YARN decommissioning.

#### Production EMR Cluster Configuration Template (`emr-scaling-policy.json`)

```json
{
  "ScalingStrategy": "MANAGED_SCALING",
  "ComputeLimits": {
    "UnitType": "InstanceFleetUnits",
    "MinimumCapacityUnits": 16,
    "MaximumCapacityUnits": 256,
    "MaximumOnDemandCapacityUnits": 64,
    "MaximumCoreCapacityUnits": 32
  }
}
```

#### EMR Spark-Submit Configuration Engine (Configs injected into `/etc/spark/conf/spark-defaults.conf`)

```properties
# Decommissioning Protection
spark.decommission.enabled=true
spark.storage.decommission.enabled=true
spark.storage.decommission.shuffleBlocks.maxReplication=1
spark.storage.decommission.rddBlocks.enabled=true

# Grace period before node termination during downscale (YARN NodeManager)
spark.storage.decommission.fallbackStorage.path=s3a://production-emr-shuffle-decommission-backup/
spark.yarn.max.executor.failures=32

# Dynamic Allocation Settings matching EMR Managed Scaling
spark.dynamicAllocation.enabled=true
spark.dynamicAllocation.minExecutors=8
spark.dynamicAllocation.maxExecutors=128
spark.dynamicAllocation.executorIdleTimeout=120s
spark.dynamicAllocation.cachedExecutorIdleTimeout=1800s
spark.dynamicAllocation.schedulerBacklogTimeout=3s
spark.dynamicAllocation.sustainedSchedulerBacklogTimeout=2s

# Shuffle Registration for Safe Tear Down
spark.shuffle.service.enabled=true
spark.shuffle.service.db.enabled=true
```

---

### 3.2 Databricks Autoscaling Blueprint (Optimized Autoscaling Engine)

Databricks uses Optimized Autoscaling, which coordinates scale-down events directly with the Spark driver rather than relying solely on OS/hypervisor signals.

```
+-------------------------------------------------------------------------------------------------------+
| DATABRICKS PRODUCTION AUTOSCALING SPECIFICATION                                                      |
+------------------------------------------------------+------------------------------------------------+
| Configuration Field                                  | Production Value                               |
+------------------------------------------------------+------------------------------------------------+
| Policy Type                                          | Single Az, Fleet Heterogeneous Spot-Optimized |
| Min Workers                                          | 4                                              |
| Max Workers                                          | 48                                             |
| Driver Instance Type                                 | r6id.4xlarge (128 GB Memory / NVMe Local)      |
| Worker Instance Types (Spot Priority)               | r6id.2xlarge, r6i.2xlarge, r5d.2xlarge         |
| Local Shuffle Storage                                | Direct Mount NVMe SSD Arrays via Spark Local   |
+------------------------------------------------------+------------------------------------------------+
```

#### Databricks Cluster JSON Specification

```json
{
  "cluster_name": "prod-analytics-engine-autoscaled",
  "spark_version": "14.3.x-scala2.12",
  "node_type_id": "r6id.2xlarge",
  "driver_node_type_id": "r6id.4xlarge",
  "autoscale": {
    "min_workers": 4,
    "max_workers": 48
  },
  "aws_attributes": {
    "first_on_demand": 1,
    "availability": "SPOT_WITH_FALLBACK",
    "zone_id": "us-east-1a",
    "spot_bid_price_percent": 100,
    "ebs_volume_type": "GENERAL_PURPOSE_SSD",
    "ebs_volume_count": 1,
    "ebs_volume_size": 100
  },
  "spark_conf": {
    "spark.databricks.autoscaling.thresholdFactor": "0.5",
    "spark.databricks.adaptive.autoOptimizeShuffle.enabled": "true",
    "spark.shuffle.service.enabled": "true",
    "spark.dynamicAllocation.enabled": "true",
    "spark.cleaner.periodicGC.interval": "15min",
    "spark.cleaner.referenceTracking.cleanCheckpoints": "true",
    "spark.sql.shuffle.partitions": "auto"
  },
  "custom_tags": {
    "CostCenter": "ProductionDataEng",
    "EngineTier": "Tier1-SLO"
  }
}
```

---

## 4. Automated Driver & Executor Memory Leak Detection

Memory leaks in Apache Spark fall into two distinct domains:

```
Driver Domain:
+----------------------------------------------------------------------------+
|  JVM Heap: Accumulators, Leaked DataFrames (Catalog retention), Metadata   |
|  Py4J Gateway: Uncollected Py4J JavaObject references pointing across IPC  |
+----------------------------------------------------------------------------+

Executor Domain:
+----------------------------------------------------------------------------+
|  JVM Heap: Leaked Static singletons, Broadcast blocks that bypass cleaner  |
|  Native C++ (Off-Heap): PyArrow RecordBatches, RocksDB write buffers, JNI  |
+----------------------------------------------------------------------------+
```

### 4.1 Production Leak Vector Scenarios

1. **The Py4J Gateway Reference Counter Accumulation**: Running `df.toPandas()` or mapping python functions inside loops without dereferencing creates shadow proxy handles on the JVM side of the Py4J gateway. Py4J never triggers GC on the JVM driver side because the reference count in Python never reaches 0 inside long-running scripts (e.g., streaming scripts or iterative machine learning drivers).
2. **PyArrow Unmanaged Off-Heap Allocations**: Custom Pandas UDFs (`pandas_udf` / `applyInPandas`) allocate off-heap memory via Apache Arrow's native C++ memory pool. If pyarrow arrays are re-sliced inside the UDF without forcing memory release, the Python worker process memory footprint grows continuously until the host OS OOM killer sends `SIGKILL` to the Python runner (`Python worker exited unexpectedly`).

---

### 4.2 Automated Leak Detector Engine Daemon

The following production script runs as a background process or driver-side thread. It queries the Spark Driver REST API `/api/v1/applications/<app_id>/executors`, inspects JVM Heap vs Off-Heap allocations, computes instantaneous and moving-average slope rates of memory acquisition, and emits an alert or executes a controlled cluster snapshot if a leak is identified.

```python
#!/usr/bin/env python3
"""
Spark Cluster Memory Leak Detector & SLA Preserver
Author: The Production Apache Spark Tuning Engine
"""

import time
import requests
import sys
import logging
from typing import Dict, List, Tuple
from dataclasses import dataclass

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [MEMORY-ENGINE] %(message)s"
)
logger = logging.getLogger("LeakEngine")

@dataclass
class ExecutorMetrics:
    executor_id: str
    host: str
    total_memory_used: int
    max_memory: int
    jvm_on_heap_memory: int
    jvm_off_heap_memory: int
    timestamp: float

class SparkClusterMemoryInspector:
    def __init__(self, spark_ui_url: str = "http://localhost:4040", alert_threshold_bytes_per_sec: float = 1048576.0):
        """
        :param spark_ui_url: Base URL to driver UI or Spark History Server
        :param alert_threshold_bytes_per_sec: Leak flag rate (Default: > 1MB/sec sustained over 15 mins)
        """
        self.base_url = spark_ui_url.rstrip('/')
        self.alert_threshold = alert_threshold_bytes_per_sec
        self.history: Dict[str, List[ExecutorMetrics]] = {}
        
    def _get_active_application_id(self) -> str:
        res = requests.get(f"{self.base_url}/api/v1/applications", timeout=5)
        res.raise_for_status()
        apps = res.json()
        if not apps:
            raise RuntimeError("No active Spark applications found on endpoint.")
        # Return currently executing application
        for app in apps:
            if not app["attempts"][-1]["completed"]:
                return app["id"]
        return apps[0]["id"]

    def scrape_executor_metrics(self, app_id: str) -> List[ExecutorMetrics]:
        url = f"{self.base_url}/api/v1/applications/{app_id}/executors"
        res = requests.get(url, timeout=5)
        res.raise_for_status()
        raw_executors = res.json()
        
        now = time.time()
        metrics = []
        for raw in raw_executors:
            if not raw.get("isActive", True):
                continue
            
            memory_metrics = raw.get("memoryMetrics", {})
            m = ExecutorMetrics(
                executor_id=str(raw.get("id")),
                host=str(raw.get("hostPort")),
                total_memory_used=int(raw.get("memoryUsed", 0)),
                max_memory=int(raw.get("maxMemory", 1)),
                jvm_on_heap_memory=int(memory_metrics.get("totalOnHeapStorageMemory", 0)),
                jvm_off_heap_memory=int(memory_metrics.get("totalOffHeapStorageMemory", 0)),
                timestamp=now
            )
            metrics.append(m)
        return metrics

    def analyze_memory_drift(self, app_id: str) -> List[Tuple[str, float, str]]:
        """
        Calculates linear drift rate using least squares regression.
        Returns tuples of: (executor_id, slope_bytes_per_sec, leak_type)
        """
        current_metrics = self.scrape_executor_metrics(app_id)
        flagged_leaks = []
        
        for m in current_metrics:
            if m.executor_id not in self.history:
                self.history[m.executor_id] = []
            
            # Maintain a 30-sample rolling window (~15 minutes at

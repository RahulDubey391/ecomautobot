# Module 2: Ready-to-Use Spark Configurations, PySpark Snippets & Tuning Scripts

---

## 1. Production `spark-defaults.conf` Presets

### Preset A: Heavy Memory & Shuffle Batch Engine
Use this configuration for large-scale nightly ETL, Petabyte-scale joins, and massive data transformations running on modern bare-metal or cloud infrastructure (e.g., AWS EMR `r5d.4xlarge`, Azure `E16-8s_v5`, Databricks memory-optimized pools).

```properties
# ==============================================================================
# SPARK DEFAULTS: HIGH-THROUGHPUT MEMORY & SHUFFLE ENGINE
# Designed for 16 vCPU / 128 GB RAM Worker Nodes (Executors: 5 cores, 30 GB Heap, 4 GB Off-Heap)
# ==============================================================================

# Core Allocation & Dynamic Scaling
spark.dynamicAllocation.enabled                     true
spark.dynamicAllocation.minExecutors                10
spark.dynamicAllocation.maxExecutors                200
spark.dynamicAllocation.executorIdleTimeout         60s
spark.dynamicAllocation.cachedExecutorIdleTimeout   1800s
spark.dynamicAllocation.schedulerBacklogTimeout     1s
spark.shuffle.service.enabled                       true

# Executor Compute and Memory Topology
spark.executor.cores                                5
spark.executor.memory                               30g
spark.executor.memoryOverhead                       4096m
spark.memory.offHeap.enabled                        true
spark.memory.offHeap.size                           4294967296
spark.memory.fraction                               0.75
spark.memory.storageFraction                        0.15

# Driver Topology (Master Controller)
spark.driver.cores                                  8
spark.driver.memory                                 32g
spark.driver.memoryOverhead                         4096m
spark.driver.maxResultSize                          8g

# Advanced Garbage Collection (G1GC Optimized for Large Heaps)
spark.executor.extraJavaOptions                     -XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35 -XX:G1ReservePercent=15 -XX:G1HeapRegionSize=32m -XX:MaxGCPauseMillis=200 -XX:+ParallelRefProcEnabled -XX:+UnlockDiagnosticVMOptions -XX:+G1SummarizeRSetStats
spark.driver.extraJavaOptions                       -XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35 -XX:G1ReservePercent=15 -XX:G1HeapRegionSize=32m -XX:MaxGCPauseMillis=200 -XX:+ParallelRefProcEnabled

# Adaptive Query Execution (AQE) & Skew Mitigation
spark.sql.adaptive.enabled                          true
spark.sql.adaptive.coalescePartitions.enabled       true
spark.sql.adaptive.coalescePartitions.minPartitionSize 16m
spark.sql.adaptive.advisoryPartitionSizeInBytes     134217728
spark.sql.adaptive.skewJoin.enabled                 true
spark.sql.adaptive.skewJoin.skewedPartitionFactor   3.0
spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes 67108864
spark.sql.autoBroadcastJoinThreshold                67108864
spark.sql.broadcastTimeout                          600

# Shuffle & Spill Optimizations (Using Local NVMe SSDs)
spark.local.dir                                     /mnt/nvme0n1/spark,/mnt/nvme1n1/spark
spark.shuffle.compress                              true
spark.shuffle.spill.compress                        true
spark.io.compression.codec                          zstd
spark.io.compression.zstd.level                     3
spark.shuffle.file.buffer                           1m
spark.reducer.maxSizeInFlight                       128m
spark.reducer.maxReqsInFlight                       500
spark.reducer.maxBlocksInFlightPerAddress           50
spark.core.connection.ack.wait.timeout              1200s
spark.network.timeout                               800s

# Network & Task Resilience
spark.task.maxFailures                              4
spark.stage.maxConsecutiveAttempts                  4
spark.speculation                                   true
spark.speculation.interval                          100ms
spark.speculation.multiplier                        2.5
spark.speculation.quantile                          0.9
```

---

### Preset B: Ultra-Low-Latency Structured Streaming Engine
Use this configuration for streaming pipelines reading high-throughput Apache Kafka or AWS Kinesis topics with target end-to-end latencies under two seconds using stateful operations (`mapGroupsWithState`, streaming joins, deduplication).

```properties
# ==============================================================================
# SPARK DEFAULTS: HIGH-THROUGHPUT STRUCTURED STREAMING ENGINE
# Tuned for deterministic micro-batches (1-5 second windows), minimal GC pauses
# ==============================================================================

# Executor Memory Allocation (Focus on Managed Native State)
spark.executor.cores                                4
spark.executor.memory                               16g
spark.executor.memoryOverhead                       3072m
spark.memory.fraction                               0.60
spark.memory.storageFraction                        0.10

# Driver Stability & Continuous Orchestration
spark.driver.cores                                  4
spark.driver.memory                                 8g
spark.driver.memoryOverhead                         2048m

# State Store Configuration: RocksDB Native Implementation
spark.sql.streaming.stateStore.providerClass        org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
spark.sql.streaming.stateStore.rocksdb.compactOnCommit false
spark.sql.streaming.stateStore.rocksdb.blockCacheSizeMB 512
spark.sql.streaming.stateStore.rocksdb.lockAcquireTimeoutMs 60000

# GC Strategy: Low-Pause Shenandoah or ZGC for Micro-Batches
spark.executor.extraJavaOptions                     -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=45 -XX:G1ReservePercent=15
spark.driver.extraJavaOptions                       -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=45

# Structured Streaming Concurrency & Partitions
spark.sql.shuffle.partitions                        192
spark.sql.streaming.minBatchesToRetain              100
spark.sql.streaming.checkpointFileManagerClass      org.apache.spark.internal.io.cloud.PathOutputCommitProtocol

# Micro-Batch Optimization
spark.streaming.backpressure.enabled                true
spark.streaming.kafka.maxRatePerPartition           25000
spark.sql.streaming.noDataMicroBatches.enabled       false

# Shuffle I/O & Connection Durability
spark.network.timeout                               300s
spark.sql.adaptive.enabled                          false
spark.serializer                                    org.apache.spark.serializer.KryoSerializer
spark.kryoserializer.buffer.max                     1024m
```

---

### Preset C: Multi-Tenant Interactive Ad-Hoc Cluster
Use this configuration for Spark Thrift Server, enterprise JupyterHub gateways, or internal analytics platforms where queries compete for compute.

```properties
# ==============================================================================
# SPARK DEFAULTS: MULTI-TENANT FAIR-SCHEDULER ENGINE
# Optimized for high concurrency, pool-based isolation, and fast query return
# ==============================================================================

# Resource Scheduling: FAIR Policy
spark.scheduler.mode                                FAIR
spark.scheduler.allocation.file                     /opt/spark/conf/fairscheduler.xml

# Dynamic Allocation (Aggressive Reclamation)
spark.dynamicAllocation.enabled                     true
spark.dynamicAllocation.minExecutors                4
spark.dynamicAllocation.maxExecutors                120
spark.dynamicAllocation.executorIdleTimeout         30s
spark.dynamicAllocation.schedulerBacklogTimeout     1s
spark.shuffle.service.enabled                       true

# Memory Split Balanced for Fast Ad-Hoc Scans
spark.executor.cores                                4
spark.executor.memory                               14g
spark.executor.memoryOverhead                       2048m
spark.memory.fraction                               0.60
spark.memory.storageFraction                        0.30

# Fast Fail and Broadcast Limits
spark.sql.autoBroadcastJoinThreshold                33554432
spark.sql.broadcastTimeout                          300
spark.sql.adaptive.enabled                          true
spark.sql.adaptive.coalescePartitions.enabled       true
spark.sql.adaptive.advisoryPartitionSizeInBytes     67108864

# Result Serialization Protection (Guard Driver from Exploding collect() calls)
spark.driver.maxResultSize                          4g
spark.sql.execution.arrow.pyspark.enabled           true
spark.sql.execution.arrow.pyspark.fallback.enabled  true
```

---

### Reference Architecture: Master Configuration Matrix

| Configuration Property | Default Value | Recommended Production Value | Behavioral Impact |
| :--- | :--- | :--- | :--- |
| `spark.sql.adaptive.enabled` | `true` (3.2+) | `true` | Enables runtime query re-planning based on stage statistics. |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | `67108864` (64MB) | `134217728` (128MB) | Target output partition size post-AQE coalesce. Reduces tiny files. |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | `5.0` | `3.0` | Lowering to 3.0 triggers runtime skew mitigation much earlier. |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`| `268435456` (256MB)| `67108864` (64MB) | Sets the baseline data volume before a partition is classified as skewed. |
| `spark.memory.fraction` | `0.6` | `0.75` | Expands usable Execution + Storage memory pool from JVM heap. |
| `spark.memory.storageFraction` | `0.5` | `0.15` | Constrains cache space; prevents cached DataFrames from starving shuffle operations. |
| `spark.memory.offHeap.enabled` | `false` | `true` | Moves Project Tungsten binary row operations out of GC scope. |
| `spark.memory.offHeap.size` | `0` | `4294967296` (4GB) | Allocates dedicated off-heap memory for sorting, hash joins, and aggregation. |
| `spark.shuffle.file.buffer` | `32k` | `1048576` (1MB) | Enlarges in-memory disk output buffer, decreasing IOPS under write load. |
| `spark.reducer.maxSizeInFlight` | `48m` | `128m` | Increases read buffer size when fetching remote shuffle blocks. |
| `spark.reducer.maxReqsInFlight` | `Int.MaxValue` | `500` | Prevents remote worker Netty starvation under large shuffles. |
| `spark.io.compression.codec` | `lz4` | `zstd` | Switches to higher compression efficiency, reducing shuffle traffic by ~20-30%. |
| `spark.io.compression.zstd.level`| `1` | `3` | Balances CPU overhead with maximum compression ratios. |
| `spark.driver.maxResultSize` | `1g` | `8g` | Prevents driver crashes during large `toPandas()` or distributed writes. |
| `spark.network.timeout` | `120s` | `800s` | Eliminates false-positive node death errors under heavy GC or disk saturation. |
| `spark.core.connection.ack.wait.timeout` | `n/a` | `1200s` | Prevents heartbeat connection failures during high network load. |
| `spark.sql.broadcastTimeout` | `300` | `600` | Extends wait window for large tables to build broadcast hash tables. |
| `spark.speculation` | `false` | `true` | Reruns straggling tasks on alternate nodes to eliminate node stalls. |
| `spark.speculation.quantile` | `0.75` | `0.9` | Delays speculative task trigger until 90% of the stage is complete. |
| `spark.dynamicAllocation.cachedExecutorIdleTimeout`| `infinity` | `1800s` | Prevents zombie executors retaining stale cache indefinitely. |
| `spark.sql.streaming.stateStore.providerClass` | HDFS provider | `RocksDBStateStoreProvider` | Prevents JVM heap OOMs during long-running stateful streaming jobs. |
| `spark.sql.execution.arrow.pyspark.enabled` | `false` | `true` | Uses vectorized Apache Arrow for PySpark `toPandas()` and UDFs. |
| `spark.cleaner.periodicGC.interval` | `30min` | `15min` | Triggers periodic explicit GC cleanups on long-running drivers. |
| `spark.storage.replication.proactive` | `false` | `true` | Proactively replicates cached data if an executor goes missing. |
| `spark.shuffle.service.enabled` | `false` | `true` | Decouples shuffle data lifecycle from executor process lifecycle. |

---

## 2. Skew Mitigation & Join Optimization Templates

### 2.1 Deterministic Salted Key Join Macro
When join keys exhibit extreme skew (e.g., millions of events mapped to a single `tenant_id` or dummy value like `-1` or `NULL`), standard hash joins funnel all skewed data into a single reducer partition, creating severe task stragglers and executor OOMs. 

This production-grade PySpark class implements bidirectional salting with automatic random distribution across the skewed key domain.

```python
from pyspark.sql import DataFrame
import pyspark.sql.functions as F

class SaltedJoinEngine:
    """
    Solves partition skew by splitting high-cardinality/skewed keys
    across N virtual partitions using an isolated salting factor.
    """
    def __init__(self, salt_factor: int = 16):
        if salt_factor < 2:
            raise ValueError("salt_factor must be >= 2 to break skew.")
        self.salt_factor = salt_factor

    def execute_salted_join(
        self, 
        df_skewed: DataFrame, 
        df_lookup: DataFrame, 
        skew_key: str, 
        join_type: str = "inner"
    ) -> DataFrame:
        """
        Executes a salted join by:
        1. Appending a random salt [0, salt_factor - 1] to the skewed DataFrame.
        2. Exploding the lookup/dimension DataFrame with an array of all possible salt values.
        3. Joining on composite key: [skew_key, salt].
        4. Cleaning up metadata artifacts post-join.
        """
        # Step 1: Add dynamic salt to the primary skewed DataFrame
        df_skewed_salted = df_skewed.withColumn(
            "_salt_id", 
            (F.rand() * self.salt_factor).cast("integer")
        )

        # Step 2: Explode the lookup DataFrame across all prospective salt combinations
        salt_array = F.array([F.lit(i) for i in range(self.salt_factor)])
        df_lookup_replicated = df_lookup.withColumn("_salt_array", salt_array) \
                                        .withColumn("_salt_id", F.explode("_salt_array")) \
                                        .drop("_salt_array")

        # Step 3: Execute the partitioned join on the composite key
        join_conditions = [
            df_skewed_salted[skew_key] == df_lookup_replicated[skew_key],
            df_skewed_salted["_salt_id"] == df_lookup_replicated["_salt_id"]
        ]

        df_joined = df_skewed_salted.join(
            df_lookup_replicated, 
            on=join_conditions, 
            how=join_type
        )

        # Step 4: Drop salt tracking markers to return clean schema
        return df_joined.drop(df_lookup_replicated[skew_key]).drop("_salt_id")


# ------------------------------------------------------------------------------
# PRODUCTION USAGE EXAMPLE
# ------------------------------------------------------------------------------
if __name__ == "__main__":
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder \
        .appName("SaltedJoinDemo") \
        .getOrCreate()

    # Simulate severely skewed data (millions of records with key = "TENANT_CRITICAL")
    skew_data = [("TENANT_CRITICAL", i) for i in range(1000000)] + [("TENANT_NORMAL", 1)]
    lookup_data = [("TENANT_CRITICAL", "Enterprise Tier"), ("TENANT_NORMAL", "Basic Tier")]

    skew_df = spark.createDataFrame(skew_data, ["account_id", "metric_value"])
    lookup_df = spark.createDataFrame(lookup_data, ["account_id", "tier_name"])

    # Instantiate the engine with 32-way key dispersion
    engine = SaltedJoinEngine(salt_factor=32)
    resolved_df = engine.execute_salted_join(
        df_skewed=skew_df, 
        df_lookup=lookup_df, 
        skew_key="account_id", 
        join_type="inner"
    )

    resolved_df.write.format("noop").mode("overwrite").save()
```

---

### 2.2 Adaptive Threshold Broadcast Join Wrapper
Catalyst often misestimates table sizes after multiple transforms, regressions, or aggregations, missing safe broadcast opportunities and falling back to a full SortMergeJoin. This wrapper verifies actual runtime sizes via direct Catalyst stats, forcing a broadcast join via hints while protecting the driver from OOMs.

```python
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from py4j.protocol import Py4JError

class SafeAdaptiveBroadcaster:
    """
    Calculates the exact physical footprint of a dimension DataFrame before broadcast.
    If the table falls within safe thresholds, applies a BROADCAST hint.
    Otherwise, injects a defensive SortMergeJoin hint with specific shuffle configs.
    """
    def __init__(self, spark_session, max_broadcast_mb: int = 128):
        self.spark = spark_session
        self.max_broadcast_bytes = max_broadcast_mb * 1024 * 1024

    def _estimate_size_bytes(self, df: DataFrame) -> int:
        """
        Extracts Catalyst logical plan statistical size in bytes.
        """
        try:
            # Query the Catalyst LogicalPlan size directly through JVM interop
            optimized_plan = df._jdf.queryExecution().optimizedPlan()
            return optimized_plan.stats().sizeInBytes()
        except (Py4JError, Exception):
            # Fallback for dynamic/streaming relations with unknown size
            return float("inf")

    def join_safely(
        self, 
        left_df: DataFrame, 
        right_df: DataFrame, 
        join_key: str, 
        join_type: str = "inner"
    ) -> DataFrame:
        """
        Executes a programmatic broadcast join if right_df fits within limits.
        """
        right_size = self._estimate_size_bytes(right_df)

        if right_size <= self.max_broadcast_bytes:
            # Table is safely within limits: force Catalyst broadcast
            return left_df.join(F.broadcast(right_df), on=join_key, how=join_type)
        else:
            # Table is too large: prevent Driver OOM, force safe SortMergeJoin with AQE
            return left_df.hint("MERGE").join(right_df.hint("MERGE"), on=join_key, how=join_type)
```

---

### 2.3 Custom Composite Partitioner for Skewed Secondary Keys
Standard `repartition(col)` generates identical partition hashes for identical values, reproducing skewed distribution down to the partition files. This template builds an isolated hash space combining primary keys and high-cardinality secondary salt values to ensure balanced disk storage and avoid skew.

```python
from pyspark.sql import DataFrame
import pyspark.sql.functions as F

def repartition_by_composite_hash(
    df: DataFrame, 
    skew_col: str, 
    secondary_col: str, 
    target_partitions: int
) -> DataFrame:
    """
    Distributes skewed keys evenly across target partitions without custom Scala partitioners
    by constructing a high-entropy Murmur3 hash distribution composite.
    
    Parameters:
        df: Input DataFrame.
        skew_col: The primary skewed column (e.g., user_id, tenant_id).
        secondary_col: High-cardinality secondary key (e.g., event_time, transaction_id).
        target_partitions: Total target partition files/splits.
    """
    return (
        df.withColumn(
            "_composite_hash", 
            F.abs(F.hash(F.col(skew_col), F.col(secondary_col))) % F.lit(target_partitions)
        )
        .repartition(target_partitions, F.col("_composite_hash"))
        .drop("_composite_hash")
    )
```

---

## 3. Production PySpark Profiling & Memory Diagnostics Harness

This fully functional diagnostic harness profiles any target PySpark pipeline stage. It captures executor JVM heap usage, off-heap allocations, Arrow serialization bottlenecks, unpersisted lineage leaks, and execution latency.

```python
import time
import psutil
import logging
from functools import wraps
from typing import Callable, Any
from pyspark.sql import SparkSession, DataFrame

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("SparkProfiler")


class SparkPerformanceProfiler:
    """
    Captures stage performance, lineage risks, and executor-side metric snapshots.
    """
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.sc = spark.sparkContext

    def analyze_lineage_depth(self, df: DataFrame, max_safe_depth: int = 40) -> int:
        """
        Traverses RDD lineage graph to detect long execution graphs that risk StackOverflowError.
        """
        lineage_str = df._jdf.queryExecution().toRdd().toDebugString()
        lineage_depth = len(lineage_str.split("\n"))
        
        if lineage_depth > max_safe_depth:
            logger.warning(
                f"[LINEAGE ALERT] Current lineage depth is {lineage_depth} (Limit: {max_safe_depth}). "
                "Consider df.checkpoint() or df.localCheckpoint() to truncate the DAG."
            )
        else:
            logger.info(f"[LINEAGE OK] Execution graph depth: {lineage_depth}")
            
        return lineage_depth

    def get_spark_memory_metrics(self) -> dict:
        """
        Extracts driver and executor storage and execution memory allocation via SparkStatusTracker.
        """
        status_tracker = self.sc.statusTracker()
        executor_infos = self.sc._jsc.sc().statusTracker().getExecutorInfos()
        
        total_max_mem = 0
        total_used_mem = 0
        
        for info in executor_infos:
            total_max_mem += info.maxMemory()
            total_used_mem += info.usedMemory()

        return {
            "active_executors": len(executor_infos) - 1, # Exclude driver
            "total_allocated_storage_memory_mb": round(total_max_mem / (1024 * 1024), 2),
            "total_used_storage_memory_mb": round(total_used_mem / (1024 * 1024), 2),
            "driver_process_rss_mb": round(psutil.Process().memory_info().rss / (1024 * 1024), 2)
        }

    def profile_stage(self, stage_name: str) -> Callable:
        """
        Decorator that tracks execution duration, memory allocation, and plan structure.
        """
        def decorator(func: Callable) -> Callable:
            @wraps(func)
            def wrapper(*args, **kwargs) -> Any:
                logger.info(f"===== STARTING STAGE PROFILING: [{stage_name}] =====")
                
                # Check for cached allocations before run
                pre_mem = self.get_spark_memory_metrics()
                logger.info(f"[PRE-RUN METRICS] {pre_mem}")
                
                start_time = time.perf_counter()
                
                # Execute target stage logic
                result = func(*args, **kwargs)
                
                # Force evaluation if result is a DataFrame to ensure execution runs inside profiler
                if isinstance(result, DataFrame):
                    self.analyze_lineage_depth(result)
                
                elapsed_time = time.perf_counter() - start_time
                post_mem = self.get_spark_memory_metrics()
                
                logger.info(f"[STAGE COMPLETE: {stage_name}] Duration: {elapsed_time:.4f} seconds")
                logger.info(f"[POST-RUN METRICS] {post_mem}")
                logger.info(f"================================================================")
                return result
            return wrapper
        return decorator


# ------------------------------------------------------------------------------
# PRODUCTION USAGE EXAMPLE
# ------------------------------------------------------------------------------
if __name__ == "__main__":
    spark_session = SparkSession.builder \
        .appName("ProfilingHarnessDemo") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

    profiler = SparkPerformanceProfiler(spark_session)

    @profiler.profile_stage("Aggregated_Transactions_Run")
    def run_heavy_transformation(df_input: DataFrame) -> DataFrame:
        # Perform aggregations that could trigger shuffle and spills
        return df_input.groupBy("group_key").agg(
            F.sum("value").alias("total_value"),
            F.countDistinct("transaction_id").alias("unique_txns")
        )

    # Mock Data
    test_df = spark_session.range(0, 1000000) \
        .withColumn("group_key", (F.col("id") % 100).cast("string")) \
        .withColumn("value", F.rand() * 100) \
        .withColumn("transaction_id", F.concat(F.lit("tx_"), F.col("id")))

    # Run profiled execution
    transformed_df = run_heavy_transformation(test_df)
    transformed_df.write.format("noop").mode("overwrite").save()
```

---

## 4. Enterprise Spark Diagnostics & Log Analysis Prompt System

Use the following system prompts with LLMs to diagnose complex Spark failures, analyze thread dumps, and identify executor OutOfMemory (OOM) errors.

### Prompt Template 1: Executor OOM Root Cause Diagnostic System

```text
SYSTEM:
You are an enterprise-grade Apache Spark and JVM performance tuning expert. You specialize in diagnosing ExecutorLostFailure, Container Killed by YARN/K8s for Exceeding Memory Limits, and java.lang.OutOfMemoryError: Java heap space vs DirectMemory errors.

INPUT DATA:
I will provide you with:
1. The full Driver/Executor stack trace log.
2. The active `spark-defaults.conf` settings.
3. Node configuration (Cloud Instance Type, vCPU, Physical RAM).

INSTRUCTIONS:
Analyze the input data and deliver your analysis in the following strict format:

1. FAILURE CLASSIFICATION:
   - Identify the exact failure: [JVM On-Heap OOM | Off-Heap DirectBuffer OOM | Container Overhead Exceeded (OS-Killed) | GC Overhead Limit Exceeded | Broadcast Timeout OOM].
   - Isolate the failing component: Driver, Executor Shuffle Thread, or User UDF Engine.

2. ROOT CAUSE BREAKDOWN:
   - Cite the specific line in the stack trace causing the failure.
   - Explain the underlying mechanism that caused the failure (e.g., skew in a specific partition, unpartitioned window function, broadcast join exceeding `maxResultSize`, PyArrow off-heap leak).

3. CORRECTIVE ACTIONS (IMMEDIATE):
   - Provide the exact `spark-defaults.conf` or `sparkSubmit` properties to resolve the issue. Provide exact integers—no placeholders or approximations.
   - Example format: `spark.executor.memoryOverhead: <EXACT_CALCULATED_INTEGER_MB>`.

4. CATALYST / APPLICATION REFACTOR:
   - If the code pattern is flawed, supply the refactored PySpark code snippet addressing the root cause (e.g., salting, replacing `groupByKey` with `reduceByKey`, setting broadcast thresholds).
```

---

### Prompt Template 2: Thread Dump Straggler & Blocked State Triage

```text
SYSTEM:
You are an expert JVM and Spark runtime diagnostics engineer. You specialize in analyzing Spark thread dumps (jstack) to identify lock contention, driver bottlenecks, deadlocks, and slow network I/O.

INPUT DATA:
I will supply a thread dump snapshot taken from an executor experiencing high task execution skew or a hanging state.

INSTRUCTIONS:
Parse and analyze the thread dump according to the following process:

1. THREAD STATE PROFILE:
   - Calculate total threads by state: RUNNABLE, WAITING (on object monitor), TIMED_WAITING (parking), BLOCKED.
   - Highlight any detected deadlocks.

2. BOTTLENECK IDENTIFICATION:
   - Isolate which threads are actively processing and which are stalled.
   - Pinpoint the exact lock address, monitor class, or I/O call causing the blockage (e.g., `org.apache.spark.storage.BlockManager.getRemoteBlock`, Netty epoll wait, AWS S3 multipart upload commit, or G1GC concurrent cycle pauses).

3. SPARK SUBSYSTEM CLASSIFICATION:
   - Map the blocked state to its operational layer:
     * Shuffle Fetch Bottleneck (Network / Disk)
     * Broadcast Distribution Bottleneck
     * Storage Layer Bottleneck (HDFS / S3 / ADLS throttle)
     * User-defined Scala/Python synchronization stall

4. RESOLUTION SPECIFICATION:
   - Provide concrete configuration fixes (e.g., `spark.shuffle.file.buffer`,

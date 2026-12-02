---
title: Debugging PySpark OOM Errors: Memory Tuning and Handling Skew Joins
published: true
tags: python, devops, tutorial, programming
---

If you run Apache Spark workloads on Kubernetes or YARN, you have likely encountered `Exit Code 137`. The container suddenly disappears, the node reports a `SIGKILL`, and your cloud bill climbs as retried executors repeat the exact same failure pattern.

Most teams react by simply increasing `spark.executor.memory`. However, without understanding how Spark allocates its memory pool between user workloads, storage, execution, and off-heap buffers, blindly throwing gigabytes at executor heaps often accelerates garbage collection pauses rather than resolving root causes.

Here is how to isolate memory bottlenecks, tame data skew, and configure Spark for high-throughput production jobs.

---

### 1. Demystifying the Memory Model and Exit Code 137

When Kubernetes kills an executor pod with exit code 137, it is almost never a standard JVM `OutOfMemoryError`. It is an OS-level OOM killer invocation triggered because total container memory usage breached its requested limit.

Spark splits container memory into two primary zones:
1. **JVM Heap (`spark.executor.memory`)**
2. **Off-Heap / Overhead (`spark.executor.memoryOverhead`)**

Within the JVM heap, Spark reserves 300MB for engine safety, then divides the remaining memory between User Memory (40% by default) and Unified Spark Memory (60% by default). Spark Memory is further shared dynamically between Execution (shuffles, joins, sorts) and Storage (caches, broadcasts).

If you use PySpark, data crossing the Py4J gateway or serialized via PyArrow operates outside the JVM heap. If off-heap overhead is left at its default (the max of 384MB or 10% of executor memory), high-concurrency Python workers or heavy shuffle buffers instantly trigger container eviction.

#### The Fix: Calculate Realistic Overhead

For PySpark workloads with heavy transformations or external libraries, increase the overhead ratio to 20–25%:

```bash
# Example config for 16GB executor memory with PySpark workloads
--conf spark.executor.memory=16g \
--conf spark.executor.memoryOverhead=4g \
--conf spark.memory.fraction=0.75 \
--conf spark.memory.storageFraction=0.30
```

By lowering `spark.memory.storageFraction` to 0.30, you allocate 70% of Spark's internal pool to Execution memory, preventing expensive disk spills during sorting and hash aggregations.

---

### 2. Mitigate Data Skew with Adaptive Query Execution (AQE)

Data skew occurs when an asymmetric key distribution forces 95% of your records into a tiny handful of partitions. In the Spark UI, this appears as 199 tasks finishing in seconds while Task 200 hangs for twenty minutes before failing with a shuffle fetch failure.

Starting in Spark 3.x, Adaptive Query Execution (AQE) dynamically detects skew during shuffle stages and splits oversized partitions into smaller, parallel sub-partitions.

Activate and tune AQE skew handling with these properties:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("ProductionTuning") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.skewJoin.enabled", "true") \
    .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3") \
    .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "134217728") \
    .getOrCreate()
```

- `skewedPartitionFactor`: A partition is considered skewed if its size exceeds 3 times the median partition size.
- `skewedPartitionThresholdInBytes`: Skew splitting will only kick in if the partition exceeds this size (128MB in this example), ensuring you do not introduce unnecessary task scheduling overhead on smaller datasets.

---

### 3. Programmatic Salting for Severe Key Skew

When AQE cannot resolve extreme skew (such as non-equi joins or skew on null/default keys), apply manual salting to distribute hotspot keys across distinct partitions:

```python
import pyspark.sql.functions as F

# Step 1: Add a random salt (0 to 3) to the skewed driving DataFrame
salted_df = large_skewed_df.withColumn("salt", F.concat(F.col("join_key"), F.lit("_"), (F.rand() * 4).cast("int")))

# Step 2: Explode the lookup DataFrame across all possible salt factors
lookup_df_replicated = small_df.withColumn("salt_array", F.array([F.lit(i) for i in range(4)])) \
    .withColumn("salt_factor", F.explode("salt_array")) \
    .withColumn("salt", F.concat(F.col("join_key"), F.lit("_"), F.col("salt_factor")))

# Step 3: Execute the join on the salted key to achieve uniform partition sizes
balanced_joined_df = salted_df.join(lookup_df_replicated, on="salt", how="inner").drop("salt", "salt_factor", "salt_array")
```

---

### Take Your Spark Engineering Further

Getting Spark jobs running reliably in production requires moving beyond standard configurations and understanding the internals of Catalyst optimization, memory lifecycle boundaries, and streaming state stores.

If you want an exhaustive, production-grade guide with end-to-end tuning templates, check out [The Production Apache Spark Tuning Engine](https://rahuldubey15.gumroad.com/l/apache-spark-optimization-engine) ($19).

The full playbook includes:
- Complete memory sizing equations and off-heap Tungsten configuration recipes.
- Catalyst optimization blueprints and query plan debugging playbooks.
- Production patterns for Structured Streaming state stores (RocksDB vs. HDFS).
- Ready-to-deploy configurations for Kubernetes, Databricks, and AWS EMR.
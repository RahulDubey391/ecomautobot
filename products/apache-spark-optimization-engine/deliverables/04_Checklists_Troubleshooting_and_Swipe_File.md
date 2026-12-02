# Module 4: Master OOM Triage Checklist, Spark UI Audit Rubric & Swipe File

---

## 1. The Production OOM Triage Decision Tree

When an Apache Spark job fails due to an Out Of Memory (OOM) event or node eviction, standard logs often display vague exceptions (`ExecutorLostFailure`, `Exit code 137`, or `Connection reset by peer`). Use this structured triage engine to pinpoint the precise failure domain within 5 minutes.

```
                                [ Spark Job Failure ]
                                          |
                     Is the failure on the Driver or Executor?
                                    /           \
                           Driver  /             \ Executor
                                  /               \
            +------------------------+      +------------------------+
            | Check Driver Logfiles  |      | Identify Exit Code     |
            +------------------------+      +------------------------+
                        |                                |
            Is "Java heap space" present?       +--------+--------+
                    /        \                  |                 |
             YES   /          \  NO         Exit Code 137     Exit Code 1
                  v            v           (SIGKILL / OOM)    (JVM Error)
         [Pattern D1]     [Pattern D2]          |                 |
         Uncapped         Metastore/RPC   Is container       Is "Java heap space"
         Collect/Broadcast Flood          killed by YARN/K8s? in executor stderr?
                                               /     \             /     \
                                         YES  /       \ NO     YES/       \ NO
                                             v         v         v         v
                                        [Pattern E1] [Pattern E2] [Pattern E3] [Pattern E4]
                                        Off-Heap /   OS Memory    On-Heap Data PySpark
                                        PyArrow      Starvation   Skew / Spill UDF Leak
```

### OOM Triage Matrix

| Error Signature | Fault Domain | Immediate Diagnostic Commands | Definitive Resolution Configuration |
| :--- | :--- | :--- | :--- |
| `java.lang.OutOfMemoryError: Java heap space` (Driver logs) | **Driver On-Heap** | `grep -i "collect\|toPandas" src/` <br> `grep -i "BroadcastExchangeExec" plan.txt` | `spark.driver.memory` $\uparrow$ <br> `spark.sql.autoBroadcastJoinThreshold = -1` (test) <br> Replace `.collect()` with `.toLocalIterator()` or storage write |
| `Container killed by YARN for exceeding memory limits` / K8s `ExitCode: 137 (OOMKilled)` | **Executor Off-Heap / Native Memory** | `kubectl describe pod <pod_name>` <br> Check: `Memory Overhead Exceeded` vs `cgroup limit` | `spark.executor.memoryOverhead` $\uparrow$ <br> Calculate: $\max(384\text{MB}, 0.10 \times \text{ExecMemory})$ <br> Set: `spark.executor.memoryOverheadFactor = 0.20` |
| `java.lang.OutOfMemoryError: Java heap space` (Executor logs) | **Executor On-Heap (Data Skew / Spill Failure)** | Inspect Spark UI Stages $\rightarrow$ Max vs. 75th percentile Task Deserialization/Shuffle Read | `spark.sql.shuffle.partitions` $\uparrow$ <br> Enable AQE: `spark.sql.adaptive.skewJoin.enabled = true` <br> `spark.memory.fraction = 0.80` |
| `org.apache.spark.api.python.PythonException: Python worker exited unexpectedly` | **PySpark Worker Native Memory** | `top -b -n 1 -u spark` inside container <br> Scan for Arrow streaming fragmentation | `spark.python.worker.memory = 512m` <br> Set: `spark.executorEnv.ARROW_DEFAULT_MEMORY_POOL = system` <br> Batch iterate UDFs (`@pandas_udf`) |
| `ExecutorLostFailure: Remote RPC client disassociated` / `Heartbeat missing` | **GC Pauses / Thread Starvation** | Inspect Executor Logs: `grep -i "Total GC time" stdout` <br> Check if GC time $> 10\%$ of Task Duration | Transition to G1GC: `-XX:+UseG1GC` <br> `-XX:InitiatingHeapOccupancyPercent=35` <br> Reduce executor cores to 4 or 5 |

---

### Step-by-Step Triage Execution Commands

#### 1. Confirm Kubernetes or YARN CGroup Termination
Run this diagnostic command directly against your cluster control plane to extract the hardware termination event:

```bash
# Kubernetes: Inspect if container was terminated by node OOM killer (exit code 137)
kubectl get pods -l spark-app-selector=your-app-id \
  -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[*].lastState.terminated.reason}{"\tExitCode:"}{.status.containerStatuses[*].lastState.terminated.exitCode}{"\n"}{end}' \
  | grep -E "OOMKilled|137"

# YARN: Extract container diagnostics from Resource Manager CLI
yarn logs -applicationId application_1699999999999_0001 | \
  grep -E -C 3 "Container killed by YARN for exceeding memory limits"
```

#### 2. Verify Off-Heap vs. On-Heap Deficits via Executor JMX/Process Dumps
If the container was killed by Exit Code 137, execute a live thread and memory diagnostic within a reproduction pod:

```bash
# Target the active Spark executor PID
SPARK_PID=$(jps | grep CoarseGrainedExecutorBackend | awk '{print $1}')

# 1. Print current JVM Heap configuration vs used memory
jcmd $SPARK_PID VM.flags -all | grep -E "MaxHeapSize|InitialHeapSize"
jstat -gcutil $SPARK_PID 1000 5

# 2. Extract Linux native process memory mapping (inspect [anon] blocks = off-heap/PyArrow/JNI allocations)
pmap -x $SPARK_PID | sort -k 3 -n -r | head -n 30
```

---

## 2. Spark UI Deep-Dive Audit Rubric

When auditing an active or completed Spark application, run every stage through this quantitative audit checklist.

```
                          [ SPARK UI STAGE TAB ]
                                    |
          +-------------------------+-------------------------+
          |                                                   |
[ Task Metric Distribution ]                        [ Aggregate Metrics ]
          |                                                   |
Are Max metrics > 3x 75th percentile?           Check "Spill (Memory)" vs
          |                                         "Spill (Disk)"
     +----+----+                                              |
     |         |                                      +-------+-------+
    YES        NO                                     |               |
     |         |                                 Spill > 0      Spill == 0
     v         v                                      |               |
Severe Data  Homogeneous                         High Memory    Check Shuffle
Skew         Distribution                        Starvation     Read / Network
```

### Spark UI Quantitative Inspection Protocol

```
+-----------------------------------------------------------------------------------------+
| STEP 1: STAGE SUMMARY METRICS TABLE                                                     |
|                                                                                         |
| Metric               Min      25th %ile   Median   75th %ile   95th %ile   Max          |
| Duration             1.2 s    1.4 s       1.5 s    1.8 s       12.1 s      4.2 min  <-- [!] SKEW |
| Task Deserialization 12 ms    15 ms       14 ms    18 ms       22 ms       45 ms        |
| GC Time              40 ms    52 ms       55 ms    61 ms       1.2 s       38.4 s   <-- [!] GC LOCK |
| Spill (Memory)       0 B      0 B         0 B      0 B         1.2 GB      14.8 GB  <-- [!] SPILL |
| Spill (Disk)         0 B      0 B         0 B      0 B         240 MB      3.1 GB       |
+-----------------------------------------------------------------------------------------+
```

### Spark UI Red-Flag Audit Matrix

| UI Location | Observed Metric / Visual Pattern | Quantitative Condition | Root Cause Diagnostic | Direct Configuration Fix |
| :--- | :--- | :--- | :--- | :--- |
| **Stages Tab** $\rightarrow$ Metric Distribution | Max Duration $\gg$ 75th Percentile Duration | $\frac{\text{Max Duration}}{\text{Median Duration}} > 3.0$ | **Severe Data Skew**: Single partition processes orders of magnitude more records than sibling tasks. | `spark.sql.adaptive.enabled = true`<br>`spark.sql.adaptive.skewJoin.enabled = true`<br>`spark.sql.adaptive.skewJoin.skewedPartitionFactor = 3` |
| **Stages Tab** $\rightarrow$ Aggregate Metrics | Spill (Memory) and Spill (Disk) are visible | $\text{Spill (Disk)} > 0$ | **Execution Memory Starvation**: Working set (Sort/Aggregate) exceeds available execution space in `spark.memory.fraction`. | Double partition count via `repartition()` or configure:<br>`spark.sql.shuffle.partitions = (InputDataBytes / 134217728)`<br>`spark.memory.fraction = 0.80` |
| **Executors Tab** | GC Time / Task Time Ratio | $\frac{\sum \text{Task GC Time}}{\sum \text{Task Time}} > 0.10$ | **Garbage Collection Thrashing**: Millions of short-lived Java objects causing frequent Stop-The-World mark-sweep events. | Switch to G1GC.<br>`-XX:G1HeapRegionSize=32m`<br>`-XX:InitiatingHeapOccupancyPercent=35`<br>Check for `.map(row -> new Object())` patterns. |
| **SQL/AQE Tab** | `SortMergeJoin` with large `Exchange hashpartitioning` | Data size of one side $< 100\text{MB}$ | **Inefficient Join Strategy**: Engine elected a full shuffle join instead of broadcasting a lightweight lookup table. | `spark.sql.autoBroadcastJoinThreshold = 67108864` (64MB)<br>Use explicit Hint: `/*+ BROADCAST(small_table) */` |
| **Stages Tab** | Task Deserialization Time is elevated | $\text{Task Deser} > 1.0\text{ s}$ | **Bloated Task Closures**: A massive Python/Java object or un-broadcast dictionary was serialized into every task configuration. | Run `sys.getsizeof()` on serialized objects.<br>Explicitly broadcast state using `sc.broadcast()`. Avoid referencing local driver dataframes inside maps. |
| **Executors Tab** | Disk Usage on Executors approaches Capacity | Disk fills up during Sort/Shuffle stages | **Shuffle Amplification / Explosion**: Cartesian joins or inadequate compression causing multi-terabyte uncompressed shuffle output. | Check join predicates for cartesian explosion.<br>Set: `spark.shuffle.compress = true`<br>`spark.io.compression.codec = lz4` |

---

## 3. Low-Pause Garbage Collection (G1GC) Production Cheat Sheet

Standard parallel garbage collection (`ParallelGC`) causes significant Stop-the-World (STW) pauses when executor heaps scale past 16 GB. For Spark heaps between 16 GB and 64 GB, standardizing on G1GC with proactive pause targets prevents connection drops, unblocks heartbeat listeners, and mitigates `ExecutorLostFailure`.

```
        SPARK EXECUTOR HEAP SPACE (e.g. 32 GB TOTAL)
+-------------------------------------------------------------+
|                     G1 Heap Regions (32MB Each)             |
|  +-------+  +-------+  +-------+  +-------+  +-------+     |
|  | Eden  |  | Surv  |  | Free  |  | Old   |  | Old   |     |
|  +-------+  +-------+  +-------+  +-------+  +-------+     |
|  +-------+  +-------+  +-------+  +-------+  +-------+     |
|  | Old   |  | Free  |  | Humong|  | Eden  |  | Surv  |     |
|  +-------+  +-------+  +-------+  +-------+  +-------+     |
+-------------------------------------------------------------+
        ^
        |-- Humongous Allocation Trap: Objects > 50% Region Size (16MB)
            bypass young gen and write directly to Old Gen, 
            triggering concurrent mark cycles and premature STW GC!
```

### Production G1GC Flag Parameters

```bash
# ==============================================================================
# SPARK PRODUCTION G1GC CONFIGURATION (Executors: 16 GB - 64 GB Heap)
# Append this verbatim to: spark.executor.extraJavaOptions
# ==============================================================================
-XX:+UseG1GC \
-XX:InitiatingHeapOccupancyPercent=35 \
-XX:MaxGCPauseMillis=200 \
-XX:G1ReservePercent=15 \
-XX:G1HeapRegionSize=32m \
-XX:+ParallelRefProcEnabled \
-XX:+UnlockDiagnosticVMOptions \
-XX:G1SummarizeRSetStatsPeriod=0
```

### G1GC Configuration Rationale & Tuning Levers

| JVM Flag | Recommended Value | Engineering Purpose | Failure Mode if Misconfigured |
| :--- | :--- | :--- | :--- |
| `-XX:+UseG1GC` | Active | Selects the Garbage-First collector designed for multi-gigabyte partitioned heaps. | Deprecated `ParallelGC` pauses cluster for minutes during OldGen mark-sweep on heaps $>16\text{GB}$. |
| `-XX:InitiatingHeapOccupancyPercent` | `35` (Default: 45) | Triggers the concurrent marking cycle earlier at 35% Old Generation occupancy. | If set too high (e.g., $>60$), allocation rate outpaces GC cycle, inducing catastrophic **To-space Exhaustion** (Full STW GC). |
| `-XX:MaxGCPauseMillis` | `200` | Target ceiling for STW pauses during young-generation evacuations. | Setting too low ($<50\text{ms}$) causes G1 to run continuously, starving the CPU of application execution cycles. |
| `-XX:G1ReservePercent` | `15` (Default: 10) | Headroom buffer held unallocated to prevent spillover during concurrent evacuations. | Setting $<10$ with heavy object instantiation causes immediate promotion failures and synchronous full garbage collections. |
| `-XX:G1HeapRegionSize` | `32m` | Sets logical chunk region size. Must be a power of 2 ($1\text{m}$ to $32\text{m}$). Max is 32MB. | If left at default ($1\text{m}-4\text{m}$), any Spark partition/buffer $>16\text{MB}$ becomes a **Humongous Object**, forcing premature Old Gen allocations. |
| `-XX:+ParallelRefProcEnabled` | Active | Parallelizes the processing of Weak, Soft, and Phantom references via multiple GC worker threads. | Single-threaded reference processing leads to multi-second delays after massive shuffle operations. |

---

## 4. Cloud Infrastructure & Cost Reduction Formulas

Eliminate cloud overprovisioning using deterministic physical sizing calculations rather than arbitrary node selections.

### Instance Rightsizing Mathematical Framework

Calculate your target executor memory, overhead, and core layouts using the following system of equations:

#### 1. Core Allocation Rule
Assign 4 to 5 vCPUs per executor to balance I/O throughput with GC parallelization limits:
$$\text{ExecCores} \in [4, 5]$$

#### 2. Node Usable Core Constraint
Given a raw VM with $C_{\text{node}}$ physical cores, reserve 1 core for Node Agent/OS Daemon processes:
$$C_{\text{usable}} = C_{\text{node}} - 1$$
$$\text{ExecutorsPerNode} = \lfloor \frac{C_{\text{usable}}}{\text{ExecCores}} \rfloor$$

#### 3. Memory Allocation Split
For total node RAM $M_{\text{node}}$, allocate $M_{\text{system}} = \max(2\text{GB}, 0.05 \times M_{\text{node}})$ for the OS and daemons:
$$M_{\text{usable}} = M_{\text{node}} - M_{\text{system}}$$
$$M_{\text{total\_exec}} = \frac{M_{\text{usable}}}{\text{ExecutorsPerNode}}$$

#### 4. Overhead vs. Heap Partitioning
Balance the execution memory budget with safe off-heap headroom ($M_{\text{overhead}}$) using an explicit allocation:
$$M_{\text{overhead}} = \max(384\text{MB}, \ 0.15 \times M_{\text{total\_exec}})$$
$$M_{\text{heap}} = M_{\text{total\_exec}} - M_{\text{overhead}}$$

```
[ PHYSICAL HOST MEMORY LAYOUT (e.g. AWS r5.4xlarge: 16 vCPU, 128 GB RAM) ]
+-------------------------------------------------------------------------+
| OS / Daemon Headroom: 4 GB RAM + 1 vCPU Dedicated                      |
+-------------------------------------------------------------------------+
| [Executor 1] 5 vCPUs | [Executor 2] 5 vCPUs | [Executor 3] 5 vCPUs     |
| 35 GB JVM Heap       | 35 GB JVM Heap       | 35 GB JVM Heap           |
| 6 GB Memory Overhead | 6 GB Memory Overhead | 6 GB Memory Overhead     |
+-------------------------------------------------------------------------+
```

### Spot / Preemptible Instance Resiliency Formula

When operating on Spot (AWS), Preemptible (GCP), or Spot (Azure) nodes, worker termination without shuffle replication causes cascaded stage recalculation storms. Use these production configurations to eliminate recomputation cascades:

```ini
# Decommissioning Protection Pipeline
spark.decommission.enabled=true
spark.storage.decommission.enabled=true
spark.storage.decommission.shuffleBlocks.enabled=true
spark.storage.decommission.rddBlocks.enabled=true

# Dynamic Migration Flags
spark.network.timeout=800s
spark.stage.maxConsecutiveAttempts=8
spark.blacklist.enabled=true
spark.blacklist.speculation.maxFailedExecutorsPerNode=2

# AQE Adaptive Partition Merging (Prevents fetch failures post-eviction)
spark.sql.adaptive.coalescePartitions.enabled=true
spark.sql.adaptive.coalescePartitions.minPartitionSize=16777216
```

---

## 5. Production Configuration Swipe File (The "Golden Configs")

Deploy these fully resolved, enterprise-grade configuration profiles directly to your `spark-defaults.conf` or application submission pipelines.

### Profile A: Heavy Shuffle / Large-Scale Join Engine

Use this template for multi-terabyte ETL workloads performing intensive transformations, large groupings, and wide joins prone to data skew.

```ini
# ==============================================================================
# PROFILE A: LARGE-SCALE SHUFFLE & ANTI-SKEW (Batch Size: > 1 TB)
# Architecture: Core ETL, Large-Scale Joins, Aggregations
# ==============================================================================

# Resource Allocations (Tuned for 8-core, 64GB VM Nodes)
spark.executor.instances=40
spark.executor.cores=5
spark.executor.memory=28g
spark.executor.memoryOverhead=6g
spark.driver.cores=4
spark.driver.memory=16g
spark.driver.maxResultSize=8g

# Adaptive Query Execution (AQE) Engine
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true
spark.sql.adaptive.coalescePartitions.initialPartitionNum=2000
spark.sql.adaptive.advisoryPartitionSizeInBytes=134217728
spark.sql.adaptive.skewJoin.enabled=true
spark.sql.adaptive.skewJoin.skewedPartitionFactor=3
spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes=268435456

# Memory Optimization & Unified Storage Management
spark.memory.fraction=0.75
spark.memory.storageFraction=0.20
spark.cleaner.periodicGC.interval=15min

# Shuffle Pipeline & Network Resiliency
spark.shuffle.compress=true
spark.shuffle.file.buffer=1m
spark.sql.shuffle.partitions=1200
spark.io.compression.codec=zstd
spark.io.compression.zstd.level=3
spark.reducer.maxSizeInFlight=128m
spark.reducer.maxReqsInFlight=32
spark.core.connection.ack.wait.timeout=600s
spark.network.timeout=800s

# G1GC Garbage Collection Configuration
spark.executor.extraJavaOptions=-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35 -XX:MaxGCPauseMillis=200 -XX:G1ReservePercent=15 -XX:G1HeapRegionSize=32m -XX:+ParallelRefProcEnabled
spark.driver.extraJavaOptions=-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35 -XX:MaxGCPauseMillis=200 -XX:G1ReservePercent=15 -XX:G1HeapRegionSize=32m
```

---

### Profile B: Low-Latency Structured Streaming Engine

Use this template for continuous 24/7 Spark Structured Streaming pipelines reading from event streams (e.g., Apache Kafka) writing into storage formats like Delta Lake or Apache Iceberg with micro-batch intervals between 500ms and 10s.

```ini
# ==============================================================================
# PROFILE B: HIGH-THROUGHPUT STRUCTURED STREAMING
# Architecture: 24/7 Continuous / Micro-batch (Kafka -> Delta/Iceberg)
# ==============================================================================

# Deterministic Executor Allocation (Dynamic Allocation OFF for Streaming)
spark.dynamicAllocation.enabled=false
spark.executor.instances=12
spark.executor.cores=4
spark.executor.memory=14g
spark.executor.memoryOverhead=3g
spark.driver.cores=4
spark.driver.memory=8g

# Streaming Performance & State Management
spark.sql.streaming.checkpointLocation=/mnt/lake/checkpoints/active_stream
spark.sql.streaming.minBatchesToRetain=30
spark.sql.streaming.stopTimeout=60s
spark.streaming.kafka.consumer.cache.enabled=true
spark.streaming.kafka.maxRatePerPartition=50000

# Off-Heap Execution to Eliminate Micro-Batch GC Invocations
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=4294967296

# Micro-Batch Shuffle Rules
spark.sql.shuffle.partitions=48
spark.sql.adaptive.enabled=false

# Aggressive Object Recovery Engine
spark.cleaner.referenceTracking=true
spark.cleaner.referenceTracking.blocking=false
spark.cleaner.referenceTracking.cleanCheckpoints=true

# Low-Pause Garbage Collector (100ms Target Ceiling)
spark.executor.extraJavaOptions=-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=30 -XX:MaxGCPauseMillis=100 -XX:G1ReservePercent=20 -XX:G1HeapRegionSize=16m -XX:+ParallelRefProcEnabled
```

---

### Profile C: High-Performance Vectorized PySpark Engine

Use this template for large-scale data science and feature engineering workloads using Pandas UDFs, PyArrow tabular transfers, and distributed ML pipelines.

```ini
# ==============================================================================
# PROFILE C: PYSPARK VECTORIZED ANALYTICS / ARROW / ML
# Architecture: Heavy Pandas UDFs, Native ML, Arrow Transformations
# ==============================================================================

# Balanced Compute Framework
spark.executor.instances=20
spark.executor.cores=4
spark.executor.memory=16g
# Heavy native memory overhead for off-heap PyArrow allocations
spark.executor.memoryOverhead=8g
spark.driver.memory=16g

# Python Worker and IPC Vectorization Settings
spark.sql.execution.arrow.pyspark.enabled=true
spark.sql.execution.arrow.pyspark.fallback.enabled=false
spark.sql.execution.arrow.maxRecordsPerBatch=20000
spark.python.worker.reuse=true
spark.python.worker.memory=2g

# System Environment Pass-Through for Memory Safety
spark.executorEnv.ARROW_DEFAULT_MEMORY_POOL=system
spark.executorEnv.PYTHONHASHSEED=0
spark.executorEnv.MALLOC_CONF=dirty_decay_ms:1000,muzzy_decay_ms:1000

# AQE Feature Acceleration
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true

# Garbage Collection
spark.executor.extraJavaOptions=-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35 -XX:MaxGCPauseMillis=150 -XX:G1HeapRegionSize=16m
```

---

## 6. Spark UI Anomaly Diagnostic Playbook

Use this systematic workflow to isolate and fix performance issues flagged in the Spark UI.

```
Stage Failure / Task Slowness Identified
  │
  ├─► Check Task Metrics in Spark UI
  │     │
  │     ├─► Problem: Skew (Max duration > 3x 75th percentile)
  │     │     │
  │     │     ├─► Resolution 1: Check join keys for nulls or high-frequency sentinel values.
  │     │     │     Salt key or null-filter before join:
  │     │     │     df = df.withColumn("join_key", when(col("k").isNull(), concat(lit("null_"), rand())).otherwise(col("k")))
  │     │     │
  │     │     └─► Resolution 2: Enable AQE Skew Join:
  │     │           spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
  │     │           spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3")
  │     │
  │     ├─► Problem: High Disk Spill (Spill (Memory) > 0, Spill (Disk) > 0)
  │     │     │
  │     │     ├─► Resolution 1: Increase target shuffle partition count:
  │     │     │     spark.conf.set("spark.sql.shuffle.partitions", str(current_partitions * 3))
  │     │     │
  │     │     └─► Resolution 2: Adjust memory manager fraction for execution:
  │     │           spark.conf.set("spark.memory.fraction", "0.80")
  │     │           spark.conf.set("spark.memory.storageFraction", "0.15")
  │     │
  │     └─► Problem: High GC Overhead (GC Time > 10% of total task duration)
  │           │
  │           ├─► Resolution 1: Switch from parallel collections to G1GC with 32MB regions.
  │           │     Add JVM Options: -XX:+UseG1GC -XX:G1HeapRegionSize=32m
  │           │
  │           └─► Resolution 2: Ensure broadcast variables are used instead of large object closures.
  │                 broadcast_dict = sc.broadcast(large_lookup_dictionary)
  │
  └─► Check Stage Event Timeline
        │
        ├─► Problem: Extended Scheduler Delay (Tasks wait seconds before launch)
        │     └─► Resolution: Worker core saturation or driver event queue blocked.
        │           Reduce driver metrics frequency: spark.ui.retainedStages=1000 -> 200
        │
        └─► Problem: High Task Deserialization (> 1-2 seconds per task)
              └─► Resolution: Serialized code contains outer class instances or huge collection definitions.
                    Decouple functions into top-level modules; broadcast read-only references.
```

---

## 7. Master Production Deployment Checklist

Execute this checklist before running production pipelines with new data volumes or infrastructure profiles.

```markdown
### Pre-Flight Production Validation Checklist

#### 1. Cluster Topology & Physical Infrastructure
- [ ] vCPU-to-Executor mapping matches the [4, 5] golden ratio (`spark.executor.cores=4` or `5`).
- [ ] Explicit memory headroom calculated: `spark.executor.memoryOverhead` set to >= 15% of total executor memory.
- [ ] Dynamic Allocation bounds locked: `spark.dynamicAllocation.minExecutors` and `spark.dynamicAllocation.maxExecutors` defined (no unbounded autoscale).
- [ ] Decommissioning flags enabled if running on spot or preemptible instances (`spark.decommission.enabled=true`).

#### 2. Engine Memory Allocation
- [ ] G1GC collector active with 32MB logical region sizing (`-XX:+UseG1GC -XX:G1HeapRegionSize=32m`).
- [ ] `spark.memory.fraction` configured to 0.75 or 0.80 for high-shuffle workloads.
- [ ] `spark.memory.storageFraction` dropped to 0.15–0.20 unless explicit caching is required.
- [ ] Off-Heap memory provisioned if using heavy native/Arrow vectorized logic (`spark.memory.offHeap.enabled=true`).

#### 3. Adaptive Query Execution (AQE) Validation
- [ ] `spark.sql.adaptive.enabled` set to `true`.
- [ ] `spark.sql.adaptive.skewJoin.enabled` active with a fallback factor of 3 (`spark.sql.adaptive.skewJoin.skewedPartitionFactor=3`).
- [ ] `spark.sql.adaptive.coalescePartitions

# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

## 1. Exhaustive Backpressure Debugging Playbook

Backpressure in Apache Flink occurs when downstream operators cannot process incoming records at the rate upstream operators produce them. Because Flink uses a credit-based flow control mechanism at the Netty transport layer, backpressure propagates upstream until it reaches the ingest sources (e.g., Kafka, Pulsar), slowing down consumer read rates.

### 1.1 The 4-Step Triage Sequence

```
[Step 1: Locate Bottleneck] ──> [Step 2: Inspect Buffers] ──> [Step 3: Thread Dump Profile] ──> [Step 4: Subsystem Isolation]
       │                                 │                                    │                                  │
Identify furthest               Verify OutPoolUsage ≈ 1.0            Isolate thread state:              Differentiate:
downstream task with            and InPoolUsage ≈ 1.0 on             - TIMED_WAITING (RocksDB)          - CPU Saturation
Backpressure Ratio > 0.5        source; High InPoolUsage             - BLOCKED (Locks)                  - I/O / Lakehouse Latency
and low downstream pressure.    on consumer.                         - RUNNABLE (CPU Spin)              - GC Pauses
```

#### Step 1: Identify the Root-Cause Task (Locate the Victim vs. Perpetrator)
1. Navigate to the Flink Web UI > **Job Graph**.
2. Select the **BackPressure** tab. Flink calculates the backpressure ratio as:
   $$\text{BackPressure Ratio} = \frac{\text{Time task thread was blocked on buffer requests}}{\text{Total sampling duration}}$$
3. Find the operator pipeline segment where backpressure transitions from high to low:
   - **Upstream Operator**: Backpressure Ratio $\ge 0.5$ (OK/Red).
   - **Downstream Operator**: Backpressure Ratio $< 0.1$ (Green/Normal), but its **Busy Time Ratio** ($\text{ms/s}$) is $\ge 0.8$ ($80\%$).
   - *Rule:* The true bottleneck is **the first operator downstream** that has a low backpressure ratio but a high busy ratio or is stalled on external I/O.

#### Step 2: Metric Buffer Verification
Query the low-level Netty metrics for the suspected subtasks:
- `numBuffersOutLocalChannel`: Number of buffers occupied for local TaskManager exchanges.
- `numBuffersOutRemoteChannel`: Number of buffers occupied for cross-TaskManager Netty transfers.
- `outPoolUsage`: Ratio of allocated output buffers to total available output buffers.
- `inPoolUsage`: Ratio of allocated input buffers to total available input buffers.

*Diagnosis Signature:*
- If `inPoolUsage > 0.9` and `outPoolUsage > 0.9` across all tasks in an edge: Downstream consumer is the bottleneck.
- If `inPoolUsage < 0.2` and `outPoolUsage > 0.9` at the source task: The network layer (Netty serialization or TCP window) is the bottleneck.
- If `inPoolUsage < 0.1` and `outPoolUsage < 0.1`, but operator throughput is low: Task thread is blocked inside user code, garbage collection, or external synchronous I/O.

#### Step 3: On-Demand Profiling and Thread Dumps
Execute an on-demand thread dump directly via the Flink Web UI or CLI:

```bash
# Capture 3 thread dumps at 5-second intervals via TaskManager Pod
kubectl exec -it flink-taskmanager-1-2 -n streaming-lakehouse -- \
  jstack -l <PID> > /tmp/tm_dump_$(date +%s).txt
```

Scan the dumps for the TaskManager processing thread pattern: `Legacy Source Thread - <TaskName>` or `<OperatorName> (X/Y)`.
- If blocked in `org.rocksdb.RocksDB.get()` or `put()`: RocksDB block cache churn or compaction stalls.
- If blocked in `org.apache.iceberg.flink.sink.IcebergFilesCommitter`: Lakehouse catalog commit contention.
- If blocked in `org.apache.hadoop.fs.s3a.S3AFileSystem`: Object store throttling (HTTP 503 Slow Down).
- If state is `RUNNABLE` inside user classes: Heavy serialization, regex compilation, or complex processing logic.

#### Step 4: System Subsystem Isolation
Run the following matrix to identify hardware and system-level resource exhaustion:

```bash
# 1. Check for CPU throttling inside container cgroups
cat /sys/fs/cgroup/cpu/cpu.stat

# 2. Check I/O wait times and disk throughput on local NVMe / RocksDB mounts
iostat -xz 1 10

# 3. Check for major GC events and JVM pause times
jstat -gcutil <PID> 1000 10
```

---

### 1.2 Root-Cause Action Matrix

| Symptoms & Metrics | Metric Thresholds | Underlying Root Cause | Direct Remediation Step |
| :--- | :--- | :--- | :--- |
| `busyTimeMsPerSecond` > 900, `backPressuredTimeMsPerSecond` < 100 on Sink Operator; Iceberg Sink subtask backpressuring upstream joins. | - `IcebergFilesCommitter.lastCommitDurationMs` > 15000<br>- InPoolUsage > 0.9 | Manifest file merge contention or object storage metadata latency during catalog commits. | 1. Enable manifest caching: `write.format.default=parquet`<br>2. Set `commit.manifest.target-size-bytes=268435456`<br>3. Switch Iceberg catalog to Nessie, REST, or Glue with exponential backoff. |
| `busyTimeMsPerSecond` < 100, `backPressuredTimeMsPerSecond` > 800 on Map/FlatMap; Low CPU consumption on TaskManager. | - `outPoolUsage` > 0.95<br>- `inPoolUsage` < 0.05 on downstream TaskManager | Network saturation or cross-AZ network latency between TaskManagers. | 1. Colocate TaskManagers in the same Availability Zone.<br>2. Increase `taskmanager.network.memory.fraction` from `0.1` to `0.2`.<br>3. Enable adaptive batching: `execution.batch-shuffle-mode=ALL_EXCHANGES`. |
| `busyTimeMsPerSecond` > 850, high JVM CPU usage; High GC overhead. | - `Status.JVM.GarbageCollector.G1_Old_Generation.Time` delta > 1000ms/min<br>- `jvm.memory.heap.used` > 90% | JVM GC pause cycles freezing task threads; state spilling or high allocation rate in user UDFs. | 1. Migrate user state from heap to `EmbeddedRocksDBStateBackend`.<br>2. Set `-XX:InitiatingHeapOccupancyPercent=45` and `-XX:G1ReservePercent=15`.<br>3. Eliminate dynamic object instantiation in `processElement()`. |
| Task thread alternating between `RUNNABLE` and `TIMED_WAITING` on RocksDB methods. | - `rocksdb.write-stall` > 0<br>- `rocksdb.actual-delayed-write-rate` > 0 | RocksDB write stall due to `max-write-buffer-number` exceeded or compaction cannot keep up. | 1. Allocate dedicated NVMe SSDs for `state.backend.rocksdb.localdir`.<br>2. Increase `state.backend.rocksdb.thread.num` to `4` or `8`.<br>3. Set `state.backend.rocksdb.compaction.style=LEVEL`. |
| Single subtask has `busyTimeMsPerSecond` > 950 while other parallel subtasks sit at < 200. | - Inter-subtask standard deviation of `numRecordsIn` > 50% | Data skew on `keyBy()` hash partitioning. | 1. Salt high-cardinality keys using a compound key strategy: `key = originalKey + "_" + (random.nextInt(saltFactor))`.<br>2. Run a two-stage aggregation (partial pre-aggregate + final aggregate). |

---

## 2. Checkpoint Alignment Bottleneck Checklist

Flink checkpoints capture consistent state across distributed streams. With **Aligned Checkpoints**, checkpoint barriers travel through the data stream alongside records. If an operator receives barriers from multiple input channels at different times, it must pause processing on faster channels until the barrier arrives on all channels, resulting in **checkpoint alignment duration spikes**.

```
Input Channel 1 ───[Barrier N]─────────────────────────────────> [Alignment Buffer] ──┐
                                                                 (Processing Stalls)    │──> [State Snapshot]
Input Channel 2 ───────────────[Record]──[Record]──[Barrier N]─> [Processes Records] ──┘
```

### 2.1 Aligned vs. Unaligned Checkpoint Decision Framework

| Criterion | Aligned Checkpoints (`aligned`) | Unaligned Checkpoints (`unaligned`) |
| :--- | :--- | :--- |
| **Backpressure Behavior** | Alignment stalls during severe backpressure. | Barriers overtake in-flight network buffers; zero alignment wait time. |
| **State Size Footprint** | Minimal; only captures RocksDB/Heap state. | High; captures state **plus** all in-flight data in network buffers. |
| **I/O Overhead** | Low disk write demand during barrier arrival. | High write load on checkpoint storage; requires higher S3/HDFS throughput. |
| **Recovery Time (RTO)** | Fast; no in-flight buffers to reprocess. | Higher; must restore and drain persisted in-flight buffers on restart. |
| **Lakehouse (Iceberg) Sinks** | Recommended. Native Iceberg sinks commit state on completed checkpoint events. | Risky. Rapid unaligned barriers can trigger out-of-order files commits if misconfigured. |

### 2.2 Alignment Bottleneck Troubleshooting Checklist

Review the following operational checks when `checkpointAlignmentTime` spikes above 15 seconds:

- [ ] **Check 1: Evaluate In-Flight Buffer Congestion**
  Verify the channel alignment delay by querying:
  `flink_taskmanager_job_task_operator_checkpointAlignmentTime`
  If alignment duration is within 10% of total checkpoint duration, the bottleneck is upstream network queues delaying barrier transit.

- [ ] **Check 2: Audit Downstream Iceberg Barrier Handling**
  Iceberg sinks wait for the snapshot notification (`notifyCheckpointComplete()`) to commit transactions to the catalog. Ensure the Iceberg committer is not blocking operator execution during alignment. The committer operator should have parallelism set to `1` to avoid catalog lock contention unless using dynamic catalogs (e.g., Snowflake, REST).

- [ ] **Check 3: Inspect RocksDB Sync Phase Latency**
  Differentiate between synchronous snapshot duration and asynchronous write duration:
  - Synchronous Duration (`flink_taskmanager_job_task_checkpoint_sync_duration_ms`): Must remain `< 50ms`. RocksDB pauses processing only to take a point-in-time manifest snapshot. If `> 500ms`, local disk I/O operations are saturated.
  - Asynchronous Duration (`flink_taskmanager_job_task_checkpoint_async_duration_ms`): Represents upload duration to object storage. If high, check network egress and S3 upload thread counts.

- [ ] **Check 4: Enable Alignment Timeout Switching**
  Do not keep checkpoints purely aligned or unaligned. Configure Flink to switch from aligned to unaligned dynamically only when the alignment timeout threshold is crossed.

---

### 2.3 Production Checkpoint Configuration: `flink-conf.yaml`

The configuration below ensures low alignment times, bounded storage churn, and compatibility with streaming Iceberg commits.

```yaml
# ==============================================================================
# Production Checkpointing & Fault Tolerance Profile
# ==============================================================================

# Core Interval & Mode
execution.checkpointing.mode: EXACTLY_ONCE
execution.checkpointing.interval: 60000
execution.checkpointing.min-pause-between-checkpoints: 30000
execution.checkpointing.timeout: 600000
execution.checkpointing.max-concurrent-checkpoints: 1

# Buffer Debloating (Reduces Alignment Latency dynamically)
taskmanager.network.memory.buffer-debloat.enabled: true
taskmanager.network.memory.buffer-debloat.target: 1000ms
taskmanager.network.memory.buffer-debloat.period: 200ms
taskmanager.network.memory.buffer-debloat.samples: 20

# Dynamic Unaligned Checkpoint Fallback
# Starts aligned; converts to unaligned if alignment takes longer than 15 seconds
execution.checkpointing.unaligned.enabled: true
execution.checkpointing.alignment-timeout: 15s
execution.checkpointing.unaligned.max-subtasks-per-channel-state-file: 5

# State Backend & Persistent Storage Configuration
state.backend.type: rocksdb
state.checkpoints.dir: s3a://prod-flink-checkpoints-us-east-1/pipelines/lakehouse-ingest
state.savepoints.dir: s3a://prod-flink-savepoints-us-east-1/pipelines/lakehouse-ingest
state.backend.incremental: true
state.backend.rocksdb.clean-background-threads-privilege: true

# RocksDB Snapshot Tuning
state.backend.rocksdb.checkpoint.transfer.thread.num: 8
state.backend.rocksdb.use-ingest-db-restore-mode: true

# Iceberg Committer Compatibility
# Ensure externalized checkpoints remain intact on deliberate job cancellation
execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
```

---

## 3. State Leak Prevention & RocksDB Audit Rubric

State memory leaks in Flink lead directly to container terminations by the Linux Out-Of-Memory (OOM) killer. While managed off-heap memory is constrained by RocksDB, unmanaged memory leaks (such as unevicted state keys, growing user collections, or misconfigured C++ block allocations) bypass garbage collection entirely.

```
Total TaskManager Container Memory (cgroup limit)
┌────────────────────────────────────────────────────────────────────────┐
│  JVM Heap (Framework + User Objects)                                  │
├────────────────────────────────────────────────────────────────────────┤
│  JVM Metaspace + Overhead                                              │
├────────────────────────────────────────────────────────────────────────┤
│  Flink Managed Memory                                                  │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │ RocksDB Block Cache (Strictly Bounded by Flink)                  │  │
│  └──────────────────────────────────────────────────────────────────┘  │
├────────────────────────────────────────────────────────────────────────┤
│  UNMANAGED OFF-HEAP (Risk Zone: State Leaks / Unbounded Native Buffers)│
│  - RocksDB MemTables (if not managed)                                  │
│  - User Native Libraries & Netty Allocations                           │
└────────────────────────────────────────────────────────────────────────┘
```

### 3.1 State Design Audit Rubric

Use this checklist to identify code-level and memory allocation bugs before deploying to production.

- [ ] **Rubric Item 1: State TTL Everywhere**
  Every keyed state structure (`ValueState`, `ListState`, `MapState`) must contain an explicit `StateTtlConfig`. Even if business logic expects finite keys, missing expiration leads to accumulation of dormant keys over multi-month runs.

- [ ] **Rubric Item 2: MapState vs. ValueState<HashMap>**
  Never store a Java collection (`HashMap`, `ArrayList`) inside a `ValueState`. Serialization overhead will trigger severe GC thrashing, and updates require deserializing the entire map. Use `MapState<K, V>` or `ListState<V>`, which RocksDB stores as discrete native key-value pairs.

- [ ] **Rubric Item 3: Strict RocksDB Native Memory Accounting**
  Ensure RocksDB allocations are bound by Flink's managed memory framework. Verify `state.backend.rocksdb.memory.managed: true` is set. If `false`, RocksDB will allocate independent C++ heap memory per subtask and column family, bypassing container boundaries.

- [ ] **Rubric Item 4: Cleanup of Inactive Timers**
  Timers registered via `KeyedProcessFunction` (`Context.timerService().registerEventTimeTimer(...)`) occupy on-heap or off-heap state. Clear cancelled timers explicitly using `deleteEventTimeTimer()`. Unpurged timers remain in state until their execution timestamp passes.

---

### 3.2 Production State TTL Implementation (Java)

This production-grade pattern prevents state leaks by combining read/write state eviction, proactive background expiration, and compacted file cleanup.

```java
package com.lakehouse.streaming.state;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.io.Serializable;

public class LeakSafeDeduplicationFunction extends KeyedProcessFunction<String, TransactionEvent, TransactionRecord> {

    private static final long serialVersionUID = 1L;
    
    // Explicit 7-day TTL bound for deduplication keys
    private static final long STATE_TTL_DAYS = 7;

    private transient ValueState<WindowStateMetadata> stateMetadata;

    @Override
    public void open(OpenContext openContext) {
        // Build state TTL configuration
        StateTtlConfig ttlConfig = StateTtlConfig
            .newBuilder(Time.days(STATE_TTL_DAYS))
            // Update timestamp on state creation and record updates
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            // Never return expired records if they have not been physically removed
            .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            // Proactively cleanup expired state during full RocksDB snapshotting
            .cleanupFullSnapshot()
            // Cleanup expired state entries during RocksDB background compaction
            // Compacts every 1000 state entries checked
            .cleanupInRocksdbCompactFilter(1000, Time.hours(1))
            .build();

        ValueStateDescriptor<WindowStateMetadata> descriptor = new ValueStateDescriptor<>(
            "window-metadata-state",
            TypeInformation.of(WindowStateMetadata.class)
        );
        
        // Bind TTL configuration to the descriptor
        descriptor.enableTimeToLive(ttlConfig);
        
        this.stateMetadata = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(
            TransactionEvent value,
            Context ctx,
            Collector<TransactionRecord> out) throws Exception {

        WindowStateMetadata current = stateMetadata.value();

        if (current == null) {
            // First time processing this event key
            WindowStateMetadata metadata = new WindowStateMetadata(
                value.getEventId(),
                ctx.timestamp(),
                1L
            );
            stateMetadata.update(metadata);
            out.collect(new TransactionRecord(value, false));
        } else {
            // Duplicate detected; update metadata counts and drop duplicate emissions
            current.setOccurrences(current.getOccurrences() + 1);
            stateMetadata.update(current);
        }
    }

    // Static nested class ensuring serializability without enclosing class references
    public static class WindowStateMetadata implements Serializable {
        private static final long serialVersionUID = 1L;

        private String eventId;
        private long firstSeenTimestamp;
        private long occurrences;

        public WindowStateMetadata() {}

        public WindowStateMetadata(String eventId, long firstSeenTimestamp, long occurrences) {
            this.eventId = eventId;
            this.firstSeenTimestamp = firstSeenTimestamp;
            this.occurrences = occurrences;
        }

        public String getEventId() { return eventId; }
        public void setEventId(String eventId) { this.eventId = eventId; }
        public long getFirstSeenTimestamp() { return firstSeenTimestamp; }
        public void setFirstSeenTimestamp(long firstSeenTimestamp) { this.firstSeenTimestamp = firstSeenTimestamp; }
        public long getOccurrences() { return occurrences; }
        public void setOccurrences(long occurrences) { this.occurrences = occurrences; }
    }
}
```

---

### 3.3 TaskManager Native Memory Math for RocksDB

To guarantee Kubernetes Pods are not killed by the Linux OOM-Killer (`Exit Code 137`), size container limits using the formulas below.

```
Total Process Memory = JVM Heap + Managed Memory + JVM Metaspace + JVM Overhead
Container Limit      = Total Process Memory * 1.15 (Overhead Buffer)
```

#### Memory Distribution Formulas

1. **JVM Metaspace + Overhead:**
   $$\text{Framework Overhead} = \max(\text{taskmanager.memory.framework.overhead.min}, \text{Total Process Memory} \times 0.10)$$
   $$\text{Metaspace} = 256\text{ MB}$$

2. **Managed Memory Allocation (RocksDB Sizing):**
   Set `taskmanager.memory.managed.fraction: 0.40`. This reserves 40% of memory for off-heap state tables, block cache, and write buffers.

3. **RocksDB Internal Breakdown (Controlled by Managed Memory):**
   When `state.backend.rocksdb.memory.managed: true`, Flink's cache controller assigns off-heap memory based on two ratios:
   - **Write Buffer Manager (MemTables):** Controlled by `state.backend.rocksdb.memory.write-buffer-ratio` (Default: `0.5`).
     $$\text{MemTable Budget} = \text{Managed Memory} \times 0.50$$
   - **High-Priority Buffer (Index & Bloom Filters):** Controlled by `state.backend.rocksdb.memory.high-prio-pool-ratio` (Default: `0.1`).
     $$\text{Index/Bloom Filter Budget} = \text{Managed Memory} \times 0.10$$
   - **Block Cache (Read Cache):**
     $$\text{Block Cache Budget} = \text{Managed Memory} \times (1.0 - 0.50 - 0.10) = \text{Managed Memory} \times 0.40$$

4. **K8s Container Request vs. Limit Safety Margin:**
   If Total Process Memory is configured as `16384 MB` (16 GB):
   $$\text{Kubernetes Limit} = 16384 \times 1.15 \approx 18841\text{ MB} \implies \mathbf{19}\text{ Gi}$$
   $$\text{Kubernetes Request} = \mathbf{19}\text{ Gi} \quad \text{(Guaranteed QoS to prevent CFS throttling)}$$

---

## 4. Production Metric Monitoring & Prometheus Alerting Swipe File

### 4.1 Mission-Critical Metric Cheat Sheet

| Metric Group | Metric Identifier | Component Target | Warning Threshold | Critical Action Trigger |
| :--- | :--- | :--- | :--- | :--- |
| **Pipeline Latency** | `flink_taskmanager_job_latency_source_id_operator_id_track_latency` | End-to-End Processing | $> 5000\text{ ms}$ | Check downstream TaskManager busy time and data skew. |
| **Watermark Lag** | `flink_taskmanager_job_task_currentInputWatermark`<br>`flink_taskmanager_job_task_currentOutputWatermark` | Event-time progress | Delta $> 60\text{ s}$ | Source partition stall or unconsumed partition partitions. |
| **Backpressure** | `flink_taskmanager_job_task_backPressuredTimeMsPerSecond` | Operator pipeline | $> 500\text{ ms/s}$ ($50\%$) | Trigger backpressure triage sequence. |
| **Checkpoint Duration** | `flink_jobmanager_job_lastCheckpointDuration` | JobManager / Snapshotting | $> 180\text{ s}$ | Alignment stalling or slow asynchronous state storage uploads. |
| **Checkpoint Failure** | `flink_jobmanager_job_numberOfFailedCheckpoints` | JobManager Health | Count increase $> 0$ | Imminent pipeline failure; potential transactional sink write abortion. |
| **RocksDB Write Stalls** | `flink_taskmanager_job_task_rocksdb_is_write_stopped` | Off-Heap RocksDB Engine | Value $= 1$ | Immediate NVMe I/O saturation or disk fill-up. Compact or expand storage. |
| **Iceberg Sink Latency** | `flink_taskmanager_job_task_operator_IcebergFilesCommitter_lastCommitDurationMs` | Catalog Metadata Commits | $> 30000\text{ ms}$ | Catalog lock starvation; object store throttling on manifest upload. |
| **Iceberg Uncommitted Data** | `flink_taskmanager_job_task_operator_IcebergFilesCommitter_uncommittedDataFiles` | Lakehouse Commit Backlog | $> 1000\text{ files}$ | Stop ingest; files will cause catastrophic metadata bloat on next commit. |

---

### 4.2 Complete Prometheus Alerting Rules (`flink_alerts.yml`)

Copy and paste this production-ready alert suite directly into your Prometheus / Alertmanager setup.

```yaml
groups:
  - name: flink_lakehouse_production_alerts
    rules:
      # ========================================================================
      # Checkpoint Failures
      # ========================================================================
      - alert: FlinkCheckpointFailureDetected
        expr: increase(flink_jobmanager_job_numberOfFailedCheckpoints[5m]) > 0
        for: 2m
        labels:
          severity: critical
          tier: lakehouse-streaming
        annotations:
          summary: "Flink pipeline checkpoint failed: {{ $labels.job_name }}"
          description: "Job {{ $labels.job_name }} recorded {{ $value }} checkpoint failures within the last 5 minutes. Downstream transactional lakehouse consistency is impaired."
          runbook_url: "https://wiki.internal/runbooks/flink-checkpoint-failure"

      - alert: FlinkCheckpointDurationApproachingTimeout
        expr: flink_jobmanager_job_lastCheckpointDuration > 300000
        for: 5m
        labels:
          severity: warning
          tier: lakehouse-streaming
        annotations:
          summary: "Flink checkpoint duration > 5 minutes: {{ $labels.job_name }}"
          description: "Checkpoint duration is {{ $value | humanizeDuration }}. Checkpoint alignment timeout or object storage upload saturation is imminent."

      # ========================================================================
      # Backpressure & Bottlenecks
      # ========================================================================
      - alert: FlinkTaskSustainedBackpressure
        expr: flink_taskmanager_job_task_backPressuredTimeMsPerSecond > 700
        for: 10m
        labels:
          severity: warning
          tier: lakehouse-streaming
        annotations:
          summary: "Severe backpressure on {{ $labels.job_name }} -> {{ $labels.task_name }}"
          description: "Subtask {{ $labels.subtask_index }} of operator {{ $labels.task_name }} is backpressured {{ $value }}ms/s (>70%). Verify downstream dependencies."

      # ========================================================================
      # RocksDB Health & Write Stalls
      # ========================================================================
      - alert: FlinkRocksDBWriteStallActive
        expr: flink_taskmanager_job_task_rocksdb_is_write_stopped == 1
        for: 30s
        labels:
          severity: critical
          tier: lakehouse-streaming
        annotations:
          summary: "RocksDB Write Stall Active: {{ $labels.task_name }}"
          description: "RocksDB writes are blocked on subtask {{ $labels.subtask_index }}. Flush MemTable or Compaction threads cannot keep up with write rate."

      # ========================================================================
      # Event Time Progress & Watermark Lag
      # ========================================================================
      - alert: FlinkEventTimeWatermarkStalled
        expr: |
          (time() * 1000) - flink_taskmanager_job_task_currentOutputWatermark
          > 900000 and flink_taskmanager_job_task_currentOutputWatermark > 0
        for: 15m
        labels:
          severity: critical
          tier: lakehouse-streaming
        annotations:
          summary: "Watermark lag exceeded 15m on {{ $labels.task_name }}"
          description: "Current watermark output lag is {{ $value | humanizeDuration }}. Upstream source partition is either empty, idled incorrectly, or experiencing severe clock drift."

      # ========================================================================
      # Iceberg Sink & Lakehouse Catalogs
      # ========================================================================
      - alert: FlinkIcebergCatalogCommitStall
        expr: flink_taskmanager_job_task_operator_IcebergFilesCommitter_lastCommitDurationMs > 45000
        for: 3m
        labels:
          severity: critical
          tier: lakehouse-streaming
        annotations:
          summary: "Iceberg commit duration critical: {{ $labels.job_name }}"
          description: "IcebergFilesCommitter took {{ $value }}ms to execute catalog commit. Check for concurrent commit contention, Iceberg metadata size, or catalog timeouts."

      - alert: FlinkIcebergUncommittedDataBloat
        expr: flink_taskmanager_job_task_operator_IcebergFilesCommitter_uncommittedDataFiles > 5000
        for: 5m
        labels:
          severity: critical
          tier: lakehouse-streaming
        annotations:
          summary: "Iceberg uncommitted data files accumulating: {{ $labels.job_name }}"
          description: "There are currently {{ $value }} uncommitted files waiting for transaction finalization. Imminent catalog snapshot size explosion."

      # ========================================================================
      # JVM & Pod Resource Exhaustion
      # ========================================================================
      - alert: FlinkTaskManagerMemoryPressure
        expr: |
          container_memory_working_set_bytes{container="flink-taskmanager"}
          / container_spec_memory_limit_bytes{container="flink-taskmanager"} > 0.90
        for: 3m
        labels:
          severity: critical
          tier: lakehouse-streaming
        annotations:
          summary: "TaskManager memory at 90% limit: {{ $labels.pod }}"
          description: "TaskManager Pod {{ $labels.pod }} is at {{ $value | humanizePercentage }} of its cgroup memory limit. Imminent OOMKilled risk."

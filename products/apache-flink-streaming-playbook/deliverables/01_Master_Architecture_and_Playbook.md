# Module 1: Complete Architecture & Core Playbook

## 1. Flink Runtime Internals & Execution Topology

Apache Flink decouples stream processing execution into a distributed master-worker architecture optimized for stateful, low-latency streaming. Understanding the interaction between threads, memory boundaries, and network buffers is essential for architecting enterprise-grade pipelines.

```
+--------------------------------------------------------------------------------------------------+
|                                    FLINK CLUSTER RUNTIME                                         |
+--------------------------------------------------------------------------------------------------+
                                           |
                    +----------------------+----------------------+
                    |         JobManager (Active Leader)         |
                    |  - Dispatcher & REST Endpoint               |
                    |  - JobMaster (ExecutionGraph per Job)       |
                    |  - Checkpoint Coordinator (Barriers)        |
                    |  - Slot Pool & ResourceManager (K8s/YARN)   |
                    +----------------------+----------------------+
                                           |
                 RPC Communication (Akka)  |  Heartbeats / Slot Allocation
                                           v
       +-----------------------------------+-----------------------------------+
       |                                                                       |
       v                                                                       v
+-----------------------------------------+   +-----------------------------------------+
|        TaskManager Container 01         |   |        TaskManager Container 02         |
| +-------------------------------------+ |   | +-------------------------------------+ |
| | Task Slot 1       | Task Slot 2     | |   | | Task Slot 1       | Task Slot 2     | |
| | (Thread: Source)  | (Thread: Sink)  | |   | | (Thread: Process) | (Thread: Join)  | |
| +-------------------------------------+ |   | +-------------------------------------+ |
| +-------------------------------------+ |   | +-------------------------------------+ |
| | JVM Task Heap   | Managed Memory    | |   | | JVM Task Heap   | Managed Memory    | |
| | (Objects/State) | (RocksDB Off-Heap)| |   | | (Objects/State) | (RocksDB Off-Heap)| |
| +-----------------+-------------------+ |   | +-----------------+-------------------+ |
| | Network Buffers (Netty Credit Flow) | |   | | Network Buffers (Netty Credit Flow) | |
| +-------------------------------------+ |   | +-------------------------------------+ |
+-----------------------------------------+   +-----------------------------------------+
       ^                                                                       ^
       |                                                                       |
       +------------------- High-Throughput Network Shuffle -------------------+
                            (Netty Channels / Credit-Based)
```

### 1.1 The Control Plane: JobManager Under the Hood

The JobManager manages distributed execution through three distinct processes:

1. **ResourceManager:** Manages slot allocations across container runtimes (Kubernetes, YARN, or Standalone). When resource requirements change during dynamic scaling or task failure, the ResourceManager provisions or releases TaskManager pods.
2. **Dispatcher:** Exposes the Flink REST interface on port 8081, accepts application JAR submissions, and spawns individual `JobMaster` threads per job execution graph.
3. **JobMaster:** Transforms the logical stream graph (`StreamGraph`) into the physical `ExecutionGraph`. It coordinates distributed checkpoints by injecting checkpoint barrier events into source operators and aggregates checkpoint acknowledgments from leaf tasks.

### 1.2 The Data Plane: TaskManagers, Slots, and Thread Mapping

TaskManagers are worker nodes running as discrete JVM instances. 

* **Task Slots:** A TaskManager advertises fixed computational slices called Task Slots (`taskmanager.numberOfTaskSlots`). A slot represents a fixed fraction of assigned TaskManager resources (primarily Managed Memory and Task Heap).
* **Threads vs. Slots:** Slots isolate *memory*, not CPU. Each slot executes tasks on separate Java threads within the single JVM. If a TaskManager has 4 slots, 4 operator subtasks run concurrently across 4 distinct worker threads.
* **Slot Sharing Groups (SSGs):** By default, subtasks of different operators from the same job share a slot if they belong to the default sharing group (`default`). This colocates consecutive pipeline stages (e.g., `Source -> FlatMap -> KeyBy/Process`), minimizing inter-slot network serialization and balancing resource usage across TaskManagers.

### 1.3 Flink TaskManager Memory Layout

Misunderstanding the Flink JVM memory model is the primary cause of out-of-memory (OOM) errors and TaskManager process termination. Flink partitions TaskManager memory into distinct off-heap and on-heap pools.

| Memory Component | JVM Placement | Purpose | Key Tuning Parameter |
| :--- | :--- | :--- | :--- |
| **Framework Heap** | On-Heap | Internal JobManager-to-TaskManager communication, coordinate state metadata. | `taskmanager.memory.framework.heap.size` |
| **Task Heap** | On-Heap | User code execution, record processing, `HashMapStateBackend` storage. | `taskmanager.memory.task.heap.size` |
| **Task Off-Heap** | Off-Heap (Direct) | Direct memory allocations by custom operator logic. | `taskmanager.memory.task.off-heap.size` |
| **Network Memory** | Off-Heap (Direct) | Netty channel buffers for shuffling, partitioning, and credit-based flow control. | `taskmanager.memory.network.fraction`<br>`taskmanager.memory.network.min`<br>`taskmanager.memory.network.max` |
| **Managed Memory** | Off-Heap (Native) | EmbeddedRocksDB state backend allocations, batch sorting, and join buffers. | `taskmanager.memory.managed.fraction` |
| **JVM Metaspace** | Native | JVM class metadata, internal method tables. | `taskmanager.memory.jvm-metaspace.size` |
| **JVM Overhead** | Native | Thread stacks, native code allocations, native memory used by OS calls. | `taskmanager.memory.jvm-overhead.fraction` |

---

## 2. State Backends: HashMap vs. EmbeddedRocksDB

The selection and configuration of your state backend dictates checkpoint performance, steady-state processing latency, maximum state capacity, and GC overhead.

```
  HashMapStateBackend                     EmbeddedRocksDBStateBackend
+--------------------------+            +-----------------------------+
| JVM Task Heap            |            | Native Off-Heap Allocations |
|                          |            |                             |
|  +--------------------+  |            |  +-----------------------+  |
|  | Unserialized Java  |  |            |  | RocksDB Block Cache   |  |
|  | Objects (POJOs)    |  |            |  +-----------------------+  |
|  +--------------------+  |            |  | WriteBuffer (MemTable)|  |
|                          |            |  +-----------------------+  |
| Ultra-low latency        |            |  | Column Families       |  |
| High GC overhead at scale|            |  +-----------------------+  |
+--------------------------+            +-----------------------------+
            |                                          |
            | Snapshots                                | Incremental Snapshots
            v                                          v
+--------------------------+            +-----------------------------+
| Synchronous Heap Copy    |            | Flushes MemTable to SST     |
| + Full Async S3 Upload   |            | Hard links SST -> Async S3  |
+--------------------------+            +-----------------------------+
```

### 2.1 Technical Comparison

| Dimension | `HashMapStateBackend` | `EmbeddedRocksDBStateBackend` |
| :--- | :--- | :--- |
| **State Storage** | Unserialized Java objects on JVM Heap. | Serialized byte arrays inside native RocksDB C++ instances. |
| **Read Latency** | Nanosecond-level (direct memory reference). | Microsecond-level (requires de-serialization, cache/disk lookups). |
| **Write Latency** | Nanosecond-level. | Microsecond-level (MemTable write + WAL bypass). |
| **State Size Limit** | Bounded strictly by available Task Heap memory. | Bounded by local disk/SSD capacity per node. |
| **Garbage Collection** | Significant pressure. High object churn increases risk of Stop-the-World pauses. | Minimal pressure. Primary state lives in native C++ memory allocations. |
| **Checkpoint Strategy** | Full checkpoints by default (or savepoint-like deduplication). Slower for large states. | Incremental checkpoints natively supported. Uploads only newly created SST files. |
| **CPU Overhead** | Minimal (no serialization during operations). | High (constant SerDe via TypeSerializers for every read/write). |

### 2.2 Production Memory Sizing Formulas

When using `EmbeddedRocksDBStateBackend`, native C++ memory must be managed directly via Flink's managed memory allocator to prevent Linux Kernel Out-Of-Memory (`OOMKilled`) termination events.

Set the managed memory budget to contain RocksDB block caches and write buffers:

$$\text{Managed Memory} = \text{Total TaskManager Memory} \times \text{taskmanager.memory.managed.fraction}$$

Within native RocksDB operations, memory usage partitions across Column Families:

$$\text{Memory per CF} = \text{WriteBuffer (MemTable) Size} \times \text{max\_write\_buffer\_number} + \text{Block Cache Size}$$

To prevent native memory leaks, ensure that `state.backend.rocksdb.memory.managed` is set to `true`. This tells Flink to apply the cache sizing calculation:

$$\text{Block Cache Target} = \text{Managed Memory} \times (1.0 - \text{state.backend.rocksdb.memory.write-buffer-ratio} - \text{state.backend.rocksdb.memory.high-prio-pool-ratio})$$

### 2.3 Concrete Configuration Templates

#### Baseline `flink-conf.yaml` for High-Throughput RocksDB

```yaml
# ==============================================================================
# State Backend: EmbeddedRocksDB with Managed Memory Isolation
# ==============================================================================
state.backend: rocksdb
state.checkpoint.storage: filesystem
state.checkpoints.dir: s3p://lakehouse-checkpoints-prod/flink-state/checkpoints
state.savepoints.dir: s3p://lakehouse-checkpoints-prod/flink-state/savepoints
state.backend.incremental: true

# Control native RocksDB memory via Flink Managed Memory (prevents OOMKilled events)
state.backend.rocksdb.memory.managed: true
state.backend.rocksdb.memory.write-buffer-ratio: 0.4
state.backend.rocksdb.memory.high-prio-pool-ratio: 0.1

# Compaction & Thread Tuning
state.backend.rocksdb.thread.num: 4
state.backend.rocksdb.compaction.style: LEVEL
state.backend.rocksdb.use-bloom-filter: true
state.backend.rocksdb.bloom-filter.bits-per-key: 10
state.backend.rocksdb.bloom-filter.block-based-mode: false

# Storage Directories (Multi-Spindle SSD mounts for RocksDB local spill)
state.backend.rocksdb.localdir: /data01/flink/rocksdb,/data02/flink/rocksdb

# ==============================================================================
# TaskManager Total Memory Allocation (16GB Pod Example)
# ==============================================================================
taskmanager.memory.process.size: 16384m
taskmanager.memory.flink.size: 14336m
taskmanager.memory.jvm-metaspace.size: 512m
taskmanager.memory.jvm-overhead.min: 1536m
taskmanager.memory.jvm-overhead.max: 1536m

# Flink Component Sub-Allocations
taskmanager.memory.framework.heap.size: 256m
taskmanager.memory.framework.off-heap.size: 128m
taskmanager.memory.task.heap.size: 4096m
taskmanager.memory.task.off-heap.size: 512m
taskmanager.memory.managed.fraction: 0.45
taskmanager.memory.network.fraction: 0.15
taskmanager.memory.network.min: 1024m
taskmanager.memory.network.max: 2048m
```

#### Custom Options Factory for Advanced RocksDB Engine Tuning

```java
package com.lakehouse.flink.state;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.contrib.streaming.state.ConfigurableRocksDBOptionsFactory;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompactionStyle;
import org.rocksdb.DBOptions;
import org.rocksdb.IndexType;
import org.rocksdb.LRUCache;
import org.rocksdb.TableFormatConfig;

import java.util.Collection;

public class HighThroughputRocksDBOptionsFactory implements ConfigurableRocksDBOptionsFactory {

    @Override
    public DBOptions createDBOptions(DBOptions currentOptions, Collection<ClassLoader> handles) {
        return currentOptions
            .setMaxOpenFiles(-1)
            .setIncreaseParallelism(Runtime.getRuntime().availableProcessors())
            .setMaxBackgroundJobs(6)
            .setBytesPerSync(1048576); // 1MB sync pacing to stop disk stalls
    }

    @Override
    public ColumnFamilyOptions createColumnOptions(ColumnFamilyOptions currentOptions, Collection<ClassLoader> handles) {
        BlockBasedTableConfig tableConfig = new BlockBasedTableConfig();
        
        // Block-based Bloom Filter optimization
        tableConfig.setFilterPolicy(new BloomFilter(10.0, false));
        tableConfig.setBlockSize(16 * 1024L); // 16KB blocks
        tableConfig.setBlockCache(new LRUCache(256 * 1024 * 1024L)); // 256MB local cache fallback
        tableConfig.setCacheIndexAndFilterBlocks(true);
        tableConfig.setPinL0FilterAndIndexBlocksInCache(true);
        tableConfig.setIndexType(IndexType.kTwoLevelIndexSearch);

        return currentOptions
            .setTableFormatConfig(tableConfig)
            .setCompactionStyle(CompactionStyle.LEVEL)
            .setWriteBufferSize(64 * 1024 * 1024L) // 64MB MemTable
            .setMaxWriteBufferNumber(4)
            .setMinWriteBufferNumberToMerge(2)
            .setTargetFileSizeBase(64 * 1024 * 1024L)
            .setLevelZeroFileNumCompactionTrigger(4);
    }

    @Override
    public ConfigurableRocksDBOptionsFactory configure(ReadableConfig configuration) {
        return this;
    }
}
```

---

## 3. Fault Tolerance & End-to-End Exactly-Once Semantics (EOS)

Flink's fault tolerance system coordinates snapshots across a streaming pipeline to ensure states can be recovered accurately after failures.

### 3.1 Asynchronous Barrier Snapshotting (ABS) Execution Flow

```
Checkpoint Coordinator (JobMaster)
     |
     | 1. Broadcasts Barrier (ID: 42)
     v
[ Kafka Source ] ------------------------+
     |                                    |
     | Consumes Records                   | 2. Flushes partition offsets,
     | Emits Barrier 42 downstream        |    takes synchronous state snapshot
     v                                    v
[ Process Function ]                 (State Backend Uploads)
     |                                    |
     | Receives Barrier 42 on Input 0     |
     | (Blocks Input 0, awaits Input 1)   |
     | Receives Barrier 42 on Input 1     |
     | (Alignment Complete)               |
     | Emits Barrier 42 downstream        | 3. Asynchronously uploads
     v                                    |    local state to S3/GCS
[ Two-Phase Commit Sink ]                 |
     |                                    |
     | Receives Barrier 42                |
     | Ends pre-commit transaction        |
     | Opens new transaction (ID: 43)     |
     v                                    v
Checkpoint Coordinator <------------------+
     |
     | 4. All tasks acknowledged!
     | Broadcasts COMMIT confirmation to all sinks
     v
[ Two-Phase Commit Sink ] -> Commits transaction (ID: 42) to target system.
```

### 3.2 Barrier Alignment vs. Unaligned Checkpoints

* **Aligned Checkpoints:** When an operator receives Checkpoint Barrier $N$ from an upstream channel, it suspends processing on that channel until it receives Barrier $N$ from **all** incoming channels. 
  * *Downside:* In the presence of upstream data skew or downstream backpressure, barrier alignment pauses high-throughput channels, increasing end-to-end processing latency.
* **Unaligned Checkpoints:** Operators do not wait for barriers to arrive on all channels. As soon as the first Barrier $N$ arrives, the operator immediately:
  1. Copies all in-flight buffers across upstream network channels directly into the checkpoint state.
  2. Forwards Barrier $N$ downstream without waiting for the slower channels.
  3. Writes downstream output buffers into the checkpoint state.
  * *Trade-off:* Checkpoint sizes grow significantly due to captured in-flight channel state, and recovery times scale up because in-flight records must be re-processed upon restart.

#### Unaligned Checkpoints Configuration
```yaml
execution.checkpointing.unaligned: true
execution.checkpointing.aligned-checkpoint-timeout: 15000ms # Only switch to unaligned if alignment takes >15s
execution.checkpointing.max-concurrent-checkpoints: 1
```

### 3.3 The Two-Phase Commit (`TwoPhaseCommitSinkFunction`) Lifecycle

To achieve end-to-end exactly-once semantics from message sources (Kafka) to sinks, external sinks must participate in Flink’s checkpointing protocol via a two-phase commit:

1. **Phase 1: Pre-Commit (Driven by Checkpoint Barrier Arrival)**
   * Sink receives Barrier $N$.
   * Sink closes its current open write transaction (e.g., transactional files written to temporary paths or open Kafka transactions).
   * A snapshot of the uncommitted transaction metadata is flushed into Flink's managed state.
   * Sink opens a new transaction handle for upcoming records belonging to Checkpoint $N+1$.
   * Sink acknowledges Checkpoint $N$ back to the `CheckpointCoordinator`.
2. **Phase 2: Commit (Driven by Checkpoint Success Callback)**
   * `CheckpointCoordinator` receives successful acknowledgments from every subtask in the graph.
   * `CheckpointCoordinator` broadcasts a `notifyCheckpointComplete(checkpointId)` callback down the topology.
   * The sink operator receives this callback and formally commits the transaction associated with Checkpoint $N$ (e.g., atomic rename of directory paths, committing Iceberg metadata, or executing `commitTransaction()` in Kafka).
   * If a TaskManager crashes before `notifyCheckpointComplete` finishes, the job restarts from Checkpoint $N$, reads the pending transaction descriptors from state, and re-executes Phase 2 idempotently.

---

## 4. Production Watermarking & Event-Time Alignment

Watermarks serve as assertions of completeness in event-time processing. A watermark $W(t)$ informs operators that no records with an event timestamp $t' \le t$ should arrive.

```
Incoming Stream (Partitions)
Partition 0: [e(10:01)] --- [e(10:03)] --- [e(10:04)] ---------> Max Seen: 10:04
Partition 1: [e(10:00)] --- [IDLE: No Data Traffic] -----------> Skew Risk!
                                                                      |
With Idle Timeout: Partition 1 marked IDLE ---------------------------+
Resulting Stream Watermark = 10:04 - 5s (Allowed Lateness)
```

### 4.1 Production-Grade Watermark Implementation

```java
package com.lakehouse.flink.watermarks;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

import java.time.Duration;

public class ResilientWatermarkStrategy<T extends BaseMetricEvent> implements WatermarkStrategy<T> {

    private final Duration maxOutOfOrderness;
    private final Duration idleTimeout;

    public ResilientWatermarkStrategy(Duration maxOutOfOrderness, Duration idleTimeout) {
        this.maxOutOfOrderness = maxOutOfOrderness;
        this.idleTimeout = idleTimeout;
    }

    @Override
    public WatermarkGenerator<T> createWatermarkGenerator(WatermarkGeneratorSupplier.Context context) {
        return new BoundedOutOfOrdernessGenerator(maxOutOfOrderness.toMillis());
    }

    @Override
    public SerializableTimestampAssigner<T> createTimestampAssigner(TimestampAssignerSupplier.Context context) {
        return (event, recordTimestamp) -> {
            long ts = event.getEventTimestampMillis();
            // Reject anomalous forward dates (e.g., clocks misconfigured > 2 hours in the future)
            long wallClock = System.currentTimeMillis();
            if (ts > wallClock + 7200000L) {
                return wallClock;
            }
            return ts;
        };
    }

    private static class BoundedOutOfOrdernessGenerator implements WatermarkGenerator<BaseMetricEvent> {
        private final long maxOutOfOrdernessMillis;
        private long currentMaxTimestamp;

        public BoundedOutOfOrdernessGenerator(long maxOutOfOrdernessMillis) {
            this.maxOutOfOrdernessMillis = maxOutOfOrdernessMillis;
            this.currentMaxTimestamp = Long.MIN_VALUE + maxOutOfOrdernessMillis + 1;
        }

        @Override
        public void onEvent(BaseMetricEvent event, long eventTimestamp, WatermarkOutput output) {
            currentMaxTimestamp = Math.max(currentMaxTimestamp, eventTimestamp);
        }

        @Override
        public void onPeriodicEmit(WatermarkOutput output) {
            // Emit watermark periodically based on execution.checkpointing.interval
            output.emitWatermark(new Watermark(currentMaxTimestamp - maxOutOfOrdernessMillis - 1));
        }
    }

    public WatermarkStrategy<T> build() {
        return this.withIdleness(this.idleTimeout);
    }
}
```

### 4.2 Handling Skewed Sources with Watermark Alignment

When processing multi-partition Kafka topics where partition ingest rates vary, high-throughput partitions can advance the pipeline's watermark prematurely. This causes slower partitions to have their data dropped as late data.

Use Flink’s Watermark Alignment feature to throttle faster source partitions:

```java
WatermarkStrategy<MetricEvent> alignedStrategy = WatermarkStrategy
    .<MetricEvent>forBoundedOutOfOrderness(Duration.ofSeconds(10))
    .withTimestampAssigner((event, timestamp) -> event.getTimestamp())
    .withIdleness(Duration.ofMinutes(1))
    // Group partitions to align watermarks within a 30-second window
    .withWatermarkAlignment("kafka-source-group", Duration.ofSeconds(30), Duration.ofSeconds(5));
```

* **Alignment Mechanism:** The subtask reading the fast partition polls its local watermark. If it advances more than 30 seconds ahead of the cluster-wide minimal watermark for `kafka-source-group`, Flink suspends reading on that partition's split until the other partitions catch up.

---

## 5. Low-Latency Lakehouse Committers (Apache Iceberg)

Writing streaming data into an ACID Lakehouse format (Apache Iceberg) with exactly-once guarantees requires converting continuous record streams into discrete atomic snapshot commits without generating millions of small files.

### 5.1 The Mechanics of the Flink-Iceberg Committer Pipeline

The official Flink Iceberg integration translates continuous dataflow into commits using a two-stage operator topology:

```
[ IcebergStreamWriter ] (Parallelism: N)
   |  - Writes incoming records to local uncommitted parquet files (.parquet)
   |  - On Checkpoint Barrier N:
   |      - Flushes open files to S3/GCS.
   |      - Sends DataFile descriptors (paths, counts, metrics) downstream.
   v
[ IcebergFilesCommitter ] (Parallelism: 1)
   |  - Collects all DataFile descriptors emitted for Checkpoint N.
   |  - Persists descriptors into local operator state.
   |  - On notifyCheckpointComplete(N):
   |      - Reads DataFile descriptors for Checkpoint N.
   |      - Opens Iceberg Table Commit Transaction: AppendFiles or OverwriteFiles.
   |      - Writes new metadata json & updates table snapshot reference atomically.
```

```
           +---------------------------------------------+
           | Parallel Subtask 1: IcebergStreamWriter     |
           | Writes local Parquet: s3://.../part-0.parquet|
           +---------------------------------------------+
                                  |
                                  | Barrier N Emits DataFile Descriptors
                                  v
+-------------------------------------------------------------------------------+
| Non-Parallel Global Operator: IcebergFilesCommitter                           |
| 1. Collects DataFiles from subtasks 1...N                                     |
| 2. Waits for CheckpointCoordinator notifyCheckpointComplete(N)                |
| 3. Writes Snapshot: metadata/v42.metadata.json                                |
| 4. Atomically updates catalog pointer via Compare-And-Swap (CAS)              |
+-------------------------------------------------------------------------------+
```

### 5.2 End-to-End Pipeline Configuration

```java
package com.lakehouse.flink.pipeline;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.iceberg.flink.sink.RowDataTaskWriterFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

public class ProductionStreamingLakehousePipeline {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Checkpointing and State Configuration
        env.enableCheckpointing(60000, CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setMinPauseBetweenCheckpoints(30000);
        checkpointConfig.setCheckpointTimeout(120000);
        checkpointConfig.setMaxConcurrentCheckpoints(1);
        checkpointConfig.setTolerableCheckpointFailureNumber(2);
        checkpointConfig.setExternalizedCheckpointCleanup(
            CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
        );

        // Kafka Source
        KafkaSource<TelemetryEvent> source = KafkaSource.<TelemetryEvent>builder()
            .setBootstrapServers("kafka-broker-1:9092,kafka-broker-2:9092")
            .setTopics("telemetry.events.raw")
            .setGroupId("flink-lakehouse-ingest-group")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new JsonDeserializationSchema<>(TelemetryEvent.class))
            .build();

        DataStream<TelemetryEvent> stream = env.fromSource(
            source,
            WatermarkStrategy.<TelemetryEvent>forBoundedOutOfOrderness(Duration.ofSeconds(15))
                .withTimestampAssigner((event, timestamp) -> event.getEventTimestamp())
                .withIdleness(Duration.ofSeconds(60)),
            "KafkaSecureSource"
        );

        // Catalog Properties Configuration
        Map<String, String> catalogProperties = new HashMap<>();
        catalogProperties.put("type", "iceberg");
        catalogProperties.put("catalog-type", "rest");
        catalogProperties.put("uri", "https://iceberg-catalog.internal.net");
        catalogProperties.put("warehouse", "s3p://lakehouse-data-prod/warehouse/");
        catalogProperties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");

        CatalogLoader catalogLoader = CatalogLoader.custom(
            "production_catalog",
            catalogProperties,
            new Configuration(),
            "org.apache.iceberg.rest.RESTCatalog"
        );

        TableLoader tableLoader = TableLoader.fromCatalog(
            catalogLoader, 
            TableIdentifier.of("metrics_db", "device_telemetry")
        );

        // Iceberg Sink Configuration
        IcebergSink.Builder builder = IcebergSink.forRow(stream, TelemetrySchema.ROW_TYPE)
            .tableLoader(tableLoader)
            .tableEventTimeExtractor((row) -> row.getLong(0))
            .writeParallelism(16)
            // Tuning file generation
            .set("write.format.default", FileFormat.PARQUET.name())
            .set("write.target-file-size-bytes", String.valueOf(128 * 1024 * 1024L)) // 128 MB target
            .set("write.parquet.compression-codec", "ZSTD")
            .set("write.parquet.compression-level", "7")
            .set("commit.retry.num-retries", "10")
            .set("commit.retry.min-wait-ms", "100")
            .set("commit.retry.max-wait-ms", "5000");

        builder.append();

        env.execute("Production-Telemetry-Ingestion-Pipeline");
    }
}
```

### 5.3 Critical Mitigation Strategies: The Small Files & Manifest Explosion Problem

Streaming into a Lakehouse can generate thousands of sub-optimal, fragmented files if commit rates are misconfigured:

1. **Target File Sizing vs. Checkpoint Interval:** 
   * An Iceberg commit **must occur on every Flink checkpoint**. If your checkpoint interval is 10 seconds, you trigger an Iceberg table commit every 10 seconds.
   * If ingestion volume averages 10 MB/sec across 16 parallel tasks, a 10-second checkpoint interval generates 16 files of $\approx 6.25 \text{ MB}$ each, producing roughly 138,000 small files every 24 hours.
   * *Rule of Thumb:* Set checkpoint intervals to at least **60 to 180 seconds** for streaming writes, and configure write distribution based on partition keys to minimize concurrent open files across TaskManagers.

2. **Run Maintenance Pipelines Concurrently:**
   Never rely exclusively on Flink's committer for file layouts. Run scheduled Apache Iceberg maintenance jobs (via Spark, Trino, or Flink Actions) alongside your write pipelines:

   ```sql
   -- Spark SQL Maintenance Script (Executes Hourly

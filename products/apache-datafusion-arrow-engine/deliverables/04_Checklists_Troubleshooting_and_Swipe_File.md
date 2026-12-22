# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

## 1. Pre-Production Engine Hardening & Deployment Checklist

Before routing live analytical queries or streaming lakehouse writes through an Apache DataFusion and Apache Arrow-based engine, execute this checklist across all query coordinator and worker nodes.

```
[ ] 1. GLOBAL MEMORY ALLOCATOR CONFIGURATION
    [ ] Replace the default system allocator (glibc malloc) with jemalloc or mimalloc.
    [ ] Enable jemalloc background threads to mitigate cross-thread arena contention:
        MALLOC_CONF="background_thread:true,metadata_thp:auto,dirty_decay_ms:5000,muzzy_decay_ms:10000"
    [ ] Verify zero dynamic heap profiling hooks are compiled into release builds unless profiling.

[ ] 2. ARROW RECORD BATCH & VECTOR SIZING
    [ ] Target batch size locked to 4,096 - 8,192 rows (default 8,192).
    [ ] Buffer alignment validated to 64-byte boundaries for AVX-512 SIMD instruction paths.
    [ ] String and Binary columns converted to LargeUtf8 / LargeBinary or Utf8View / BinaryView 
        to prevent 2GB 32-bit offset overflow issues on high-volume aggregations.
    [ ] Dictionary encoding thresholds configured: cardinality ratio < 0.15 enforces dictionary.

[ ] 3. DATAFUSION SESSION & RUNTIME TUNING
    [ ] target_partitions set to matching physical vCPUs (hyperthreads excluded for pure compute).
    [ ] GreedyMemoryPool or FairSpillPool explicitly initialized with strict physical thresholds.
    [ ] Disk spilling configured to dedicated NVMe arrays mounted at /mnt/scratch with O_DIRECT.
    [ ] parquet.pushdown.filters = true
    [ ] parquet.pushdown.bloom_filter = true
    [ ] parquet.pushdown.page_index = true
    [ ] repartition_joins = true
    [ ] repartition_aggregations = true
    [ ] repartition_windows = true

[ ] 4. IO & OBJECT STORE POLICIES
    [ ] Pre-fetching read-ahead queue bounded to [vCPUs * 2] concurrent Parquet footer requests.
    [ ] ObjectStore retry backoffs set to exponential jitter: base 100ms, max 10s, max_retries 5.
    [ ] Connection pool limit per S3/GCS/Azure endpoint set to at least 4x physical execution cores.
```

### Verification Commands & Health Targets

| Check Item | Terminal Verification Command | Acceptance Criteria | Remediation on Failure |
| :--- | :--- | :--- | :--- |
| **Allocator Bind** | `lsof -p <pid> \| grep -E 'jemalloc\|mimalloc'` | Linked dynamic lib or confirmed static symbol binding (`nm engine \| grep je_malloc`) | Add `tikv-jemallocator` to `Cargo.toml` and set `#[global_allocator]`. |
| **Memory Leak / RSS**| `pidstat -r -p <pid> 5 60` | RSS plateaus after 15 minutes of continuous query load; Delta RSS $\approx$ 0 | Audit memory pool allocations; check uncollected `RecordBatch` references in long-lived state. |
| **Spill Activation** | `ls -la /mnt/scratch/datafusion-spill-*` | Spill files appear *only* when process RSS reaches configured upper boundary ($e.g., 85\%$) | Lower `FairSpillPool` memory limits or adjust `datafusion.execution.memory_pool_size`. |
| **SIMD Auto-Vector** | `objdump -d <binary> \| grep -E 'vmovdqu64\|vpaddd'` | Present in hot aggregation loops | Compile with `RUSTFLAGS="-C target-cpu=native"` in release profiles. |
| **Page Fault Rate** | `sar -B 1 10` | Minor faults (`pgfree/s`) stabilize; Major faults (`majflt/s`) == 0 | Ensure system memory is locked or oversized relative to query working buffers. |

---

## 2. Query Plan Benchmarking & Physical Plan Audit Rubric

When evaluating `EXPLAIN ANALYZE` output from DataFusion, compare each physical execution node against the audit thresholds below.

```
                                  QUERY PLAN AUDIT CYCLE
                                  
   Raw Plan        [EXPLAIN ANALYZE]       Metric Extraction        Target Rubric
+------------+    +------------------+    +------------------+    +----------------+
| SQL String | => | PhysicalExec DAG | => | - CPU / Wall Sec | => | Scan Time <30% |
+------------+    +------------------+    | - Memory Alloc   |    | Spill = 0      |
                                          | - Spilled Bytes  |    | Filter Pushdown|
                                          | - Repartitions   |    +-------+--------+
                                          +------------------+            |
                                                                          v
                                                                 Pass/Fail Diagnostics
```

### Physical Operator Inspection Rubric

| Physical Operator | Performance Target | Critical Red Flag Indicator | Root Cause & Resolution |
| :--- | :--- | :--- | :--- |
| `ParquetExec` | Row Groups Scanned $\le 15\%$ of Total Row Groups | `pushdown_rows_pruned = 0` while filters exist in SQL | Parquet metadata lack stats; dictionary encoding missing on filter keys; Cast inside predicate prevents pushdown. Fix: Rewrite predicate to remove type casts. |
| `CoalesceBatchesExec` | Compute Time $\le 2\%$ of Pipeline Wall Clock | Batches with row counts $< 128$ rows passing downstream | Early projection or over-eager filter creates fragments. Fix: Adjust `datafusion.execution.coalesce_batches = true` and `coalesce_target_batch_size = 8192`. |
| `RepartitionExec` | Rebalancing overhead $\le 5\%$ of CPU cycles | High skew: single thread processes $> 4\times$ standard deviation of rows | Partition key has extreme low cardinality. Fix: Apply round-robin partitioning or change partition hash keys to higher-entropy columns. |
| `HashJoinExec` | Build Phase time $\le 20\%$ of Probe Phase time | `build_mem_used` exceeds node pool, forcing sequential spill | Left and right side inverted (large side used for build). Fix: Ensure join reordering optimizer rule is registered; enforce stats collection on tables. |
| `AggregateExec` | Final merge phase parallelized across workers | Single `AggregateExec` (Mode: Final) bottlenecked on single thread | Partial aggregation emitted too many distinct groups. Fix: Pre-partition by high-cardinality group key before downstream final merge. |
| `SortExec` | `spilled_bytes = 0` on standard tier workloads | Multiple spill runs detected with low I/O throughput | Spill pool allocation starved. Fix: Increase execution memory quota; add secondary sort keys to leverage presorted input pipelines. |

### Automated Plan Audit Runner

Use this standalone testing harness to validate that a physical execution plan does not regress past defined SLA limits:

```rust
use datafusion::error::Result;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::{displayable, ExecutionPlan};
use std::sync::Arc;
use std::time::Instant;

pub struct PlanAuditReport {
    pub total_wall_time_ms: u128,
    pub spilled_bytes: usize,
    pub total_rows_produced: usize,
    pub memory_allocated_bytes: usize,
}

pub async fn audit_execution_plan(
    ctx: &SessionContext,
    sql: &str,
    max_duration_ms: u128,
    max_spill_bytes: usize,
) -> Result<PlanAuditReport> {
    let dataframe = ctx.sql(sql).await?;
    let plan = dataframe.clone().create_physical_plan().await?;
    
    let start_time = Instant::now();
    let batches = dataframe.collect().await?;
    let duration = start_time.elapsed().as_millis();

    let mut total_rows = 0;
    for batch in &batches {
        total_rows += batch.num_rows();
    }

    // Inspect Physical Metrics Tree
    let metrics = plan.collect_metrics();
    let mut spilled_bytes = 0;
    let mut mem_alloc = 0;

    for metric in metrics.iter() {
        let label = metric.value().name();
        if label == "spilled_bytes" {
            if let Some(count) = metric.value().as_usize() {
                spilled_bytes += count;
            }
        }
        if label == "mem_used" || label == "memory_used" {
            if let Some(bytes) = metric.value().as_usize() {
                mem_alloc = mem_alloc.max(bytes);
            }
        }
    }

    // Assert Guardrails
    if duration > max_duration_ms {
        let plan_str = displayable(plan.as_ref()).indent(true).to_string();
        panic!(
            "SLA Breach: Execution took {} ms (limit: {} ms).\nPlan:\n{}",
            duration, max_duration_ms, plan_str
        );
    }

    if spilled_bytes > max_spill_bytes {
        panic!(
            "Spill Limit Breach: Spilled {} bytes (max allowed: {} bytes)",
            spilled_bytes, max_spill_bytes
        );
    }

    Ok(PlanAuditReport {
        total_wall_time_ms: duration,
        spilled_bytes,
        total_rows_produced: total_rows,
        memory_allocated_bytes: mem_alloc,
    })
}
```

---

## 3. Flamegraph & Zero-Copy Memory Leak Diagnostics Runbook

Flamegraphs generated from high-throughput DataFusion engines expose whether clock cycles go toward SIMD execution or memory thrashing (e.g., unintended copies, string allocations, and atomic synchronization).

```
          TYPICAL QUERY BOTTLENECK FLAMEGRAPH PATTERN
          
+--------------------------------------------------------------+
|                        malloc / free                         | <- 40% CPU: UNINTENDED COPIES
+-------------------------------+------------------------------+
| alloc::sync::Arc::clone       | arrow_data::transform::build |
+-------------------------------+------------------------------+
| arrow_cast::cast::cast_with_options                          | <- 25% CPU: TYPE CASTS IN HOT PATH
+--------------------------------------------------------------+
| datafusion_physical_plan::joins::hash_join::HashJoinStream   |
+--------------------------------------------------------------+
```

### Profiling Sequence via `cargo-flamegraph`

Execute profiling against an active query execution test harness:

```bash
# 1. Build release binaries with debug info retained
RUSTFLAGS="-C force-frame-pointers=yes -C target-cpu=native" \
  cargo build --profile release-with-debug --bin query_node

# 2. Capture low-overhead call stacks (997 Hz avoids harmonic timer sync)
perf record \
  -F 997 \
  --call-graph dwarf,65528 \
  -p $(pgrep query_node) \
  -- sleep 60

# 3. Collapse stacks and render vector SVG
perf script | stackcollapse-perf.pl | flamegraph.pl --color=mem > datafusion_hotpath.svg
```

### Diagnostic Decision Tree: Memory Copies vs. Zero-Copy Processing

1. **Symptom: `arrow_data::transform::MutableBuffer::extend_from_slice` in Flamegraph**
   * *Triage*: A physical operator is recreating record batches instead of using pointer slices.
   * *Action*: Check operations using `ArrayRef`. Slicing operations must execute via `array.slice(offset, length)` which adjusts pointer references and length metadata without heap allocation.
2. **Symptom: `clone` under `datafusion_physical_plan::aggregate`**
   * *Triage*: Row-to-column or scalar conversion occurs during grouping operations.
   * *Action*: Ensure aggregations work with Arrow arrays natively using `Accumulator::update_batch` instead of `Accumulator::update` (scalar-by-scalar).
3. **Symptom: `alloc::raw_vec::RawVec::grow_one` during Parquet Scan**
   * *Triage*: DataFusion's Parquet decoder is decoding string data by pushing one value at a time.
   * *Action*: Configure `ParquetScanOptions` to use byte arrays directly: set `pushdown_filters=true`, use dictionary-encoded Parquet pages, and enable Arrow Utf8View types.

### Code Antipattern vs. Production Zero-Copy Implementation

#### Anti-Pattern: Unnecessary Copying & Scalar Conversions
```rust
// BAD: Allocates new String instances and Vecs on every single row iteration
use arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use std::sync::Arc;

pub fn extract_customer_metrics_slow(batch: &RecordBatch) -> Vec<(String, i64)> {
    let customer_col = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("Column 0 must be String");
    
    let balance_col = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Column 1 must be Int64");

    let mut results = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        if !customer_col.is_null(i) && !balance_col.is_null(i) {
            // Heap allocation per row! 
            let cust_id = customer_col.value(i).to_string();
            let balance = balance_col.value(i);
            results.push((cust_id, balance));
        }
    }
    results
}
```

#### Production Fix: Zero-Copy Processing via Struct Arrays or Sliced Batches
```rust
// GOOD: Zero-copy slicing, references, and bitmask tracking
use arrow::array::{Array, ArrayRef, Int64Array, StringViewArray};
use arrow::error::Result;
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

pub struct CustomerMetricView<'a> {
    pub customer_id: &'a str,
    pub balance: i64,
}

pub fn process_customer_metrics_zero_copy<'a, F>(
    batch: &'a RecordBatch,
    mut processor: F,
) -> Result<()>
where
    F: FnMut(CustomerMetricView<'a>),
{
    // StringViewArray allows 12-byte inline strings without heap pointer indirection
    let customer_col = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .expect("Column 0 must be StringView");

    let balance_col = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Column 1 must be Int64");

    // Compute joint valid null bitmask (vectorized bitwise AND)
    let combined_nulls = arrow::buffer::NullBuffer::merge(
        customer_col.nulls(),
        balance_col.nulls(),
    );

    match combined_nulls {
        Some(nulls) => {
            for (idx, is_valid) in nulls.iter().enumerate() {
                if is_valid {
                    processor(CustomerMetricView {
                        customer_id: customer_col.value(idx), // Direct slice into Arrow memory buffer
                        balance: balance_col.value(idx),      // Copy primitive value (i64, 8 bytes)
                    });
                }
            }
        }
        None => {
            for idx in 0..batch.num_rows() {
                processor(CustomerMetricView {
                    customer_id: customer_col.value(idx),
                    balance: balance_col.value(idx),
                });
            }
        }
    }

    Ok(())
}
```

---

## 4. High-Throughput Troubleshooting Runbooks

### Runbook A: Out of Memory (OOM) via Sort/Aggregate Spill Failure

```
Pipeline Failure Event: Node killed via Linux OOM Killer or DataFusion ResourcesExhausted
Component: ExternalSorter / HashAggregation
Severity: P1 Critical
```

#### Step 1: Diagnose Root Cause
Check runtime logs to determine if failure was an unhandled system OOM (`Exit Code 137`) or a trapped DataFusion memory management error:
```bash
journalctl -u datafusion-worker -e | grep -E "Out of Memory|ResourcesExhausted|Memory pool exceeded"
```

If logs show `ResourcesExhausted: Additional allocation of X failed with limit Y`, the memory pool caught the spike. If the kernel terminated the process without this error, non-DataFusion memory (e.g., jemalloc arenas or dynamic runtime allocations) consumed the system headroom.

#### Step 2: Immediate Mitigation
1. Lower DataFusion pool fraction from host memory:
   ```env
   DATAFUSION_EXECUTION_MEMORY_POOL_FRACTION=0.65
   ```
2. Force memory allocation accounting onto the `FairSpillPool`:
   ```rust
   use datafusion::execution::memory_pool::FairSpillPool;
   use std::sync::Arc;

   let total_system_memory = 64 * 1024 * 1024 * 1024; // 64 GB
   let pool_limit = (total_system_memory as f64 * 0.65) as usize;
   let pool = Arc::new(FairSpillPool::new(pool_limit));
   ```
3. Set disk write paths for spilled files explicitly to high-IOPS storage:
   ```rust
   let runtime_env = RuntimeEnvBuilder::new()
       .with_memory_pool(pool)
       .with_temp_file_path("/mnt/nvme-scratch/datafusion-spill")
       .build_arc()?;
   ```

---

### Runbook B: Parquet Late-Materialization and Filter Pushdown Failure

```
Pipeline Failure Event: Queries scan 100% of Parquet row groups; execution times increase 10x-50x
Component: ParquetExec / ObjectStoreDataSource
Severity: P2 Degraded Performance
```

#### Step 1: Extract Scan Metrics
Execute an `EXPLAIN ANALYZE` on the degraded query:
```sql
EXPLAIN ANALYZE 
SELECT order_id, total_amount 
FROM orders 
WHERE order_date >= DATE '2023-01-01' 
  AND customer_tier = 'PLATINUM';
```

Inspect output metrics under `ParquetExec`:
```
ParquetExec: file_groups={...}, metrics=[
  pushdown_rows_pruned=0, 
  pushdown_rows_matched=10000000, 
  statistics_pruning_time_ms=0
]
```
If `statistics_pruning_time_ms` is 0 and `pushdown_rows_pruned` is 0, pruning is not executing.

#### Step 2: Step-by-Step Resolution Path

```
                      PUSHDOWN FAILURE TRIAGE
                      
                    [Is stats_pruned == 0?]
                               |
            +------------------+------------------+
            | YES                                 | NO
            v                                     v
 [Inspect Parquet Metadata]            [Inspect Plan Predicate]
  parquet-tools dump meta.parquet       CAST(order_date AS TIMESTAMP)
            |                                     |
    +-------+-------+                      +------+------+
    |               |                      |             |
[Stats Missing] [Stats Present]       [Type Mismatch]  [Nested Column]
    |               |                      |             |
 Re-encode     Stats broken           Strip CAST from  Access struct root
 Parquet files (NaNs / UTF8)          SQL query        directly
```

1. **Verify Parquet File Statistics**:
   Run `parquet-tools meta /path/to/file.parquet`
   * Check if columns have `[min, max, num_nulls]`. If statistics are listed as `NONE`, the upstream writer wrote without metadata. Re-encode the parquet datasets with:
     ```rust
     let props = WriterProperties::builder()
         .set_statistics_enabled(EnabledStatistics::Page)
         .build();
     ```
2. **Resolve Type Coercion Blockers**:
   DataFusion will not push down a filter if the column requires an implicit cast:
   * *Anti-pattern:* `WHERE cast(order_date as timestamp) >= '2023-01-01'`
   * *Resolution:* Ensure predicate types match physical Arrow schemas identically:
     `WHERE order_date >= arrow_cast('2023-01-01', 'Date32')`

---

### Runbook C: Arrow IPC Buffer Alignment & Desync Over Flight / mmap

```
Pipeline Failure Event: Misaligned Pointer Panic / Invalid Arrow IPC Payload
Component: Arrow Flight SQL / IPC Reader / memory-mapped IO
Severity: P1 Critical
```

#### Step 1: Diagnose Alignment Panic
Look for Rust panic traces containing:
`InvalidArgumentError("Memory alignment error: address not aligned to 64 bytes")` or
`misaligned pointer dereference: address must be a multiple of 0x40`.

#### Step 2: Implementation of Aligned IPC Transport
When memory-mapping IPC files via `mmap` or receiving Arrow Flight buffers over TCP, zero-copy requires 64-byte aligned buffers. Use this custom aligned buffer reader wrapper:

```rust
use arrow::buffer::Buffer;
use arrow::error::{ArrowError, Result};
use arrow::ipc::reader::StreamReader;
use std::fs::File;
use std::io::Cursor;
use std::sync::Arc;

pub fn read_ipc_file_aligned_zero_copy(file: &File) -> Result<StreamReader<Cursor<Buffer>>> {
    let mmap = unsafe { memmap2::Mmap::map(file) }
        .map_err(|e| ArrowError::IoError(e.to_string()))?;

    // Create a 64-byte aligned arrow Buffer from the mapped bytes
    let ptr = mmap.as_ptr();
    let len = mmap.len();

    // Verify alignment
    let buffer = if (ptr as usize) % 64 == 0 {
        // Zero-copy: wrap mapped memory into Buffer with complete ownership lifetime
        unsafe {
            Buffer::from_untrusted_memory(
                std::ptr::NonNull::new_unchecked(ptr as *mut u8),
                len,
                Arc::new(mmap),
            )
        }
    } else {
        // Non-aligned: Allocate an aligned Arrow buffer and perform a single aligned copy
        let mut builder = arrow::buffer::MutableBuffer::with_capacity(len);
        builder.extend_from_slice(&mmap);
        builder.into()
    };

    let cursor = Cursor::new(buffer);
    StreamReader::try_new(cursor, None)
}
```

---

## 5. Production Reference Swipe File

### Swipe File 1: Production-Hardened `SessionContext` Factory

This factory handles memory pool limits, disk spill paths, parallel execution cores, and pushdown optimizations.

```rust
use datafusion::execution::disk_manager::DiskManagerConfig;
use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};
use datafusion::execution::runtime_env::{RuntimeConfig, RuntimeEnv};
use datafusion::prelude::*;
use std::path::PathBuf;
use std::sync::Arc;

pub struct ProductionEngineConfig {
    pub max_memory_bytes: usize,
    pub scratch_disk_path: PathBuf,
    pub worker_cores: usize,
    pub batch_size: usize,
}

pub fn create_hardened_session_context(
    cfg: ProductionEngineConfig,
) -> datafusion::error::Result<SessionContext> {
    // 1. Memory and Spill Configuration
    let memory_pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(cfg.max_memory_bytes));
    let disk_manager = DiskManagerConfig::new_specified(vec![cfg.scratch_disk_path]);

    let runtime_config = RuntimeConfig::new()
        .with_memory_pool(memory_pool)
        .with_disk_manager(disk_manager);

    let runtime_env = Arc::new(RuntimeEnv::new(runtime_config)?);

    // 2. Physical Execution Optimization Parameters
    let mut session_config = SessionConfig::new()
        .with_target_partitions(cfg.worker_cores)
        .with_batch_size(cfg.batch_size)
        // Aggressive Filter and Statistics Pushdowns
        .set_bool("datafusion.execution.parquet.pushdown_filters", true)
        .set_bool("datafusion.execution.parquet.enable_page_index", true)
        .set_bool("datafusion.execution.parquet.bloom_filter_on_read", true)
        // Vector Pipeline Optimization
        .set_bool("datafusion.execution.coalesce_batches", true)
        .set_u64("datafusion.execution.coalesce_target_batch_size", cfg.batch_size as u64)
        // Repartitioning Strategies for Skew Mitigation
        .set_bool("datafusion.optimizer.repartition_joins", true)
        .set_bool("datafusion.optimizer.repartition_aggregations", true)
        .set_bool("datafusion.optimizer.repartition_windows", true)
        .set_bool("datafusion.optimizer.repartition_sorts", true)
        // Memory Protection Settings
        .set_str("datafusion.execution.aggregate.spill_enabled", "true")
        .set_str("datafusion.execution.sort.spill_enabled", "true");

    Ok(SessionContext::new_with_config_rt(session_config, runtime_env))
}
```

---

### Swipe File 2: Custom Prometheus Metrics Exporter for Physical Plans

Hook this visitor pattern into your query completion lifecycle to export metrics directly to a monitoring pipeline:

```rust
use datafusion::physical_plan::metrics::{MetricValue, MetricsSet};
use datafusion::physical_plan::{accept, ExecutionPlan, ExecutionPlanVisitor};
use std::sync::Arc;

pub struct PrometheusMetricsCollector {
    pub query_id: String,
}

impl ExecutionPlanVisitor for PrometheusMetricsCollector {
    type Error = std::fmt::Error;

    fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> Result<bool, Self::Error> {
        let operator_name = plan.name();
        
        if let Some(metrics_set) = plan.metrics() {
            self.export_metrics_set(operator_name, &metrics_set);
        }
        
        Ok(true) // Continue traversal to children
    }
}

impl PrometheusMetricsCollector {
    fn export_metrics_set(&self, op_name: &str, metrics: &MetricsSet) {
        for metric in metrics.iter() {
            let metric_name = metric.value().name();
            let value = match metric.value() {
                MetricValue::OutputRows(count) => count.value() as f64,
                MetricValue::ElapsedCompute(time) => time.value() as f64 / 1_000_000_000.0,
                MetricValue::SpilledBytes(bytes) => bytes.value() as f64,
                MetricValue::CurrentMemory(mem) => mem.value() as f64,
                MetricValue::Count { count, .. } => count.value() as f64,
                MetricValue::Time { time, .. } => time.value() as f64 / 1_000_000_000.0,
                _ => continue,
            };

            // Format for Prometheus ingestion
            println!(
                "datafusion_operator_metric{{query_id=\"{}\",operator=\"{}\",metric=\"{}\"}} {}",
                self.query_id, op_name, metric_name, value
            );
        }
    }
}

pub fn scrape_plan_metrics(query_id: &str, root_plan: &Arc<dyn ExecutionPlan>) {
    let mut collector = PrometheusMetricsCollector {
        query_id: query_id.to_string(),
    };
    let _ = accept(root_plan.as_ref(), &mut collector);
}
```

---

### Swipe File 3: LLM Diagnostic System Prompt for Plan Analysis

Use this prompt with frontier LLMs to analyze pasted `EXPLAIN ANALYZE` outputs and identify latency, memory, or serialization bottlenecks.

```markdown
You are an expert low-level Database Engine Architect specializing in Apache Arrow, 
Apache DataFusion, and modern columnar Lakehouse runtimes (written in Rust).

Your task is to review the physical execution plan and execution metrics generated by 
DataFusion's `EXPLAIN ANALYZE` command.

CRITICALLY EVALUATE THE PLAN FOR THE FOLLOWING DEFECTS:
1. PUSHDOWN OMISSIONS:
   - Identify any `ParquetExec` where `pushdown_rows_pruned` is 0 or missing despite 
     filters existing downstream.
   - Flag occurrences where SQL CAST prevents pushdown.

2. PIPELINE WALL CONTENTION & REPARTITION OVERHEAD:
   - Identify `RepartitionExec` nodes causing dynamic imbalance. Check if CPU time 
     exceeds 10% of total query duration.
   - Look for row count imbalances across partition streams.

3. MEMORY POOL SPILL & ALLOCATION ANOMALIES:
   - Flag any `SortExec` or `AggregateExec` showing `spilled_bytes > 0`.
   - Calculate the ratio between row count processed and memory consumed. Detect 
     un-vectorized operations.

4. BATCH SIZE DEGRADATION:
   - Identify `CoalesceBatchesExec` spending substantial compute coalescing batches 
     under 1,024 rows.

OUTPUT FORMATTING REQUIREMENTS:
Provide your diagnosis in this exact format:

### 1. Architectural Summary
[Succinct 2-sentence breakdown of the slowest path in this DAG]

### 2. Root Cause Audit Matrix
| Operator Node | Metric Anomaly | Execution Hazard | Concrete Resolution |
| :--- | :--- | :--- | :--- |
| [Node Name] | [e.g., Spill > 4GB] | [Why it degrades perf] | [Rust/SQL code-level fix] |

### 3. Remediation Directives
Provide exact configuration changes (`SessionConfig`), query rewrites (SQL), or schema 
modifications (Parquet/Arrow types) required to remediate the identified problems.

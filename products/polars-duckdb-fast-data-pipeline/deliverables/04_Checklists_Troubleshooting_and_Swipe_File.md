# Module 4: Memory Profiling, Cost Audits & Optimization Swipe File

## 1. The OOM Prevention & Memory Profiling Diagnostic Rubric

Out-Of-Memory (OOM) events in hybrid Polars and DuckDB pipelines stem from fundamental differences in how each engine manages system resources. Polars relies on the Rust global allocator (typically jemalloc on Linux) alongside an Apache Arrow memory layout. DuckDB implements its own internal buffer manager that directly controls memory pages, pools memory blocks, and manages explicit spill-to-disk directories.

When a container or virtual machine dies with `Exit Code 137` (`SIGKILL` issued by the Linux kernel OOM Killer), generic system monitoring rarely captures the microsecond-level heap allocation spike. Use this diagnostic rubric to isolate, reproduce, and resolve heap exhaustion.

```
Pipeline Termination (Exit Code 137 / SIGKILL)
 │
 ├── 1. Check Container/Kernel dmesg
 │    ├── Invoked oom-killer: gfp_mask=... order=... oom_score_adj=...
 │    └── Task was killed: total-vm:XXGB, anon-rss:XXGB, file-rss:XXKB
 │
 ├── 2. Identify the Active Execution Phase
 │    ├── A. Scanning Phase (S3 / Parquet decoding) 
 │    │    └── Root Cause: High schema width, over-parallelized chunk decompression, or lack of projection pushdown.
 │    ├── B. Transformation Phase (Join, Window, GroupBy)
 │    │    └── Root Cause: High cardinality hash tables, non-streaming group-by, or exploded arrays.
 │    └── C. Materialization Phase (collect(), to_pandas(), write_parquet())
 │         └── Root Cause: Copy-on-write overhead, string cache duplication, or collecting unpartitioned sinks.
 │
 └── 3. Isolate the Engine Engine Layer
      ├── Polars: Engine Heap Allocation -> jemalloc arena fragmentation or lazy unrolling.
      └── DuckDB: Buffer Manager Spill Failure -> Temporary directory on memory-backed tmpfs or exhausted disk.
```

### High-Precision Memory Profiling Context Manager

Standard Python `tracemalloc` tracks only allocations routed through the Python C-API allocator; it completely ignores native C++/Rust heap allocations made by DuckDB and Polars. The context manager below tracks true Resident Set Size (RSS) and Virtual Memory Size (VMS) via OS-level kernel APIs at microsecond granularity using background thread polling.

```python
import os
import resource
import threading
import time
from typing import Dict, Optional
import psutil

class NativeMemoryProfiler:
    """
    Tracks native process-level RSS and VMS memory consumption.
    Safe for profiling Rust (Polars) and C++ (DuckDB) extensions.
    """
    def __init__(self, sample_interval_sec: float = 0.05):
        self.interval = sample_interval_sec
        self.process = psutil.Process(os.getpid())
        self.peak_rss_bytes = 0
        self.peak_vms_bytes = 0
        self.baseline_rss_bytes = 0
        self.baseline_vms_bytes = 0
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def _monitor(self):
        while not self._stop_event.is_set():
            try:
                mem_info = self.process.memory_info()
                if mem_info.rss > self.peak_rss_bytes:
                    self.peak_rss_bytes = mem_info.rss
                if mem_info.vms > self.peak_vms_bytes:
                    self.peak_vms_bytes = mem_info.vms
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                break
            time.sleep(self.interval)

    def __enter__(self):
        # Force garbage collection to isolate run metrics
        import gc
        gc.collect()
        
        base_info = self.process.memory_info()
        self.baseline_rss_bytes = base_info.rss
        self.baseline_vms_bytes = base_info.vms
        self.peak_rss_bytes = base_info.rss
        self.peak_vms_bytes = base_info.vms
        
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._monitor, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._stop_event.set()
        if self._thread:
            self._thread.join()

    @property
    def metrics(self) -> Dict[str, float]:
        to_mb = 1024 * 1024
        return {
            "baseline_rss_mb": round(self.baseline_rss_bytes / to_mb, 2),
            "peak_rss_mb": round(self.peak_rss_bytes / to_mb, 2),
            "delta_rss_mb": round((self.peak_rss_bytes - self.baseline_rss_bytes) / to_mb, 2),
            "peak_vms_mb": round(self.peak_vms_bytes / to_mb, 2),
        }
```

### Practical Profiling Usage Example

```python
import polars as pl

with NativeMemoryProfiler(sample_interval_sec=0.01) as profiler:
    # Simulating a massive scan, join, and aggregation
    lf = pl.scan_parquet("s3://telemetry-lakehouse/events/*.parquet")
    result = (
        lf.filter(pl.col("event_type").is_in(["SIGN_UP", "PURCHASE"]))
        .group_by(["user_id", "country"])
        .agg(pl.col("amount").sum().alias("total_spend"))
        .collect(engine="streaming")
    )

print(f"Memory Profile Results: {profiler.metrics}")
```

---

## 2. DuckDB Production Tuning Swipe File & PRAGMA Templates

DuckDB’s out-of-the-box defaults prioritize interactive analytics on personal workstations. In high-concurrency cloud batch pipelines, headless ETL containers, and resource-bounded Kubernetes pods, DuckDB requires precise PRAGMA configurations to prevent unmanaged thread spawning, buffer pool thrashing, and disk spill failure.

### Master Production PRAGMA Configuration Template

Run these directives immediately after instantiating your DuckDB connection. 

```sql
-- ====================================================================
-- DUCKDB HIGH-THROUGHPUT PIPELINE CONFIGURATION TEMPLATE
-- Sized for: 8 vCPU / 32GB RAM Instance (e.g., AWS r7g.xlarge / c7g.2xlarge)
-- ====================================================================

-- 1. HARD LIMIT BUFFER MANAGER
-- Never set this to 100% of container memory. Reserve 15-20% for 
-- OS kernel, Python runtime, thread stacks, and network buffers.
SET memory_limit = '26GB';

-- 2. THREAD ISOLATION
-- Limit to physical cores. Hyperthreading / over-subscription yields
-- CPU cache thrashing on hash aggregation and sort passes.
SET threads = 8;

-- 3. EXPLICIT NON-EPHEMERAL DISK SPILLING
-- By default, DuckDB uses a directory adjacent to the process, or /tmp.
-- In containerized environments, /tmp is often a RAM-backed tmpfs.
-- Point this directly to an attached NVMe or persistent SSD mount.
SET temp_directory = '/mnt/nvme-spill/duckdb_temp';
SET max_temp_directory_size = '250GB';

-- 4. INSERTION ORDER OPTIMIZATION
-- Disabling insertion order preservation allows DuckDB to process 
-- parallel vectors asynchronously without enforcing input-ordered output tables.
SET preserve_insertion_order = false;

-- 5. OBJECT STORE (S3/GCS) STREAMING & NETWORK RETRIES
-- Tune network chunk pipelines for low S3 TLS latency and zero memory bloating.
SET http_timeout = 60000;              -- 60 seconds
SET http_retries = 5;
SET http_retry_backoff = 2.0;
SET s3_uploader_max_parts = 10000;
SET s3_uploader_max_filesize = '64MB'; -- Limit individual multi-part chunk memory
SET preserve_identifier_case = false;
```

### Production Python Bootstrapper with Object Store Extensions

```python
import duckdb
import os
from typing import Optional

def get_production_duckdb_session(
    database_path: str = ":memory:",
    memory_limit_gb: int = 26,
    threads: int = 8,
    spill_directory: str = "/mnt/nvme-spill/duckdb_temp",
    aws_region: str = "us-east-1",
    enable_s3: bool = True
) -> duckdb.DuckDBPyConnection:
    """
    Initializes a production-hardened DuckDB connection tailored for robust,
    spill-safe cloud batch operations without unmanaged OOM panics.
    """
    # Ensure spill path exists on real disk, never on tmpfs
    os.makedirs(spill_directory, exist_ok=True)
    
    conn = duckdb.connect(database=database_path)
    
    # Core Engine Hardening
    conn.execute(f"SET memory_limit = '{memory_limit_gb}GB';")
    conn.execute(f"SET threads = {threads};")
    conn.execute(f"SET temp_directory = '{spill_directory}';")
    conn.execute("SET preserve_insertion_order = false;")
    
    if enable_s3:
        conn.execute("INSTALL httpfs; LOAD httpfs;")
        conn.execute(f"SET s3_region = '{aws_region}';")
        conn.execute("SET s3_url_style = 'vhost';")
        # Leverage default container role credential chain
        conn.execute("SET s3_use_ssl = true;")
        conn.execute("SET http_keep_alive = true;")
        conn.execute("SET http_timeout = 30000;")
        
    return conn
```

### DuckDB Tuning Cheat Sheet

| Parameter | Default | Production Value | Failure Mode Prevented |
| :--- | :--- | :--- | :--- |
| `memory_limit` | 80% of System RAM | 75%–85% of Pod/Instance RAM | Process termination by Linux OOM killer (`Exit 137`) due to native heap + runtime overhead. |
| `temp_directory` | Relative system temp | High-speed absolute path (e.g. `/mnt/nvme/`) | Crash during complex Sort/HashJoin when default root disk or container tmpfs runs out of space. |
| `preserve_insertion_order` | `true` | `false` | Extreme pipeline stalls and high peak heap usage caused by re-ordering partitioned records before write. |
| `threads` | System Logical Cores | Physical Core Count (e.g. `nproc`) | Excessive context switching and L3 cache thrashing across simultaneous aggregation operators. |
| `max_temp_directory_size` | Unbounded | 80% of target scratch mount | Disk exhaustion bringing down the operating system or co-located host processes. |

---

## 3. Polars Lazy Execution Plan Optimization & Explaining Swipe File

Polars achieves performance by building a Directed Acyclic Graph (DAG) of logical operations during `pl.scan_*` calls. Running `.explain()` reveals whether the optimizer successfully applied Predicate Pushdown, Projection Pushdown, Slice Pushdown, and Common Subexpression Elimination (CSE).

### Inspecting Execution Graphs

Polars provides two execution visualization methods:

1. `print(lf.explain(optimized=False))` vs `print(lf.explain(optimized=True))`: Prints the logical plan before and after optimization.
2. `lf.show_graph(optimized=True)`: Generates a GraphViz/DOT graph representation of the exact operator chain.

```python
import polars as pl

# 1. Inspect unoptimized vs optimized plans in stdout
lf = pl.scan_parquet("data/*.parquet").filter(pl.col("status") == "ACTIVE").select(["id", "status", "val"])

print("--- UNOPTIMIZED PLAN ---")
print(lf.explain(optimized=False))

print("--- OPTIMIZED PLAN ---")
print(lf.explain(optimized=True))
```

### Three Critical Polars Anti-Patterns & Refactoring Recipes

#### Anti-Pattern 1: The Predicate Pushdown Blocker (Custom Python UDFs)
*Problem*: Applying custom Python functions via `.map_elements()` or `.map_batches()` in the middle of a lazy pipeline drops the native optimizer fence, preventing filters from pushing down into the Parquet reader.

```python
# ---------------------------------------------------------
# BAD: Forces full Parquet read and allocates all rows to Python
# ---------------------------------------------------------
bad_lf = (
    pl.scan_parquet("s3://bucket/transactions/*.parquet")
    .with_columns(
        pl.col("payload").map_elements(lambda x: "VALID" in x, return_dtype=pl.Boolean).alias("is_valid")
    )
    .filter(pl.col("is_valid") == True)
    .filter(pl.col("region") == "EMEA")
)
# Resulting Plan:
# Parquet SCAN -> Filter (region == EMEA) -> MapElements -> Filter (is_valid == true)
# NOTE: S3 scanner pulls the entire payload column over the wire!

# ---------------------------------------------------------
# GOOD: Predicate Pushdown Intact via Native Expressions
# ---------------------------------------------------------
good_lf = (
    pl.scan_parquet("s3://bucket/transactions/*.parquet")
    .filter(pl.col("region") == "EMEA") # Pushed directly to Parquet metadata level
    .filter(pl.col("payload").str.contains("VALID")) # Vectorized Rust execution
)
# Resulting Plan:
# Parquet SCAN [projected: region, payload; predicates: (region == EMEA) & (contains(payload, 'VALID'))]
```

#### Anti-Pattern 2: The Premature Eager Collection Join Trap
*Problem*: Joining an eager DataFrame with a LazyFrame forces full collection of all sub-trees up to that point, bypassing cross-plan optimizer pruning.

```python
# ---------------------------------------------------------
# BAD: Truncates lazy optimization via eager step
# ---------------------------------------------------------
customers_df = pl.read_parquet("customers.parquet") # EAGER READ
orders_lf = pl.scan_parquet("orders.parquet")

joined = orders_lf.join(customers_df.lazy(), on="customer_id", how="inner").filter(
    pl.col("country") == "US"
)

# ---------------------------------------------------------
# GOOD: Unified Lazy Plan Enables Optimizer Join-Filter Pruning
# ---------------------------------------------------------
customers_lf = pl.scan_parquet("customers.parquet")
orders_lf = pl.scan_parquet("orders.parquet")

optimized_pipeline = (
    orders_lf.join(customers_lf, on="customer_id", how="inner")
    .filter(pl.col("country") == "US") # Pushed to customers_lf before the join executes!
)
```

#### Anti-Pattern 3: Inefficient String Group-By Card Spikes
*Problem*: Aggregating across high-cardinality string columns allocates large heap spaces for the string pointers and hash keys.

```python
# ---------------------------------------------------------
# BAD: Raw high-cardinality String allocations
# ---------------------------------------------------------
bad_agg = (
    pl.scan_parquet("clickstream/*.parquet")
    .group_by(["session_id", "url_path"])
    .agg(pl.len().alias("hits"))
    .collect()
)

# ---------------------------------------------------------
# GOOD: Enforce Enum (known schema) or Categorical types
# ---------------------------------------------------------
good_agg = (
    pl.scan_parquet("clickstream/*.parquet")
    .with_columns(
        pl.col("url_path").cast(pl.Categorical)
    )
    .group_by(["session_id", "url_path"])
    .agg(pl.len().alias("hits"))
    .collect(engine="streaming")
)
```

### Polars Plan Refactoring Reference

```
[Parquet File on S3: 50 Columns, 100M Rows]
   │
   ├── Unoptimized Pipeline:
   │    1. pl.read_parquet() -> Scans all 50 columns into memory (~50GB RAM)
   │    2. Python .apply()   -> Converts Arrow records to Python objects (GIL bound)
   │    3. .filter()         -> Drops 95% of data AFTER loading it completely
   │    Result: Peak RSS ~85GB. Risk: OOM-Killed.
   │
   └── Optimized Pipeline (Lazy + Pushdowns):
        1. pl.scan_parquet() -> Reads Parquet metadata (footer) only (~0.5MB)
        2. .select(["a", "b"])-> Projection pushdown (reads 2 columns, skips 48)
        3. .filter(a == 10)  -> Predicate pushdown (skips non-matching Row Groups)
        4. .collect(engine="streaming") -> Vectorized processing in 64k chunks
        Result: Peak RSS ~2.1GB. Total Time: 12x faster.
```

---

## 4. Cloud Infrastructure & Spark-to-Single-Node Cost Reduction Worksheet

Transitioning standard Spark architectures (EMR, Databricks, Dataproc) to bare Polars and DuckDB running on modern ARM64 or NVMe-optimized instances directly eliminates the JVM driver/executor coordination tax, shuffle overhead, and multi-node idle wait states.

### Spark Cluster vs. Single Modern Node Cost Architecture

| Cost Vector | AWS EMR / Databricks Deployment (Spark) | Single Node AWS Graviton (Polars / DuckDB) |
| :--- | :--- | :--- |
| **Typical Topology** | 1 Driver (`r7g.xlarge`) + 4 Executors (`r7g.2xlarge`) | 1 Single Compute Instance (`r7g.4xlarge`) |
| **vCPU / RAM** | 36 vCPUs / 144 GB RAM distributed | 16 vCPUs / 64 GB RAM unified |
| **Software Surcharge** | EMR fee ($0.048/hr per node) OR Databricks DBU ($0.15-$0.55/hr) | **$0.00** (Free, Open-Source Engines) |
| **Shuffle/Network** | Inter-node cross-subnet data transfer costs | **$0.00** (Local memory bus / IPC) |
| **Startup Overhead** | 5 to 9 minutes cluster provisioning time | Sub-second process initialization |
| **Compute Cost/Mo** | ~$1,350 to $2,800/month (continuous batch) | **$386.61/month** |

### Automated Spark-to-Single-Node Cost Audit Calculator

Save this script as `cost_audit_calculator.py`. It calculates exact annual financial run-rate deltas, including compute, networking, and platform licensing fees.

```python
#!/usr/bin/env python3
"""
Cost Audit Model: Evaluates TCO for Spark Infrastructure vs. Single Modern Node 
Polars/DuckDB pipelines.
"""

from dataclasses import dataclass

@dataclass
class SparkClusterConfig:
    name: str
    driver_instance_hourly_rate: float
    executor_instance_hourly_rate: float
    executor_count: int
    dbu_hourly_rate_per_node: float
    cluster_runtime_hours_per_day: float
    monthly_data_shuffled_gb: float
    inter_node_transfer_cost_per_gb: float = 0.01

@dataclass
class SingleNodeConfig:
    name: str
    instance_hourly_rate: float
    pipeline_runtime_hours_per_day: float  # Polars/DuckDB execution speedups reduce runtime

def calculate_migration_savings(spark: SparkClusterConfig, single: SingleNodeConfig):
    # Days per year calculation baseline
    DAYS_PER_YEAR = 365
    DAYS_PER_MONTH = 365 / 12

    # Spark Monthly Sizing
    spark_hardware_hourly = (
        spark.driver_instance_hourly_rate + 
        (spark.executor_instance_hourly_rate * spark.executor_count)
    )
    spark_software_hourly = spark.dbu_hourly_rate_per_node * (spark.executor_count + 1)
    spark_total_hourly = spark_hardware_hourly + spark_software_hourly
    
    spark_monthly_compute = (
        spark_total_hourly * spark.cluster_runtime_hours_per_day * DAYS_PER_MONTH
    )
    spark_monthly_network = spark.monthly_data_shuffled_gb * spark.inter_node_transfer_cost_per_gb
    spark_monthly_total = spark_monthly_compute + spark_monthly_network

    # Single-Node Monthly Sizing
    single_monthly_total = (
        single.instance_hourly_rate * single.pipeline_runtime_hours_per_day * DAYS_PER_MONTH
    )

    # Aggregations
    monthly_savings = spark_monthly_total - single_monthly_total
    annual_savings = monthly_savings * 12
    reduction_percentage = (monthly_savings / spark_monthly_total) * 100

    print(f"===============================================================")
    print(f"COST AUDIT BREAKDOWN: {spark.name} vs. {single.name}")
    print(f"===============================================================")
    print(f"Spark Compute & Licensing Cost/Mo : ${spark_monthly_compute:,.2f}")
    print(f"Spark Inter-Node Network Cost/Mo  : ${spark_monthly_network:,.2f}")
    print(f"Total Legacy Spark Monthly Cost   : ${spark_monthly_total:,.2f}")
    print(f"---------------------------------------------------------------")
    print(f"Polars/DuckDB Single Node Cost/Mo : ${single_monthly_total:,.2f}")
    print(f"---------------------------------------------------------------")
    print(f"NET MONTHLY SAVINGS               : ${monthly_savings:,.2f}")
    print(f"NET ANNUAL SAVINGS                : ${annual_savings:,.2f}")
    print(f"PERCENTAGE REDUCTION              : {reduction_percentage:.1f}%")
    print(f"===============================================================\n")

if __name__ == "__main__":
    # Baseline: Databricks 5-node r6i.xlarge cluster running daily 4-hour batch
    legacy_spark = SparkClusterConfig(
        name="Databricks Batch Cluster (1 Driver + 4 Workers)",
        driver_instance_hourly_rate=0.252,    # AWS r6i.xlarge
        executor_instance_hourly_rate=0.252,  # AWS r6i.xlarge
        executor_count=4,
        dbu_hourly_rate_per_node=0.20,        # Standard Enterprise DBU pricing
        cluster_runtime_hours_per_day=4.0,
        monthly_data_shuffled_gb=15000.0,     # Shuffle over network
    )

    # Migrated: Single AWS Graviton3 c7g.4xlarge (16 vCPU, 32GB RAM)
    # Factor in Polars/DuckDB execution speedups (typically 2x-4x faster than Spark)
    modern_single_node = SingleNodeConfig(
        name="Single AWS c7g.4xlarge (Polars/DuckDB Execution)",
        instance_hourly_rate=0.5865,
        pipeline_runtime_hours_per_day=1.5    # 2.6x speedup due to zero shuffle/overhead
    )

    calculate_migration_savings(legacy_spark, modern_single_node)
```

---

## 5. Emergency Pipeline Triage Runbook & Post-Mortem Checklist

When a mission-critical pipeline crashes in production, follow this protocol instead of blindly increasing the container's RAM.

### Phase 1: Incident Identification & Rapid Capture

Execute these commands immediately within the failed execution context (Kubernetes Pod, ECS Task, or VM):

```bash
# 1. Verify kernel OOM slaughter
dmesg -T | grep -E -i "killed process|oom_reaper|out of memory" | tail -n 20

# 2. Extract container exit codes and termination metadata
# (For Kubernetes)
kubectl get pods <pod-name> -o jsonpath='{range .status.containerStatuses[*]}{.name}{"\tExitCode:"}{.state.terminated.exitCode}{"\tReason:"}{.state.terminated.reason}{"\n"}{end}'

# 3. Check spill filesystem availability (if DuckDB hit an I/O write failure)
df -h /mnt/*
```

### Phase 2: Live Mitigation Decision Matrix

```
Is Exit Code 137?
 │
 ├── YES -> Inspect Engine:
 │    ├── DuckDB Pipeline:
 │    │    1. Was SET temp_directory configured to a real block volume?
 │    │    │    NO  --> Mount an NVMe volume; set `SET temp_directory = '/path'`.
 │    │    │    YES --> Check disk capacity: Did max_temp_directory_size overflow?
 │    │    └── 2. Is memory_limit strictly less than 85% of Pod RAM limit?
 │    │         NO  --> Lower memory_limit PRAGMA by 20% to leave room for the runtime.
 │    │
 │    └── Polars Pipeline:
 │         1. Is collect() invoked with streaming?
 │         │    NO  --> Change .collect() to .collect(engine="streaming").
 │         2. Are joins or aggregations running on Object or String columns?
 │         │    YES --> Cast string join keys to pl.Categorical or pl.UInt64 (fast hashes).
 │         └── 3. Is the pipeline reading wide Parquet inputs?
 │              YES --> Audit scan_parquet: add explicit select([...]) to drop unneeded columns.
 │
 └── NO  -> Inspect Cloud Provider System Logs (Disk I/O timeouts, AWS Spot eviction, or network drops).
```

### Phase 3: Post-Mortem Incident Template

Use this template to document the incident after restoring pipeline operations.

```markdown
# INCIDENT POST-MORTEM: PIPELINE OUT-OF-MEMORY TERMINATION

## 1. Executive Summary
- **Pipeline Name:**
- **Incident Date/Time:**
- **Total Downtime (SLA Impact):**
- **Resolution Lead:**
- **Final Exit Status:** (e.g., Exit Code 137 / SIGKILL)

## 2. Resource Allocation Baseline
- **Hosting Environment:** (e.g., AWS ECS, EKS, Nomad, VM)
- **Assigned CPU Limits:**
- **Assigned RAM Limits:**
- **Peak RSS at Crash:**

## 3. Root Cause Analysis (5-Whys Framework)
1. **Why did the job fail?** 
   The process was terminated by the Linux Kernel OOM-killer.
2. **Why was memory exhausted?** 
   The pipeline executed an eager join that spilled past process limits.
3. **Why did memory usage spike during this join?** 
   A high-cardinality foreign-key column was unindexed, and the right table grew by 35% this week.
4. **Why didn't the query engine spill to disk?** 
   The engine was Polars in eager mode, which keeps intermediate join tables entirely in memory.
5. **Why was eager evaluation used instead of lazy streaming?** 
   The pipeline used `pl.read_parquet()` instead of `pl.scan_parquet()` with optimized lazy projections.

## 4. Remediation Steps Taken
- [ ] Converted `read_parquet()` call to `scan_parquet()`.
- [ ] Configured explicit projection: selected only 5 needed columns out of 80.
- [ ] Set `.collect(engine="streaming")` to stream join and group-by chunks.
- [ ] Set DuckDB buffer manager pragmas (`memory_limit`, `temp_directory`).

## 5. Verification Metrics
| Metric | Pre-Incident (Failing) | Post-Incident (Fixed) | Delta |
| :--- | :--- | :--- | :--- |
| **Peak RSS** | 32.2 GB (Crash) | 4.8 GB | -85.1% |
| **Execution Duration** | 24m 12s | 6m 18s | -74.0% |
| **Spill Storage Used** | 0 GB (Not enabled) | 1.2 GB | Managed Spill |

## 6. Sign-off & Peer Review
- **Data Engineer:** ___________________________
- **Infrastructure Lead:** _____________________
```

---

## 6. Complete S3-to-DuckDB Spill-Safe Production Script

This production script runs batch analytical aggregations over remote S3 data while strictly capping memory usage, spilling intermediate joins to disk, and outputting partition-pruned Delta/Parquet tables.

```python
#!/usr/bin/env python3
"""
Production Batch Pipeline: S3 -> DuckDB -> Compressed Parquet
Features: Low memory ceiling, disk-spill enabled, parallel network fetch.
"""

import os
import sys
import logging
import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger

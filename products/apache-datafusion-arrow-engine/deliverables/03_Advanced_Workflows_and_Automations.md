# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

## 1. Blueprint 1: Sub-Second Serverless SQL Execution Engine

This blueprint delivers a production-grade, headless HTTP/Arrow Flight service using **Axum** and **Apache DataFusion**. The server accepts parameterized SQL queries, evaluates them via a warm pool of pre-configured `SessionContext` instances, enforces tight memory envelopes, and streams results directly over HTTP as an Arrow IPC stream (zero JSON serialization overhead).

### 1.1 Architecture & Flow

```
Client (HTTP POST /query)
       │
       ▼
Axum Router / Concurrency Limit Layer
       │
       ▼
SessionContext Pool (Pre-registered Schemas, MemoryPool: GreedyMemoryPool)
       │
       ▼
DataFusion Query Planner (Logical -> Physical with Cost-Based Optimizer)
       │
       ▼
Arrow IPC Stream Engine (RecordBatchStream -> Arrow Flight / IPC Wire Format)
       │
       ▼
Client (Consuming Arrow IPC Reader directly into Memory/Polars/Pandas)
```

### 1.2 Configuration Schema (`engine_config.toml`)

```toml
[server]
host = "0.0.0.0"
port = 8080
max_concurrent_queries = 64
query_timeout_seconds = 30

[engine.memory]
max_memory_bytes = 8589934592 # 8 GiB
pool_type = "greedy"          # "greedy" | "fair"
spill_path = "/tmp/datafusion_spill"

[engine.execution]
target_partitions = 16
batch_size = 8192
parquet_enable_page_index = true
parquet_pruning = true
parquet_pushdown_filters = true
```

### 1.3 Production Rust Engine Implementation

Add the following dependencies to your `Cargo.toml`:

```toml
[dependencies]
axum = { version = "0.7", features = ["tokio"] }
tokio = { version = "1.37", features = ["full"] }
tokio-stream = "0.1"
datafusion = "38.0.0"
arrow = { version = "51.0.0", features = ["ipc"] }
arrow-ipc = "51.0.0"
futures = "0.3"
serde = { version = "1.0", features = ["derive"] }
toml = "0.8"
tower = { version = "0.4", features = ["limit"] }
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
```

Here is the complete, self-contained server implementation:

```rust
use axum::{
    body::Body,
    extract::State,
    http::{header, Response, StatusCode},
    response::IntoResponse,
    routing::post,
    Json, Router,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::disk_manager::DiskManagerConfig;
use datafusion::execution::memory_pool::{FairSpillPool, GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::*;
use futures::StreamExt;
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;
use tower::limit::ConcurrencyLimitLayer;
use tracing::{error, info};

#[derive(Clone)]
pub struct EngineState {
    pub session_ctx: Arc<SessionContext>,
}

#[derive(Deserialize)]
pub struct QueryRequest {
    pub sql: String,
}

pub fn create_runtime_env(max_mem: usize, spill_dir: PathBuf) -> Arc<RuntimeEnv> {
    let memory_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(max_mem));
    let disk_manager = DiskManagerConfig::new_specified(vec![spill_dir]);

    let runtime_config = datafusion::execution::runtime_env::RuntimeConfig::new()
        .with_memory_pool(memory_pool)
        .with_disk_manager(disk_manager);

    Arc::new(RuntimeEnv::new(runtime_config).expect("Failed to initialize DataFusion RuntimeEnv"))
}

pub fn build_session_context(runtime: Arc<RuntimeEnv>) -> SessionContext {
    let mut config = SessionConfig::new()
        .with_target_partitions(num_cpus::get())
        .with_batch_size(8192)
        .with_repartition_joins(true)
        .with_repartition_aggregations(true)
        .with_repartition_windows(true)
        .with_parquet_pruning(true);

    config.options_mut().execution.parquet.pushdown_filters = true;
    config.options_mut().execution.parquet.enable_page_index = true;

    SessionContext::new_with_config_rt(config, runtime)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let runtime_env = create_runtime_env(8 * 1024 * 1024 * 1024, PathBuf::from("/tmp/df_spill"));
    let ctx = build_session_context(runtime_env);

    // Register catalogs or tables beforehand
    ctx.register_parquet("lakehouse_events", "/data/lakehouse/events/*.parquet", ParquetReadOptions::default())
        .await?;

    let state = EngineState {
        session_ctx: Arc::new(ctx),
    };

    let app = Router::new()
        .route("/query", post(handle_query))
        .layer(ConcurrencyLimitLayer::new(64))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
    info!("DataFusion Execution Server running on http://0.0.0.0:8080");
    axum::serve(listener, app).await?;

    Ok(())
}

async fn handle_query(
    State(state): State<EngineState>,
    Json(payload): Json<QueryRequest>,
) -> Result<impl IntoResponse, EngineError> {
    let df = state
        .session_ctx
        .sql(&payload.sql)
        .await
        .map_err(|e| EngineError::ExecutionError(e.to_string()))?;

    let schema: SchemaRef = Arc::new(df.schema().into());
    let mut stream = df
        .execute_stream()
        .await
        .map_err(|e| EngineError::ExecutionError(e.to_string()))?;

    let (async_writer, async_reader) = tokio::io::duplex(65536);

    let stream_schema = schema.clone();
    tokio::spawn(async move {
        let mut std_sync_writer = StreamWriter::try_new(tokio_util::io::SyncIoBridge::new(async_writer), &stream_schema)
            .expect("Failed to create IPC StreamWriter");

        while let Some(batch_result) = stream.next().await {
            match batch_result {
                Ok(batch) => {
                    if let Err(e) = std_sync_writer.write(&batch) {
                        error!("Error writing Arrow IPC batch: {:?}", e);
                        break;
                    }
                }
                Err(e) => {
                    error!("Error executing query stream batch: {:?}", e);
                    break;
                }
            }
        }
        let _ = std_sync_writer.finish();
    });

    let body = Body::from_stream(tokio_util::io::ReaderStream::new(async_reader));

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")
        .body(body)
        .map_err(|e| EngineError::Internal(e.to_string()))?)
}

#[derive(Debug)]
pub enum EngineError {
    ExecutionError(String),
    Internal(String),
}

impl IntoResponse for EngineError {
    fn into_response(self) -> Response<Body> {
        let (status, message) = match self {
            EngineError::ExecutionError(msg) => (StatusCode::BAD_REQUEST, msg),
            EngineError::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, msg),
        };
        Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "text/plain")
            .body(Body::from(message))
            .unwrap()
    }
}
```

---

## 2. Blueprint 2: Streaming Parquet Filter Pushdowns & Statistics Pruning

High-throughput scanning across enterprise datasets requires pushing row-group skipping logic directly to the storage subsystem. DataFusion implements this via metadata statistics, the Parquet Page Index, and dynamic expression translation.

### 2.1 The Pushdown Pipeline

```
        SQL: WHERE tenant_id = 'org_123' AND event_timestamp >= 1700000000
                               │
                               ▼
        +──────────────────────────────────────────────+
        | DataFusion Logical Plan: Filter: ...         |
        +──────────────────────────────────────────────+
                               │
                               ▼
        +──────────────────────────────────────────────+
        | Physical Planning: `ParquetExec`             |
        | - Translates Expr to `PruningPredicate`     |
        +──────────────────────────────────────────────+
                               │
            ┌──────────────────┴──────────────────┐
            ▼                                     ▼
┌───────────────────────────┐         ┌───────────────────────────┐
│ Level 1: Row Group Prune  │         │ Level 2: Page Index Prune │
│ Checks min/max stats in   │         │ Checks Parquet OffsetIndex│
│ FileMetaData RowGroups    │         │ & ColumnIndex structures  │
└───────────────────────────┘         └───────────────────────────┘
            │                                     │
            └──────────────────┬──────────────────┘
                               ▼
            ┌─────────────────────────────────────┐
            │ Level 3: Arrow Reader Late Material │
            │ Reads projected columns only for    │
            │ non-eliminated row ranges/batches   │
            └─────────────────────────────────────┘
```

### 2.2 Deep Dive: How the Pruning Engine Operates

1. **Row Group Pruning**: DataFusion executes `PruningPredicate::build_pruning_predicate`, mapping expressions into a vectorized evaluation against Parquet file metadata. If `min(tenant_id) > 'org_123'` or `max(tenant_id) < 'org_123'`, the whole Row Group is dropped without I/O.
2. **Page Index Pushdown**: When row groups are retained, DataFusion leverages parquet's page-level statistics (Column Index and Offset Index). Instead of scanning the full 128MB row group, it selectively parses only the qualifying 64KB pages.
3. **Late Materialization**: If a query contains conditions like `WHERE org_id = 'A' AND status = 'ACTIVE' SELECT payload_json`, DataFusion loads the small filtering columns first, creates a selection vector (mask), and retrieves the expensive `payload_json` column exclusively for rows satisfying both predicates.

### 2.3 Explicit Pruning Harness

This standalone Rust benchmark utility loads a Parquet directory and executes queries with and without pushdowns, instrumenting physical disk reads, row groups skipped, and row groups parsed.

```rust
use datafusion::arrow::util::pretty::print_batches;
use datafusion::config::TableParquetOptions;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{accept, ExecutionPlan, ExecutionPlanVisitor};
use std::sync::Arc;
use std::time::Instant;

#[derive(Default)]
struct MetricsCollector {
    metrics: Vec<MetricsSet>,
}

impl ExecutionPlanVisitor for MetricsCollector {
    type Error = std::convert::Infallible;

    fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> Result<bool, Self::Error> {
        if let Some(metrics) = plan.metrics() {
            self.metrics.push(metrics);
        }
        Ok(true)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    let data_path = "file://./warehouse/metrics_store/";

    // 1. Configure optimized Parquet options
    let mut parquet_options = TableParquetOptions::default();
    parquet_options.global.pushdown_filters = true;
    parquet_options.global.reorder_filters = true;
    parquet_options.global.enable_page_index = true;
    parquet_options.global.pruning = true;

    // 2. Setup Listing Table Provider
    let listing_table_url = ListingTableUrl::parse(data_path)?;
    let format = ParquetFormat::default().with_options(parquet_options);
    let listing_options = ListingOptions::new(Arc::new(format))
        .with_file_extension(".parquet")
        .with_collect_stat(true);

    let resolved_schema = listing_options.infer_schema(&ctx.state(), &listing_table_url).await?;
    let table_config = ListingTableConfig::new(listing_table_url)
        .with_listing_options(listing_options)
        .with_schema(resolved_schema);

    let table = Arc::new(ListingTable::try_new(table_config)?);
    ctx.register_table("system_metrics", table)?;

    // 3. Formulate Filtered Analytical Query
    let sql = r#"
        SELECT 
            service_name,
            AVG(cpu_utilization) as avg_cpu,
            COUNT(*) as error_count
        FROM system_metrics
        WHERE region = 'us-east-1'
          AND metric_timestamp >= '2024-03-29 00:00:00'
          AND status_code >= 500
        GROUP BY service_name
    "#;

    let start = Instant::now();
    let df = ctx.sql(sql).await?;
    let plan = df.create_physical_plan().await?;
    let results = df.collect().await?;
    let elapsed = start.elapsed();

    // 4. Extract Execution Metrics for Row Group Pruning
    let mut visitor = MetricsCollector::default();
    accept(plan.as_ref(), &mut visitor)?;

    println!("Query executed in: {:?}", elapsed);
    print_batches(&results)?;

    for metric in visitor.metrics {
        for m in metric.iter() {
            let label = m.value().name();
            if label == "pushdown_rows_pruned" 
                || label == "row_groups_pruned" 
                || label == "page_index_rows_pruned" 
                || label == "time_elapsed_scanning_total" {
                println!("Metric: {} -> {}", label, m.value());
            }
        }
    }

    Ok(())
}
```

---

## 3. Blueprint 3: Hybrid Memory Spilling & Disk-Backed Workflows

Aggregations, order-bys, and joins that exceed RAM capacity will crash naive engines with Out-Of-Memory (OOM) errors. DataFusion mitigates this with an internal Memory Pool subsystem and spillable operators.

### 3.1 Memory Pools: `FairSpillPool` vs `GreedyMemoryPool`

| Dimension | `GreedyMemoryPool` | `FairSpillPool` |
| :--- | :--- | :--- |
| **Allocation Strategy** | Grants memory allocations until the hard cap is reached. Once exhausted, requests trigger spill operations. | Dynamically divides total available memory across currently active consumers ($Memory / N$). |
| **Best Used For** | Workloads with low query concurrency, dedicated extract processes, or batch ETL where single-query throughput is critical. | Highly concurrent multi-tenant serving layers where no single query should cause starvation or eviction cascades. |
| **Spill Latency Impact** | Low for early queries, spikes abruptly when allocation reaches 100%. | Uniform across concurrent workloads; balanced spilling occurs incrementally. |
| **Config Property** | `Arc::new(GreedyMemoryPool::new(LIMIT))` | `Arc::new(FairSpillPool::new(LIMIT, NUM_CONSUMERS))` |

### 3.2 Spilling Execution Operators

DataFusion supports spilling at the physical plan node level for three core operations:

1. **`SortExec`**: Spills sorted runs into temporary Arrow IPC files when the sorter consumes all allotted memory. Merges runs using a tournament tree (loser tree) algorithm during materialization.
2. **`AggregateExec`**: When the aggregation hash table reaches capacity, hash buckets are partitioned, serialized, and flushed to disk. Group states are aggregated via multi-pass partition reads.
3. **`HashJoinExec`**: If the build side exceeds memory, the join operator switches to a hybrid hash join, writing both build-side and probe-side batches to disk partitions based on the join keys.

### 3.3 Disk-Backed Engine Configuration Implementation

```rust
use datafusion::execution::disk_manager::DiskManagerConfig;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeConfig, RuntimeEnv};
use datafusion::prelude::*;
use std::path::PathBuf;
use std::sync::Arc;

pub fn configure_spill_resilient_context(
    total_memory_cap_bytes: usize,
    spill_paths: Vec<PathBuf>,
    target_concurrent_queries: usize,
) -> SessionContext {
    // 1. Initialize FairSpillPool to avoid tenant starvation
    let pool = Arc::new(FairSpillPool::new(total_memory_cap_bytes, target_concurrent_queries));

    // 2. Configure multiple isolated spill mount points (e.g., across separate NVMe drives)
    let disk_manager = DiskManagerConfig::new_specified(spill_paths);

    // 3. Assemble Runtime Environment
    let rt_cfg = RuntimeConfig::new()
        .with_memory_pool(pool)
        .with_disk_manager(disk_manager);

    let runtime = Arc::new(RuntimeEnv::new(rt_cfg).expect("Runtime setup failed"));

    // 4. Tune optimizer settings for intermediate spilling
    let mut session_config = SessionConfig::new()
        .with_target_partitions(num_cpus::get())
        .with_batch_size(4096); // Reduced batch size reduces peak allocations during spill sort merges

    session_config.options_mut().optimizer.enable_round_robin_repartition = true;
    session_config.options_mut().execution.sort_spill_reservation_bytes = 10 * 1024 * 1024; // 10MB minimum reservations

    SessionContext::new_with_config_rt(session_config, runtime)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Setup 1GB execution memory cap with two dedicated disk partitions
    let spill_dirs = vec![
        PathBuf::from("/mnt/nvme0/spill"),
        PathBuf::from("/mnt/nvme1/spill"),
    ];

    let ctx = configure_spill_resilient_context(1024 * 1024 * 1024, spill_dirs, 4);

    // Execute high-cardinality aggregation that exceeds 1 GiB memory
    let query = r#"
        SELECT 
            md5(random()::text) as high_cardinality_key,
            COUNT(*),
            SUM(random())
        FROM range(1, 10000000)
        GROUP BY 1
        ORDER BY 2 DESC
    "#;

    let df = ctx.sql(query).await?;
    let batches = df.collect().await?;
    println!("Executed successfully across {} batches with spilling enabled.", batches.len());

    Ok(())
}
```

---

## 4. Blueprint 4: Custom Lakehouse Catalog & Scanner Integration

This blueprint implements a custom `TableProvider`, `ExecutionPlan`, and `RecordBatchStream`. It shows how to integrate proprietary lakehouses, transactional logs (such as custom Delta, Hudi, or metadata manifests), and remote object stores directly into DataFusion's planning graph.

```
                    Query: SELECT id, payload FROM custom_lakehouse
                                         │
                                         ▼
                 +───────────────────────────────────────────────+
                 | `CustomLakehouseProvider::scan()`             |
                 | - Reads metadata/manifest file                |
                 | - Validates projection schema                 |
                 | - Filters active snapshot files               |
                 +───────────────────────────────────────────────+
                                         │
                                         ▼
                 +───────────────────────────────────────────────+
                 | `CustomLakehouseExec::execute(partition)`     |
                 | - Divides file list across physical threads   |
                 | - Instantiates parallel streams               |
                 +───────────────────────────────────────────────+
                                         │
                                         ▼
                 +───────────────────────────────────────────────+
                 | `CustomLakehouseStream::poll_next()`          |
                 | - Reads raw Arrow buffers from store          |
                 | - Projects columns on the fly                 |
                 | - Yields `Poll::Ready(Some(Ok(RecordBatch)))` |
                 +───────────────────────────────────────────────+
```

### 4.1 Production Implementation of Custom Lakehouse Components

```rust
use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, DataFusionError, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionMode, ExecutionPlan, Partitioning,
    PlanProperties,
};
use futures::Stream;
use std::any::Any;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

// ---------------------------------------------------------
// 1. Physical Stream Implementation
// ---------------------------------------------------------
pub struct CustomLakehouseStream {
    schema: SchemaRef,
    batch_count: usize,
    current_batch: usize,
}

impl CustomLakehouseStream {
    pub fn new(schema: SchemaRef, batch_count: usize) -> Self {
        Self {
            schema,
            batch_count,
            current_batch: 0,
        }
    }
}

impl Stream for CustomLakehouseStream {
    type Item = Result<RecordBatch, ArrowError>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.current_batch >= self.batch_count {
            return Poll::Ready(None);
        }
        self.current_batch += 1;

        // Generate synthetic Arrow batches representing decoded files
        let row_count = 1024;
        let id_array = Arc::new(Int64Array::from_iter_values(0..row_count as i64));
        let val_array = Arc::new(StringArray::from_iter_values(
            (0..row_count).map(|v| format!("lakehouse_record_{}", v)),
        ));

        let batch = RecordBatch::try_new(self.schema.clone(), vec![id_array, val_array]);
        Poll::Ready(Some(batch))
    }
}

impl RecordBatchStream for CustomLakehouseStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

// ---------------------------------------------------------
// 2. Physical Execution Plan
// ---------------------------------------------------------
#[derive(Debug)]
pub struct CustomLakehouseExec {
    projected_schema: SchemaRef,
    file_manifest: Vec<String>,
    properties: PlanProperties,
}

impl CustomLakehouseExec {
    pub fn new(projected_schema: SchemaRef, file_manifest: Vec<String>) -> Self {
        let partitions = 2;
        let eq_props = EquivalenceProperties::new(projected_schema.clone());
        let properties = PlanProperties::new(
            eq_props,
            Partitioning::UnknownPartitioning(partitions),
            ExecutionMode::Bounded,
        );

        Self {
            projected_schema,
            file_manifest,
            properties,
        }
    }
}

impl DisplayAs for CustomLakehouseExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CustomLakehouseExec: files={}", self.file_manifest.len())
    }
}

impl ExecutionPlan for CustomLakehouseExec {
    fn name(&self) -> &str {
        "CustomLakehouseExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.projected_schema.clone()
    }

    fn properties(&self) -> &PlanProperties {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        Ok(Box::pin(CustomLakehouseStream::new(
            self.projected_schema.clone(),
            5,
        )))
    }
}

// ---------------------------------------------------------
// 3. Table Provider Interface
// ---------------------------------------------------------
pub struct CustomLakehouseProvider {
    base_schema: SchemaRef,
    manifest_files: Vec<String>,
}

impl CustomLakehouseProvider {
    pub fn new(manifest: Vec<String>) -> Self {
        let base_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        Self {
            base_schema,
            manifest_files: manifest,
        }
    }
}

#[async_trait]
impl TableProvider for CustomLakehouseProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.base_schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // Evaluate incoming filters: Inexact pushdown allows DataFusion to verify rows later
        Ok(filters
            .iter()
            .map(|_| TableProviderFilterPushDown::Inexact)
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let projected_schema = match projection {
            Some(indices) => {
                let fields = indices
                    .iter()
                    .map(|&idx| self.base_schema.field(idx).clone())
                    .collect();
                Arc::new(Schema::new(fields))
            }
            None => self.base_schema.clone(),
        };

        Ok(Arc::new(CustomLakehouseExec::new(
            projected_schema,
            self.manifest_files.clone(),
        )))
    }
}

// ---------------------------------------------------------
// 4. Verification Harness
// ---------------------------------------------------------
#[tokio::main]
async fn main() -> Result<()> {
    let ctx = SessionContext::new();

    let manifests = vec![
        "s3://warehouse/part-0.manifest".to_string(),
        "s3://warehouse/part-1.manifest".to_string(),
    ];

    let provider = Arc::new(CustomLakehouseProvider::new(manifests));
    ctx.register_table("lakehouse_snapshot", provider)?;

    let df = ctx.sql("SELECT id, payload FROM lakehouse_snapshot WHERE id > 100 LIMIT 5").await?;
    df.show().await?;

    Ok(())
}
```

---

## 5. Operational Deployment & Performance Tuning

### 5.1 Critical Optimization Parameters

Set these configurations on every production `SessionConfig` before query planning:

```rust
let mut config = SessionConfig::new();

// Parallelism: Match to hardware topology (physical cores, not logical hyperthreads)
config = config.with_target_partitions(num_cpus::get_physical());

// Vectorization Batch Sizing
// Default (8192) works well for narrow schemas; decrease for wide datasets (1,000+ columns)
config = config.with_batch_size(8192);

// Physical Plan Optimization
config = config.with_repartition_joins(true);
config = config.with_repartition_aggregations(true);
config = config.with_repartition_windows(true);

// Parquet Decoding Micro-Optimizations
config.options_mut().execution.parquet.pushdown_filters = true;
config.options_mut().execution.parquet.reorder_filters = true;
config.options_mut().execution.parquet.enable_page_index = true;
config.options_mut().execution.parquet.bloom_filter_on_read = true;
config.options_mut().execution.parquet.metadata_size_hint = Some(64 * 1024); // 64KB tail prefetch
```

### 5.2 Performance Benchmarking Matrix

| Workload Scenario | Default DataFusion Configuration | Tuned Blueprint Implementation | Latency Reduction |
| :--- | :--- | :--- | :--- |
| **Point Query Over 1TB Parquet** (`WHERE tenant_id = 'x'

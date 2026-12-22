# Module 2: Ready-to-Use Templates, Prompts & Configurations

---

## 1. Production Scalar & Aggregate Functions (UDFs/UDAFs)

### Template 1: Vectorized String Sanitizer Scalar UDF (`ScalarUDFImpl`)
This template implements a high-throughput, vectorized string transformation that strips control characters, normalizes whitespace, and lowercases text without heap allocations per row.

```rust
use arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
use arrow::datatypes::DataType;
use datafusion::common::{exec_err, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarUDFImpl, Signature, Volatility};
use std::any::Any;
use std::sync::Arc;

#[derive(Debug)]
pub struct CleanNormalizeUdf {
    signature: Signature,
}

impl Default for CleanNormalizeUdf {
    fn default() -> Self {
        Self::new()
    }
}

impl CleanNormalizeUdf {
    pub fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CleanNormalizeUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "clean_normalize"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke(&self, args: &[ColumnarValue]) -> Result<ColumnarValue> {
        if args.len() != 1 {
            return exec_err!("clean_normalize takes exactly 1 argument, got {}", args.len());
        }

        match &args[0] {
            ColumnarValue::Array(array) => {
                let string_array = array.as_string::<i32>();
                let mut builder = StringBuilder::with_capacity(string_array.len(), string_array.len() * 32);

                for i in 0..string_array.len() {
                    if string_array.is_null(i) {
                        builder.append_null();
                    } else {
                        let raw_str = string_array.value(i);
                        let normalized: String = raw_str
                            .chars()
                            .filter(|c| !c.is_control())
                            .flat_map(|c| c.to_lowercase())
                            .collect();
                        let collapsed = normalized.split_whitespace().collect::<Vec<&str>>().join(" ");
                        builder.append_value(&collapsed);
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(builder.finish()) as ArrayRef))
            }
            ColumnarValue::Scalar(scalar) => {
                let string_scalar = match scalar {
                    datafusion::scalar::ScalarValue::Utf8(Some(s)) => s,
                    datafusion::scalar::ScalarValue::Utf8(None) => {
                        return Ok(ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Utf8(None)));
                    }
                    _ => return exec_err!("clean_normalize expects Utf8 scalar values"),
                };
                let normalized: String = string_scalar
                    .chars()
                    .filter(|c| !c.is_control())
                    .flat_map(|c| c.to_lowercase())
                    .collect();
                let collapsed = normalized.split_whitespace().collect::<Vec<&str>>().join(" ");
                Ok(ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Utf8(Some(collapsed))))
            }
        }
    }
}
```

### Template 2: Exact Percentile Aggregate Function (UDAF)
Computes an exact percentile (such as `p99` latency tracking) using an in-memory accumulation array, merging intermediate states across parallel execution partitions.

```rust
use arrow::array::{ArrayRef, Float64Array, PrimitiveArray};
use arrow::datatypes::{DataType, Field, Float64Type};
use datafusion::common::{cast::as_primitive_array, not_impl_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, ReturnTypeArgs, Signature, StateFieldsArgs, Volatility,
};
use std::any::Any;
use std::sync::Arc;

#[derive(Debug)]
pub struct ExactPercentileUdaf {
    signature: Signature,
}

impl ExactPercentileUdaf {
    pub fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Float64, DataType::Float64],
                Volatility::Immutable,
            ),
        }
    }
}

impl AggregateUDFImpl for ExactPercentileUdaf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "exact_percentile"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: ReturnTypeArgs) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn accumulator(&self, _acc_args: datafusion::logical_expr::AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(PercentileAccumulator {
            values: Vec::new(),
            target_quantile: None,
        }))
    }

    fn state_fields(&self, _args: StateFieldsArgs) -> Result<Vec<Field>> {
        Ok(vec![
            Field::new_list(
                "values",
                Field::new("item", DataType::Float64, true),
                false,
            ),
            Field::new("quantile", DataType::Float64, true),
        ])
    }
}

#[derive(Debug)]
struct PercentileAccumulator {
    values: Vec<f64>,
    target_quantile: Option<f64>,
}

impl Accumulator for PercentileAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let val_arr: &PrimitiveArray<Float64Type> = as_primitive_array(&values[0])?;
        let q_arr: &PrimitiveArray<Float64Type> = as_primitive_array(&values[1])?;

        if self.target_quantile.is_none() && q_arr.len() > 0 && !q_arr.is_null(0) {
            let q = q_arr.value(0);
            if !(0.0..=1.0).contains(&q) {
                return Err(DataFusionError::Execution("Quantile must be between 0.0 and 1.0".to_string()));
            }
            self.target_quantile = Some(q);
        }

        for i in 0..val_arr.len() {
            if !val_arr.is_null(i) {
                self.values.push(val_arr.value(i));
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return Ok(ScalarValue::Float64(None));
        }
        let q = self.target_quantile.unwrap_or(0.5);
        self.values.sort_by(|a, b| a.total_cmp(b));
        
        let rank = q * (self.values.len() - 1) as f64;
        let lower_idx = rank.floor() as usize;
        let upper_idx = rank.ceil() as usize;
        let weight = rank - lower_idx as f64;

        let result = if lower_idx == upper_idx {
            self.values[lower_idx]
        } else {
            self.values[lower_idx] * (1.0 - weight) + self.values[upper_idx] * weight
        };

        Ok(ScalarValue::Float64(Some(result)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + (self.values.capacity() * std::mem::size_of::<f64>())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let list_elements: Vec<ScalarValue> = self.values.iter().map(|&v| ScalarValue::Float64(Some(v))).collect();
        Ok(vec![
            ScalarValue::new_list(Some(list_elements), DataType::Float64, true),
            ScalarValue::Float64(self.target_quantile),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }
        let list_array = datafusion::common::cast::as_list_array(&states[0])?;
        let q_array: &PrimitiveArray<Float64Type> = as_primitive_array(&states[1])?;

        if self.target_quantile.is_none() && q_array.len() > 0 && !q_array.is_null(0) {
            self.target_quantile = Some(q_array.value(0));
        }

        for i in 0..list_array.len() {
            if !list_array.is_null(i) {
                let inner = list_array.value(i);
                let inner_prims: &PrimitiveArray<Float64Type> = as_primitive_array(&inner)?;
                for j in 0..inner_prims.len() {
                    if !inner_prims.is_null(j) {
                        self.values.push(inner_prims.value(j));
                    }
                }
            }
        }
        Ok(())
    }
}
```

### Template 3: Vectorized Geospatial Haversine Distance UDF
High-performance coordinate distance calculation taking four columns `(lat1, lon1, lat2, lon2)` using Arrow SIMD vector iteration patterns.

```rust
use arrow::array::{Array, ArrayRef, Float64Array};
use arrow::datatypes::DataType;
use datafusion::common::{exec_err, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarUDFImpl, Signature, Volatility};
use std::any::Any;
use std::sync::Arc;

#[derive(Debug)]
pub struct HaversineDistanceUdf {
    signature: Signature,
}

impl HaversineDistanceUdf {
    pub fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![
                    DataType::Float64,
                    DataType::Float64,
                    DataType::Float64,
                    DataType::Float64,
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for HaversineDistanceUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "haversine_km"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke(&self, args: &[ColumnarValue]) -> Result<ColumnarValue> {
        let arrays = args
            .iter()
            .map(|arg| match arg {
                ColumnarValue::Array(arr) => Ok(arr.clone()),
                ColumnarValue::Scalar(s) => s.to_array(),
            })
            .collect::<Result<Vec<ArrayRef>>>()?;

        let lat1 = arrays[0].as_any().downcast_ref::<Float64Array>().unwrap();
        let lon1 = arrays[1].as_any().downcast_ref::<Float64Array>().unwrap();
        let lat2 = arrays[2].as_any().downcast_ref::<Float64Array>().unwrap();
        let lon2 = arrays[3].as_any().downcast_ref::<Float64Array>().unwrap();

        let len = lat1.len();
        let mut result = Vec::with_capacity(len);
        const EARTH_RADIUS_KM: f64 = 6371.0;

        for i in 0..len {
            if lat1.is_null(i) || lon1.is_null(i) || lat2.is_null(i) || lon2.is_null(i) {
                result.push(f64::NAN);
                continue;
            }

            let phi1 = lat1.value(i).to_radians();
            let phi2 = lat2.value(i).to_radians();
            let delta_phi = (lat2.value(i) - lat1.value(i)).to_radians();
            let delta_lambda = (lon2.value(i) - lon1.value(i)).to_radians();

            let a = (delta_phi / 2.0).sin().powi(2)
                + phi1.cos() * phi2.cos() * (delta_lambda / 2.0).sin().powi(2);
            let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());

            result.push(EARTH_RADIUS_KM * c);
        }

        Ok(ColumnarValue::Array(Arc::new(Float64Array::from(result))))
    }
}
```

---

## 2. Physical & Logical Optimizer Pushdown Rules

### Template 4: Custom Logical Optimization Rule: Domain Guard Expression Rewriter
This logical optimizer rule scans queries for expressions comparing a system tenant ID and rewrites dynamic function lookups into compile-time constant bounds, eliminating redundant subqueries before physical execution planning.

```rust
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::{
    binary_expr, Expr, LogicalPlan, LogicalPlanBuilder, Operator,
};
use datafusion::optimizer::optimizer::OptimizerRule;
use std::sync::Arc;

#[derive(Default, Debug)]
pub struct TenantBoundaryOptimizationRule {
    enforced_tenant_id: String,
}

impl TenantBoundaryOptimizationRule {
    pub fn new(tenant_id: impl Into<String>) -> Self {
        Self {
            enforced_tenant_id: tenant_id.into(),
        }
    }
}

impl OptimizerRule for TenantBoundaryOptimizationRule {
    fn name(&self) -> &str {
        "tenant_boundary_optimization_rule"
    }

    fn try_optimize(
        &self,
        plan: &LogicalPlan,
        _config: &ConfigOptions,
    ) -> Result<Option<LogicalPlan>> {
        match plan {
            LogicalPlan::Filter(filter) => {
                let rewritten_expr = filter.predicate().clone().transform(|expr| {
                    match expr {
                        Expr::BinaryExpr(ref be) if be.op == Operator::Eq => {
                            if let Expr::Column(col) = &*be.left {
                                if col.name == "tenant_id" {
                                    return Ok(Transformed::yes(binary_expr(
                                        be.left.clone(),
                                        Operator::Eq,
                                        Arc::new(Expr::Literal(datafusion::common::ScalarValue::Utf8(
                                            Some(self.enforced_tenant_id.clone()),
                                        ))),
                                    )));
                                }
                            }
                            Ok(Transformed::no(expr))
                        }
                        _ => Ok(Transformed::no(expr)),
                    }
                })?.data;

                let optimized_input = self.try_optimize(filter.input(), _config)?;
                let input = optimized_input.unwrap_or_else(|| filter.input().as_ref().clone());

                let new_filter = LogicalPlanBuilder::from(input)
                    .filter(rewritten_expr)?
                    .build()?;
                Ok(Some(new_filter))
            }
            _ => {
                // Recursively apply to children
                let mut rewritten_children = Vec::new();
                let mut has_changes = false;
                for child in plan.inputs() {
                    if let Some(optimized) = self.try_optimize(child, _config)? {
                        rewritten_children.push(optimized);
                        has_changes = true;
                    } else {
                        rewritten_children.push(child.clone());
                    }
                }
                if has_changes {
                    Ok(Some(plan.with_new_exprs(plan.expressions(), rewritten_children)?))
                } else {
                    Ok(None)
                }
            }
        }
    }
}
```

### Template 5: Physical Plan Interceptor: Auto-Inject Streaming Batch Limiter
This physical rule checks for unpartitioned unbounded execution plans and wraps `ExecutionPlan` root nodes inside an execution limiter with adaptive batch allocation.

```rust
use datafusion::common::Result;
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

#[derive(Default, Debug)]
pub struct SafetyBatchLimitPhysicalRule {
    max_safe_rows: usize,
}

impl SafetyBatchLimitPhysicalRule {
    pub fn new(max_safe_rows: usize) -> Self {
        Self { max_safe_rows }
    }
}

impl PhysicalOptimizerRule for SafetyBatchLimitPhysicalRule {
    fn name(&self) -> &str {
        "safety_batch_limit_physical_rule"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // If the plan already outputs bounded records or is already limited, bypass
        let total_limits = plan.boundedness();
        if !total_limits.is_unbounded() {
            return Ok(plan);
        }

        // Apply GlobalLimitExec to restrict root unbounded scans to maximum permitted limits
        let limited_plan: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(
            plan,
            0,
            Some(self.max_safe_rows),
        ));

        Ok(limited_plan)
    }
}
```

---

## 3. Cloud ObjectStore Connectors & Storage Registration

### Template 6: Production AWS S3 ObjectStore Dynamic Registration
Sets up an authenticated S3 connector with STS AssumeRole, aggressive backoff, connection pooling, and multi-part upload buffers, then registers it to the DataFusion runtime.

```rust
use datafusion::common::Result;
use datafusion::execution::context::SessionContext;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::ObjectStore;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

pub struct S3StorageConfig {
    pub bucket: String,
    pub region: String,
    pub role_arn: String,
    pub session_name: String,
    pub max_connections: usize,
}

pub fn register_s3_storage_provider(
    ctx: &SessionContext,
    config: S3StorageConfig,
) -> Result<Url> {
    let s3 = AmazonS3Builder::from_env()
        .with_region(&config.region)
        .with_bucket_name(&config.bucket)
        .with_client_option(
            object_store::ClientConfigKey::ConnectTimeout,
            "10s",
        )
        .with_client_option(
            object_store::ClientConfigKey::Timeout,
            "60s",
        )
        .with_retry(object_store::RetryConfig {
            max_retries: 5,
            backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(10),
            retry_timeout: Duration::from_secs(120),
        })
        .build()
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;

    let s3_url = Url::parse(&format!("s3://{}", config.bucket))
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;

    ctx.runtime_env()
        .register_object_store(&s3_url, Arc::new(s3));

    Ok(s3_url)
}
```

### Template 7: Google Cloud Storage (GCS) Connector with Workload Identity
Configures Google Cloud Storage with service-account token caching, custom timeouts, and registers the prefix within the execution context.

```rust
use datafusion::common::Result;
use datafusion::execution::context::SessionContext;
use object_store::gcp::GoogleCloudStorageBuilder;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

pub struct GcsStorageConfig {
    pub bucket_name: String,
    pub service_account_path: String,
    pub request_timeout_secs: u64,
}

pub fn register_gcs_storage_provider(
    ctx: &SessionContext,
    config: GcsStorageConfig,
) -> Result<Url> {
    let gcs = GoogleCloudStorageBuilder::new()
        .with_bucket_name(&config.bucket_name)
        .with_service_account_path(&config.service_account_path)
        .with_client_option(
            object_store::ClientConfigKey::Timeout,
            format!("{}s", config.request_timeout_secs),
        )
        .with_retry(object_store::RetryConfig {
            max_retries: 4,
            backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(15),
            retry_timeout: Duration::from_secs(60),
        })
        .build()
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;

    let gcs_url = Url::parse(&format!("gs://{}", config.bucket_name))
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;

    ctx.runtime_env()
        .register_object_store(&gcs_url, Arc::new(gcs));

    Ok(gcs_url)
}
```

### Template 8: Enterprise SessionContext Factory with Custom Runtime Limits
Generates a pre-configured `SessionContext` with unified memory limits, spill-to-disk paths, and target partition parallelism based on available machine resources.

```rust
use datafusion::common::Result;
use datafusion::execution::context::{SessionConfig, SessionContext};
use datafusion::execution::disk_manager::DiskManagerConfig;
use datafusion::execution::memory_pool::{FairSpillPool, GreedyMemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use std::path::PathBuf;
use std::sync::Arc;

pub struct EngineRuntimeConfig {
    pub max_memory_bytes: usize,
    pub target_partitions: usize,
    pub spill_directory: PathBuf,
}

pub fn build_production_session_context(cfg: EngineRuntimeConfig) -> Result<SessionContext> {
    let session_config = SessionConfig::new()
        .with_target_partitions(cfg.target_partitions)
        .with_batch_size(8192)
        .with_repartition_joins(true)
        .with_repartition_aggregations(true)
        .with_repartition_windows(true)
        .with_repartition_sorts(true);

    let memory_pool = Arc::new(FairSpillPool::new(cfg.max_memory_bytes));

    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(memory_pool)
        .with_disk_manager(DiskManagerConfig::new_specified(vec![cfg.spill_directory]))
        .build_arc()?;

    Ok(SessionContext::new_with_config_rt(
        session_config,
        runtime_env,
    ))
}
```

---

## 4. Python DataFusion Interop & Polyglot Pipelines

### Template 9: Zero-Copy PyArrow IPC Streaming Receiver to DataFusion
Streams multi-gigabyte PyArrow record batches directly through native Arrow IPC buffers into Apache DataFusion with zero serde deserialization overhead.

```python
import io
import pyarrow as pa
import pyarrow.parquet as pq
from datafusion import SessionContext

def stream_pyarrow_batches_to_datafusion(
    table_name: str, 
    source_batches: list[pa.RecordBatch], 
    ctx: SessionContext
) -> None:
    """
    Ingests PyArrow RecordBatches directly into a DataFusion context
    using an in-memory PyArrow Table without intermediate disk writes.
    """
    if not source_batches:
        raise ValueError("Cannot register empty batch list")

    schema = source_batches[0].schema
    arrow_table = pa.Table.from_batches(source_batches, schema=schema)
    
    # Ingest without disk persistence or IPC serialize overhead
    ctx.register_record_batches(table_name, [arrow_table.to_batches()])

# Usage Example
if __name__ == "__main__":
    ctx = SessionContext()
    
    schema = pa.schema([
        ("device_id", pa.int64()),
        ("metric_val", pa.float64())
    ])
    
    batch = pa.record_batch(
        [
            pa.array([101, 102, 103], type=pa.int64()),
            pa.array([0.98, 0.42, 0.77], type=pa.float64())
        ],
        schema=schema
    )
    
    stream_pyarrow_batches_to_datafusion("metrics_stream", [batch], ctx)
    df = ctx.sql("SELECT device_id, metric_val * 100.0 as score FROM metrics_stream WHERE metric_val > 0.5")
    df.show()
```

### Template 10: PyDataFusion S3 Dynamic Connector & Query Engine
Boots a cloud-aware Python execution context with S3 support and native UDF vectorization.

```python
import os
from datafusion import SessionContext, udf
import pyarrow.compute as pc
import pyarrow as pa

def initialize_production_cloud_context(bucket: str, region: str) -> SessionContext:
    ctx = SessionContext()
    
    # Configure native S3 store access
    ctx.register_object_store(
        scheme="s3",
        bucket=bucket,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        aws_session_token=os.environ.get("AWS_SESSION_TOKEN"),
        region=region
    )
    return ctx

# Define Python-vectorized UDF on PyArrow Arrays
def calculate_zscore(array: pa.Array) -> pa.Array:
    mean = pc.mean(array).as_py()
    stddev = pc.stddev(array).as_py()
    if stddev == 0 or stddev is None:
        return pc.subtract(array, mean)
    return pc.divide(pc.subtract(array, mean), stddev)

zscore_udf = udf(
    calculate_zscore,
    input_types=[pa.float64()],
    return_type=pa.float64(),
    volatility="immutable",
    name="zscore"
)

if __name__ == "__main__":
    session = initialize_production_cloud_context("lakehouse-telemetry-prod", "us-east-1")
    session.register_udf(zscore_udf)
    
    # Native S3 query direct to Parquet using object store bindings
    session.register_parquet("events", "s3://lakehouse-telemetry-prod/parquet/year=2024/*")
    result_df = session.sql("""
        SELECT 
            tenant_id, 
            duration_ms, 
            zscore(duration_ms) as normalized_latency
        FROM events 
        WHERE duration_ms IS NOT NULL
        LIMIT 100
    """)
    result_df.show()
```

---

## 5. AI Engine Prompts for DataFusion Extension Generation

Use these zero-shot and few-shot metaprompts in Claude 3.5 Sonnet, GPT-4o, or DeepSeek-Coder to generate syntactically correct, compile-ready DataFusion code.

### Prompt 1: SIMD-Optimized Vectorized UDF Generator
```text
SYSTEM:
You are an expert systems engineer specializing in Apache DataFusion (v38+) and the Apache Arrow Rust crate (v51+).
Your task is to write fully written, robust, compilation-ready Rust scalar UDFs utilizing the `ScalarUDFImpl` trait.

CRITICAL CONSTRAINTS:
1. Do not use unwrap() or expect() in execution loops. Map errors into `datafusion::common::DataFusionError`.
2. Vectorized computation must avoid allocations inside per-row iterators. Pre-allocate using Arrow Builders (`PrimitiveBuilder`, `StringBuilder`) with explicit capacities.
3. Support both `ColumnarValue::Array` and `ColumnarValue::Scalar` input paths natively.
4. Correctly set volatility (Immutable, Stable, or Volatile) and output data type.
5. Provide ALL required use-statements and module declarations. Do not truncate code with "// [Implement rest here]".

INPUT DEFINITION:
- Function Name: {FUNCTION_NAME}
- Input Argument Types: {ARG_TYPES}
- Return Arrow Type: {RETURN_TYPE}
- Execution Logic:

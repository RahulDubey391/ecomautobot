---
title: Building High-Performance Lakehouse Engines with DataFusion and Arrow
published: true
tags: dataengineering, programming, opensource, tutorial
---

Querying petabyte-scale lakehouses often hits serious throughput bottlenecks when systems rely on traditional JVM-based runtimes or row-oriented memory formats. Garbage collection pauses, cache-miss penalties, and row-to-column deserialization costs accumulate rapidly when executing high-concurrency analytical queries over formats like Parquet, Iceberg, or Delta Lake.

To bypass these bottlenecks, modern data platforms are increasingly turning to **Apache Arrow** for zero-copy, cache-aligned in-memory data representation and **Apache DataFusion** as an extensible, vectorized SQL query execution engine written in Rust.

Here is an architectural breakdown of Arrow memory mechanics and how to construct custom execution paths in DataFusion.

---

### ⚡ 1. The Low-Level Anatomy of Arrow Memory

Writing high-performance operators requires understanding how Arrow arranges data in memory. Arrow enforces contiguous memory allocations aligned to **64-byte boundaries**, satisfying prerequisites for AVX-2, AVX-512, and ARM NEON SIMD vectorization.

Every Arrow array consists of three primary components:

1. **Validity Bitmap:** A packed bitmask where `1` indicates non-null and `0` indicates null. If an array contains zero null values, the validity buffer is omitted entirely, bypassing branch evaluations during execution.
2. **Offset Buffers:** Used for variable-width types (like `Utf8` or `Binary`). For an array of length $N$, an offset buffer stores $N + 1$ integers defining value bounds.
3. **Values Buffer:** Contiguous bytes holding raw data.

For example, an array `["rust", null, "arrow"]` is arranged contiguously:

```text
Validity Bitmap: 0b00000101 (Bits 0 & 2 valid, Bit 1 null)
Offsets Buffer:  [0, 4, 4, 9] (Int32 positions)
Values Buffer:   ['r', 'u', 's', 't', 'a', 'r', 'r', 'o', 'w']
```

Because string slices reference offsets directly into the continuous buffer, operations like array slicing (`array.slice(offset, length)`) perform pure pointer arithmetic without copying the underlying buffer.

---

### 🛠️ 2. Implementing a Custom DataFusion Execution Plan

DataFusion breaks query lifecycles into **Logical Planning** (relational algebra, optimization passes) and **Physical Planning** (vectorized execution trees). When building a custom connector or specialized compute engine, you implement the `ExecutionPlan` trait to stream Arrow `RecordBatch` instances.

Here is a foundational structure for a physical operator emitting columnar record batches:

```rust
use std::any::Any;
use std::sync::Arc;
use arrow::datatypes::SchemaRef;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
};

#[derive(Debug)]
pub struct CustomScanExec {
    schema: SchemaRef,
    properties: PlanProperties,
}

impl ExecutionPlan for CustomScanExec {
    fn name(&self) -> &str {
        "CustomScanExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &PlanProperties {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![] // Leaf scan operator
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // Return a pinned stream yielding Arrow RecordBatches
        todo!("Stream parquet row-groups or in-memory columnar buffers")
    }
}
```

Each partition is executed as an asynchronous Tokio task, pulling `RecordBatch` chunks concurrently across CPU cores without thread contention.

---

### 📌 3. Applying Projection and Filter Pushdowns

To maximize I/O throughput in your lakehouse stack, your scan operators must avoid reading unnecessary columns or partitions.

When implementing `TableProvider::scan`, DataFusion passes projection indices and physical filter expressions:

* **Projection Pushdown:** Only deserialize the required field IDs from disk into Arrow buffers. If a table has 100 columns and the query requests 3, you eliminate 97% of memory allocations.
* **Filter Pushdown:** Inspect DataFusion's `Expr` trees to evaluate boundary statistics (min/max metadata in Parquet file footers) before scheduling reads, skipping non-matching row groups entirely.

```rust
// Example: Projecting specific schema indices within scan configuration
let projected_schema = Arc::new(
    source_schema
        .project(projection.unwrap_or(&vec![]))?
);
```

Combining physical pushdowns with Arrow's native SIMD kernels delivers single-node query latencies that rival dedicated C++ engines.

---

### 🚀 Production Architectures

Transitioning from basic embedded SQL queries to a production-grade distributed execution runtime involves custom memory managers, spilling operators for hash aggregations, and customized optimizer passes.

If you want the end-to-end implementation blueprints, execution operators, and architecture patterns for lakehouse systems:

👉 Dive deeper into the complete implementation in the **[Production Apache DataFusion & Arrow Engine Playbook](https://pallavipanda.gumroad.com/l/apache-datafusion-arrow-engine)**.
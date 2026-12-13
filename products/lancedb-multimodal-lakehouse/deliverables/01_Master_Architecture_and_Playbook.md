# Module 1: Lance Format Internals, Storage Layout & Multimodal Lakehouse Architecture

Modern multimodal lakehouses demand sub-millisecond point lookups for raw media metadata alongside high-throughput vector scans across billions of high-dimensional embeddings. Traditional analytical formats like Apache Parquet excel at sequential, full-table columnar scans but fail catastrophically under the low-latency random access patterns required by vector search and iterative feature extraction. 

The Lance format was engineered from the ground up to unify analytical batch processing, vector indexing, and low-latency random access on top of object storage primitives. This module covers the architectural mechanics of Lance, its physical storage layout, zero-copy memory mapping, and the deployment of a resilient, scalable multimodal lakehouse on AWS S3 and NVMe caching tiers.

---

## 1. Lance Format Internals vs. Apache Parquet

To engineer a performant multimodal lakehouse, you must understand the disk-level serialization formats of both Parquet and Lance.

### Parquet Structural Bottlenecks

Apache Parquet organizes data into hierarchical units: **File -> Row Group -> Column Chunk -> Page**. 

```
PARQUET PHYSICAL LAYOUT:
+-------------------------------------------------------------------------+
| Row Group 0 (e.g., 100k - 1M rows)                                      |
|  +-------------------------------------------------------------------+  |
|  | Column 0 (Embedding: Fixed-size List / ByteArray)                  |  |
|  | [Page Header][Compressed Data (Snappy/ZSTD)][Page Header][Data...] |  |
|  +-------------------------------------------------------------------+  |
|  | Column 1 (Media Blob / Chunk URI: String)                         |  |
|  +-------------------------------------------------------------------+  |
+-------------------------------------------------------------------------+
| File Footer (Metadata, Schema, Page Offsets)                            |
+-------------------------------------------------------------------------+
```

When fetching a single embedding vector (e.g., row index 452,109) from Parquet on object storage:
1. The client reads the file footer to locate Row Group boundaries and column metadata.
2. The client fetches the specific Page containing row 452,109.
3. The page is compressed (typically ZSTD or Snappy) and dictionary-encoded. **The entire page (typically 1MB) must be decompressed and decoded in memory** just to extract the single target vector.
4. If an application requires 100 random lookups per second, read amplification exceeds $100\times$, resulting in object storage request exhaustion and network saturation.

### Lance Binary Layout and Zero-Copy Random Access

Lance eliminates row groups and page-level compression bottlenecks by treating metadata, indices, and structural offsets as direct-addressable components aligned to byte boundaries.

```
LANCE DIRECTORY & FILE LAYOUT:
my_multimodal_dataset.lance/
├── _versions/
│   ├── 1.manifest
│   └── 2.manifest
├── _deletions/
│   └── 2-0-deletions.arrow
└── data/
    ├── chunk_0.lance
    └── chunk_1.lance

DATA FILE (*.lance) INTERNAL STRUCTURE:
+-------------------------------------------------------------------------+
| Page 0: Column A (Raw Data, Uncompressed/Lightweight Bitpacking)        |
| Page 1: Column B (Vector FixedSizeList, Contiguous Array Buffer)        |
| Page 2: Column C (VarBinary Media Offsets: Int64 Array)                 |
| Page 3: Column C (VarBinary Raw Bytes)                                  |
+-------------------------------------------------------------------------+
| Column Metadata & Page Positions (Absolute Byte Offsets)               |
+-------------------------------------------------------------------------+
| File Metadata (Schema, Version, Top-Level Record Batch Offsets)         |
+-------------------------------------------------------------------------+
| EOF Marker & Footer Size (Fixed 32 Bytes)                               |
+-------------------------------------------------------------------------+
```

Lance achieves fast random access through three key architectural decisions:
1. **Structural Offset Tables:** Variable-length fields (such as image buffers or arbitrary-length tokens) are split into a contiguous raw bytes stream and a direct-offset index array. Reading row $N$ requires reading only the offset range `[N * 8, (N + 1) * 8]` to determine the byte range, followed by a targeted byte-range `GET` request.
2. **Dense Vector Contiguity:** Fixed-size vectors (e.g., `FixedSizeList(Float32, 1536)`) are stored contiguously without per-element compression. The byte offset for vector $i$ is calculated via:
   $$\text{Offset}(i) = \text{BaseOffset} + (i \times \text{Dimension} \times \text{SizeOf}(\text{Type}))$$
   This enables $O(1)$ random seek complexity directly over remote storage.
3. **Apache Arrow Memory Mapping:** Because data buffers on disk match the in-memory Apache Arrow IPC format, Lance executes zero-copy deserialization. The buffer returned by the operating system kernel (`mmap`) or byte-range network fetch is immediately cast into an `arrow::Array` pointer without CPU-intensive unpacking.

### Architectural Comparison: Parquet vs. Lance

| Feature | Apache Parquet | Lance Columnar Format | Impact on Multimodal Operations |
| :--- | :--- | :--- | :--- |
| **Primary Workload** | Large-scale analytical scans (OLAP/ELT) | Hybrid analytical scans, random seeking, vector kNN | Lance allows single-record retrieval without full-page scan penalties. |
| **Random Point Lookup** | $O(N)$ within Row Group page decompression | $O(1)$ via absolute byte-range pointer lookup | Reduces P99 query latency from 850ms to 4ms over cloud storage. |
| **Vector Layout** | Nested lists or serialized binary byte arrays | Native `FixedSizeList` with contiguous float arrays | Enables direct SIMD (AVX-512/NEON) vector execution on mapped memory. |
| **Encoding Strategy** | Heavy dictionary encoding, Run-Length, Snappy/ZSTD | Structural bit-packing, Dictionary, Flat uncompressed | Lance eliminates CPU decompression overhead during vector calculations. |
| **Updates & Deletions** | Full file rewrites (Copy-on-Write) | Manifest versioning + Roaring Bitmap deletion vectors | Eliminates massive I/O write amplification during streaming ingest. |
| **Secondary Indexing** | External engines required (e.g., Apache Lucene) | Native IVF-PQ, HNSW, Scalar Inverted Indexes inside format | Single engine handles scalar filters and high-dimensional vector search. |

---

## 2. Storage Topology: S3 Tiering & Zero-Copy Caching Architecture

Running a multimodal lakehouse entirely out of NVMe storage is cost-prohibitive at petabyte scale, while running purely out of S3 degrades vector search latencies due to object storage time-to-first-byte (TTFB) limitations. 

The production solution is a **Tiered Storage Architecture** combining S3 Standard, S3 Express One Zone, and Local Host NVMe instances utilizing kernel-level page cache eviction.

```
                    MULTIMODAL QUERY ROUTER / WORKER NODE
+--------------------------------------------------------------------------------+
|  Application Engine (LanceDB / PyArrow / PyTorch)                              |
|                                                                                |
|  +--------------------------------------------------------------------------+  |
|  | Zero-Copy Lance Runtime (C++ / Rust Core)                                |  |
|  +--------------------------------------------------------------------------+  |
|       |                                               |                        |
|       | Fast Path (mmap)                              | Block Fetch            |
|       v                                               v                        |
|  +-----------------------------------+    +---------------------------------+  |
|  | Local NVMe Cache (Cache-Aside)    |    | In-Memory Dynamic Cache Buffer  |  |
|  | - IVF Centroids                   |    | - Manifest Files                |  |
|  | - Structural Offsets              |    | - Metadata Footers              |  |
|  | - Hot Vectors / Media Headers     |    | - Bitmap Deletion Vectors       |  |
|  +-----------------------------------+    +---------------------------------+  |
+--------------------------------------------------------------------------------+
       |                                                |
       | Cache Miss (Range GET)                         | Object Hydration
       v                                                v
+------------------------------------+    +--------------------------------------+
| AWS S3 Express One Zone            |    | AWS S3 Standard (Base Lakehouse)     |
| - High-throughput active partitions|    | - Cold Media Blobs (Images/Audio)    |
| - Low-latency manifest tracking    |    | - Historical vector snapshots        |
| - < 10ms P99 Vector Scans          |    | - Deep archive storage tiers         |
+------------------------------------+    +--------------------------------------+
```

### S3 Prefix Sharding and Request Limits

Amazon S3 enforces a limit of **3,500 PUT/POST/DELETE** and **5,500 GET/HEAD** requests per second per partitioned prefix. 

In a multimodal Lance lakehouse where a single vector query might trigger parallel byte-range reads for candidate vector chunks, flat object namespaces hit throttling errors (`503 Slow Down`). Lance automatically segments chunks, but S3 bucket prefixes must be strategically designed when writing dataset partitions.

```
s3://<lakehouse-bucket>/datasets/
    ├── multimodal_v1/
    │   ├── data/
    │   │   ├── 0a/0a8f9c1e-chunk-0.lance
    │   │   ├── 4f/4f12b7a3-chunk-1.lance
    │   │   └── d8/d8e3c490-chunk-2.lance
    │   └── _versions/
    │       ├── 1.manifest
    │       └── 2.manifest
```

### Infrastructure Automation: S3 Storage Architecture

The following Terraform configuration deploys the production-ready S3 bucket, lifecycle policies for automated cold-payload tiering, and optimal S3 configurations for high-concurrency Lance lakehouses.

```hcl
# main.tf - Production Lance Lakehouse Storage Subsystem

terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

variable "lakehouse_bucket_name" {
  type        = string
  description = "Target globally unique S3 bucket name for multimodal Lance lakehouse"
}

resource "aws_s3_bucket" "lakehouse" {
  bucket        = var.lakehouse_bucket_name
  force_destroy = false

  lifecycle {
    prevent_destroy = true
  }
}

# Enforce ownership controls to avoid bucket ACL risks
resource "aws_s3_bucket_ownership_controls" "lakehouse_ownership" {
  bucket = aws_s3_bucket.lakehouse.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

# Block all public access vectors
resource "aws_s3_bucket_public_access_block" "lakehouse_privacy" {
  bucket = aws_s3_bucket.lakehouse.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Enable native multi-versioning for deterministic Lance snapshot synchronization
resource "aws_s3_bucket_versioning" "lakehouse_versioning" {
  bucket = aws_s3_bucket.lakehouse.id
  versioning_configuration {
    status = "Enabled"
  }
}

# Server-Side Encryption using AWS managed keys (SSE-S3) for maximum IOPS throughput
# (KMS introduces KMS:Decrypt API rate limiting bottlenecks under high concurrency)
resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse_encryption" {
  bucket = aws_s3_bucket.lakehouse.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

# Advanced Lifecycle management: Move cold media payloads and historical manifests down-tier
resource "aws_s3_bucket_lifecycle_configuration" "lakehouse_lifecycle" {
  bucket = aws_s3_bucket.lakehouse.id

  rule {
    id     = "auto-tier-media-and-lance-data"
    status = "Enabled"

    # Match raw media payloads stored as separate objects or cold chunks
    filter {
      prefix = "datasets/"
    }

    # Transition active analytical data to Intelligent-Tiering after 30 days
    transition {
      days          = 30
      storage_class = "INTELLIGENT_TIERING"
    }

    # Expire out-of-date noncurrent version records generated by Lance deletions/updates
    noncurrent_version_expiration {
      noncurrent_days = 14
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 2
    }
  }
}

output "s3_bucket_arn" {
  value       = aws_s3_bucket.lakehouse.arn
  description = "Lakehouse S3 Bucket ARN"
}

output "s3_bucket_uri" {
  value       = "s3://${aws_s3_bucket.lakehouse.id}"
  description = "Lakehouse S3 Connection URI for LanceDB"
}
```

---

## 3. Multimodal Schema Engineering & Type Systems

Multimodal applications deal with disparate data types: structured metadata (strings, timestamps, IDs), unstructured media (images, audio snippets, video frames), and high-dimensional representations (dense float vectors, sparse lexical weights). 

### Inline Storage vs. External URI Reference

Storing heavy binary payloads (e.g., 50MB audio files or 4K images) directly inline inside a Lance table will destroy scan performance for unrelated columns. The operating system cache becomes polluted with heavy raw bytes during scalar filter operations.

Follow this strict decision matrix when designing multimodal schemas:

| Attribute Profile | Size Threshold | Storage Strategy | Implementation Mechanics |
| :--- | :--- | :--- | :--- |
| **Text Chunks / Summaries** | $< 16 \text{ KB}$ | **Inline Columnar** | Store as standard `pa.string()` or `pa.large_string()`. |
| **Image Thumbnails / Previews** | $< 128 \text{ KB}$ | **Inline Variable Binary** | Store as `pa.binary()`. Offsets allow instant bypass during vector scans. |
| **Full Resolution Media** | $> 128 \text{ KB}$ | **External Reference URI** | Store cloud storage URI (`s3://...`) with SHA256 checksum and size metadata. |
| **Dense Embeddings** | Static (e.g., 512–3072 dims) | **Contiguous Fixed-Size List** | Store as `pa.list_(pa.float32(), DIMS)` or `pa.list_(pa.float16(), DIMS)`. |
| **Sparse Embeddings (SPLADE/Lexical)** | Dynamic length | **Nested Struct Array** | Store as `pa.struct([('indices', pa.list_(pa.uint32())), ('values', pa.list_(pa.float32()))])`. |

### Arrow Schema Implementation

Below is a production schema script executing complete type modeling for a multimodal system (e.g., video-frame retrieval containing dense embeddings, SPLADE sparse representations, image binaries, and dynamic JSON-like metadata).

```python
"""
multimodal_schema.py - Production Apache Arrow / Lance Schema Definition
"""

import pyarrow as pa


def build_multimodal_lakehouse_schema(
    dense_vector_dim: int = 1536,
    max_thumbnail_bytes: int = 128 * 1024
) -> pa.Schema:
    """
    Constructs a deterministic, hardware-aligned Apache Arrow Schema
    optimized for Lance storage engine execution.
    """
    return pa.schema([
        # --- Primary Identifiers ---
        pa.field("media_id", pa.string(), nullable=False),
        pa.field("chunk_id", pa.uint64(), nullable=False),
        pa.field("created_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),

        # --- Multimodal Dense Vector Columns ---
        # FixedSizeList guarantees contiguous memory allocation without per-row length overhead
        pa.field(
            "dense_embedding_fp32",
            pa.list_(pa.float32(), dense_vector_dim),
            nullable=False,
            metadata={"description": "Normalized dense vector (e.g., text-embedding-3-large)"}
        ),
        pa.field(
            "dense_embedding_fp16",
            pa.list_(pa.float16(), dense_vector_dim),
            nullable=True,
            metadata={"description": "Half-precision representation for fast distance preranking"}
        ),

        # --- Multimodal Sparse Representation (SPLADE / BM25-Vectorized) ---
        pa.field(
            "sparse_embedding",
            pa.struct([
                pa.field("indices", pa.list_(pa.uint32()), nullable=False),
                pa.field("values", pa.list_(pa.float32()), nullable=False)
            ]),
            nullable=True,
            metadata={"description": "Sparse lexical embedding representation for hybrid search"}
        ),

        # --- Inline Payload Data ---
        pa.field("chunk_text", pa.large_string(), nullable=False),
        
        # Inline thumbnail payload (bounded to max_thumbnail_bytes)
        pa.field(
            "image_binary_thumbnail",
            pa.binary(),
            nullable=True,
            metadata={"max_byte_length": str(max_thumbnail_bytes)}
        ),

        # --- External Payload References ---
        pa.field(
            "external_asset_reference",
            pa.struct([
                pa.field("s3_uri", pa.string(), nullable=False),
                pa.field("sha256_checksum", pa.string(), nullable=False),
                pa.field("mime_type", pa.string(), nullable=False),
                pa.field("byte_size", pa.uint64(), nullable=False),
                pa.field("media_duration_seconds", pa.float64(), nullable=True),
            ]),
            nullable=False
        ),

        # --- Extended System and Dynamic Metadata ---
        pa.field(
            "dynamic_metadata",
            pa.map_(pa.string(), pa.string()),
            nullable=True,
            metadata={"description": "Extensible key-value tagging for scalar filtering"}
        ),
        
        # System tracking
        pa.field("pipeline_version", pa.string(), nullable=False),
        pa.field("is_deleted", pa.bool_(), nullable=False)
    ])


if __name__ == "__main__":
    schema = build_multimodal_lakehouse_schema(dense_vector_dim=1536)
    print("Engine Schema successfully compiled.")
    print(f"Total Columns: {len(schema)}")
    for name in schema.names:
        print(f" - Field: {name:<25} Type: {schema.field(name).type}")
```

---

## 4. Production Deployment & Implementation Playbook

The following end-to-end Python script initializes a LanceDB multimodal lakehouse, configures zero-copy caching on a fast local NVMe directory, applies production batch writing parameters, and generates reproducible verification benchmarks.

```python
"""
deploy_lakehouse.py - High-throughput ingestion pipeline and benchmark suite.
"""

import os
import time
import shutil
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import lancedb
import lance


def generate_synthetic_multimodal_batch(
    batch_size: int = 10_000, 
    dense_dim: int = 1536
) -> pa.RecordBatch:
    """Generates an Arrow RecordBatch conforming strictly to multimodal specifications."""
    
    # 1. Deterministic generation of identifiers
    media_ids = [f"vid_asset_{i:08x}" for i in range(batch_size)]
    chunk_ids = np.arange(batch_size, dtype=np.uint64)
    timestamps = [1704067200000000 + i for i in range(batch_size)] # Microseconds
    
    # 2. Vector generation (Dense FP32 & FP16)
    raw_vectors = np.random.randn(batch_size, dense_dim).astype(np.float32)
    # Normalize vectors to unit sphere for cosine equivalence via dot product
    norms = np.linalg.norm(raw_vectors, axis=1, keepdims=True)
    normalized_fp32 = raw_vectors / norms
    normalized_fp16 = normalized_fp32.astype(np.float16)

    dense_fp32_array = pa.FixedSizeListArray.from_arrays(
        pa.array(normalized_fp32.flatten(), type=pa.float32()), 
        dense_dim
    )
    dense_fp16_array = pa.FixedSizeListArray.from_arrays(
        pa.array(normalized_fp16.flatten(), type=pa.float16()), 
        dense_dim
    )

    # 3. Sparse components
    sparse_indices = []
    sparse_values = []
    for _ in range(batch_size):
        # 32 active sparse tokens per entry
        sparse_indices.append(np.sort(np.random.choice(30000, size=32, replace=False)).tolist())
        sparse_values.append(np.random.uniform(0.1, 2.0, size=32).tolist())

    sparse_struct_array = pa.StructArray.from_arrays(
        [
            pa.array(sparse_indices, type=pa.list_(pa.uint32())),
            pa.array(sparse_values, type=pa.list_(pa.float32()))
        ],
        names=["indices", "values"]
    )

    # 4. Text and Payloads
    sample_text = "Dense zero-copy operations on multimodal lakehouse primitives with unified layouts."
    texts = [f"{sample_text} [Row {i}]" for i in range(batch_size)]
    
    # Mock inline thumbnail binary (4KB synthetic payload)
    thumbnail_bytes = b"\xFF\xD8\xFF\xE0" + b"\x00" * 4092
    thumbnails = [thumbnail_bytes for _ in range(batch_size)]

    # 5. External Struct Metadata
    external_uris = [f"s3://my-lakehouse-bucket/media/raw_{i}.mp4" for i in range(batch_size)]
    checksums = ["e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" for _ in range(batch_size)]
    mime_types = ["video/mp4" for _ in range(batch_size)]
    byte_sizes = [15_485_760 for _ in range(batch_size)] # ~15MB
    durations = [120.5 for _ in range(batch_size)]

    external_struct_array = pa.StructArray.from_arrays(
        [
            pa.array(external_uris, type=pa.string()),
            pa.array(checksums, type=pa.string()),
            pa.array(mime_types, type=pa.string()),
            pa.array(byte_sizes, type=pa.uint64()),
            pa.array(durations, type=pa.float64())
        ],
        names=["s3_uri", "sha256_checksum", "mime_type", "byte_size", "media_duration_seconds"]
    )

    # Dynamic maps (empty for batch generation)
    keys = ["domain", "env"]
    map_entries = [[("tenant", "enterprise_01"), ("datacenter", "us-east-1")] for _ in range(batch_size)]
    map_type = pa.map_(pa.string(), pa.string())
    map_array = pa.array(map_entries, type=map_type)

    pipeline_versions = ["2.4.0-prod" for _ in range(batch_size)]
    is_deleted = [False for _ in range(batch_size)]

    arrays = [
        pa.array(media_ids, type=pa.string()),
        pa.array(chunk_ids, type=pa.uint64()),
        pa.array(timestamps, type=pa.timestamp("us", tz="UTC")),
        dense_fp32_array,
        dense_fp16_array,
        sparse_struct_array,
        pa.array(texts, type=pa.large_string()),
        pa.array(thumbnails, type=pa.binary()),
        external_struct_array,
        map_array,
        pa.array(pipeline_versions, type=pa.string()),
        pa.array(is_deleted, type=pa.bool_())
    ]

    schema = pa.schema([
        pa.field("media_id", pa.string(), nullable=False),
        pa.field("chunk_id", pa.uint64(), nullable=False),
        pa.field("created_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("dense_embedding_fp32", pa.list_(pa.float32(), dense_dim), nullable=False),
        pa.field("dense_embedding_fp16", pa.list_(pa.float16(), dense_dim), nullable=True),
        pa.field(
            "sparse_embedding",
            pa.struct([
                pa.field("indices", pa.list_(pa.uint32()), nullable=False),
                pa.field("values", pa.list_(pa.float32()), nullable=False)
            ]),
            nullable=True
        ),
        pa.field("chunk_text", pa.large_string(), nullable=False),
        pa.field("image_binary_thumbnail", pa.binary(), nullable=True),
        pa.field(
            "external_asset_reference",
            pa.struct([
                pa.field("s3_uri", pa.string(), nullable=False),
                pa.field("sha256_checksum", pa.string(), nullable=False),
                pa.field("mime_type", pa.string(), nullable=False),
                pa.field("byte_size", pa.uint64(), nullable=False),
                pa.field("media_duration_seconds", pa.float64(), nullable=True),
            ]),
            nullable=False
        ),
        pa.field("dynamic_metadata", pa.map_(pa.string(), pa.string()), nullable=True),
        pa.field("pipeline_version", pa.string(), nullable=False),
        pa.field("is_deleted", pa.bool_(), nullable=False)
    ])

    return pa.RecordBatch.from_arrays(arrays, schema=schema)


def execute_pipeline_and_benchmark():
    lakehouse_dir = "/tmp/lance_multimodal_lakehouse"
    cache_dir = "/tmp/lance_nvme_cache"

    for path in [lakehouse_dir, cache_dir]:
        if os.path.exists(path):
            shutil.rmtree(path)
        os.makedirs(path, exist_ok=True)

    print("=== [PHASE 1] Synthetic Batch Generation ===")
    ROW_COUNT = 25_000
    DIMENSION = 1536
    t0 = time.time()
    batch = generate_synthetic_multimodal_batch(batch_size=ROW_COUNT, dense_dim=DIMENSION)
    gen_time = time.time() - t0
    print(f"Generated {ROW_COUNT} records ({DIMENSION}-dim) in {gen_time:.2f}s")

    print("\n=== [PHASE 2] High-Performance Lance Ingestion ===")
    t0 = time.time()
    
    # Storage parameters configuring IO blocks and memory allocation limits
    table_uri = os.path.join(lakehouse_dir, "multimodal_collection.lance")
    
    # Write using the high-performance Lance core API directly
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    lance.write_dataset(
        reader,
        table_uri,
        schema=batch.schema,
        mode="create",
        max_rows_per_file=50_000,
        max_rows_per_group=5_000, # Sub-group alignment for fine-grained seeks
    )
    ingest_time = time.time() - t0
    dataset_size_bytes = sum(
        os.path.getsize(os.path.join(dirpath, f))
        for dirpath, _, filenames in os.walk(table_uri)
        for f in filenames
    )
    print(f"Ingested {ROW_COUNT} records to Lance format in {ingest_time:.2f}s")
    print(f"Physical Footprint: {dataset_size_bytes / (1024 * 1024):.2f} MB")

    print("\n=== [PHASE 3] Zero-Copy Random Access Latency Verification ===")
    dataset = lance.dataset(table_uri)
    
    # Benchmarking Random Point Access: Fetch 500 isolated rows across the dataset
    np.random.seed(42)
    random_indices = np.random.choice(ROW_COUNT, size=500, replace=False).tolist()

    t0 = time.time()
    for idx in random_indices:
        # Fetching a single row directly by index using Lance fast point lookup
        _ = dataset.take([idx], columns=["media_id", "dense_embedding_fp32", "external_asset_reference"])
    total_point_time = time.time() - t0
    avg_seek_lat_ms = (total_point_time / len(random_indices)) * 1000

    print(f"500 Random Row Seeks Completed in {total_point_time:.4f}s")
    print(f"Single-Row Point Lookup Latency: {avg_seek_lat_ms:.3f} ms / query")

    print("\n=== [PHASE 4] Sub

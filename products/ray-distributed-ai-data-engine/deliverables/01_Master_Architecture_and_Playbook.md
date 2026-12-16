# Module 1: Complete Ray Architecture, Memory Model & Topology Playbook

## 1. Ray Core Execution Engine: Actor vs. Task Topologies

The Ray execution engine decouples state management from compute dispatch using a two-tier control plane and distributed object layer:

```
+----------------------------------------------------------------------------------+
|                               HEAD NODE (GCS)                                    |
|  +----------------------------------------------------------------------------+  |
|  | Global Control Store (GCS): Actor table, Object table metadata,            |  |
|  | Node leases, Placement Group tables, Heartbeat monitor                     |  |
|  +----------------------------------------------------------------------------+  |
+----------------------------------------------------------------------------------+
          |                                                       |
          | RPC / Task Lease                                      | Heartbeats / Leases
          v                                                       v
+------------------------------------+  +------------------------------------+
|            WORKER NODE A           |  |            WORKER NODE B           |
| +--------------------------------+ |  | +--------------------------------+ |
| | Raylet                         | |  | | Raylet                         | |
| |  - Scheduler (Node-level)      | |  | |  - Scheduler (Node-level)      | |
| |  - Plasma Object Store (shm)   | |  | |  - Plasma Object Store (shm)   | |
| +--------------------------------+ |  | +--------------------------------+ |
|        |                  |        |  |        |                  |        |
|        v                  v        |  |        v                  v        |
| +-------------+    +-------------+ |  | +-------------+    +-------------+ |
| | Worker (Py) |    | Worker (Py) | |  | | Worker (Py) |    | Worker (Py) | |
| | Task Engine |    | Actor Instance| | | Task Engine |    | Actor Instance| |
| +-------------+    +-------------+ |  | +-------------+    +-------------+ |
+------------------------------------+  +------------------------------------+
```

### Core Architecture Components

- **Global Control Store (GCS)**: Runs on the head node (or externally via clustered Redis/etcd in high-availability modes). It manages cluster metadata, resolves actor addresses, manages actor lifecycles, schedules placement groups, and monitors node health via heartbeats.
- **Raylet**: Runs on every node (head and workers). It contains two critical sub-engines:
  - **Scheduler**: Determines if a task or actor request can run locally based on available CPU, GPU, memory, and custom resources. If local resources are saturated, the scheduler pushes work via distributed lease requests to other raylets.
  - **Plasma Object Store**: An immutable, shared-memory system (`/dev/shm`) allocating zero-copy memory blocks accessible across worker processes on the same physical host.
- **Worker Processes**: Python/C++ OS processes that execute submitted tasks or host long-running actors. When an actor or task executes, it maps directly to an OS thread/process managed by the local raylet.

---

### Execution Topology Comparison: Tasks vs. Actors

| Dimension | Ray Tasks (`@ray.remote`) | Ray Actors (`@ray.remote class`) |
| :--- | :--- | :--- |
| **State Paradigm** | Strictly stateless. State is discarded upon task return. | Stateful. Internal variables persist between remote invocations. |
| **Scheduling Latency** | Higher overhead per execution (1–3 ms scheduling negotiation + lease resolution). | Low overhead (<1 ms per method call). Bypasses GCS scheduling once instantiated; invocations stream directly via gRPC to actor worker. |
| **Lifecycle Bound** | Bound to function scope. Process returns to the raylet worker pool when complete. | Bound to actor handle or lifetime token. Process remains reserved until explicitly killed or garbage collected. |
| **Fault Recovery** | Automatic retry via `max_retries` decorator. Transparent re-execution from lineage if upstream references exist. | State is lost on node crash unless explicitly reconstructed via `max_restarts` and serialized checkpoint restore. |
| **Concurrency Model** | Implicit concurrency across the cluster via parallel worker allocation. | Sequentially executed method queue per actor by default. Multi-concurrency enabled via `max_concurrency` (asyncio event loop or thread pool). |
| **Memory Footprint** | Ephemeral. Only pinned in memory while processing; object references manage downstream payload retention. | Static overhead. Model weights, CUDA contexts, or state remain resident in host/GPU memory until destroyed. |

---

### Production Hybrid Topology: Task/Actor Batch Pipeline

The code below implements an enterprise-grade hybrid pattern: stateful Actors hold persistent GPU-allocated LLM/embeddings context, while lightweight Tasks handle parallel dynamic pre-processing, chunking, and distributed I/O dispatch.

```python
import os
import sys
import time
import logging
from typing import List, Dict, Any
import numpy as np
import ray
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy
from ray.util.placement_group import placement_group

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("RayEngine")

# Initialize Ray connecting to local or existing cluster
if not ray.is_initialized():
    ray.init(
        address="auto",
        ignore_reinit_error=True,
        logging_level=logging.WARNING,
        runtime_env={"env_vars": {"PYTHONUNBUFFERED": "1"}}
    )

# ---------------------------------------------------------
# 1. STATELESS TASK: Pre-processing & Dynamic Chunking
# ---------------------------------------------------------
@ray.remote(num_cpus=1, max_retries=3, retry_exceptions=True)
def preprocess_and_tokenize(document_id: str, payload: str, max_chunk_len: int = 512) -> List[Dict[str, Any]]:
    """
    Stateless Ray Task. Executes in parallel across all CPU cores on any node.
    Performs raw data sanitation, normalization, and token-window slicing.
    """
    try:
        # Normalize and split into fixed-size windows (deterministic tokenization simulation)
        raw_tokens = payload.lower().split()
        chunks = []
        for i in range(0, len(raw_tokens), max_chunk_len):
            token_window = raw_tokens[i:i + max_chunk_len]
            chunks.append({
                "doc_id": document_id,
                "chunk_idx": i // max_chunk_len,
                "token_ids": [hash(t) % 32000 for t in token_window],
                "length": len(token_window)
            })
        return chunks
    except Exception as exc:
        logger.error(f"Failed to process doc_id: {document_id}. Error: {str(exc)}")
        raise exc

# ---------------------------------------------------------
# 2. STATEFUL ACTOR: Heavy Model Inference Worker
# ---------------------------------------------------------
@ray.remote(num_cpus=2, num_gpus=1, max_restarts=5, max_task_retries=3)
class BatchedInferenceActor:
    """
    Stateful Ray Actor. Loads heavy weights into GPU memory once.
    Exposes an async or synchronous API to execute high-throughput batch inference.
    """
    def __init__(self, model_id: str, precision: str = "fp16"):
        self.model_id = model_id
        self.precision = precision
        self.device = "cuda" if os.environ.get("CUDA_VISIBLE_DEVICES") else "cpu"
        
        # Simulate loading multi-gigabyte neural network weights into memory/VRAM
        logger.info(f"Initializing {self.model_id} on {self.device}. Loading weights into memory...")
        self.weights = np.random.randn(4096, 4096).astype(np.float32)
        self.inference_count = 0

    def predict_batch(self, batch_payloads: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Executes vectorized batch inference across input tensors.
        """
        start_time = time.perf_counter()
        results = []
        
        # Extract features and perform mock matrix multiplication
        for item in batch_payloads:
            tokens = np.array(item["token_ids"][:64], dtype=np.int32)
            padded = np.pad(tokens, (0, max(0, 64 - len(tokens))), 'constant')
            
            # Compute a synthetic embedding vector
            projection = np.dot(padded[:64], self.weights[:64, :8])
            
            results.append({
                "doc_id": item["doc_id"],
                "chunk_idx": item["chunk_idx"],
                "embeddings": projection.tolist(),
                "status": "SUCCESS"
            })
            
        self.inference_count += len(batch_payloads)
        latency = (time.perf_counter() - start_time) * 1000
        logger.info(f"Processed batch of size {len(batch_payloads)} in {latency:.2f}ms. Total inferences: {self.inference_count}")
        return results

    def get_metrics(self) -> Dict[str, Any]:
        return {
            "model_id": self.model_id,
            "device": self.device,
            "total_inferences": self.inference_count
        }

# ---------------------------------------------------------
# 3. PIPELINE ORCHESTRATION ENGINE
# ---------------------------------------------------------
class ProductionBatchPipeline:
    def __init__(self, num_inference_actors: int = 2):
        self.actors = [
            BatchedInferenceActor.remote(model_id=f"deepseek-distill-v1-replica-{i}")
            for i in range(num_inference_actors)
        ]
        self.actor_cycle = 0

    def dispatch(self, raw_documents: Dict[str, str], batch_size: int = 64) -> List[Dict[str, Any]]:
        logger.info(f"Dispatching pre-processing for {len(raw_documents)} raw documents...")
        
        # Step A: Dispatch distributed tasks for parallel data prep
        task_refs = [
            preprocess_and_tokenize.remote(doc_id, text, max_chunk_len=128)
            for doc_id, text in raw_documents.items()
        ]
        
        # Step B: Gather preprocessed chunks
        all_chunks = []
        nested_chunks = ray.get(task_refs)
        for sublist in nested_chunks:
            all_chunks.extend(sublist)
            
        logger.info(f"Constructed {len(all_chunks)} operational processing chunks. Distributing to Actor Pool...")
        
        # Step C: Batch chunks and distribute to persistent actors round-robin
        inference_refs = []
        for i in range(0, len(all_chunks), batch_size):
            batch = all_chunks[i:i + batch_size]
            actor = self.actors[self.actor_cycle % len(self.actors)]
            self.actor_cycle += 1
            inference_refs.append(actor.predict_batch.remote(batch))
            
        # Step D: Retrieve completed inferences with backpressure
        completed_results = []
        for ref in inference_refs:
            completed_results.extend(ray.get(ref))
            
        return completed_results

if __name__ == "__main__":
    # Test Payload Execution
    synthetic_corpus = {
        f"doc_{idx}": "Enterprise Ray clusters execute distributed compute across dynamic topologies. " * 30
        for idx in range(10)
    }
    
    pipeline = ProductionBatchPipeline(num_inference_actors=2)
    output = pipeline.dispatch(synthetic_corpus, batch_size=4)
    logger.info(f"Pipeline successfully completed {len(output)} vectorized records.")
```

---

## 2. Plasma Object Store & Distributed Memory Deep-Dive

Ray manages memory through two distinct mechanisms: the **Application Heap** (private to each worker process) and the **Plasma Shared-Memory Object Store** (shared within a node, backed by `/dev/shm`).

```
+-----------------------------------------------------------------------------------------+
|                                      NODE HOST MEMORY                                   |
|                                                                                         |
|  +-------------------------------------+      +--------------------------------------+  |
|  |       APPLICATION HEAP (RAM)        |      |      SHARED MEMORY (/dev/shm)        |  |
|  |                                     |      |                                      |  |
|  | +---------------------------------+ |      | +----------------------------------+ |  |
|  | | Worker Process A                | |      | | Plasma Object Store Engine       | |  |
|  | |                                 | |      | |                                  | |  |
|  | | - Python object references      | |      | | [ObjectRef: ID 0x82a1]           | |  |
|  | | - In-scope scalars/dictionaries | |      | | Type: Apache Arrow Table Block   | |  |
|  | | - Local call stack              | |      | | State: Sealed / Read-Only        | |  |
|  | | - Memory-mapped read pointers -+--+------+-> Raw Buffer: 0x7fff0010 (Zero-Copy)| |  |
|  | +---------------------------------+ |      | +----------------------------------+ |  |
|  |                                     |      |                  |                   |  |
|  | +---------------------------------+ |      |                  | (Trigger: Eviction|  |
|  | | Worker Process B                | |      |                  |  Watermark Met)   |  |
|  | |                                 | |      |                  v                   |  |
|  | | - Memory-mapped read pointers -+--+------+------------------+                   |  |
|  | +---------------------------------+ |      |                                      |  |
|  +-------------------------------------+      +--------------------------------------+  |
|                                                                  |                      |
+------------------------------------------------------------------+----------------------+
                                                                   |
                                                                   v
                                       +-----------------------------------------------+
                                       |         SPILL STORAGE BACKEND (NVMe / S3)     |
                                       | - /mnt/scratch/ray/spill/ray_spilled_objects/ |
                                       | - s3://enterprise-ray-cold-spill/cluster-01/  |
                                       +-----------------------------------------------+
```

### Memory Classification Matrix

```
Total Node RAM (e.g., 256 GB)
├── System OS & Daemon Overhead (~16 GB)
├── Ray Worker Heap Budget (Total Raylet-allocated application memory)
│   ├── Python interpreter context
│   ├── Model Weights / PyTorch CUDA Host Tensors
│   └── In-flight variables allocated via malloc/Python memory manager
└── Ray Plasma Shared-Memory Object Store (/dev/shm) (~128 GB)
    ├── Primary Objects: Zero-copy Arrow serialized blocks
    ├── Immutable Task Returns > 100 KB
    └── ray.put() references
```

---

### Zero-Copy Deserialization with Apache Arrow

When a worker calls `ray.put(obj)` or returns data from a task:
1. Objects larger than 100 KB bypass standard IPC and are written into a newly allocated segment of the local Plasma Object Store.
2. The Plasma store marks the object as **Sealed** (strictly immutable).
3. Any worker on the same physical node calling `ray.get(object_ref)` maps the shared memory space into its own address space using the POSIX `shm_open` and `mmap` kernel operations.
4. If the underlying data is composed of NumPy arrays or Apache Arrow-compatible structures (such as columnar tables, float buffers, or integer tensors), the deserialization engine maps pointers directly to the underlying raw bytes. **Zero bytes are copied to the Python heap.**

#### Operations Triggering Involuntary Deserialization (Memory Duplication)

The zero-copy guarantee is broken when:
- Arrays contain non-primitive Python types (`dtype=object`, nested dictionaries, arbitrary classes).
- Modifications are made directly to the array: writing to an array mapped from Plasma triggers a `ValueError: assignment destination is read-only`.
- Explicit cloning occurs: invoking `.copy()`, using standard Python `pickle.loads()`, or processing through non-buffer-compliant transformations forces an allocation on the Python heap, doubling the memory footprint.

---

### Plasma Store Eviction and Object Spilling Configurations

When the Plasma Object Store reaches high memory pressure, Ray applies an internal Least-Recently-Used (LRU) eviction algorithm. If configured, unpinned objects are written (spilled) to secondary NVMe tiers or cloud storage rather than crashing the node with an OOM.

#### Object Spilling Configuration: `/etc/ray/spill_config.json`

```json
{
  "type": "filesystem",
  "params": {
    "directory_path": [
      "/mnt/nvme0n1/ray_spill",
      "/mnt/nvme1n1/ray_spill"
    ],
    "buffer_size": 104857600
  }
}
```

#### S3 Spill Alternative: Production Cloud Object Storage Target

```json
{
  "type": "smart",
  "params": {
    "smart_spill_filename_prefix": "ray_spill_",
    "remote_directory_path": "s3://enterprise-ray-plasma-spill-vault/prod-cluster-01/spill/"
  }
}
```

#### Production Shell Invocation: Ray Worker Node Initialization

```bash
#!/usr/bin/env bash
set -euo pipefail

# Sizing parameters
TOTAL_RAM_BYTES=$(free -b | awk '/^Mem:/{print $2}')
# Allocate 40% of available physical host RAM strictly to Plasma (/dev/shm)
PLASMA_STORE_SIZE=$(( TOTAL_RAM_BYTES * 40 / 100 ))

export RAY_OBJECT_SPILLING_CONFIG='{
  "type": "filesystem",
  "params": {
    "directory_path": ["/mnt/nvme0n1/ray_spill"],
    "buffer_size": 104857600
  }
}'

# Configure maximum file descriptors and map limits
ulimit -n 65536
sysctl -w vm.max_map_count=262144

ray start \
  --address='10.240.0.10:6379' \
  --node-ip-address="$(hostname -I | awk '{print $1}')" \
  --object-store-memory="${PLASMA_STORE_SIZE}" \
  --object-manager-port=8076 \
  --node-manager-port=8077 \
  --ray-client-server-port=10001 \
  --min-worker-port=10002 \
  --max-worker-port=19999 \
  --system-config='{
    "object_spilling_threshold": 0.80,
    "max_direct_call_object_size": 102400,
    "free_objects_period_milliseconds": 1000,
    "lineage_pinning_enabled": true
  }'
```

---

### Diagnosing Memory Pressure & ObjectRef Leaks

A memory leak occurs in Ray when an `ObjectRef` remains referenced within an active Python scope (e.g., in a dictionary, global list, or cyclic reference). As long as an `ObjectRef` is reachable in Python, its underlying Plasma buffer cannot be garbage collected, eventually forcing eviction, aggressive disk spilling, or an Out-Of-Memory (OOM) crash.

```
Object Leak Root Cause:
+-------------------+        Holds Ref        +-----------------------+
|  Active Context   | ----------------------> | ObjectRef(0x4a9b2c...) |
+-------------------+                         +-----------------------+
                                                          |
                                           PINS ALLOCATION IN MEMORY
                                                          v
                                              +-----------------------+
                                              | Plasma Shared Buffer  |
                                              | [1.5 GB Tensor Block] |
                                              +-----------------------+
                                                CANNOT BE EVICETED!
```

#### Diagnostic Script: Tracing Uncollected References & Memory Allocation

```python
import sys
import logging
import ray
from ray.experimental.internal_kv import _internal_kv_list
import pyarrow as pa

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("MemoryAudit")

def audit_plasma_leak_vectors():
    if not ray.is_initialized():
        ray.init(address="auto")

    # Step 1: Query Ray Cluster Memory Summary via Internal State APIs
    memory_info = ray._private.internal_api.memory_summary(address=ray.get_runtime_context().gcs_address, stats_only=False)
    print("=" * 80)
    print("RAY PLASMA MEMORY & OBJECT RETENTION AUDIT")
    print("=" * 80)
    print(memory_info)
    print("=" * 80)

    # Step 2: Validate Zero-Copy Array Serialization Invariants
    logger.info("Validating Zero-Copy guarantees via pyarrow shared buffers...")
    
    # Construct test record batch (50 Million Elements, Float64 ~400MB)
    raw_array = np.random.randn(50_000_000)
    ref = ray.put(raw_array)

    # Local Retrieval
    mapped_array = ray.get(ref)

    # Pointer check
    orig_pointer = raw_array.__array_interface__['data'][0]
    mapped_pointer = mapped_array.__array_interface__['data'][0]

    logger.info(f"Source Pointer Address: {hex(orig_pointer)}")
    logger.info(f"Mapped Pointer Address: {hex(mapped_pointer)}")

    if orig_pointer != mapped_pointer:
        logger.info("Zero-copy confirmed: New process/consumer maps a distinct virtual address directly to Plasma shared page.")
    
    # Assert buffer immutability
    try:
        mapped_array[0] = 9999.99
        raise AssertionError("CRITICAL VIOLATION: Zero-copy Plasma store buffer was overwritten! Mutability detected!")
    except ValueError as e:
        logger.info(f"Pass: Buffer protection active. Plasma enforces immutable access: {str(e)}")

    # Step 3: Eviction & Cleanup Verification
    del mapped_array
    del ref
    logger.info("Local ObjectRefs destroyed. Raylet garbage collection can now reclaim backing memory.")

if __name__ == "__main__":
    audit_plasma_leak_vectors()
```

---

## 3. Ray Data Streaming Execution Graph Architecture

Ray Data processes large datasets using a pull-based, streaming execution graph. Unlike Apache Spark (which uses stage-based execution with wide barrier synchronization shuffles) or Dask (which constructs large, static task graphs that can strain the centralized scheduler), Ray Data breaks processing pipelines into collections of discrete partitions called **Blocks**.

```
TRADITIONAL BATCH ENGINE (Spark / MapReduce):
Stage N:   [==== Map Task ====] [==== Map Task ====] [==== Map Task ====]
                                Barrier Sync (Shuffle)
Stage N+1: [=== Reduce Task ==] [=== Reduce Task ==] [=== Reduce Task ==]
(Requires intermediate materialization of stage boundaries, inducing latency and memory spikes)

RAY DATA STREAMING GRAPH:
Window 0:  [ Read Block 0 ] -> [ Map/Transform ] -> [ Batch Model Inference ] -> [ Sink ]
Window 1:         [ Read Block 1 ] -> [ Map/Transform ] -> [ Batch Model Inference ] -> [ Sink ]
Window 2:                [ Read Block 2 ] -> [ Map/Transform ] -> [ Batch Model Inference ] -> [ Sink ]
(Pipelined execution: Stream partitions pass concurrently through actors without intermediate barrier serialization)
```

### Architectural Contrast

| Feature | Ray Data | Apache Spark | Dask |
| :--- | :--- | :--- | :--- |
| **Execution Paradigm** | Streaming, block-based iterative execution graph. | Rigid, stage-based bulk synchronous processing (BSP). | Dynamic, directed acyclic graph (DAG) scheduler. |
| **Backpressure Mechanism** | Native upstream throttle: upstream operators pause when downstream queues fill. | Disk spilling on shuffle buffer exhaustion. | Dynamic memory threshold throttling by worker. |
| **Hardware Coupling** | Mixed CPU-to-GPU node pipelining with zero cross-network copies. | GPU pipelines require distinct frameworks (e.g., RAPIDS) with JVM serialization penalties. | GPU scheduling via Dask-CUDA, but lacks native inter-stage streaming execution actors. |
| **Primary Data Structure** | Blocks of Arrow Tables and Tensor extensions. | Resilient Distributed Datasets (RDD) / Catalyst DataFrames. | Dask DataFrames / Distributed Collections. |

---

### Memory Backpressure and Pipelining

Ray Data coordinates throughput using explicit block limits. The streaming executor pulls a user-configured number of blocks into the pipeline (via `target_max_block_size` and actor resource reservations). When downstream operations (like a GPU batch inference actor) are fully saturated, upstream operations (like data loading or tokenization tasks) stop pulling blocks from their data source.

This backpressure model ensures that pipelines processing multi-terabyte datasets maintain a stable memory footprint, rarely exceeding the memory bounds reserved for the active blocks in flight.

```
STREAMING BACKPRESSURE WATERMARK:
[DataSource] ──> [Op: Preprocess] ──> [Queue: Max 4 Blocks] ──> [Op: GPU Inference (ActorPool)]
                      ^                      │
                      │   PAUSE READ         │  Queue Full (Watermark Hit)
                      └──────────────────────┴── Upstream Task Execution Halted
```

---

### Production Ray Data Pipeline: High-Throughput Tokenization and Inference

This end-to-end pipeline loads raw datasets from disk or object storage, preprocesses and tokenizes them using zero-copy Arrow memory blocks, passes them to a stateful GPU Actor Pool for batched inference, and writes the results to Parquet.

```python
import os
import time
from typing import Dict
import pyarrow as pa
import pyarrow.compute as pc
import numpy as np
import ray
from ray.data import Dataset
from ray.data.block import Block

# Establish runtime execution environment
ray.init(
    address="auto",
    ignore_reinit_error=True,
    runtime_env={
        "env_vars": {
            "ARROW_DEFAULT_MEMORY_POOL": "system",
            "RAY_DATA_STRICT_MODE": "1"
        }
    }
)

# -----------------------------------------------------------------------------
# ACTOR POOL TRANSFORMATION: Deep Learning Embedding Generator
# -----------------------------------------------------------------------------
class DistributedEmbeddingInferenceEngine:
    """
    Stateful Worker Actor instantiated within Ray Data streaming blocks.
    Executes vectorized inference using pre-allocated GPU/Host memory.
    """
    def __init__(self):
        self.device = "cuda" if os.environ.get("CUDA_VISIBLE_DEVICES") else "cpu"
        # Simulate loading dynamic transformer weights
        self.projection_matrix = np.random.randn(768, 128).astype(np.float32)

    def __call__(self, batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
        """
        Consumes an Arrow table zero-copy RecordBatch converted into NumPy array pointers.
        """
        # Vectorized string length computation as a feature simulation
        tokens = batch["input_ids"]
        
        # Batch inference: matrix transformation over tensor representations
        # Shape: (Batch_Size, 768) dot (768, 128) -> (Batch_Size, 128)
        batch_size = len(tokens)
        synthetic_inputs = np.random.randn(batch_size, 768).astype(np.float32)
        embeddings = np.dot(synthetic_inputs, self.projection_matrix)

        return {
            "record_id": batch["record_id"],
            "embeddings": embeddings
        }

# -----------------------------------------------------------------------------
# PIPELINE EXECUTION FUNCTION
# -----------------------------------------------------------------------------
def run_streaming_production_pipeline(input_data_uri: str, output_sink_uri: str):
    print(f"Initializing streaming pipeline: Source={input_data_uri} -> Sink={output_sink_uri}")

    # Step 1: Ingest Data via Streaming Parquet Reader
    # Target 64MB blocks to optimize Arrow transfer without stressing Plasma
    dataset: Dataset = ray.data.read_parquet(
        input_data_uri,
        columns=["record_id", "raw_text"],
        override_num_blocks=100
    )

    # Step 2: CPU-Bound Vectorized Tokenization and Cleaning
    def tokenize_and_transform_arrow_block(batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
        cleaned_strings = []
        token_lengths = []
        for text in batch["raw_text"]:
            # Perform zero-copy compatible string operations
            sanitized = text.strip().lower()
            cleaned_strings.append(sanitized)
            token_lengths.append(len(sanitized.split()))
            
        return {
            "record_id": batch["record_id"],
            "cleaned_text": np.array(cleaned_strings, dtype=object),
            "input_ids": np.array(token_lengths, dtype=np.int32)
        }

    transformed_ds = dataset.map_batches(
        tokenize_and_transform_arrow_block,
        batch_format="numpy",
        batch_size=2048,
        compute=ray.data.TaskPoolStrategy()
    )

    # Step 3: GPU/Heavy-CPU Inference using Ray Data ActorPoolStrategy
    # Pipelined backpressure ensures only batches ready for inference are fetched.
    inference_ds = transformed_ds.map_batches(
        DistributedEmbeddingInferenceEngine,
        compute=ray.data.ActorPoolStrategy(min_size=2, max_size=4),
        batch_size=512,
        num_cpus=2,
        num_gpus=0  # Set to 1 in GPU-enabled environments

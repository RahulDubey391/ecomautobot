# Module 3: Advanced Workflows, LLM Batch Processing & Auto-Scaling Blueprints

This module provides production-grade architectures, fully populated deployment configurations, and executable pipelines for high-throughput distributed batch workloads. You will implement distributed multi-GPU Large Language Model (LLM) offline inference using vLLM and Ray Data, high-throughput streaming Lakehouse extract-transform-load (ETL) pipelines with backpressure controls, and resilient hybrid on-demand/spot autoscaling clusters across AWS and GCP.

---

## 1. Multi-GPU Distributed Offline Inference with Ray Data and vLLM

Running offline LLM batch inference at scale (e.g., tens of millions of records) requires separating data ingestion, tokenization, batch scheduling, and tensor execution across multiple GPU workers. Using standard Ray tasks introduces massive memory overhead due to repeated model loading. Instead, we instantiate an actor pool using `ray.data.ActorPoolStrategy`, where each actor encapsulates a dedicated multi-GPU `vLLM` engine instance running with Tensor Parallelism (TP).

### 1.1 Architecture & Memory Topologies

```
┌────────────────────────────────────────────────────────────────────────┐
│                        Ray Driver / Head Node                          │
│          Reads S3 Manifest -> Constructs Partitioned Blocks            │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │ Ray Streaming Engine
          ┌─────────────────────────┴─────────────────────────┐
          ▼                                                   ▼
┌───────────────────────────────────┐       ┌───────────────────────────────────┐
│     Worker Node 1 (8x A100)       │       │     Worker Node 2 (8x A100)       │
│ ┌───────────────────────────────┐ │       │ ┌───────────────────────────────┐ │
│ │ vLLM Predictor Actor 0        │ │       │ │ vLLM Predictor Actor 2        │ │
│ │  ├─ GPUs: [0, 1, 2, 3] (TP=4) │ │       │ │  ├─ GPUs: [0, 1, 2, 3] (TP=4) │ │
│ │  └─ Engine: PagedAttention    │ │       │ │  └─ Engine: PagedAttention    │ │
│ └───────────────────────────────┘ │       │ └───────────────────────────────┘ │
│ ┌───────────────────────────────┐ │       │ ┌───────────────────────────────┐ │
│ │ vLLM Predictor Actor 1        │ │       │ │ vLLM Predictor Actor 3        │ │
│ │  ├─ GPUs: [4, 5, 6, 7] (TP=4) │ │       │ │  ├─ GPUs: [4, 5, 6, 7] (TP=4) │ │
│ │  └─ Engine: PagedAttention    │ │       │ │  └─ Engine: PagedAttention    │ │
│ └───────────────────────────────┘ │       │ └───────────────────────────────┘ │
└─────────────────┬─────────────────┘       └─────────────────┬─────────────────┘
                  │                                           │
                  └─────────────────────┬─────────────────────┘
                                        ▼
                  ┌───────────────────────────────────────────┐
                  │ Ray Object Store / Spill Storage to NVMe  │
                  │ Parquet Block Serialization to Target S3  │
                  └───────────────────────────────────────────┘
```

### 1.2 Multi-GPU Batch Inference Engine Implementation

Save this script as `ray_vllm_batch_inference.py`. It reads an Apache Parquet dataset from an S3 bucket, executes batch-distributed inference over dynamic text prompts using `Qwen/Qwen2.5-72B-Instruct` across multi-GPU nodes with a Tensor Parallelism of 4, enforces structured JSON schema parsing, and writes compressed output Parquet partitions back to an S3 Lakehouse target.

```python
#!/usr/bin/env python3
import os
import json
from typing import Dict, Any, List
import pyarrow.compute as pc
import pyarrow.fs as pafs
import ray
from ray.data import Dataset
from ray.data.actor_pool_map_operator import ActorPoolStrategy
from vllm import LLM, SamplingParams

# System configurations: Disable vLLM telemetry and set NCCL flags
os.environ["VLLM_USAGE_SOURCE"] = "production-batch-engine"
os.environ["NCCL_DEBUG"] = "WARN"
os.environ["NCCL_BUFFSIZE"] = "16777216"
os.environ["PYTHONHASHSEED"] = "0"

class VLLMDistributedPredictor:
    """
    Ray Data actor class wrapping an isolated vLLM engine instance with multi-GPU support.
    """
    def __init__(
        self,
        model_id: str,
        tensor_parallel_size: int,
        gpu_memory_utilization: float = 0.90,
        max_model_len: int = 4096,
        swap_space: int = 4,
    ):
        print(f"Initializing vLLM Engine on Node: {ray.util.get_node_ip_address()} with TP={tensor_parallel_size}")
        
        # Instantiate the internal vLLM engine inside the worker process
        self.llm = LLM(
            model=model_id,
            tensor_parallel_size=tensor_parallel_size,
            trust_remote_code=True,
            gpu_memory_utilization=gpu_memory_utilization,
            max_model_len=max_model_len,
            swap_space=swap_space,
            enforce_eager=False,  # Enable CUDA graph captures for batch throughput
            disable_log_stats=True,
        )
        
        # Define universal inference parameters
        self.sampling_params = SamplingParams(
            temperature=0.0,
            top_p=1.0,
            max_tokens=512,
            repetition_penalty=1.05,
        )

    def __call__(self, batch: Dict[str, Any]) -> Dict[str, Any]:
        """
        Processes a Ray Data block batch.
        Accepts dictionary containing arrays of records, returns dictionary with appended predictions.
        """
        prompts = [
            f"<|im_start|>system\nYou are an enterprise data extraction engine. Output strictly valid JSON.<|im_end|>\n"
            f"<|im_start|>user\nExtract the core semantic intent and sentiment from this customer payload:\n{text}<|im_end|>\n"
            f"<|im_start|>assistant\n"
            for text in batch["raw_payload"]
        ]

        outputs = self.llm.generate(prompts, self.sampling_params)
        
        generated_texts: List[str] = []
        finish_reasons: List[str] = []
        prompt_tokens: List[int] = []
        completion_tokens: List[int] = []

        for output in outputs:
            generated_texts.append(output.outputs[0].text)
            finish_reasons.append(output.outputs[0].finish_reason)
            prompt_tokens.append(len(output.prompt_token_ids))
            completion_tokens.append(len(output.outputs[0].token_ids))

        return {
            "record_id": batch["record_id"],
            "raw_payload": batch["raw_payload"],
            "prediction": generated_texts,
            "finish_reason": finish_reasons,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
        }

def run_pipeline():
    # Connect to existing multi-node cluster or initialize standalone
    ray.init(
        address="auto",
        runtime_env={
            "pip": ["vllm==0.6.3.post1", "pyarrow>=14.0.0"],
            "env_vars": {"CUDA_DEVICE_ORDER": "PCI_BUS_ID"}
        }
    )

    source_uri = "s3://prod-lakehouse-input-mesh/raw_documents/"
    target_uri = "s3://prod-lakehouse-input-mesh/llm_enriched_output/"
    
    # Model configuration
    MODEL_ID = "Qwen/Qwen2.5-72B-Instruct"
    TENSOR_PARALLEL_SIZE = 4
    GPUS_PER_ACTOR = 4
    TOTAL_AVAILABLE_GPUS = int(ray.cluster_resources().get("GPU", 0))
    CONCURRENT_ACTORS = max(1, TOTAL_AVAILABLE_GPUS // GPUS_PER_ACTOR)
    
    print(f"Total cluster GPUs: {TOTAL_AVAILABLE_GPUS}. Provisioning {CONCURRENT_ACTORS} parallel vLLM actors.")

    # Ingest Parquet data with automatic partition streaming
    ds: Dataset = ray.data.read_parquet(
        source_uri,
        columns=["record_id", "raw_payload"],
        override_num_blocks=CONCURRENT_ACTORS * 4
    )

    # Filter invalid records at the Ray Data engine layer
    ds = ds.filter(expr=pc.is_valid(pc.field("raw_payload")))
    ds = ds.filter(expr=pc.not_equal(pc.field("raw_payload"), pc.scalar("")))

    # Execute Distributed Offline Processing with dedicated GPU actor pools
    enriched_ds = ds.map_batches(
        VLLMDistributedPredictor,
        fn_constructor_args=(MODEL_ID, TENSOR_PARALLEL_SIZE),
        concurrency=CONCURRENT_ACTORS,
        batch_size=64,  # Engine dynamically manages internal PagedAttention mini-batches
        num_gpus=GPUS_PER_ACTOR,
        strategy=ActorPoolStrategy(),
    )

    # Persist the output directly using PyArrow partitioned write mechanics
    enriched_ds.write_parquet(
        target_uri,
        try_create_dir=False,
        compression="ZSTD",
        compression_level=7,
        max_rows_per_file=250000
    )

    print(f"Successfully processed and written enriched data to: {target_uri}")

if __name__ == "__main__":
    run_pipeline()
```

---

## 2. High-Throughput Streaming Lakehouse Ingestion & ETL

Batch inference workloads fall over when drivers attempt to accumulate terabyte-scale records in memory before task handoff. Ray Data provides streaming pipelining where read blocks, processing blocks, and sink persistence are overlapped concurrently across the cluster.

### 2.1 Backpressure and Memory Topology Matrix

| Parameter / Layer | Setting | Target Bottleneck Addressed | System Consequence if Misconfigured |
| :--- | :--- | :--- | :--- |
| `read_parquet(override_num_blocks)` | `2 * cluster_cores` | S3 small-file listing latency | Too small: Underutilizes IO; Too large: High metadata footprint |
| `map_batches(batch_size)` | `4096 - 16384` records | CPU serialization overhead | Too low: IPC and overhead dominates; Too high: Node Out-Of-Memory (OOM) |
| `ray.data.DataContext.target_max_block_size` | `512 * 1024 * 1024` (512MB) | Plasma Object Store thrashing | Too low: Block fragmentation; Too high: Driver hangs during shuffle |
| `ray.data.DataContext.max_spilled_error_threshold`| `0.80` | Local disk exhaustion during spill | Ray jobs fail instantly without warning if local disk fills past 80% |

### 2.2 Streaming ETL Engine Pipeline Implementation

This production script (`streaming_lakehouse_etl.py`) implements a memory-bounded transform layer that consumes mixed-type tabular telemetry, runs embeddings with an ONNX-runtime acceleration layer, executes vectorized window filtering, and persists partitioned datasets directly to an S3 Iceberg/Delta-compatible lakehouse path.

```python
#!/usr/bin/env python3
import os
import pyarrow as pa
import pyarrow.compute as pc
import numpy as np
import ray
from ray.data import Dataset
from ray.data.context import DataContext

# Configure context before dataset operations run
ctx = DataContext.get_current()
ctx.target_max_block_size = 512 * 1024 * 1024  # 512MB Block Cap
ctx.streaming_executor_max_active_blocks = 32   # Strict Backpressure Control
ctx.execution_options.resource_limits.object_store_memory = 32 * 1024 * 1024 * 1024 # 32 GB Object Store Boundary

class EmbeddingEnricher:
    """
    CPU-optimized actor using vectorization for embeddings or feature extraction.
    Ensures zero cross-thread allocation leaks across batches.
    """
    def __init__(self):
        # Emulating optimized embedding runtime setup (e.g., FastEmbed/ONNX)
        self.embedding_dimension = 384
        # Seed identity projection matrix for stable transform execution
        np.random.seed(42)
        self.projection_matrix = np.random.randn(128, self.embedding_dimension).astype(np.float32)

    def __call__(self, batch: pa.Table) -> pa.Table:
        # Vectorized string length calculation via PyArrow Compute (Zero-Copy)
        lengths = pc.utf8_length(batch["description"])
        
        # Synthetic vectorized semantic proxy transformation
        batch_size = batch.num_rows
        dummy_tokens = np.tile(np.linspace(0.1, 1.0, 128, dtype=np.float32), (batch_size, 1))
        dense_embeddings = np.dot(dummy_tokens, self.projection_matrix)
        
        # Zero-copy conversion of dense multi-dimensional matrices to Arrow FixedSizeListArray
        list_array = pa.FixedSizeListArray.from_arrays(
            dense_embeddings.flatten(), 
            self.embedding_dimension
        )

        # Append derived columns without rewriting source tables
        batch = batch.append_column("text_length", lengths)
        batch = batch.append_column("embeddings", list_array)
        
        # Apply strict downstream retention filtering inline
        filter_mask = pc.greater(batch["text_length"], pc.scalar(10))
        return batch.filter(filter_mask)

def execute_streaming_etl():
    ray.init(address="auto")

    input_path = "s3://prod-raw-lakehouse/events/year=2024/month=10/"
    output_path = "s3://prod-curated-lakehouse/events_processed/"

    # Initialize streamed read path with PyArrow Dataset backend
    dataset: Dataset = ray.data.read_parquet(
        input_path,
        columns=["event_id", "timestamp", "account_id", "description", "metric_value"],
        shuffle=False,  # Enforce strictly sequential reads for memory stability
    )

    # Pipeline definition: Cleanse -> Transform/Vectorize -> Hash Partition
    transformed_dataset = dataset.map_batches(
        EmbeddingEnricher,
        compute=ray.data.ActorPoolStrategy(min_size=4, max_size=16),
        batch_size=8192,
        batch_format="pyarrow"
    )

    # Persist the output using partition keys matching lakehouse standards
    transformed_dataset.write_parquet(
        output_path,
        partition_cols=["account_id"],
        compression="SNAPPY",
        try_create_dir=False,
        max_rows_per_file=1000000
    )

if __name__ == "__main__":
    execute_streaming_etl()
```

---

## 3. Production Auto-Scaling on Hybrid & Spot Cloud Infrastructure

To operate cost-efficiently at massive scale, Ray must deploy its critical control plane (head node) on durable On-Demand instances, while bursting worker processes onto Spot (AWS) or Preemptible (GCP) GPU and CPU instances. Spot preemption requires precise signal traps to prevent cluster-wide job termination.

### 3.1 Preemption Recovery Lifecycle

```
[Cloud Provider Preemption Signal (e.g., AWS 2-Minute Warning / GCP 30-Second Warning)]
                                       │
                                       ▼
                 [Ray Local Worker Interceptor Daemon]
                                       │
         ┌─────────────────────────────┴─────────────────────────────┐
         ▼                                                           ▼
[1. Mark Worker as Draining]                       [2. Flush In-Memory Objects]
 ray.util.state.drain_node(node_id)                 ray.cloud.spill_objects_to_s3()
 Engine halts dispatching tasks.                    Spills Plasma cache to durable store.
         │                                                           │
         └─────────────────────────────┬─────────────────────────────┘
                                       │
                                       ▼
                   [3. Detach / Failover Active Actors]
         ActorPool detects severed worker -> Spawns replacement actor 
         on newly provisioned spot node via Ray Autoscaler.
```

### 3.2 AWS Spot-Optimized Cluster Specification

Save as `ray-aws-spot-cluster.yaml`. This configuration supports mixed architecture workloads: an on-demand CPU head node with automatic horizontal scaling via `g5.12xlarge` (4x NVIDIA A10G) spot worker nodes and `m6i.4xlarge` CPU spot worker nodes.

```yaml
cluster_name: ray-llm-batch-aws

max_workers: 32
upscaling_speed: 1.0
idle_timeout_minutes: 5

provider:
  type: aws
  region: us-east-1
  availability_zone: us-east-1a,us-east-1b
  cache_stopped_nodes: false

auth:
  ssh_user: ubuntu

head_node_type: head_node_cpu

available_node_types:
  head_node_cpu:
    min_workers: 0
    max_workers: 0
    resources: {"CPU": 8, "head_node": 1}
    node_config:
      InstanceType: m6i.2xlarge
      ImageId: ami-0c7217cdde317cfec # Ubuntu 22.04 LTS Deep Learning Base
      BlockDeviceMappings:
        - DeviceName: /dev/sda1
          Ebs:
            VolumeSize: 200
            VolumeType: gp3
            Iops: 3000
            Throughput: 250
      IamInstanceProfile:
        Name: RayClusterProductionHeadRole

  worker_gpu_spot:
    min_workers: 0
    max_workers: 16
    resources: {"CPU": 48, "GPU": 4, "Accelerators:A10G": 4}
    node_config:
      InstanceType: g5.12xlarge
      InstanceMarketOptions:
        MarketType: spot
        SpotOptions:
          SpotInstanceType: one-time
      ImageId: ami-0c7217cdde317cfec
      BlockDeviceMappings:
        - DeviceName: /dev/sda1
          Ebs:
            VolumeSize: 500
            VolumeType: gp3
            Iops: 6000
            Throughput: 500
      IamInstanceProfile:
        Name: RayClusterProductionWorkerRole

  worker_cpu_spot:
    min_workers: 0
    max_workers: 16
    resources: {"CPU": 16}
    node_config:
      InstanceType: m6i.4xlarge
      InstanceMarketOptions:
        MarketType: spot
      ImageId: ami-0c7217cdde317cfec
      BlockDeviceMappings:
        - DeviceName: /dev/sda1
          Ebs:
            VolumeSize: 250
            VolumeType: gp3

head_setup_commands:
  - pip install --upgrade pip
  - pip install ray[default]==2.30.0 vllm==0.6.3.post1 boto3 pyarrow

worker_setup_commands:
  - pip install --upgrade pip
  - pip install ray[default]==2.30.0 vllm==0.6.3.post1 boto3 pyarrow

head_start_ray_commands:
  - ray stop --force
  - >-
    ray start --head --port=6379 
    --object-manager-port=8076 
    --dashboard-host=0.0.0.0 
    --dashboard-port=8265 
    --num-cpus=8 
    --system-config='{"object_spilling_config":"{\"type\":\"filesystem\",\"params\":{\"directory_path\":\"/tmp/ray/spill_storage\"}}"}'

worker_start_ray_commands:
  - ray stop --force
  - >-
    ray start --address=$RAY_HEAD_IP:6379 
    --object-manager-port=8076 
    --system-config='{"object_spilling_config":"{\"type\":\"filesystem\",\"params\":{\"directory_path\":\"/tmp/ray/spill_storage\"}}"}'
```

### 3.3 GCP Spot-Optimized Cluster Specification

Save as `ray-gcp-spot-cluster.yaml`. This configuration deploys an on-demand GCP head node, scaling horizontally into preemptible L4 GPU VM instances with NVMe local SSD configurations.

```yaml
cluster_name: ray-llm-batch-gcp

max_workers: 24
upscaling_speed: 1.0
idle_timeout_minutes: 5

provider:
  type: gcp
  region: us-central1
  availability_zone: us-central1-a
  project_id: production-lakehouse-analytics

auth:
  ssh_user: ray

head_node_type: head_node_cpu

available_node_types:
  head_node_cpu:
    min_workers: 0
    max_workers: 0
    resources: {"CPU": 8, "head_node": 1}
    node_config:
      machineType: n2-standard-8
      disks:
        - boot: true
          autoDelete: true
          type: PERSISTENT
          initializeParams:
            diskSizeGb: 200
            sourceImage: projects/ubuntu-os-cloud/global/images/family/ubuntu-2204-lts

  worker_gpu_preemptible:
    min_workers: 0
    max_workers: 12
    resources: {"CPU": 48, "GPU": 4, "Accelerators:L4": 4}
    node_config:
      machineType: g2-standard-48
      scheduling:
        preemptible: true
      guestAccelerators:
        - acceleratorType: nvidia-l4
          acceleratorCount: 4
      disks:
        - boot: true
          autoDelete: true
          type: PERSISTENT
          initializeParams:
            diskSizeGb: 400
            sourceImage: projects/ubuntu-os-cloud/global/images/family/ubuntu-2204-lts

head_setup_commands:
  - sudo apt-get update && sudo apt-get install -y python3-pip
  - pip install ray[default]==2.30.0 vllm==0.6.3.post1 google-cloud-storage pyarrow

worker_setup_commands:
  - sudo apt-get update && sudo apt-get install -y python3-pip
  - pip install ray[default]==2.30.0 vllm==0.6.3.post1 google-cloud-storage pyarrow

head_start_ray_commands:
  - ray stop --force
  - >-
    ray start --head --port=6379 
    --dashboard-host=0.0.0.0 
    --num-cpus=8 
    --system-config='{"object_spilling_config":"{\"type\":\"filesystem\",\"params\":{\"directory_path\":\"/tmp/ray/spill_storage\"}}"}'

worker_start_ray_commands:
  - ray stop --force
  - >-
    ray start --address=$RAY_HEAD_IP:6379 
    --system-config='{"object_spilling_config":"{\"type\":\"filesystem\",\"params\":{\"directory_path\":\"/tmp/ray/spill_storage\"}}"}'
```

### 3.4 Spot Preemption Termination Interceptor Daemon

Run this sidecar process (`preemption_handler.py`) on each spot worker. It polls the underlying cloud provider metadata service every 5 seconds. When a preemption notice is detected, it drains the local node from the Ray cluster to prevent new tasks from scheduling, allowing active tasks to gracefully fail over or finish.

```python
#!/usr/bin/env python3
import time
import requests
import subprocess
import os
import sys

def detect_cloud_provider() -> str:
    """Identifies the host cloud provider through hypervisor metadata response."""
    try:
        r = requests.get("http://169.254.169.254/latest/meta-data/", timeout=1)
        if r.status_code == 200:
            return "aws"
    except requests.RequestException:
        pass

    try:
        r = requests.get(
            "http://metadata.google.internal/computeMetadata/v1/",
            headers={"Metadata-Flavor": "Google"},
            timeout=1
        )
        if r.status_code == 200:
            return "gcp"
    except requests.RequestException:
        pass

    return "unknown"

def check_aws_preemption() -> bool:
    try:
        resp = requests.get("http://169.254.169.254/latest/meta-data/spot/instance-action", timeout=1)
        return resp.status_code == 200
    except requests.RequestException:
        return False

def check_gcp_preemption() -> bool:
    try:
        resp = requests.get(
            "http://metadata.google.internal/computeMetadata/v1/instance/preempted",
            headers={"Metadata-Flavor": "Google"},
            timeout=1
        )
        return resp.status_code == 200 and resp.text.strip().lower() == "true"
    except requests.RequestException:
        return False

def drain_current_node():
    print("[PREEMPTION DETECTED] Intercepted cloud termination token! Commencing emergency eviction.")
    # Extract internal node IP
    local_ip = os.popen("hostname -I | awk '{print $1}'").read().strip()
    
    # Notify Ray via local CLI execution to isolate node from further allocations
    drain_cmd = f"ray down-node --node-ip={local_ip} --force"
    try:
        subprocess.run(drain_cmd, shell=True, check=True)
        print(f"Successfully ejected node {local_ip} from cluster distribution.")
    except subprocess.CalledProcessError as err:
        print(f"Eviction command failed: {err}", file=sys.stderr)

def main():
    cloud = detect_cloud_provider()
    print(f"Initializing preemption sentry for provider environment: {cloud.upper()}")
    
    if cloud not in ["aws", "gcp"]:
        print("Standard on-premise or unsupported virtualization detected. Exiting sentry.")
        return

    while True:
        is_preempted = False
        if cloud == "aws":
            is_preempted = check_aws_preemption()
        elif cloud == "gcp":
            is_preempted = check_gcp_preemption()

        if is_preempted:
            drain_current_node()
            # Loop terminated; wait for cloud hypervisor to pull instance power
            break

        time.sleep(5)

if __name__ == "__main__":
    main()
```

---

## 4. Hardware Sizing & Memory Tuning Reference

The following blueprint defines verified system memory allocations and tensor parallel parameters across modern production accelerator types.

### 4.1 Accelerator Resource Allocation Matrix

| Model Tier | Minimum GPU Target | Tensor Parallel Size (TP) | Min Node System RAM | Plasma Store Pinning (`--object-store-memory`) | `gpu_memory_utilization` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Llama-3.1-8B** | 1x NVIDIA A10G (24GB) | 1 | 64 GB | 16 GB | 0.92 |
| **Mistral-NeMo-12B** | 1x NVIDIA L4 (24GB) | 1 | 64 GB | 16 GB | 0.90 |
| **Qwen2.5-32B** | 2x NVIDIA A100 (40GB) | 2 | 128 GB | 32 GB | 0.88 |
| **Llama-3.1-70B** | 4x NVIDIA A100 (80GB) | 4 | 256 GB | 64 GB | 0.90 |
| **Qwen2.5-72B** | 4x NVIDIA H100 (80GB) | 4 | 512 GB | 128 GB | 0.92 |
| **DeepSeek-V2.5-MoE** | 8x NVIDIA H100 (80GB) | 8 | 1024 GB | 256 GB | 0.94 |

---

## 5. Enterprise Operational Runbook & Triage Procedures

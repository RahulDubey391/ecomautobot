# Module 4: Cluster Audit Checklists, Memory Leak Diagnosis & Tuning Swipe File

This module is an operational runbook and configuration swipe file for systems engineers, SREs, and ML platform engineers maintaining production Ray clusters. It targets KubeRay, bare-metal Ray clusters, and Ray distributed execution running LLM batch workloads, distributed training, and high-throughput streaming pipelines.

---

## 1. Pre-Flight Cluster Health Audit Checklist

Run these system-level audits before deploying workloads. Failing any of these gates will cause object store deadlocks, unexpected SIGKILL evictions under burst loads, or degraded networking throughput.

### 1.1 Infrastructure Verification Matrix

| Component | Target Spec / Directive | Verification Command | Pass/Fail Criteria |
| :--- | :--- | :--- | :--- |
| **Shared Memory (`/dev/shm`)** | $\ge 30\%$ of total host system RAM | `df -h /dev/shm` | **Pass:** Size matches configured Plasma allocation.<br>**Fail:** Defaults to Docker's 64MB. |
| **File Descriptors (`nofile`)** | $65,536$ soft, $1,048,576$ hard | `ulimit -n` and `ulimit -Hn` | **Pass:** $\ge 65536$.<br>**Fail:** $\le 1024$ (will crash Raylet gRPC servers). |
| **Max Virtual Memory Areas** | `vm.max_map_count` $\ge 262144$ | `sysctl vm.max_map_count` | **Pass:** $\ge 262144$.<br>**Fail:** Memory mapping failures in Plasma. |
| **Overcommit Memory** | `vm.overcommit_memory = 1` | `sysctl vm.overcommit_memory` | **Pass:** `1`.<br>**Fail:** `0` or `2` (causes aggressive OOM kills on alloc). |
| **TCP Socket Buffers** | `wmem_max`, `rmem_max` $\ge 16\text{MB}$ | `sysctl net.core.rmem_max` | **Pass:** $\ge 16777216$.<br>**Fail:** Low throughput in Ray Node Manager. |
| **Disk IOPS / Path** | Plasma spill disk: NVMe SSD mount | `fio --name=test --rw=randwrite --bs=4k --size=1G` | **Pass:** $\ge 15,000\text{ IOPS}$.<br>**Fail:** Spilling stalls Raylet. |

### 1.2 Automated Pre-Flight Sanity Script

Run this script on every head and worker node via Ansible, DaemonSet, or automated bootstrap script:

```bash
#!/usr/bin/env bash
set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

echo "=== Ray System Health Check ==="

# Check /dev/shm size
SHM_BYTES=$(df -B1 /dev/shm | tail -1 | awk '{print $2}')
MIN_SHM_BYTES=$(( 16 * 1024 * 1024 * 1024 )) # 16 GB minimum recommended for base workers

if [ "$SHM_BYTES" -lt "$MIN_SHM_BYTES" ]; then
    echo -e "${RED}[FAIL]${NC} /dev/shm is under 16GB: $(df -h /dev/shm | tail -1 | awk '{print $2}')"
else
    echo -e "${GREEN}[PASS]${NC} /dev/shm capacity: $(df -h /dev/shm | tail -1 | awk '{print $2}')"
fi

# Check FD limit
FD_LIMIT=$(ulimit -n)
if [ "$FD_LIMIT" -lt 65536 ]; then
    echo -e "${RED}[FAIL]${NC} Open file limit is too low: $FD_LIMIT (Need >= 65536)"
else
    echo -e "${GREEN}[PASS]${NC} Open file limit: $FD_LIMIT"
fi

# Check Kernel Overcommit
OVERCOMMIT=$(sysctl -n vm.overcommit_memory)
if [ "$OVERCOMMIT" -ne 1 ]; then
    echo -e "${RED}[FAIL]${NC} vm.overcommit_memory is $OVERCOMMIT (Must be 1)"
else
    echo -e "${GREEN}[PASS]${NC} vm.overcommit_memory = 1"
fi

# Check Ephemeral Ray Temp Spilling Directory
RAY_TMP="/tmp/ray"
if [ ! -d "$RAY_TMP" ]; then
    mkdir -p "$RAY_TMP"
fi

DISK_AVAIL_GB=$(df -BG "$RAY_TMP" | tail -1 | awk '{print $4}' | tr -d 'G')
if [ "$DISK_AVAIL_GB" -lt 100 ]; then
    echo -e "${RED}[WARN]${NC} Storage on $RAY_TMP has less than 100GB ($DISK_AVAIL_GB GB available). Spilling may stall."
else
    echo -e "${GREEN}[PASS]${NC} Storage on $RAY_TMP has $DISK_AVAIL_GB GB available."
fi
```

---

## 2. Plasma Store Out-Of-Memory (OOM) & Spilling Triage

Ray tasks fail with `RuntimeError: Task failed due to worker being killed by the OOM killer` or hang completely when the Plasma Store approaches capacity and local disk spilling can no longer keep up with serialization demands.

### 2.1 The Memory Anatomy of a Ray Worker

```
Total Host Memory (e.g., 64 GB)
│
├── /dev/shm (Plasma Object Store) ─── [Pinned: 30% = 19.2 GB]
│   ├── Ray Zero-Copy Objects (Read-only Arrow Tables, NumPy arrays)
│   └── In-Flight IPC Buffers
│
├── Python Worker Process Heap ─────── [Dynamic: ~60% = 38.4 GB]
│   ├── User Models (PyTorch weights, vLLM engine caches)
│   ├── Task Deserialization Copies (Modifications to Plasma Objects)
│   └── Leaked Variables / Uncollected Object References
│
└── System Reserved / GCS / Raylet ─── [Fixed: ~10% = 6.4 GB]
```

### 2.2 Diagnosing Spill Stalls

To identify whether a node is spilling to disk, run:

```bash
ray summary memory
```

Look for these critical metrics in the output:
1. `Spilled (MB)`: Spilling > 10GB per worker indicates an architectural throughput bottleneck.
2. `Plasma Store Usage`: If hovering between 85% and 100%, workers will constantly pause while executing local writes.
3. `Objects Pending Eviction`: If this value is non-zero and growing, long-held user references are preventing memory reclamation.

### 2.3 Identifying Leaked Object References (Anti-Pattern vs. Fix)

A Python reference to a `ray.ObjectRef` held inside an actor, class, or global list blocks that object from being garbage-collected from the Plasma store, triggering unrecoverable spills.

#### The Problem: Indefinite Plasma Pinning

```python
import ray

ray.init()

@ray.remote
class UnsafeDataProcessor:
    def __init__(self):
        # ANTI-PATTERN: Appending ObjectRefs to an internal unbounded list.
        # This keeps the underlying memory inside Plasma pinned indefinitely.
        self.history = []

    def process(self, batch_ref: ray.ObjectRef):
        data = ray.get(batch_ref)
        result = data * 2
        
        # Leaking: the ObjectID remains pinned in /dev/shm across invocations
        self.history.append(batch_ref) 
        return result.sum()
```

#### The Fix: Scoped In-Memory References and Explicit De-Referencing

```python
import ray
from typing import List

ray.init()

@ray.remote
class ProductionDataProcessor:
    def __init__(self, max_history_size: int = 100):
        self.max_history_size = max_history_size
        # Store results or downsampled metrics, NEVER the upstream ObjectRef
        self.metrics: List[float] = []

    def process(self, batch_ref: ray.ObjectRef) -> float:
        try:
            # Materialize the data directly into local scope
            data = ray.get(batch_ref)
            result = data * 2
            aggregated = float(result.sum())
            
            self.metrics.append(aggregated)
            if len(self.metrics) > self.max_history_size:
                self.metrics.pop(0)
                
            return aggregated
        finally:
            # Explicitly force delete to ensure immediate ref-count decrements
            del batch_ref
```

### 2.4 Production Raylet Spilling Configuration

Prevent Ray from spilling to a slow OS root partition. Add this JSON configuration to the `ray start` command on all worker nodes to direct spilled objects to dedicated high-speed NVMe paths with fallback compression.

```bash
ray start \
  --address='<RAY_HEAD_IP>:6379' \
  --object-store-memory=21474836480 \
  --system-config='{
    "object_spilling_config": {
      "type": "filesystem",
      "params": {
        "directory_path": [
          "/mnt/nvme0n1/ray_spill",
          "/mnt/nvme1n1/ray_spill"
        ],
        "buffer_size": 134217728
      }
    },
    "automatic_object_spilling_enabled": true,
    "min_spilling_size": 104857600,
    "max_io_workers": 8
  }'
```

---

## 3. Distributed GPU Underutilization Remediation

Low GPU utilization (`%GPU Util` fluctuating below 60% via `nvidia-smi`) during batch inference or distributed data processing is typically caused by:
1. Python GIL lock contention in the actor execution loop.
2. Serialization bottlenecks when copying data from CPU memory (`/dev/shm`) to GPU RAM.
3. Ray Data read pipelines saturating single IO channels due to suboptimal block sizing.

### 3.1 Resolving IO Bottlenecks in `ray.data`

Ensure batch transform pipelines stream directly into GPU memory with non-blocking transfers, explicit batch limits, and pinned host memory:

```python
import ray
import pyarrow.compute as pc
import torch

def create_optimized_dataset_pipeline(parquet_uri: str) -> ray.data.Dataset:
    # 1. Block sizing: target 100MB-500MB uncompressed Arrow memory blocks.
    # Too small = scheduler overhead. Too large = OOM.
    ds = ray.data.read_parquet(
        parquet_uri,
        override_num_blocks=200, # Enforce granular chunks
        columns=["input_ids", "attention_mask"]
    )

    # 2. Map Batches with Zero-Copy Tensor Casts & Pre-allocated VRAM
    class OptimizedGPUInference:
        def __init__(self):
            self.device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
            # Enforce zero-allocation CUDA operations
            torch.set_grad_enabled(False)

        def __call__(self, batch: dict) -> dict:
            # Efficient conversion: Arrow -> NumPy -> Pinned Tensor -> GPU
            # Pinned tensors accelerate Host-to-Device (H2D) transfer speeds by 2-3x
            input_ids = torch.from_numpy(batch["input_ids"]).pin_memory().to(
                self.device, non_blocking=True
            )
            attention_mask = torch.from_numpy(batch["attention_mask"]).pin_memory().to(
                self.device, non_blocking=True
            )

            # Mock Inference computation
            logits = input_ids.float() * 0.5

            # Transfer results back to CPU for subsequent Ray pipeline steps
            return {"predictions": logits.to("cpu", non_blocking=True).numpy()}

    # 3. Stream through pipeline with prefetching enabled
    transformed_ds = ds.map_batches(
        OptimizedGPUInference,
        compute=ray.data.ActorPoolStrategy(min_size=4, max_size=4),
        batch_size=256,
        zero_copy_batch=True
    )
    
    return transformed_ds
```

### 3.2 Ray Serve GPU Placement Isolation

Running co-located Ray Serve replicas without strict GPU allocation leads to CUDA context thrashing and OOM evictions. Use fractional allocations with compute isolation:

```python
from ray import serve
import torch

@serve.deployment(
    num_replicas=4,
    ray_actor_options={
        "num_cpus": 4,
        # Reserve explicit fraction. Ray sets CUDA_VISIBLE_DEVICES to prevent
        # other processes from seeing this specific device slice.
        "num_gpus": 0.5, 
    },
    max_ongoing_requests=50
)
class SafeVRAMServingActor:
    def __init__(self):
        # Cap PyTorch's internal allocator to prevent it from greedily claiming all VRAM
        if torch.cuda.is_available():
            torch.cuda.set_per_process_memory_fraction(0.45)
            self.device = torch.device("cuda:0")
            self.model = torch.nn.Linear(512, 10).to(self.device).eval()

    async def __call__(self, request) -> dict:
        json_payload = await request.json()
        input_tensor = torch.tensor(json_payload["data"], device=self.device)
        with torch.inference_mode():
            output = self.model(input_tensor)
        return {"result": output.cpu().tolist()}

app = serve.run(SafeVRAMServingActor.bind())
```

---

## 4. Ray Actor Deadlock & Concurrency Diagnosis

Deadlocks in Ray occur when sync actors make blocking inter-actor RPC calls, cyclic nested dependency chains exhaust worker pool threads, or the Python asyncio event loop gets blocked by synchronous IO.

### 4.1 Root Cause Diagnostics via the State API

When tasks or actors freeze indefinitely, run these commands to trace the dependency graph:

```bash
# List all hanging actors with active dependencies
ray list actors --filter "state=ALIVE" --detail

# Retrieve task tree and locate tasks stuck in 'PENDING_NODE_ASSIGNMENT' or 'SUBMITTED_TO_WORKER'
ray list tasks --filter "state=RUNNING"

# Dump active stack traces of all Python workers in a hanging actor
ray debug-state-dump
```

Use the Ray State API programmatically to locate cycles:

```python
from ray.util.state import list_tasks, list_actors

def audit_hanging_tasks():
    actors = list_actors(filters=[("state", "=", "ALIVE")])
    running_tasks = list_tasks(filters=[("state", "=", "RUNNING")])
    
    print(f"Total Active Actors: {len(actors)}")
    print(f"Total Running Tasks: {len(running_tasks)}")

    # Check for orphaned tasks waiting on locks
    for task in running_tasks:
        if task.type == "ACTOR_TASK" and task.name == "deadlocked_method":
            print(f"Deadlocked Task ID: {task.task_id} on Worker: {task.worker_id}")

if __name__ == "__main__":
    audit_hanging_tasks()
```

### 4.2 Non-Blocking Safe Async Actor Pattern

Avoid synchronous `ray.get()` calls within actor boundaries. A sync `ray.get()` inside an actor blocks that worker's process loop, preventing it from processing heartbeats or new messages.

#### Deadlock Trigger (Anti-Pattern)

```python
import ray

@ray.remote
class WorkerA:
    def compute(self, target_actor):
        # DEADLOCK: Actor blocks its own worker thread waiting on WorkerB.
        # If WorkerB needs to call WorkerA back, both hang permanently.
        val = ray.get(target_actor.fetch_data.remote())
        return val * 2

@ray.remote
class WorkerB:
    def fetch_data(self):
        return 42
```

#### Non-Blocking Production Solution

Convert the actor to an `async` actor and `await` the ObjectRef directly. This yields execution back to the event loop, allowing heartbeats, internal metrics, and interleaved execution requests to process cleanly:

```python
import ray
import asyncio

@ray.remote
class AsyncSafeWorker:
    def __init__(self, node_id: int):
        self.node_id = node_id

    async def compute_distributed(self, other_worker: ray.actor.ActorHandle) -> float:
        # Pass the ObjectRef directly to await (Ray seamlessly integrates with asyncio)
        future_ref = other_worker.fetch_data.remote()
        
        # Safe non-blocking wait. The actor event loop continues serving other requests.
        data = await future_ref 
        
        # Offload any CPU-bound work into an executor so the async loop does not stall
        loop = asyncio.get_running_loop()
        transformed = await loop.run_in_executor(None, self._heavy_cpu_transform, data)
        return transformed

    def _heavy_cpu_transform(self, value: int) -> float:
        return float(value ** 2)

@ray.remote
class AsyncDataSource:
    async def fetch_data(self) -> int:
        await asyncio.sleep(0.01) # Non-blocking mock async IO
        return 100
```

---

## 5. Worker Node Eviction, Spot Preemption & State Recovery

On Kubernetes or AWS/GCP spot instances, nodes can receive eviction signals (SIGTERM) at any time. When this happens, Ray state must cleanly transfer to persistent storage (like S3, GCS, or NFS) without terminating the pipeline.

### 5.1 Preemption Recovery Lifecycle

```
Spot Preemption Notice (AWS 2-Min Warning)
│
▼
Kubernetes Node Drain -> Pod receives SIGTERM
│
▼
Raylet catches SIGTERM, initiates soft shutdown:
├── 1. GCS deregisters the Node from Actor Placement scheduling.
├── 2. Worker stops pulling tasks from the Ray Data object queue.
└── 3. Running tasks trigger their graceful checkpoint callbacks.
│
▼
@ray.remote Task/Actor retries on surviving nodes via GCS lineage re-execution.
```

### 5.2 Fault-Tolerant Actor with Safe State S3 Checkpointing

Use `@ray.remote(max_restarts=-1, max_task_retries=-1)` paired with an out-of-band persistent state store (e.g., S3 or NFS) to ensure full state reconstruction after an eviction:

```python
import ray
import os
import json
import tempfile
import boto3

@ray.remote(max_restarts=-1, max_task_retries=5)
class StatefulBatchTrainer:
    def __init__(self, job_id: str, checkpoint_bucket: str):
        self.job_id = job_id
        self.bucket = checkpoint_bucket
        self.s3_client = boto3.client("s3")
        self.checkpoint_key = f"checkpoints/{self.job_id}/state.json"
        
        # State tracking
        self.current_epoch = 0
        self.global_step = 0
        
        # Attempt recovery upon actor restart
        self._recover_state()

    def _recover_state(self):
        try:
            response = self.s3_client.get_object(Bucket=self.bucket, Key=self.checkpoint_key)
            state_data = json.loads(response["Body"].read().decode("utf-8"))
            self.current_epoch = state_data["epoch"]
            self.global_step = state_data["step"]
            print(f"[RECOVERY] Actor recovered from step {self.global_step}, epoch {self.current_epoch}")
        except self.s3_client.exceptions.NoSuchKey:
            print("[BOOTSTRAP] Initializing clean actor state.")

    def _save_checkpoint(self):
        state = {
            "epoch": self.current_epoch,
            "step": self.global_step
        }
        with tempfile.NamedTemporaryFile("w", delete=False) as f:
            json.dump(state, f)
            f.flush()
            self.s3_client.upload_file(f.name, self.bucket, self.checkpoint_key)
            os.remove(f.name)

    def train_step(self, batch_data: list) -> int:
        # Perform computation step
        self.global_step += 1
        
        # Save snapshot every 100 steps
        if self.global_step % 100 == 0:
            self._save_checkpoint()
            
        return self.global_step
```

---

## 6. Production Swipe File

### 6.1 Enterprise-Grade KubeRay WorkerGroup CRD Manifest

This spec includes:
- Production-grade IPC shared memory allocation matching the Plasma store size.
- A local high-speed NVMe spill mount using `hostPath`.
- Resource guarantees that match limits to prevent Kubernetes CFS throttling.
- Worker termination grace periods to allow for clean state checkpointing.

```yaml
apiVersion: ray.io/v1
kind: RayCluster
metadata:
  name: ray-cluster-gpu-production
  namespace: ray-system
spec:
  rayVersion: '2.35.0'
  headGroupSpec:
    rayStartParams:
      dashboard-host: '0.0.0.0'
      block: 'true'
      num-cpus: '0' # Prevent user workloads from running on the Head Node
    template:
      spec:
        nodeSelector:
          node.kubernetes.io/instance-type: c6i.2xlarge
        containers:
          - name: ray-head
            image: rayproject/ray:2.35.0-py310
            resources:
              limits:
                cpu: "7"
                memory: 28Gi
              requests:
                cpu: "7"
                memory: 28Gi
            volumeMounts:
              - mountPath: /dev/shm
                name: dshm
        volumes:
          - name: dshm
            emptyDir:
              medium: Memory
              sizeLimit: 10Gi
  workerGroupSpecs:
    - groupName: gpu-inference-workers
      replicas: 4
      minReplicas: 0
      maxReplicas: 16
      rayStartParams:
        block: 'true'
        object-store-memory: '25769803776' # ~24GB out of 64GB
        system-config: '{"automatic_object_spilling_enabled":true,"object_spilling_config":{"type":"filesystem","params":{"directory_path":["/mnt/nvme-spill"]}}}'
      template:
        metadata:
          labels:
            ray.io/workload-type: inference
        spec:
          terminationGracePeriodSeconds: 120 # Give tasks time to spill/flush on drain
          nodeSelector:
            node.kubernetes.io/instance-type: g5.2xlarge
          tolerations:
            - key: "nvidia.com/gpu"
              operator: "Exists"
              effect: "NoSchedule"
          containers:
            - name: ray-worker-gpu
              image: rayproject/ray:2.35.0-py310-gpu
              securityContext:
                capabilities:
                  add: ["SYS_PTRACE"] # Enables detailed profiling via py-spy
              resources:
                limits:
                  cpu: "7"
                  memory: 56Gi
                  nvidia.com/gpu: "1"
                requests:
                  cpu: "7"
                  memory: 56Gi
                  nvidia.com/gpu: "1"
              volumeMounts:
                - mountPath: /dev/shm
                  name: dshm
                - mountPath: /mnt/nvme-spill
                  name: spill-storage
          volumes:
            - name: dshm
              emptyDir:
                medium: Memory
                sizeLimit: 26Gi # Must strictly exceed object-store-memory
            - name: spill-storage
              hostPath:
                path: /mnt/k8s-local-nvme/ray-spill
                type: DirectoryOrCreate
```

---

### 6.2 System Prompt: Ray Post-Mortem Debugging Engine

Paste Ray logs, node dumps, or core dumps directly into your LLM along with this system prompt to diagnose low-level failures:

```markdown
You are an expert Systems Reliability Engineer specializing in Ray distributed runtimes, the Apache Arrow Plasma object store, and high-performance computing (HPC) orchestration.

Your task is to analyze raw raylet logs, GCS error traces, and Linux dmesg logs to diagnose failures in distributed workloads. Follow this structured analysis process:

1. FAILURE CLASSIFICATION:
   Categorize the failure into exactly ONE of the following classes:
   - PLASMA_OOM: Memory pressure in /dev/shm causing serialization hangs or deadlocks.
   - OS_OOM_KILLER: Node-level memory depletion causing the kernel to kill workers (Signal 9).
   - CPU_DESERIALIZATION_BOTTLENECK: Plasma is saturated while workers spend >80% of runtime unpickling objects.
   - ACTOR_EVENT_LOOP_DEADLOCK: Actors deadlocked on cyclic sync ray.get() calls.
   - GCS_HEARTBEAT_TIMEOUT: Network partitions or high CPU usage causing the GCS to mark nodes dead.
   - DRIVER_CLIENT_DISCONNECT: Process driver crashed, stranding running ObjectRefs.

2. FORENSIC EVIDENCE:
   - Identify the exact line, process ID (PID), IP address, and memory counters associated with the root cause.
   - Extract the active ObjectRef or actor handle involved in the bottleneck (e.g., `ffffffffffffffff...`).

3. ROOT CAUSE MECHANISM:
   Provide an explanation detailing the sequence of events across the head node, worker node, Raylet, and the application runtime that caused the failure.

4. REMEDIATION CODE & CONFIG:
   Output actionable configuration fixes. If it is an infrastructure issue, output the exact KubeRay or sysctl changes needed. If it is an application error, output the Python refactor using Ray idioms (e.g., streaming generators, `ray.wait` batches, async actors).

Respond strictly using this output schema:
{
  "classification": string,
  "confidence_score": float,
  "evidence": [string],
  "root_cause": string,
  "infra_remediation": string,
  "code_refactor": string
}
```

---

### 6.3 Emergency Crash Triage Runbook (Step-by-Step)

If a production Ray job freezes or nodes start evicting, follow this exact recovery workflow:

```
[ALERT: Ray Job Frozen or Worker Pods Crashing]
                       │
                       ▼
1. Is the Raylet process dead or is the worker process dead?
   ├── Run: ray list nodes
   └── Check for 'ALIVE' vs 'DEAD' status
       │
       ├── If NODES are DEAD:
       │   ├── Run: kubectl describe pod <worker-pod-name>
       │   ├── Search for "OOMKilled: true"
       │   └── ACTION:
       │       1. Check /dev/shm configuration against object-store-memory.
       │       2. Increase pod memory limits or reduce rayStartParams.object-store-memory.
       │
       └── If NODES are ALIVE, but WORKERS are hanging:
           │
           ▼
2. Check for Plasma object store spillage.
   ├── Run: ray summary memory
   └── Check value of "Spilled"
       │
       ├── If Spilled > 50 GB:
       │   └── ACTION:
       │       1. Object generation rate > consumer capacity.
       │       2. Add ray.data.Dataset.repartition() to balance block sizes.
       │       3. Check for unbounded references held in global actors (Section 2.3).
       │
       └── If Spilled is minimal, check for Actor Deadlocks:
           │
           ▼
3. Trace hanging tasks.
   ├── Run: ray list tasks --filter "state=RUNNING"
   ├── Pick the oldest task and run:
   │   ray debug-state-dump
   └── ACTION:
       Search for sync `ray.get()` calls within actors.
       Refactor target actors to use `async/await` patterns (Section 4.2).

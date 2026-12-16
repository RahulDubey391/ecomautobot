---
title: Scaling Distributed LLM Inference with Ray: Memory & Topology Patterns
published: true
tags: python, machinelearning, ai, dataengineering
---

Moving deep learning workloads from single-instance setups to distributed clusters often exposes brittle failure points. When running high-throughput LLM batch inference or massive preprocessing pipelines, naive multiprocessing strategies quickly collapse under serialization overhead, out-of-memory (OOM) worker evictions, and unpredictable node-level scheduling.

Ray solves this by decoupling state management from compute dispatch using a distributed object layer and a two-tier scheduler. Let's explore how the Ray runtime operates under the hood and look at architectural patterns to stabilize production workloads.

---

### ⚡ 1. Understanding Ray's Execution Topology & Object Store

At the cluster's core sits the **Global Control Store (GCS)** on the head node, managing cluster metadata, actor addresses, placement groups, and heartbeats. On each worker node, a lightweight daemon called the **Raylet** handles local scheduling and manages the **Plasma Object Store** in shared memory (`/dev/shm`).

```text
+----------------------------------------------------------------------------------+
|                               HEAD NODE (GCS)                                    |
|  +----------------------------------------------------------------------------+  |
|  | Global Control Store (GCS): Actor table, Object metadata, Heartbeats       |  |
|  +----------------------------------------------------------------------------+  |
+----------------------------------------------------------------------------------+
          |                                                       |
          v RPC / Task Lease                                      v Heartbeats / Leases
+------------------------------------+  +------------------------------------+
|            WORKER NODE A           |  |            WORKER NODE B           |
| +--------------------------------+ |  | +--------------------------------+ |
| | Raylet: Scheduler & Plasma shm | |  | | Raylet: Scheduler & Plasma shm | |
| +--------------------------------+ |  | +--------------------------------+ |
|        |                  |        |  |        |                  |        |
|        v                  v        |  |        v                  v        |
|   Worker (Task)    Worker (Actor)  |  |   Worker (Task)    Worker (Actor)  |
+------------------------------------+  +------------------------------------+
```

When tasks return NumPy arrays or PyTorch tensors, Ray writes them directly to Plasma memory using Apache Arrow. Downstream workers on the same node read this data via zero-copy deserialization, bypassing Python's Global Interpreter Lock (GIL) and eliminating IPC memory duplication.

---

### 🛠️ 2. Stateful Batch Inference with Actor Pools

For LLM batch scoring, instantiating model weights per task introduces crippling initialization latency. Instead, combine stateful actors with Ray Data's actor pool execution model to pin models in GPU VRAM while streaming data:

```python
import ray
from typing import Dict
import numpy as np

@ray.remote(num_gpus=1)
class BatchPredictor:
    def __init__(self, model_id: str):
        import torch
        from transformers import AutoModelForCausalLM, AutoTokenizer
        
        self.device = "cuda" if torch.cuda.is_available() else "cpu"
        self.tokenizer = AutoTokenizer.from_pretrained(model_id)
        self.model = AutoModelForCausalLM.from_pretrained(
            model_id, torch_dtype=torch.float16
        ).to(self.device)

    def __call__(self, batch: Dict[str, np.ndarray]) -> Dict[str, list]:
        prompts = batch["text"].tolist()
        inputs = self.tokenizer(prompts, return_tensors="pt", padding=True).to(self.device)
        outputs = self.model.generate(**inputs, max_new_tokens=64)
        predictions = self.tokenizer.batch_decode(outputs, skip_special_tokens=True)
        return {"predictions": predictions}

# Streaming batch execution using Ray Data
ds = ray.data.read_parquet("s3://ml-data-lake/raw-inputs/")
predictions = ds.map_batches(
    BatchPredictor,
    fn_constructor_args=("meta-llama/Llama-2-7b-hf",),
    compute=ray.data.ActorPoolStrategy(min_size=2, max_size=8),
    batch_size=32
)
predictions.write_parquet("s3://ml-data-lake/predictions/")
```

This pattern retains model weights across batch invocations, applies backpressure through streaming batch readers, and guarantees bounded memory consumption.

---

### 📌 3. Avoiding Plasma Eviction Traps

To prevent tasks from triggering disk spills or worker evictions, apply these production cluster guardrails:

* **Set Explicit Object Spilling Protocols:** Configure JSON-based spill storage targeting fast local NVMe mounts before remote object storage.
* **Avoid Passing Large Payloads as Task Arguments:** Passing a 2GB tensor directly into `task.remote(large_tensor)` serializes the payload inline into the Raylet task description. Always use `ray.put(large_tensor)` first and pass the `ObjectRef` instead.
* **Strict Memory Limits on Raylets:** Set `--object-store-memory` explicitly during `ray start`. On a 64GB RAM node, allocate ~30% (around 20GB) to the Plasma store, leaving adequate headroom for worker heap space and system buffers.

---

### 🚀 Production Ray Blueprint

Distributed scheduling is critical when running multi-GPU fine-tuning, Ray Serve microservices, and continuous ETL pipelines in enterprise Kubernetes environments.

👉 If you want complete production-grade templates, cluster configuration files, and zero-downtime Ray Serve architectures, explore the **[Production Ray Distributed AI & Batch Data Engine](https://pallavipanda.gumroad.com/l/ray-distributed-ai-data-engine)** playbook.
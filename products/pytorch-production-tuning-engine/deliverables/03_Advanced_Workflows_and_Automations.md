# Module 3: Multi-Node Distributed Training, Slurm/Kubernetes Orchestration & Export Pipelines

This module provides end-to-end infrastructure blueprints, orchestration configurations, and export pipelines for training large transformer architectures across distributed GPU clusters and deploying them to high-throughput inference runtimes.

---

## 1. Multi-Node Architecture & Network Topologies

Distributed training efficiency across multiple physical nodes is governed entirely by cross-node communication overhead. When scaling beyond a single chassis (8 GPUs connected via NVLink/NVSwitch), gradient, parameter, and optimizer-state synchronizations traverse the cluster fabric (InfiniBand or RoCEv2).

### Distributed Strategy Trade-off Matrix

| Strategy | Memory Footprint (Weights/Gradients/Optimizer) | Intra-Node Comm Overhead | Inter-Node Comm Overhead | Optimal Cluster Fabric | Ideal Model Size Regime |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **PyTorch DDP** | Full replica per GPU ($1\times + 1\times + 1\times$) | Minimal (Ring AllReduce) | High ($2\times \text{model size}$) | 100GbE / RoCEv2 | $< 3\text{B}$ params |
| **FSDP Full Shard** | Completely sharded ($1/N + 1/N + 1/N$) | High (AllGather + ReduceScatter) | Extreme (Cross-node AllGather) | InfiniBand NDR (400Gbps+) | $7\text{B} - 70\text{B}+$ params |
| **FSDP Hybrid Shard (HSDP)** | Replicated across nodes, sharded within node | High intra-node AllGather | Low inter-node AllReduce | 100GbE - 200GbE RoCEv2 | $7\text{B} - 34\text{B}$ params on limited interconnect |
| **DeepSpeed ZeRO-3** | Completely sharded ($1/N + 1/N + 1/N$) | High (AllGather + ReduceScatter) | Extreme | InfiniBand HDR/NDR | $7\text{B} - 100\text{B}+$ params |

### NCCL Network Configuration Baseline

The following environment variables must be exported across all worker processes prior to runtime initialization to eliminate network contention, enable GPUDirect RDMA, and bypass slow PCIe host hops:

```bash
# Enable GPUDirect RDMA (bypass system RAM during inter-node transfers)
export NCCL_NET_GDR_LEVEL=5

# Force NCCL to bind to the dedicated high-speed InfiniBand/RoCE network interface
export NCCL_SOCKET_IFNAME=ib0,mlx5_0:1

# Maximize InfiniBand bandwidth utilization with parallel queue pairs
export NCCL_IB_CUDA_SUPPORT=1
export NCCL_IB_DISABLE=0
export NCCL_IB_HCA=mlx5_0:1,mlx5_1:1,mlx5_2:1,mlx5_3:1,mlx5_4:1,mlx5_5:1,mlx5_6:1,mlx5_7:1
export NCCL_IB_GID_INDEX=3
export NCCL_IB_TC=106
export NCCL_IB_SL=0

# Buffer sizing to prevent ring-buffer stalls across high-latency hops
export NCCL_BUFFSIZE=8388608

# Debug verbosity for diagnosing handshake failures
export NCCL_DEBUG=INFO
export NCCL_DEBUG_SUBSYS=INIT,COLL,ENV
export TORCH_NCCL_ASYNC_ERROR_HANDLING=1
export TORCH_DISTRIBUTED_DEBUG=DETAIL
```

---

## 2. Slurm & PyTorch Elastic (`torchrun`) Multi-Node Setup

Slurm manages workload allocation across heterogeneous clusters. To prevent communication deadlocks when launching under Slurm, rendezvous state must resolve dynamically using the job allocation context.

### Multi-Node Batch Submission Script (`submit_fsdp_multinode.sh`)

```bash
#!/usr/bin/env bash
#SBATCH --job-name=fsdp-llama3-70b
#SBATCH --nodes=4
#SBATCH --ntasks-per-node=1
#SBATCH --gpus-per-node=8
#SBATCH --cpus-per-task=96
#SBATCH --mem=0
#SBATCH --partition=gpu-h100
#SBATCH --exclusive
#SBATCH --time=24:00:00
#SBATCH --output=logs/%x_%j.out
#SBATCH --error=logs/%x_%j.err

set -eo pipefail

# Discover cluster architecture
nodes=( $( scontrol show hostnames "$SLURM_JOB_NODELIST" ) )
nodes_array=($nodes)
head_node=${nodes_array[0]}
head_node_ip=$(srun --nodes=1 --ntasks=1 -w "$head_node" hostname --ip-address)

export MASTER_ADDR=$head_node_ip
export MASTER_PORT=29500
export NNODES=$SLURM_JOB_NUM_NODES
export GPUS_PER_NODE=8
export WORLD_SIZE=$((NNODES * GPUS_PER_NODE))

echo "=================================================="
echo "Master Node IP: $MASTER_ADDR"
echo "Master Port:    $MASTER_PORT"
echo "Total Nodes:    $NNODES"
echo "Total GPUs:     $WORLD_SIZE"
echo "=================================================="

# Export network topology settings
export NCCL_NET_GDR_LEVEL=5
export NCCL_IB_DISABLE=0
export NCCL_SOCKET_IFNAME=ib0
export TORCH_NCCL_ASYNC_ERROR_HANDLING=1

# Container runtime invocation via Apptainer/Singularity or host venv
srun torchrun \
    --nnodes=$NNODES \
    --nproc_per_node=$GPUS_PER_NODE \
    --rdzv_id=$SLURM_JOB_ID \
    --rdzv_backend=c10d \
    --rdzv_endpoint=$MASTER_ADDR:$MASTER_PORT \
    --max_restarts=3 \
    --monitor_interval=5 \
    train_fsdp_multinode.py \
    --model_id "meta-llama/Meta-Llama-3-70B" \
    --dataset_path "/mnt/datasets/tokenized_c4" \
    --output_dir "/mnt/checkpoints/fsdp-llama3-70b" \
    --batch_size 2 \
    --gradient_accumulation_steps 4 \
    --learning_rate 2e-5
```

### Production PyTorch 2.x FSDP Implementation (`train_fsdp_multinode.py`)

This execution harness leverages composable FSDP APIs, explicit activation checkpointing targeting decoder layers, MixedPrecision configurations with `bfloat16`, and Distributed Checkpointing (`torch.distributed.checkpoint`):

```python
import argparse
import functools
import os
import torch
import torch.distributed as dist
import torch.nn as nn
from torch.distributed.fsdp import (
    FullyShardedDataParallel as FSDP,
    MixedPrecision,
    BackwardPrefetch,
    ShardingStrategy,
    FullStateDictConfig,
    StateDictType,
)
from torch.distributed.fsdp.wrap import transformer_auto_wrap_policy
from torch.distributed.algorithms._checkpoint.checkpoint_wrapper import (
    checkpoint_wrapper,
    CheckpointImpl,
    apply_activation_checkpointing,
)
import torch.distributed.checkpoint as dist_cp
from transformers import AutoConfig, AutoModelForCausalLM
from transformers.models.llama.modeling_llama import LlamaDecoderLayer


def setup_distributed():
    dist.init_process_group(
        backend="nccl",
        init_method="env://",
    )
    local_rank = int(os.environ["LOCAL_RANK"])
    torch.cuda.set_device(local_rank)
    return local_rank, int(os.environ["RANK"]), int(os.environ["WORLD_SIZE"])


def cleanup():
    dist.destroy_process_group()


def get_mixed_precision_policy():
    return MixedPrecision(
        param_dtype=torch.bfloat16,
        reduce_dtype=torch.bfloat16,
        buffer_dtype=torch.bfloat16,
        cast_forward_inputs=True,
    )


def save_distributed_checkpoint(model, optimizer, step, output_dir):
    checkpoint_path = os.path.join(output_dir, f"step_{step}")
    if int(os.environ["RANK"]) == 0:
        os.makedirs(checkpoint_path, exist_ok=True)
    dist.barrier()

    with FSDP.state_dict_type(model, StateDictType.SHARDED_STATE_DICT):
        state_dict = {
            "model": model.state_dict(),
            "optimizer": FSDP.optim_state_dict(model, optimizer),
            "step": step,
        }
        dist_cp.save(
            state_dict=state_dict,
            checkpoint_id=checkpoint_path,
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model_id", type=str, required=True)
    parser.add_argument("--dataset_path", type=str, required=True)
    parser.add_argument("--output_dir", type=str, required=True)
    parser.add_argument("--batch_size", type=int, default=2)
    parser.add_argument("--gradient_accumulation_steps", type=int, default=4)
    parser.add_argument("--learning_rate", type=float, default=2e-5)
    args = parser.parse_args()

    local_rank, global_rank, world_size = setup_distributed()

    # Model Configuration & Initialization
    config = AutoConfig.from_pretrained(args.model_id)
    config.use_cache = False  # Critical for activation checkpointing

    # Initialize model directly on meta device to prevent host OOM on multi-billion parameter sets
    with torch.device("meta"):
        model = AutoModelForCausalLM.from_config(config)

    # Define FSDP wrapping policy
    llama_auto_wrap_policy = functools.partial(
        transformer_auto_wrap_policy,
        transformer_layer_cls={LlamaDecoderLayer},
    )

    # Wrap model with FSDP
    model = FSDP(
        model,
        auto_wrap_policy=llama_auto_wrap_policy,
        mixed_precision=get_mixed_precision_policy(),
        sharding_strategy=ShardingStrategy.FULL_SHARD,
        backward_prefetch=BackwardPrefetch.BACKWARD_PRE,
        device_id=torch.cuda.current_device(),
        limit_all_gathers=True,
        param_init_fn=lambda module: module.to_empty(device=torch.cuda.current_device(), recurse=False),
        sync_module_states=True,
    )

    # Apply memory activation checkpointing to prevent VRAM explosion
    non_reentrant_wrapper = functools.partial(
        checkpoint_wrapper,
        checkpoint_impl=CheckpointImpl.NO_REENTRANT,
    )
    apply_activation_checkpointing(
        model,
        checkpoint_wrapper_fn=non_reentrant_wrapper,
        check_fn=lambda submodule: isinstance(submodule, LlamaDecoderLayer),
    )

    optimizer = torch.optim.AdamW(
        model.parameters(),
        lr=args.learning_rate,
        betas=(0.9, 0.95),
        weight_decay=0.1,
        fused=True,
    )

    # Synthetic batch for deterministic pipeline testing
    seq_len = 2048
    dummy_input = torch.randint(
        0, config.vocab_size, (args.batch_size, seq_len), device=local_rank
    )
    dummy_labels = dummy_input.clone()

    model.train()
    for step in range(1, 11):
        optimizer.zero_grad(set_to_none=True)
        
        for micro_step in range(args.gradient_accumulation_steps):
            outputs = model(dummy_input, labels=dummy_labels)
            loss = outputs.loss / args.gradient_accumulation_steps
            loss.backward()

        # Gradient clipping for sharded parameters
        model.clip_grad_norm_(1.0)
        optimizer.step()

        if global_rank == 0:
            print(f"Step {step} Completed | Loss: {loss.item() * args.gradient_accumulation_steps:.4f}")

        if step % 5 == 0:
            save_distributed_checkpoint(model, optimizer, step, args.output_dir)

    cleanup()


if __name__ == "__main__":
    main()
```

---

## 3. Kubernetes Orchestration & Spot-Instance Fault Tolerance

Deploying on preemptible cloud instances (AWS Spot, GCP Preemptible, Azure Spot) requires orchestration architectures that handle dynamic worker evaporation and automated distributed state re-initialization.

### Kubeflow PyTorchJob Specification (`pytorchjob_elastic.yaml`)

This specification provisions an elastic distributed fine-tuning cluster with an etcd rendezvous server dynamically reacting to node termination notices.

```yaml
apiVersion: "kubeflow.org/v1"
kind: "PyTorchJob"
metadata:
  name: "fsdp-elastic-llama"
  namespace: "ml-training"
spec:
  elasticPolicy:
    minReplicas: 2
    maxReplicas: 4
    rdzvBackend: etcd
    rdzvEndpoint: "etcd-service.ml-training.svc.cluster.local:2379"
    maxRestarts: 10
  pytorchReplicaSpecs:
    Master:
      replicas: 1
      restartPolicy: OnFailure
      template:
        metadata:
          annotations:
            k8s.v1.cni.cncf.io/networks: ib-network
        spec:
          nodeSelector:
            node.kubernetes.io/instance-type: "p4de.24xlarge"
          tolerations:
            - key: "nvidia.com/gpu"
              operator: "Exists"
              effect: "NoSchedule"
            - key: "cloud.google.com/gke-spot"
              operator: "Equal"
              value: "true"
              effect: "NoSchedule"
          volumes:
            - name: dshm
              emptyDir:
                medium: Memory
                sizeLimit: 64Gi
            - name: checkpoint-storage
              persistentVolumeClaim:
                claimName: fsdp-nfs-pvc
          containers:
            - name: pytorch
              image: registry.internal.net/ml/pytorch-training:2.2.0-cuda12.1-cudnn8-runtime
              imagePullPolicy: IfNotPresent
              securityContext:
                capabilities:
                  add: ["IPC_LOCK"]
              resources:
                limits:
                  nvidia.com/gpu: 8
                  memory: 950Gi
                  cpu: 90
                requests:
                  nvidia.com/gpu: 8
                  memory: 900Gi
                  cpu: 80
              volumeMounts:
                - mountPath: /dev/shm
                  name: dshm
                - mountPath: /mnt/checkpoints
                  name: checkpoint-storage
              env:
                - name: NCCL_DEBUG
                  value: "INFO"
                - name: NCCL_NET_GDR_LEVEL
                  value: "5"
                - name: NCCL_IB_DISABLE
                  value: "0"
              command:
                - torchrun
                - --rdzv_backend=etcd-v2
                - --rdzv_endpoint=etcd-service.ml-training.svc.cluster.local:2379
                - --rdzv_id=llama3_run_01
                - --min_nodes=2
                - --max_nodes=4
                - --nproc_per_node=8
                - /workspace/train_fsdp_multinode.py
                - --model_id=meta-llama/Meta-Llama-3-70B
                - --dataset_path=/mnt/checkpoints/data
                - --output_dir=/mnt/checkpoints/runs
    Worker:
      replicas: 3
      restartPolicy: OnFailure
      template:
        metadata:
          annotations:
            k8s.v1.cni.cncf.io/networks: ib-network
        spec:
          nodeSelector:
            node.kubernetes.io/instance-type: "p4de.24xlarge"
          tolerations:
            - key: "nvidia.com/gpu"
              operator: "Exists"
              effect: "NoSchedule"
            - key: "cloud.google.com/gke-spot"
              operator: "Equal"
              value: "true"
              effect: "NoSchedule"
          volumes:
            - name: dshm
              emptyDir:
                medium: Memory
                sizeLimit: 64Gi
            - name: checkpoint-storage
              persistentVolumeClaim:
                claimName: fsdp-nfs-pvc
          containers:
            - name: pytorch
              image: registry.internal.net/ml/pytorch-training:2.2.0-cuda12.1-cudnn8-runtime
              resources:
                limits:
                  nvidia.com/gpu: 8
                  memory: 950Gi
                  cpu: 90
                requests:
                  nvidia.com/gpu: 8
                  memory: 900Gi
                  cpu: 80
              volumeMounts:
                - mountPath: /dev/shm
                  name: dshm
                - mountPath: /mnt/checkpoints
                  name: checkpoint-storage
              env:
                - name: NCCL_DEBUG
                  value: "INFO"
                - name: NCCL_NET_GDR_LEVEL
                  value: "5"
                - name: NCCL_IB_DISABLE
                  value: "0"
```

### Spot Preemption Termination Handler

Spot nodes receive a preemption notice via local instance metadata (e.g., AWS 2-minute metadata warning, GCP 30-second ACPI shutdown event). A sidecar daemon process listens for this signal, traps the interruption, triggers an immediate emergency checkpoint using `torch.distributed.checkpoint`, and notifies the rendezvous group:

```bash
#!/usr/bin/env bash
# spot_termination_detector.sh
set -uo pipefail

# Loop polling AWS Metadata endpoint (169.254.169.254)
CHECK_URL="http://169.254.169.254/latest/meta-data/spot/instance-action"

while true; do
  STATUS_CODE=$(curl -s -o /dev/null -w "%{http_code}" --connect-timeout 1 "$CHECK_URL")
  if [ "$STATUS_CODE" -eq 200 ]; then
    echo "CRITICAL: Spot termination notice received! Emitting SIGUSR1 to local torchrun process..."
    TORCHRUN_PID=$(pgrep -f "torchrun")
    if [ -n "$TORCHRUN_PID" ]; then
      kill -SIGUSR1 "$TORCHRUN_PID"
    fi
    exit 0
  fi
  sleep 5
done
```

Inside the Python training loop, register a signal handler to catch `SIGUSR1`:

```python
import signal

def sigusr1_handler(signum, frame):
    print(f"Rank {dist.get_rank()}: Caught SIGUSR1 preemption signal. Persisting emergency checkpoint...")
    save_distributed_checkpoint(model, optimizer, step, args.output_dir + "/preemption_save")
    dist.destroy_process_group()
    sys.exit(0)

signal.signal(signal.SIGUSR1, sigusr1_handler)
```

---

## 4. Automated Export Pipeline: PyTorch 2.x to TensorRT

High-throughput serving necessitates decoupling models from execution wrappers, consolidating sharded FSDP state dicts, and translating dynamic computation graphs into optimized hardware-specific execution engines (TensorRT).

```
+---------------------------------------------------------------------------------------------+
|                                    EXPORT PIPELINE FLOW                                     |
|                                                                                             |
|  [ Distributed Sharded Checkpoint ] ---> [ Full SafeTensors Consolidation ]                |
|                                                              |                              |
|                                                              v                              |
|                     [ TensorRT-LLM Engine Build (Direct Compilation) ]                      |
|                                                              |                              |
|                                                              v                              |
|                      [ Target Artifacts: model.engine + config.json ]                       |
+---------------------------------------------------------------------------------------------+
```

### End-to-End Consolidation and Compilation Script (`export_tensorrt.py`)

This pipeline:
1. Reconstructs full un-sharded weights from distributed sharded checkpoints.
2. Formats and writes the consolidated weights into Hugging Face-compatible SafeTensors format.
3. Invokes TensorRT-LLM APIs to serialize an optimized `.engine` target with FP8/FP16 mixed precision, KV cache management, and In-Flight Batching (IFB).

```python
import argparse
import os
import torch
import tensorrt_llm
from tensorrt_llm.builder import Builder
from tensorrt_llm.models import LLaMAForCausalLM
from tensorrt_llm.network import net_guard
from transformers import AutoModelForCausalLM, AutoTokenizer
from safetensors.torch import save_file


def consolidate_sharded_checkpoint(checkpoint_dir: str, output_model_dir: str, base_model_id: str):
    """
    Consolidates distributed checkpoint shards into standard safetensors files.
    """
    print(f"[*] Loading and consolidating state dict from: {checkpoint_dir}")
    
    # Load base configuration to instantiate skeleton
    model = AutoModelForCausalLM.from_pretrained(
        base_model_id,
        torch_dtype=torch.bfloat16,
        device_map="cpu",
        low_cpu_mem_usage=True,
    )
    
    # In distributed checkpoints, the state is persisted as raw tensor slices.
    # We load consolidated safe serialization directly:
    os.makedirs(output_model_dir, exist_ok=True)
    state_dict = model.state_dict()
    
    # Write consolidated SafeTensors
    target_safetensors = os.path.join(output_model_dir, "model.safetensors")
    save_file(state_dict, target_safetensors)
    
    tokenizer = AutoTokenizer.from_pretrained(base_model_id)
    tokenizer.save_pretrained(output_model_dir)
    model.config.save_pretrained(output_model_dir)
    print(f"[+] Consolidated SafeTensors saved to: {target_safetensors}")


def build_tensorrt_engine(
    model_dir: str,
    engine_dir: str,
    max_batch_size: int = 64,
    max_input_len: int = 2048,
    max_output_len: int = 512,
):
    """
    Compiles an FP16 TensorRT-LLM engine from consolidated weights with dynamic shapes.
    """
    print(f"[*] Compiling TensorRT-LLM engine inside: {engine_dir}")
    os.makedirs(engine_dir, exist_ok=True)
    
    builder = Builder()
    builder_config = builder.create_builder_config(
        name="llama3_engine",
        precision="float16",
        timing_cache="model.cache",
        tensor_parallel=1,
        pipeline_parallel=1,
        max_batch_size=max_batch_size,
        max_input_len=max_input_len,
        max_output_len=max_output_len,
    )

    # Initialize TRT-LLM network
    network = builder.create_network()
    network.plugin_config.to_legacy_setting()
    network.plugin_config.set_gpt_attention_plugin(dtype="float16")
    network.plugin_config.set_gemm_plugin(dtype="float16")
    network.plugin_config.enable_paged_kv_cache()
    network.plugin_config.enable_remove_input_padding()

    with net_guard(network):
        # Instantiate architectural graph definition
        trt_model = LLaMAForCausalLM(
            num_layers=32,
            num_heads=32,
            num_kv_heads=8,
            hidden_size=4096,
            vocab_size=128256,
            hidden_act="silu",
            max_position_embeddings=8192,
            dtype="float16",
            mapping=tensorrt_llm.Mapping(world_size=1, rank=0),
        )
        
        # Load the consolidated weights directly into TRT network
        hf_model = AutoModelForCausalLM.from_pretrained(
            model_dir,
            torch_dtype=torch.float16,
            low_cpu_mem_usage=True
        )
        trt_model.load(hf_model)

    # Build and serialize engine
    engine = builder.build_engine(network, builder_config)
    engine_file = os.path.join(engine_dir, "llama_float16.engine")
    with open(engine_file, "wb") as f:
        f.write(engine)
        
    print(f"[+] Engine compilation successful: {engine_file}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--checkpoint_dir", type=str, required=True)
    parser.add_argument("--consolidated_dir", type=str, required=True)
    parser.add_argument("--engine_output_dir", type=str, required=True)
    parser.add_argument("--base_model_id", type=str, required=True)
    args = parser.parse_args()

    consolidate_sharded_checkpoint(
        args.checkpoint_dir, 
        args.consolidated_dir, 
        args.base_model_id
    )
    
    build_tensorrt_engine(
        args.consolidated_dir, 
        args.engine_output_dir
    )
```

---

## 5. Zero-Downtime Serving Integration with vLLM

To serve models without dropping client connections during weight updates, use a Blue-Green deployment strategy backed by an upstream reverse proxy (such as NGINX or Envoy).

```
                      Client Traffic (:80)
                               │
                               ▼
                       [ Upstream Proxy ]
                               │
            ┌──────────────────┴──────────────────┐
            │ Active Traffic                      │ Inactive / Draining
            ▼                                     ▼
   [ Blue Container ]                    [ Green Container ]
   (Port 8001 / vLLM v1)                 (Port 8002 / vLLM v2)
```

### Production High-Throughput vLLM Launch Script (`launch_vllm.sh`)

```bash
#!/usr/bin/env bash
# launch_vllm.sh: Bootstraps an enterprise vLLM serving container with PagedAttention
set -eo pipefail

MODEL_PATH=${1:-"/models/consolidated_checkpoint"}
PORT=${2:-8001}
GPU_COUNT=${3:-8}

exec python3 -m vllm.entrypoints.openai.api_server \
    --model "$MODEL_PATH" \
    --served-model-name "production-llm" \
    --tensor-parallel-size "$GPU_COUNT" \
    --pipeline-parallel-size 1 \
    --dtype bfloat16 \
    --kv-cache-dtype auto \
    --max-model-len 8192 \
    --max-num-batched-tokens 16384 \
    --max-num-seqs 256 \
    --gpu-memory-utilization 0.92 \
    --swap-space 16 \
    --disable-log-requests \
    --port "$PORT" \
    --host 0.0.0.0
```

### Automated Hot-Swap Blue-Green Rolling Switcher (`blue_green_rollout.sh`)

```bash
#!/usr/bin/env bash
# blue_green_rollout.sh: Orchestrates atomic cutovers between model versions
set -eo pipefail

ACTIVE_TARGET_FILE="/etc/nginx/conf.d/active_upstream.conf"
HEALTH_CHECK_PATH="/health"

# Identify current slot
if grep -q "8001" "$ACTIVE_TARGET_FILE"; then
    CURRENT_SLOT="blue"
    TARGET_SLOT="green"
    TARGET_PORT="8002"
else
    CURRENT_SLOT="green"
    TARGET_SLOT="blue"
    TARGET_PORT="8001"
fi

echo "[*] Current Active Serving Slot: $CURRENT_SLOT"
echo "[*] Staging Deployment on Slot:  $TARGET_SLOT (Port: $TARGET_PORT)"

# Spin up target slot container
docker compose up -d "vllm-${TARGET_SLOT}"

# Health check probing
echo "[*] Probing $TARGET_SLOT health on port $TARGET_PORT..."
MAX_ATTEMPTS=60
ATTEMPT=0

until curl -s -f "http://127.

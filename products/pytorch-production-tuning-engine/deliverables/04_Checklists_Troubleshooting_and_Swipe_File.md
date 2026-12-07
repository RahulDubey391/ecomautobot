# Module 4: CUDA OOM Diagnostics, Profiler Audits & High-Throughput Performance Cheatsheet

---

## 1. Exhaustive CUDA OOM Diagnostic Matrix & Decision Tree

CUDA Out of Memory (OOM) errors in PyTorch 2.x stem from one of five distinct memory allocations:
1. **Static Model Memory**: Parameters, persistent buffers, and frozen weights.
2. **Dynamic Activation Memory**: Intermediate tensors retained during the forward pass for gradient computation.
3. **Optimizer State Memory**: FP32 master weights, momentum, and variance tensors (e.g., AdamW consumes 8 bytes per parameter in FP32).
4. **Workspace / Ephemeral Memory**: Kernel workspace buffers allocated by cuBLAS, cuDNN, or FlashAttention during tensor operations.
5. **Memory Fragmentation**: Inability of the PyTorch caching allocator to find a contiguous block of virtual memory despite having sufficient free aggregate memory.

### 1.1 The Root Cause Diagnostic Matrix

| Error Signature / Symptom | Root Cause | Immediate Remediation | Permanent Architectural Fix |
| :--- | :--- | :--- | :--- |
| `CUDA out of memory. Tried to allocate X MiB (GPU Y; Z GiB total capacity; A GiB already allocated; B GiB free; C GiB reserved in total by PyTorch)` where `B` is large. | **Virtual Memory Fragmentation**. Small variable-length tensors broke contiguous blocks. | Set `export PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True` | Use fixed sequence length packing (`DataCollatorWithFlattening`) to prevent allocator churn. |
| OOM occurs strictly on Step 1, before loss computation finishes. | **Batch/Sequence Dimensions Exceed Activation Budget**. | Reduce micro-batch size by 50% and double gradient accumulation steps. | Enable FlashAttention-2 and full activation checkpointing (`checkpoint_wrapper`). |
| OOM occurs strictly during the backward pass (`loss.backward()`). | **Activation Memory Retention** or gradient accumulation buffer collision. | Apply activation checkpointing to transformer layers; verify non-retention of graph. | Set `gradient_accumulation_steps` properly; avoid retaining references to `loss` directly. |
| OOM occurs on Step 1 at `optimizer.step()`. | **Optimizer State Initialization**. AdamW instantiates two FP32 states per trainable parameter on step 1. | Offload optimizer states to CPU using FSDP CPU offload or DeepSpeed ZeRO-Offload. | Migrate optimizer to 8-bit AdamW (`bitsandbytes.optim.AdamW8bit`) to drop state footprint from 8 bytes/param to 2 bytes/param. |
| OOM occurs gradually over $N$ iterations (Memory Leak). | **Python Reference Retention** keeping computational graphs alive across iterations. | Locate `.append(loss)` or telemetry holding tensor references; replace with `.item()`. | Audit hooks and callbacks; explicitly run `del loss, outputs` and `gc.collect()` at iteration boundaries. |
| `CUDA error: out of memory` thrown from inside NCCL collectives (`all_gather`, `reduce_scatter`). | **FSDP / DDP Ring Buffer Overflow**. Communication buffers overlap with peak activation tensors. | Decrease `limit_all_gathers=True` in FSDP; lower `bucket_cap_mb` in DDP. | Set `export NCCL_BUFFSIZE=4194304` (4MB down from default 8MB/16MB if GPU memory headroom is critical). |

---

### 1.2 Automated CUDA Memory Snapshot Capture Recipe

Run this drop-in diagnostic context manager to intercept CUDA OOM events. It generates a comprehensive trace file compatible with the PyTorch Memory Visualizer (`https://pytorch.org/memory_viz`).

```python
import os
import sys
import torch
from contextlib import contextmanager
from typing import Generator

@contextmanager
def record_cuda_memory_on_oom(
    dump_path: str = "oom_memory_snapshot.pickle",
    trace_alloc_history: bool = True,
    max_entries: int = 100000
) -> Generator[None, None, None]:
    """
    Context manager that records CUDA memory allocation history and automatically
    dumps a snapshot file if a torch.cuda.OutOfMemoryError is raised.
    Load the resulting pickle file into: https://pytorch.org/memory_viz
    """
    if not torch.cuda.is_available():
        yield
        return

    if trace_alloc_history:
        # Enable tracking of stack traces for allocations
        try:
            torch.cuda.memory._record_memory_history(
                enabled=True,
                alloc_trace_max_entries=max_entries,
                alloc_trace_record_context=True
            )
        except Exception as e:
            print(f"[WARN] Failed to enable CUDA memory history: {str(e)}", file=sys.stderr)

    try:
        yield
    except torch.cuda.OutOfMemoryError as oom_err:
        print("\n" + "=" * 80, file=sys.stderr)
        print(f"[FATAL] CUDA OutOfMemoryError detected! Dumping trace to {dump_path}", file=sys.stderr)
        print(f"Allocated: {torch.cuda.memory_allocated() / (1024 ** 2):.2f} MiB", file=sys.stderr)
        print(f"Reserved:  {torch.cuda.memory_reserved() / (1024 ** 2):.2f} MiB", file=sys.stderr)
        print(f"Max Allocated: {torch.cuda.max_memory_allocated() / (1024 ** 2):.2f} MiB", file=sys.stderr)
        print("=" * 80 + "\n", file=sys.stderr)

        try:
            torch.cuda.memory._dump_snapshot(dump_path)
            print(f"[SUCCESS] Snapshot written to {os.path.abspath(dump_path)}", file=sys.stderr)
        except Exception as dump_err:
            print(f"[ERROR] Could not dump snapshot: {str(dump_err)}", file=sys.stderr)

        # Re-raise the original OOM for upstream handling
        raise oom_err
    finally:
        if trace_alloc_history:
            try:
                torch.cuda.memory._record_memory_history(enabled=False)
            except Exception:
                pass
```

#### Usage in Training Loop:
```python
model = ...
optimizer = ...
dataloader = ...

with record_cuda_memory_on_oom(dump_path="trace_rank_0.pickle"):
    for step, batch in enumerate(dataloader):
        optimizer.zero_grad(set_to_none=True)
        outputs = model(**batch)
        loss = outputs.loss
        loss.backward()
        optimizer.step()
```

---

## 2. PyTorch Profiler Bottleneck Audit Checklist & Recipe

High-throughput distributed systems require balancing data ingestion (CPU/Disk), memory bandwidth (GPU HBM), and inter-node networking (NCCL/InfiniBand). Use this checklist and recipe to identify microsecond-level latency traps.

### 2.1 The 10-Point Performance Killer Checklist

- [ ] **Item Copying During Step Executions**: Any invocation of `tensor.item()`, `tensor.tolist()`, or `float(loss)` inside the hot iteration loop causes an explicit host-device synchronization point, stalling the GPU pipeline while the CPU waits for PCIe transfers.
- [ ] **Dataloader Worker Starvation**: Check for `pin_memory=True`, `num_workers >= 4 * (num_gpus_per_node)`, and `persistent_workers=True`. If GPU utilization drops to 0% at iteration boundaries, the batch loading pipeline is compute-bound or disk-bound.
- [ ] **Optimizer Zeroing Overhead**: `optimizer.zero_grad(set_to_none=True)` must be used instead of `optimizer.zero_grad()`. Setting to `None` avoids reading every tensor element to overwrite it with zero, freeing the backing memory immediately.
- [ ] **FlashAttention Kernel Fallbacks**: Confirm `torch.nn.functional.scaled_dot_product_attention` (SDPA) executes `FlashAttentionV2` rather than the `Math` or `MemEfficient` fallback. Non-contiguous inputs force memory copies or drop back to slow uncoalesced math paths.
- [ ] **Improper Dynamic Shapes with `torch.compile`**: Dynamically changing sequence lengths trigger constant recompilations (`guard failures`), stalling execution. Always pad to fixed multiple buckets (e.g., 512, 1024, 2048) or mark shapes dynamic via `torch._dynamo.mark_dynamic(tensor, dim)`.
- [ ] **CPU-GPU IPC Synchronization via Logging**: Passing CUDA tensors to logging libraries (e.g., WandB, TensorBoard, MLflow) without detachment or on every micro-step forces asynchronous CUDA queues to flush completely.
- [ ] **Suboptimal FSDP Communication Overlap**: If `Backward Execution` finishes entirely before `AllGather` or `ReduceScatter` occurs, forward/backward execution is not overlapping with network communication. `limit_all_gathers` must be properly balanced.
- [ ] **Redundant Tensor Casts in Hot Loops**: Calling `.to(device)` or `.to(torch.bfloat16)` inside model sub-modules repeatedly rather than preparing tensors uniformly inside the `collate_fn` wastes CUDA stream resources.
- [ ] **Uncoalesced Memory Accesses in Custom Triton / CUDA Kernels**: Strided tensor layouts prevent parallel memory transactions across warps. Ensure tensors passed into custom kernels are made contiguous with `.contiguous()` at allocation boundaries.
- [ ] **DDP / FSDP Broadcast of Unused Parameters**: Training with `find_unused_parameters=True` forces a full traversal of the computational graph to detect dead branches, introducing substantial backward-pass latency.

---

### 2.2 Drop-In PyTorch Profiler Context Wrapper

This profiler recipe tracks CPU usage, CUDA runtimes, GPU memory deltas, tensor shapes, and source code callstacks. It exports both Chrome Tracing JSON format (viewable at `chrome://tracing` or `ui.perfetto.dev`) and human-readable aggregate metrics.

```python
import os
import torch
from contextlib import contextmanager
from typing import Generator

@contextmanager
def profile_training_iterations(
    output_dir: str = "./profiles",
    wait_steps: int = 5,
    warmup_steps: int = 5,
    active_steps: int = 3,
    repeat: int = 1
) -> Generator[torch.profiler.profile, None, None]:
    """
    Automated PyTorch 2.x profiler with kinetic traces, stack tracing, and memory recording.
    """
    os.makedirs(output_dir, exist_ok=True)
    
    # Schedule: Wait -> Warmup -> Active Profiling -> Repeat
    schedule = torch.profiler.schedule(
        wait=wait_steps,
        warmup=warmup_steps,
        active=active_steps,
        repeat=repeat
    )
    
    def on_trace_ready(prof: torch.profiler.profile):
        rank = torch.distributed.get_rank() if torch.distributed.is_initialized() else 0
        step = prof.step_num
        trace_file = os.path.join(output_dir, f"trace_rank_{rank}_step_{step}.json.gz")
        prof.export_chrome_trace(trace_file)
        
        # Dump top CPU and CUDA operations by total time
        table = prof.key_averages(group_by_input_shape=True).table(
            sort_by="cuda_time_total", row_limit=25
        )
        with open(os.path.join(output_dir, f"metrics_rank_{rank}_step_{step}.txt"), "w") as f:
            f.write(table)
            
    with torch.profiler.profile(
        activities=[
            torch.profiler.ProfilerActivity.CPU,
            torch.profiler.ProfilerActivity.CUDA,
        ],
        schedule=schedule,
        on_trace_ready=on_trace_ready,
        record_shapes=True,
        profile_memory=True,
        with_stack=True,
        with_flops=True
    ) as prof:
        yield prof
```

#### Integration Loop:
```python
with profile_training_iterations(output_dir="./perf_logs") as profiler:
    for step, batch in enumerate(train_dataloader):
        optimizer.zero_grad(set_to_none=True)
        outputs = model(**batch)
        loss = outputs.loss
        loss.backward()
        optimizer.step()
        
        profiler.step()  # Advances schedule (wait -> warmup -> active)
        if step >= (5 + 5 + 3) * 1:  # (wait + warmup + active) * repeat
            break
```

---

## 3. Mixed-Precision (AMP bf16/fp16) Sanity Rubric & Instability Matrix

### 3.1 `bfloat16` vs `float16`: Operational Directives

```
                Sign Bit   Exponent Bits   Mantissa (Significand)   Dynamic Range
FP32               1             8                   23               ~1e-38 to ~3e38
FP16               1             5                   10               ~6e-5  to 65,504
BF16               1             8                    7               ~1e-38 to ~3e38
```

1. **Precision Rule**: Always default to `bfloat16` on Ampere, Ada Lovelace, and Hopper architectures (A100, H100, L40S). It matches the 8-bit dynamic exponent range of `float32`, eliminating structural underflow and overflow conditions.
2. **GradScaler Rule**: 
   - **Under `fp16`**: `torch.cuda.amp.GradScaler()` is **strictly mandatory**. Without dynamic loss scaling, gradients below $2^{-14}$ ($6.1 \times 10^{-5}$) underflow entirely to zero.
   - **Under `bf16`**: `GradScaler` is **prohibited/disabled** (`GradScaler(enabled=False)`). Scaling provides no numerical advantage because the exponent dynamic range matches FP32, and the scaler operations add runtime latency.
3. **Module Blacklisting**: Never cast Normalization layers (`RMSNorm`, `LayerNorm`) to half-precision (`fp16` or `bf16`). Variance computation requires FP32 summation to avoid catastrophic cancellation:
   $$\sigma = \sqrt{\frac{1}{N} \sum_{i=1}^N (x_i - \mu)^2}$$

---

### 3.2 Automated Gradient Anomaly and NaN/Inf Diagnostics

Use this production monitoring utility to wrap training steps. It identifies precisely which layer introduces a non-finite value into the computational graph during forward or backward passes.

```python
import torch
import torch.nn as nn
from typing import Dict, Any

class PrecisionGuard:
    """
    Monitors, logs, and protects PyTorch modules against NaN/Inf generation
    during mixed-precision training.
    """
    def __init__(self, model: nn.Module, enabled: bool = True):
        self.model = model
        self.enabled = enabled
        self._hooks = []
        if self.enabled:
            self._register_diagnostic_hooks()

    def _register_diagnostic_hooks(self):
        for name, module in self.model.named_modules():
            # Skip parent containers to avoid redundant checks
            if len(list(module.children())) > 0:
                continue
            
            hook_fwd = module.register_forward_hook(self._make_fwd_hook(name))
            hook_bwd = module.register_full_backward_hook(self._make_bwd_hook(name))
            self._hooks.extend([hook_fwd, hook_bwd])

    def _make_fwd_hook(self, layer_name: str):
        def hook(mod, inputs, output):
            if isinstance(output, torch.Tensor):
                self._check_tensor(output, f"Forward activation: {layer_name}")
            elif isinstance(output, (tuple, list)):
                for idx, t in enumerate(output):
                    if isinstance(t, torch.Tensor):
                        self._check_tensor(t, f"Forward activation: {layer_name}[{idx}]")
        return hook

    def _make_bwd_hook(self, layer_name: str):
        def hook(mod, grad_input, grad_output):
            if grad_output is not None:
                for idx, g in enumerate(grad_output):
                    if isinstance(g, torch.Tensor):
                        self._check_tensor(g, f"Backward grad_output: {layer_name}[{idx}]")
            if grad_input is not None:
                for idx, g in enumerate(grad_input):
                    if isinstance(g, torch.Tensor):
                        self._check_tensor(g, f"Backward grad_input: {layer_name}[{idx}]")
        return hook

    @staticmethod
    def _check_tensor(t: torch.Tensor, location_info: str):
        if not t.is_floating_point():
            return
        if torch.isnan(t).any():
            raise FloatingPointError(f"[CRITICAL] NaN encountered in: {location_info}")
        if torch.isinf(t).any():
            raise FloatingPointError(f"[CRITICAL] Inf encountered in: {location_info}")

    def teardown(self):
        for h in self._hooks:
            h.remove()
        self._hooks.clear()

def train_step_amp_safe(
    model: nn.Module,
    batch: Dict[str, torch.Tensor],
    optimizer: torch.optim.Optimizer,
    device_type: str = "cuda",
    precision: torch.dtype = torch.bfloat16,
) -> float:
    """
    Executes a hardened forward/backward pass with bfloat16 mixed precision.
    """
    model.train()
    optimizer.zero_grad(set_to_none=True)

    with torch.autocast(device_type=device_type, dtype=precision):
        outputs = model(**batch)
        loss = outputs["loss"] if isinstance(outputs, dict) else outputs[0]

    # Check for loss stability before calling backward
    if torch.isnan(loss) or torch.isinf(loss):
        raise FloatingPointError(f"Step aborted: Non-finite loss value {loss.item()}")

    loss.backward()

    # Pre-step gradient unscaling and clipping
    torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=1.0)
    optimizer.step()

    return loss.detach().item()
```

---

## 4. Hardware Scaling Cheatsheet: A100, H100, L40S Clusters

Hardware parameters dictate optimal sharding strategies, micro-batch sizes, and network transport configurations.

### 4.1 Comparative Micro-Architecture Specifications

| Metric / Parameter | NVIDIA A100-80GB (SXM4) | NVIDIA H100-80GB (SXM5) | NVIDIA L40S-48GB (PCIe Gen4) |
| :--- | :--- | :--- | :--- |
| **Compute Architecture** | Ampere (SM80) | Hopper (SM90) | Ada Lovelace (SM89) |
| **HBM / VRAM Capacity** | 80 GiB HBM2e | 80 GiB HBM3 | 48 GiB GDDR6 (Non-HBM) |
| **Peak Memory Bandwidth** | 2,039 GB/s | 3,350 GB/s | 864 GB/s |
| **Tensor Core Flops (BF16)** | 312 TFLOPS | 989 TFLOPS (1,979 w/ Sparsity) | 366 TFLOPS (733 w/ Sparsity) |
| **FP8 Support** | No (Emulated via SW) | Native (Transformer Engine) | Native (Ada Tensor Cores) |
| **Interconnect Type** | NVLink 3 (Crossbar) | NVLink 4 (Direct Non-blocking) | PCIe Gen4 x16 Only |
| **Interconnect Bandwidth** | 600 GB/s (Bidirectional) | 900 GB/s (Bidirectional) | 64 GB/s (Bidirectional) |
| **Max Recommended Sequence** | 8k - 16k context | 32k - 64k+ context | 4k - 8k context |
| **Distributed Bottleneck** | Compute Bound (BF16) | Memory Bandwidth Bound | Interconnect / Comm Bound |

---

### 4.2 Optimal Execution Strategies per Architecture

```
                    ┌────────────────────────────────────────────────────────┐
                    │               Hardware Decision Strategy               │
                    └────────────────────────────────────────────────────────┘
                                                 │
                   Is multi-GPU connected via NVLink (SXM)?
                                ├── YES ──► A100 / H100 (SXM)
                                └── NO  ──► L40S (PCIe)
                                                 │
        ┌────────────────────────────────────────┴────────────────────────────────────────┐
        ▼                                                                                 ▼
┌─────────────────────────────────┐                                       ┌─────────────────────────────────┐
│       A100 / H100 (SXM)         │                                       │           L40S (PCIe)           │
├─────────────────────────────────┤                                       ├─────────────────────────────────┤
│ • Full FSDP Sharding (ZeRO-3)   │                                       │ • Avoid Full FSDP (AllGather    │
│ • High Comm Overlap Efficiency  │                                       │   chokes 64 GB/s PCIe)          │
│ • SXM HBM handles large buckets │                                       │ • Use DDP or FSDP Shard-Grad-Op │
│ • NCCL over crossbar NVLink     │                                       │   (ZeRO-2 equivalent)           │
│ • H100: Use Native FP8 + TMA    │                                       │ • FlashAttention-2 Required to  │
│   (Tensor Memory Accelerator)   │                                       │   compensate for 864 GB/s GDDR6 │
└─────────────────────────────────┘                                       └─────────────────────────────────┘
```

#### Architecture-Specific Tuning Directives:

1. **NVIDIA A100-SXM4**:
   - Optimal Sharding: `FSDP ShardingStrategy.FULL_SHARD`.
   - `torch.compile`: Mode `default`. Dynamic shapes are preferred to avoid high compile-time overhead.
   - Attention: FlashAttention-2 via PyTorch native SDPA (`torch.backends.cuda.enable_flash_sdp(True)`).
   
2. **NVIDIA H100-SXM5**:
   - Optimal Sharding: `FSDP ShardingStrategy.HYBRID_SHARD` across nodes, `FULL_SHARD` intra-node.
   - `torch.compile`: Mode `max-autotune` with inductor FP8 matrix multiplication paths.
   - Precision: Use `torch.float8_e4m3fn` for forward GEMMs and `torch.float8_e5m2` for gradients.
   - Set environment variable: `export TORCH_CUDA_ARCH_LIST="9.0"`.

3. **NVIDIA L40S-PCIe**:
   - Optimal Sharding: **Never** run `FULL_SHARD` on clusters $> 8$ GPUs. PCIe bandwidth (64 GB/s) is $14\times$ slower than H100 NVLink, which creates massive AllGather bottlenecks.
   - Use `FSDP ShardingStrategy.SHARD_GRAD_OP` (ZeRO-2). Keeps model parameters resident across the forward pass, transmitting only during the backward gradient reduction.
   - Set micro-batch size low ($1$ to $2$) and leverage DeepSpeed or FSDP CPU-offloading if parameter footprint approaches 38 GiB.

---

## 5. The High-Throughput Training Swipe File

### 5.1 Hardened NCCL Cluster Launch Shell Script

Execute this configuration script to run multi-node distributed training jobs. It tunes OS socket buffers, InfiniBand settings, and PyTorch allocator variables.

```bash
#!/usr/bin/env bash
# ==============================================================================
# Production PyTorch 2.x Distributed Launch Configuration
# Optimized for A100/H100 SXM and L40S Clustered Instances
# ==============================================================================

set -eo pipefail

# --- Memory Allocation & PyTorch 2.x Dynamics ---
export PYTHONUNBUFFERED=1
export PYTORCH_CUDA_ALLOC_CONF="expandable_segments:True,max_split_size_mb:128"
export CUDA_DEVICE_MAX_CONNECTIONS=1  # Ensures strict compute/comm overlap consistency

# --- NCCL Network Performance Tuning ---
export NCCL_DEBUG=INFO
export NCCL_DEBUG_SUBSYS=INIT,COLL,ENV
export NCCL_BUFFSIZE=8388608          # 8MB internal communication buffer per channel
export NCCL_NET_GDR_LEVEL=5           # Direct GPU-to-InfiniBand RDMA (NVLink Bridge + NIC)
export NCCL_P2P_DISABLE=0             # Enable Peer-to-Peer direct access over NVLink
export NCCL_IB_DISABLE=0              # Use InfiniBand where detected
export NCCL_IB_CUDA_SUPPORT=1         # Enable CUDA-aware InfiniBand verbs

# Explicit interface selection (Adjust `bond0` or `eth0` per host setup)
# export NCCL_SOCKET_IFNAME="eth0,bond0"

# --- Hardware Architecture Flags ---
# Set for Hopper (SM90) or Ampere (SM80)
export TORCH_NCCL_ASYNC_ERROR_HANDLING=1
export TORCH_DISTRIBUTED_DEBUG=INFO

NUM_GPUS=$(nvidia-smi --query-gpu=name --format=csv,noheader | wc -l)
NODE_RANK=${NODE_RANK:-0}
NNODES=${NNODES:-1}
MASTER_ADDR=${MASTER_ADDR:-"127.0.0.1"}
MASTER_PORT=${MASTER_PORT:-29500}

echo "Detected ${NUM_GPUS} GPUs on Node ${NODE_RANK} of ${NNODES}. Master: ${MASTER_ADDR}:${MASTER_PORT}"

# Launch via torchrun
torchrun \
    --nproc_per_node="${NUM_GPUS}" \
    --nnodes="${NNODES}" \
    --node_rank="${NODE_RANK}" \
    --master_addr="${MASTER_ADDR}" \
    --master_port="${MASTER_PORT}" \
    train_engine.py "$@"
```

---

### 5.2 Enterprise Production Engine: FSDP + FlashAttention + `torch.compile`

This template runs a standard HuggingFace-compatible Transformer model with mixed precision (`bfloat16`), activation checkpointing, explicit FSDP sharding wrapping, and PyTorch 2.x Inductor compilation.

```python
import os
import functools
import torch
import torch.nn as nn
import torch.distributed as dist
from torch.distributed.fsdp import (
    FullyShardedDataParallel as FSDP,
    ShardingStrategy,
    MixedPrecision,
    BackwardPrefetch,
    CPUOffload,
)
from torch.distributed.fsdp.wrap import (
    transformer_auto_wrap_policy,
    size_based_auto_wrap_policy,
)
from transformers import AutoModelForCausalLM, AutoConfig

def setup_distributed():
    """Initializes standard PyTorch distributed process groups."""
    dist.init_process_group(backend="nccl")
    local_rank = int(os.environ["LOCAL_RANK"])
    torch.cuda.set_device(local_rank)
    return local_rank

def clean_distributed():
    """Destroys process groups to avoid leaked IPC handles."""
    dist.barrier()
    dist.destroy_process_group()

def build_production_fsdp_model(
    model_name: str,
    target_transformer_layer_cls: set,
    use_cpu_offload: bool = False,
    compile_model: bool = True
) -> nn.Module:
    """
    Constructs, shards, wraps, and compiles a large transformer model.
    """
    local_rank = int(os.environ["LOCAL_RANK"])
    
    # 1. Mixed Precision Setup
    # Keep Norms and Buffers in float32 for training stability
    fsdp_mixed_precision = MixedPrecision(
        param_dtype=torch.bfloat16,
        reduce_dtype=torch.bfloat16,
        buffer_dtype=torch.float32,
    )

    # 2. Layer-wise Auto-Wrap Policy
    # Prevents huge activation accumulation by keeping boundaries shard-aware
    auto_wrap_policy = functools.partial(
        transformer_auto_wrap_policy,
        transformer_layer_cls=target_transformer_layer_cls,
    )

    # 3. Instantiate model directly on meta device to prevent host memory exhaustion
    # For large checkpoints, load via streaming state dict
    config = AutoConfig.from_pretrained(model_name)

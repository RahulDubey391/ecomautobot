# Module 1: Modern PyTorch 2.x Architecture, Memory Optimization & Distributed Scaling

---

## 1. PyTorch 2.x Execution Engine Internals

PyTorch 2.x fundamentally shifts the execution model from eager-mode dynamic graph construction to ahead-of-time (AOT) graph capture, optimization, and code generation. Building scalable training and serving pipelines requires deep visibility into the three foundational layers of this engine: **TorchDynamo**, **AOTAutograd**, and **TorchInductor**.

```
+-------------------------------------------------------------------+
|                        Python User Code                           |
+-------------------------------------------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|                           TorchDynamo                             |
|  - Intercepts Python frame execution (PEP 523)                    |
|  - Parses bytecode; isolates dynamic Python from tensor operations|
|  - Synthesizes clean FX Graph IR; establishes runtime Guards      |
+-------------------------------------------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|                           AOTAutograd                             |
|  - Traces forward & backward graphs prior to execution           |
|  - Produces functionalized Aten IR graph pairs                    |
|  - Resolves view/mutation semantics; handles memory layouts       |
+-------------------------------------------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|                          TorchInductor                            |
|  - Compiler backend; lowers Aten IR -> optimized machine code    |
|  - Fuses pointwise + reduction kernels (horizontal & vertical)    |
|  - Emits: Triton IR (NVIDIA/AMD GPUs) / C++ OpenMP (x86/ARM CPUs)  |
+-------------------------------------------------------------------+
```

### TorchDynamo: Frame Evaluation and Guard Mechanics
TorchDynamo operates at the CPython runtime boundary by hooking into the frame evaluation API (PEP 523). When a Python function wrapped in `torch.compile` executes:
1. **Bytecode Analysis:** TorchDynamo parses the Python bytecode instructions sequentially before they hit the CPython interpreter.
2. **Graph Extraction:** It separates standard Python control flow (loops, dynamic primitives, data structures) from tensor operations. Tensor operations are recorded into a clean Torch FX graph.
3. **Guard Generation:** For every recorded operation and dynamically inspected variable, TorchDynamo registers a runtime validation check called a **Guard**. Guards track invariants such as tensor shapes, dtypes, strides, device assignments, and Python global/local variable values.
4. **Cache & Fallback:** If an incoming frame satisfies the Guards of an already compiled graph, the cached compiled artifact executes immediately. If a Guard fails (e.g., a batch size changes without dynamic shapes enabled, or a dynamic boolean conditional flips), the frame is either recompiled or safely dropped back to the standard CPython eager interpreter.

### AOTAutograd: Ahead-of-Time Graph Tracing
Standard PyTorch eager mode generates an autograd tape dynamically during the forward pass and executes backwards dynamically. AOTAutograd intercepts this process before execution:
- It forces the dynamic eager forward pass to capture an ahead-of-time joint graph of both forward and backward passes.
- It leverages `torch.fx` to trace through autograd mechanics, producing functionalized Aten-level Intermediate Representation (IR) graphs.
- Non-functional mutations (in-place operations like `tensor.add_()`) and dynamic views are rewritten into explicit, purely functional operators. This deterministic view/mutation handling allows downstream compilers to reorganize compute kernels without risking data corruption.

### TorchInductor: Lowering and Kernel Fusion
TorchInductor is the default deep learning compiler backend for PyTorch 2.x. It lowers the Aten FX graph directly into hardware-optimized primitives:
- **Triton Code Generation:** For GPU targets, Inductor maps Aten operators to intermediate Triton code, bypassing standard hand-written CUDA library calls when custom fusion provides higher memory bandwidth efficiency.
- **Operator Fusion:** 
  - *Pointwise + Pointwise:* Fuses adjacent operations like `BiasAdd -> LayerNorm -> GeLU` into a single read/write cycle.
  - *Pointwise + Reduction:* Fuses elementwise scales directly into Softmax or LayerNorm reduction steps, eliminating high-bandwidth DRAM roundtrips.
- **Loop Scheduling and Tiling:** Automatically computes optimal thread block tiling parameters, register allocations, and shared memory usage based on target streaming multiprocessor (SM) occupancy.

---

### Graph Breaks: Detection, Analysis, and Elimination

A **graph break** occurs when TorchDynamo encounters an operation it cannot symbolically trace or represent within a static Torch FX graph. When this happens:
1. The sub-graph prior to the unsupported operation is finalized and compiled.
2. Execution drops back to native CPython interpreter for the unsupported operation.
3. A new sub-graph is initiated after the operation, requiring another independent compilation step.

Graph breaks degrade performance by forcing GPU synchronization, breaking kernel fusion pipelines, and ballooning driver overhead.

#### Common Graph Break Triggers and Solutions

| Trigger | Failing Code Pattern | Optimized Zero-Break Replacement |
| :--- | :--- | :--- |
| **Python Data-Dependent Control Flow** | `if tensor.sum() > 0: do_x() else: do_y()` | `torch.where(tensor.sum() > 0, x, y)` |
| **Unsupported Python Built-ins** | `math.sin(tensor.item())` | `torch.sin(tensor)` |
| **Non-PyTorch Dynamic Mutations** | `my_list.append(tensor)` inside loop | Pre-allocated tensor buffers: `out_tensor[i] = op` |
| **Direct Hardware Synchs** | Explicit `print(tensor)` or `tensor.item()` | Defer printing or trace with `torch._dynamo.side_effects` |
| **Third-Party C-Extensions** | Calling non-PyTorch compiled Cython/C modules | Custom PyTorch C++/CUDA extensions registered with `@torch.library` |

#### Graph Break Diagnostic Utility

Use this script to audit your model architecture for graph breaks, identify the exact offending line numbers, and output the compiled execution plan before launching multi-node training runs.

```python
# graph_break_profiler.py
import torch
import torch._dynamo as dynamo
from typing import List, Tuple

def audit_model_graph_breaks(
    model: torch.nn.Module, 
    sample_inputs: Tuple[torch.Tensor, ...]
) -> List[dynamo.eval_frame.GraphCompileReason]:
    """
    Analyzes a model and its inputs to trace and report all graph breaks,
    unsupported operations, and guard failures.
    """
    print("=" * 80)
    print(f"INITIATING GRAPH BREAK AUDIT: {model.__class__.__name__}")
    print("=" * 80)
    
    # Reset any prior compilation states
    dynamo.reset()
    
    # Configure explanation tooling
    explanation = dynamo.explain(model)(*sample_inputs)
    
    print(f"\n[+] Total Graphs Captured: {explanation.graph_count}")
    print(f"[+] Total Graph Breaks Detected: {explanation.graph_break_count}")
    
    if explanation.graph_break_count > 0:
        print("\n[!] CRITICAL: Graph breaks detected. Detailed breakdown below:\n")
        for idx, break_reason in enumerate(explanation.break_reasons):
            print(f"--- Breakpoint #{idx + 1} ---")
            print(f"Reason: {break_reason.reason}")
            print(f"User Stack Trace:")
            for frame in break_reason.user_stack:
                print(f"  File: {frame.filename} | Line: {frame.lineno} | Function: {frame.name}")
                print(f"    Code Context: {frame.line}")
    else:
        print("\n[SUCCESS] Clean graph captured! Zero graph breaks detected.")
        
    print("=" * 80)
    return explanation.break_reasons

if __name__ == "__main__":
    # Test harness simulating a broken forward execution vs a clean one
    class BrokenTransformerBlock(torch.nn.Module):
        def __init__(self, dim: int):
            super().__init__()
            self.linear = torch.nn.Linear(dim, dim)
            
        def forward(self, x: torch.Tensor) -> torch.Tensor:
            h = self.linear(x)
            # INTENTIONAL GRAPH BREAK: Item synchronization and data-dependent control flow
            if h.mean().item() > 0.0:
                h = torch.relu(h)
            else:
                h = torch.sigmoid(h)
            return h

    device = "cuda" if torch.cuda.is_available() else "cpu"
    dummy_input = (torch.randn(8, 128, 512, device=device),)
    broken_net = BrokenTransformerBlock(dim=512).to(device)
    
    audit_model_graph_breaks(broken_net, dummy_input)
```

---

## 2. CUDA Memory Allocation & VRAM Forensics

High-throughput distributed deep learning requires managing VRAM allocations down to the single-megabyte level. Running out of memory (`CUDA out of memory`) is rarely due to raw parameter volume; it is almost always caused by **allocation fragmentation**, **transient activation spikes**, or **misconfigured caching arenas**.

### The CUDACachingAllocator Architecture
PyTorch bypasses raw `cudaMalloc` and `cudaFree` during dynamic execution because hardware-level allocations require CPU-GPU synchronization barriers that destroy execution throughput. Instead, PyTorch uses a custom **CUDACachingAllocator**:

```
+---------------------------------------------------------------------------------+
|                                 GPU Device VRAM                                 |
+---------------------------------------------------------------------------------+
        |
        v
+---------------------------------------------------------------------------------+
| CUDACachingAllocator Memory Arena (Requested via raw OS cudaMalloc)              |
|                                                                                 |
|   +------------------------------------+  +-----------------------------------+  |
|   |  Small Allocation Pool (<= 1 MB)   |  |   Large Allocation Pool (> 1 MB)  |  |
|   |  [512KB Block] [256KB] [Free Split]|  |   [32MB Chunk] [Free Split] [64MB]|  |
|   +------------------------------------+  +-----------------------------------+  |
+---------------------------------------------------------------------------------+
        |
        v
+---------------------------------------------------------------------------------+
| PyTorch Tensor Allocations (Eager / Graph Tensors requested by application)     |
| [ Tensor A: 4MB ] -> Reused from Large Pool without calling hardware cudaMalloc |
+---------------------------------------------------------------------------------+
```

- **Memory Arenas and Segment Splitting:** When a tensor is allocated, the allocator selects an existing free segment within either the *Small Pool* ($\le 1\text{ MB}$) or the *Large Pool* ($> 1\text{ MB}$). If a segment is larger than requested, it is split; the unused portion remains in the arena as a free sub-block.
- **Free Blocks and Address Space Fragmentation:** When a tensor goes out of scope, its block is marked as free within the PyTorch cache—it is **not** returned to the operating system driver. Over thousands of variable-length training iterations, these split-and-release cycles fragment physical address spaces. A subsequent request for a contiguous 512 MB tensor can fail with an OOM error even if 8 GB of total cached memory is technically "free," because there is no single contiguous 512 MB block available.

### Tuning CUDACachingAllocator via Environment Variables
Set these flags in your cluster job submission scripts before initializing Python:

```bash
# Optimize allocator fragmentation defense
export PYTORCH_CUDA_ALLOC_CONF="expandable_segments:True,max_split_size_mb:128"
```
- `expandable_segments:True` *(PyTorch 2.1+)*: Uses virtual memory management APIs (`cuMemAddressReserve`, `cuMemMap`) to dynamically allocate physical pages to non-contiguous virtual address spaces. This virtually eliminates OOMs caused by address-space memory fragmentation.
- `max_split_size_mb:128`: Prevents the allocator from splitting segments larger than 128 MB to satisfy smaller allocation requests. This keeps large blocks intact for massive backward-pass tensors and gradient synchronization buffers.

---

### VRAM Budget Breakdown for a Mixed-Precision (BF16/FP32) Model
For a transformer model with $P$ parameters trained using AdamW mixed precision (BF16 forward/backward, FP32 master weights and optimizer states):

| Component | Precision | Size per Parameter | Equation / Rule of Thumb | Example: 7B Model ($P = 7 \times 10^9$) |
| :--- | :--- | :--- | :--- | :--- |
| **Model Weights** | BF16 / FP16 | 2 Bytes | $2 \times P$ | 14 GB |
| **Gradients** | BF16 / FP16 | 2 Bytes | $2 \times P$ | 14 GB |
| **FP32 Master Weights** | FP32 | 4 Bytes | $4 \times P$ | 28 GB |
| **Optimizer State (Momentum)** | FP32 | 4 Bytes | $4 \times P$ | 28 GB |
| **Optimizer State (Variance)** | FP32 | 4 Bytes | $4 \times P$ | 28 GB |
| **Total Static Footprint** | Mixed | **16 Bytes** | **$16 \times P$** | **112 GB** *(Exceeds single A100/H100 80GB)* |
| **Activation Footprint** | BF16 | Dynamic | Layer count $L \times \text{batch } b \times \text{seq } s \times \text{dim } d$ | Highly dependent on context length and attention checkpointing |

---

### Production VRAM Profiling Harness

This utility captures memory traces and generates an allocation timeline snapshot you can inspect in the Chrome tracing tool or the PyTorch interactive memory visualizer (`https://pytorch.org/memory_viz`).

```python
# vram_forensic_profiler.py
import os
import torch
import torch.nn as nn
from contextlib import contextmanager

class VRAMForensics:
    def __init__(self, trace_dir: str = "./memory_traces"):
        self.trace_dir = trace_dir
        os.makedirs(self.trace_dir, exist_ok=True)
        
    @contextmanager
    def capture_memory_timeline(self, file_prefix: str = "cuda_profile"):
        """
        Records an exact timeline of every cudaMalloc, free, and split event.
        Produces an interactive HTML/pickle payload for https://pytorch.org/memory_viz
        """
        if not torch.cuda.is_available():
            yield
            return

        torch.cuda.synchronize()
        torch.cuda.reset_peak_memory_stats()
        
        # Start recording history with a high stack trace depth
        torch.cuda.memory._record_memory_history(
            True,
            trace_alloc_max_entries=250000,
            trace_alloc_record_context=True
        )
        
        try:
            yield
        finally:
            torch.cuda.synchronize()
            dump_path = os.path.join(self.trace_dir, f"{file_prefix}_snapshot.pickle")
            torch.cuda.memory._dump_snapshot(dump_path)
            torch.cuda.memory._record_memory_history(False)
            
            # Print tabular summary
            allocated_mb = torch.cuda.memory_allocated() / (1024 ** 2)
            max_allocated_mb = torch.cuda.max_memory_allocated() / (1024 ** 2)
            reserved_mb = torch.cuda.memory_reserved() / (1024 ** 2)
            max_reserved_mb = torch.cuda.max_memory_reserved() / (1024 ** 2)
            
            print("\n" + "="*50)
            print("         CUDA ALLOCATION AUDIT METRICS         ")
            print("="*50)
            print(f"Current Active Allocation : {allocated_mb:.2f} MB")
            print(f"Peak Active Allocation    : {max_allocated_mb:.2f} MB")
            print(f"Current Driver Reserved   : {reserved_mb:.2f} MB")
            print(f"Peak Driver Reserved      : {max_reserved_mb:.2f} MB")
            print(f"Allocator Inefficiency    : {reserved_mb - allocated_mb:.2f} MB (Cached/Wasted)")
            print(f"Raw Trace Written To      : {dump_path}")
            print("="*50 + "\n")

if __name__ == "__main__":
    forensics = VRAMForensics()
    
    # Stress test allocation
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    if device.type == "cuda":
        with forensics.capture_memory_timeline("transformer_stress_test"):
            # Simulate a multi-head projection with sudden activations
            projection = nn.Linear(4096, 16384, device=device, dtype=torch.bfloat16)
            input_tensor = torch.randn(16, 2048, 4096, device=device, dtype=torch.bfloat16)
            out = projection(input_tensor)
            loss = out.sum()
            loss.backward()
            del out, loss
```

---

## 3. Kernel Acceleration: FlashAttention-2 & SDPA

Modern transformer training workloads are memory-bound, limited by high-bandwidth memory (HBM) read and write speeds rather than raw tensor core compute capacity. Standard multi-head attention computes:

$$\text{Attention}(Q, K, V) = \text{softmax}\left(\frac{QK^T}{\sqrt{d_k}}\right)V$$

This requires writing intermediate $N \times N$ attention matrices to HBM, then reading them back to run the Softmax operation. This incurs an $O(N^2)$ memory footprint and heavy memory traffic.

```
Standard Attention vs. FlashAttention Memory Access
=====================================================

STANDARD ATTENTION (Memory Bound: O(N^2) HBM Access):
+-------+   Matrix Mult 1   +-------------+   Write to HBM    +-----+
| Q & K | ----------------> | Intermediate| ----------------> | HBM |
+-------+                   | QK^T (NxN)  | <---------------- +-----+
                            +-------------+   Read from HBM      |
                                  |                              v
                             Softmax(QK^T) <---------------------+
                                  |
                            +-------------+   Write to HBM    +-----+
                            | Attention P | ----------------> | HBM |
                            +-------------+ <---------------- +-----+
                                  |           Read from HBM      |
                            Matrix Mult 2 <----------------------+
                                  |
                                  v
                               Output

FLASHATTENTION-2 (Compute Bound: Tiled O(N) Shared Memory Fusion):
+-------+ 
| Q & K | -- Load Small Tile (Br x Bc) --+
+-------+                                |
                                         v
+-------------------------------------------------------------+
| Fast GPU SRAM (Triton/CUDA On-Chip Shared Memory)           |
|                                                             |
|  - Compute Q_tile x K_tile                                  |
|  - Online Softmax: Rescale running sum/max without writing  |
|    the NxN attention matrix back to global HBM              |
|  - Immediately multiply with V_tile                         |
+-------------------------------------------------------------+
                                  |
     Stream final accumulated outputs directly back to HBM
                                  |
                                  v
                               Output
```

FlashAttention-2 solves this bottleneck through **tiling** and **online softmax renormalization**:
1. It splits the $Q$, $K$, and $V$ matrices into blocks that fit directly inside fast, on-chip GPU SRAM (Shared Memory).
2. It loops over these blocks, computing attention projections locally in SRAM.
3. It incrementally rescales the softmax normalization factor without ever writing the massive intermediate $N \times N$ matrix to global GPU memory (HBM). This cuts global memory reads and writes down to $O(N)$.

### PyTorch 2.x Scaled Dot-Product Attention (SDPA)
PyTorch 2.x integrates FlashAttention directly into core via `torch.nn.functional.scaled_dot_product_attention`. SDPA uses an internal dispatcher that evaluates input constraints and routes the computation to one of three backends:
1. `FLASH_ATTENTION`: FlashAttention-2 CUDA/Triton kernels.
2. `EFFICIENT_ATTENTION`: Cutlass-based memory-efficient attention (optimized for older architectures or non-standard head dimensions).
3. `MATH`: Pure PyTorch eager fallback (high memory footprint, used only when constraints for the other backends are not met).

#### SDPA Backend Operational Matrix

| Constraint / Feature | FlashAttention-2 Backend | Efficient Attention Backend | Math Eager Fallback |
| :--- | :--- | :--- | :--- |
| **GPU Architecture** | Ampere, Ada Lovelace, Hopper (SM80+) | Turing, Volta, Ampere, Hopper (SM70+) | Any (CPU / Fallback GPUs) |
| **Data Types** | FP16, BF16 | FP16, BF16, FP32 | FP16, BF16, FP32, FP64 |
| **Head Dimensions ($d_k$)** | Multiples of 8 up to 256 | Any valid dimension | Any valid dimension |
| **Requires Attention Mask Buffer?** | No (Uses causal flag natively) | Optional | Materializes full $N \times N$ buffer |
| **Memory Complexity** | $O(N)$ (Shared memory tiling) | $O(N)$ (Intermediate cutlass blocks) | $O(N^2)$ (Allocates full matrix) |

#### Context-Managed Production SDPA Block

```python
# sdpa_attention.py
import torch
import torch.nn as nn
import torch.nn.functional as F

class ProductionFlashAttention(nn.Module):
    """
    Optimized Transformer Attention Block strictly enforcing 
    FlashAttention-2 kernel execution with dynamic verification.
    """
    def __init__(self, embed_dim: int, num_heads: int, dropout_p: float = 0.0):
        super().__init__()
        self.embed_dim = embed_dim
        self.num_heads = num_heads
        self.head_dim = embed_dim // num_heads
        self.dropout_p = dropout_p
        
        assert self.head_dim % 8 == 0, f"head_dim must be a multiple of 8, got {self.head_dim}"
        assert self.head_dim <= 256, f"head_dim cannot exceed 256 for FlashAttention-2, got {self.head_dim}"
        
        self.qkv_proj = nn.Linear(embed_dim, 3 * embed_dim, bias=False)
        self.out_proj = nn.Linear(embed_dim, embed_dim, bias=False)
        
    def forward(self, x: torch.Tensor, is_causal: bool = True) -> torch.Tensor:
        # Input shape: [Batch, Sequence, Embed_Dim]
        B, S, D = x.shape
        
        # Combined projection: [Batch, Sequence, 3 * Embed_Dim]
        qkv = self.qkv_proj(x)
        
        # Reshape to [Batch, Num_Heads, Sequence, Head_Dim]
        qkv = qkv.view(B, S, 3, self.num_heads, self.head_dim).permute(2, 0, 3, 1, 4)
        q, k, v = qkv[0], qkv[1], qkv[2]
        
        # Context-enforced dispatch: Force FlashAttention-2, fail loudly if preconditions fail
        with torch.backends.cuda.sdp_kernel(
            enable_flash=True,
            enable_math=False,
            enable_mem_efficient=False
        ):
            out = F.scaled_dot_product_attention(
                q, k, v,
                attn_mask=None,
                dropout_p=self.dropout_p if self.training else 0.0,
                is_causal=is_causal
            )
            
        # Reshape back to [Batch, Sequence, Embed_Dim]
        out = out.permute(0, 2, 1, 3).contiguous().view(B, S, D)
        return self.out_proj(out)
```

---

## 4. Distributed Scaling: ZeRO vs. FSDP

Distributed training across multiple nodes requires sharding state to bypass single-GPU VRAM constraints. PyTorch **Fully Sharded Data Parallel (FSDP)** implements the Zero Redundancy Optimizer (**ZeRO**) paradigm directly at the module level.

### Sharding Stages Explained

```
ZeRO / FSDP Sharding Mechanics Across 4 GPUs
=============================================

ZeRO-1 / FSDP SHARD_GRAD_OP (Hybrid State):
GPU 0: [ Params (Full) ] [ Grads (Full) ] [ OptState (1/4) ]
GPU 1: [ Params (Full) ] [ Grads (Full) ] [ OptState (1/4) ]
GPU 2: [ Params (Full) ] [ Grads (Full) ] [ OptState (1/4) ]
GPU 3: [ Params (Full) ] [ Grads (Full) ] [ OptState (1/4) ]

ZeRO-2 / FSDP SHARD_GRAD_OP:
GPU 0: [ Params (Full) ] [ Grads (1/4) ] [ OptState (1/4) ]
GPU 1: [ Params (Full) ] [ Grads (1/4) ] [ OptState (1/4) ]
GPU 2: [ Params (Full) ] [ Grads (1/4) ] [ OptState (1/4) ]
GPU 3: [ Params (Full) ] [ Grads (1/4) ] [ OptState (1/4) ]

ZeRO-3 / FSDP FULL_SHARD (Zero Redundancy):
GPU 0: [ Params (1/4) ] [ Grads (1/4) ] [ OptState (1/4) ]
GPU 1: [ Params (1/4) ] [ Grads (1/4) ] [ OptState (1/4) ]
GPU 2: [ Params (1/4) ] [ Grads (1/4) ] [ OptState (1/4) ]
GPU 3: [ Params (1/4) ] [ Grads (1/4) ] [ OptState (1/4) ]
```

1. **ZeRO-1 / PyTorch FSDP (`NO_SHARD` + Distributed Optimizer):**
   - **Sharded:** Optimizer states are partitioned evenly across all data-parallel ranks ($N$).
   - **Replicated:** Model parameters and gradients remain fully duplicated on every GPU.
   - **Communication:** Standard `AllReduce` on gradients at the end of the backward pass.
2. **ZeRO-2 / PyTorch FSDP (`SHARD_GRAD_OP`):**
   - **Sharded:** Optimizer states and gradients are both partitioned across all ranks.
   - **Replicated:** Parameters remain fully present on every GPU for the forward pass.
   - **Communication:** Replaces the global `AllReduce` with a `ReduceScatter` operation. Each rank sums gradients across all workers, but only keeps its assigned shard.
3. **ZeRO-3 / PyTorch FSDP (`FULL_SHARD`):**
   - **Sharded:** Parameters, gradients, and optimizer states are all completely partitioned across the ranks. No rank holds a full copy of the model parameters in memory.
   - **Replicated:** Nothing is held permanently in memory.
   - **Communication:** 
     - *Forward Pass:* Each layer runs an `AllGather` collective to dynamically assemble its parameters across all ranks, computes the activation, and immediately drops the non-sharded parameters from VRAM.
     - *Backward Pass:* Each layer runs another `AllGather` to reconstruct parameters, computes gradients, runs a `ReduceScatter` to send gradients back to their shard owners, and immediately frees the parameters again.

### Memory & Network Overhead Across Sharding Strategies

Here is a mathematical comparison of each sharding strategy for a model with $P$ parameters across $N$ GPUs (using 16-bit mixed-precision training and AdamW):

| Strategy | Total VRAM Footprint per GPU (Bytes) | Comm. Primitives Used | Volume per Iteration (Forward + Backward) |
| :--- | :--- | :--- | :--- |
| **DDP (No Sharding)** | $16P$ | `AllReduce` | $2P$ |
| **ZeRO-1 (Opt Sharded)** | $4P + \frac{12P}{N}$ | `AllReduce` | $2P$ |
| **ZeRO-2 / `SHARD_GRAD_OP`** | $2P + \frac{14P}{N}$ | `ReduceScatter` | $2P$ |
| **ZeRO-3 / `FULL_SHARD`** | $\frac{16P}{N}$ | `AllGather` (Fwd) + `AllGather` (Bwd) + `ReduceScatter` (Bwd) | $3P$ |

*Note: While ZeRO-3 / `FULL_SHARD` reduces the static VRAM footprint linearly by $1/N$, it introduces a 50% communication volume penalty ($3P$ vs. $2P$) due to the dual `AllGather` sequence.*

---

## 5. Production Baseline: Optimized LLaMA Block Architecture

Below is a complete, production-ready implementation of a LLaMA-style decoder block built with PyTorch 2.x best practices:
- **Rotary Position Embeddings (RoPE):** Implemented in-kernel without dynamic slicing.
- **SDPA FlashAttention-2:** Head configurations, scaling, and causal masks configured for maximum throughput.
- **Root Mean Square Normalization (RMSNorm):** Numerically stabilized to avoid intermediate float conversions.
- **SwiGLU

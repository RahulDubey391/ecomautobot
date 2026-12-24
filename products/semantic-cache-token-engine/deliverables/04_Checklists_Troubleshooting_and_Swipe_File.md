# Module 4: Latency Audit Rubrics, Cost Calculation Swipe File & Runbooks

## 1. Production Latency Audit Rubric (P50 to P99.9 Profiling)

A semantic cache proxy must satisfy a hard real-time performance ceiling: if semantic lookup overhead approaches or exceeds raw upstream Time To First Token (TTFT), the architecture degrades user experience. 

The budget below establishes strict operating limits for an L1 (In-Memory/Redis) + L2 (Vector Database/Embedding) caching topology servicing a frontier LLM target (e.g., Claude 3.5 Sonnet, GPT-4o).

### Latency Budget Across the Cache Interception Pipeline

| Pipeline Stage | Target (P50) | Warning (P95) | Critical (P99.9) | Degradation Root Cause | Remediation Action |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Ingress & Token Normalization** | 0.8 ms | 2.1 ms | 5.0 ms | Regex backtracking in stopword stripping or JSON payload parsing bottlenecks. | Migrate to SIMD-accelerated JSON parsers (`simdjson`) and compiled Rust regex extensions. |
| **L1 Exact Match (Redis)** | 0.6 ms | 1.8 ms | 4.5 ms | Redis network hop saturation, thread contention, or unbounded payload sizes. | Enable Redis connection pooling; store compressed payload buffers (`zstd`). |
| **Embedding Generation** | 6.5 ms | 14.0 ms | 35.0 ms | Local embedding server batch starvation (Triton/vLLM) or external provider rate-limiting. | Pin local embedding engine to dedicated TensorRT-LLM instance using `bfloat16` and dynamic batching. |
| **L2 Vector Search (Qdrant/Milvus)** | 3.2 ms | 8.5 ms | 22.0 ms | HNSW index paging from disk; `ef_search` parameter set too high; memory swapping. | Pin index fully to RAM (`mmap` disabled for vectors); lock HNSW `ef_search` to 64; configure payload indexing. |
| **Similarity Threshold Eval** | 0.2 ms | 0.5 ms | 1.2 ms | Dynamic metadata filtration evaluating complex nested AST expressions sequentially. | Flatten payload schema; use bitmap indexing for tenant and role-based access control (RBAC) filtering. |
| **Compression / Decompression** | 0.4 ms | 1.1 ms | 3.0 ms | CPU thread throttling during dictionary decompression of large prompt outputs. | Pin decompression threads to isolated CPU cores; cap maximum cached token responses to 4,096 tokens. |
| **Total Cache Hit Pipeline** | **11.7 ms** | **28.0 ms** | **70.7 ms** | Compounded latency across network hops and serialization boundaries. | Consolidate L1 and vector lookup into single co-located cluster; enable unix-domain-sockets. |
| **Total Cache Miss Overhead** | **12.5 ms** | **29.5 ms** | **74.0 ms** | Unoptimized fallback path delaying the upstream egress trigger. | Fire asynchronous early speculative upstream LLM connections if L1 misses and L2 hits are < 10% likely. |

### OpenTelemetry Instrumentation for Latency Profiling

Use this complete OpenTelemetry Python middleware to capture high-resolution spans across every boundary in the semantic cache engine:

```python
import time
from typing import Callable, Dict, Any, Optional
from fastapi import FastAPI, Request, Response
from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode

tracer = trace.get_tracer("semantic_cache.engine", "1.4.0")

class SemanticCacheProfilingMiddleware:
    def __init__(self, app: FastAPI):
        self.app = app

    async def __call__(self, scope: Dict[str, Any], receive: Callable, send: Callable) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request = Request(scope, receive=receive)
        route_path = request.url.path

        if not route_path.endswith("/v1/chat/completions"):
            await self.app(scope, receive, send)
            return

        with tracer.start_as_current_span("cache_proxy_pipeline") as root_span:
            root_span.set_attribute("http.method", request.method)
            root_span.set_attribute("http.url", str(request.url))
            
            start_time = time.perf_counter()
            
            # Wrapper to intercept downstream status codes
            status_code = 200
            async def send_wrapper(message: Dict[str, Any]) -> None:
                nonlocal status_code
                if message["type"] == "http.response.start":
                    status_code = message["status"]
                await send(message)

            try:
                await self.app(scope, receive, send_wrapper)
            except Exception as exc:
                root_span.set_status(Status(StatusCode.ERROR, str(exc)))
                root_span.record_exception(exc)
                raise exc
            finally:
                duration_ms = (time.perf_counter() - start_time) * 1000.0
                root_span.set_attribute("pipeline.duration_ms", duration_ms)
                root_span.set_attribute("http.status_code", status_code)

def trace_stage(stage_name: str):
    """Decorator for profiling internal cache stages."""
    def decorator(func: Callable):
        async def async_wrapper(*args, **kwargs):
            with tracer.start_as_current_span(stage_name) as span:
                t0 = time.perf_counter()
                try:
                    result = await func(*args, **kwargs)
                    return result
                except Exception as ex:
                    span.set_status(Status(StatusCode.ERROR, str(ex)))
                    span.record_exception(ex)
                    raise ex
                finally:
                    span.set_attribute("stage.duration_ms", (time.perf_counter() - t0) * 1000.0)

        def sync_wrapper(*args, **kwargs):
            with tracer.start_as_current_span(stage_name) as span:
                t0 = time.perf_counter()
                try:
                    result = func(*args, **kwargs)
                    return result
                except Exception as ex:
                    span.set_status(Status(StatusCode.ERROR, str(ex)))
                    span.record_exception(ex)
                    raise ex
                finally:
                    span.set_attribute("stage.duration_ms", (time.perf_counter() - t0) * 1000.0)

        import asyncio
        return async_wrapper if asyncio.iscoroutinefunction(func) else sync_wrapper
    return decorator
```

---

## 2. Semantic Cache False-Positive Debugging Runbook (The "Bad Hit" Protocol)

### Incident Classification Criteria
A **Semantic False Positive (Bad Hit)** occurs when a query returns a cached response where the semantic vector similarity matches or exceeds the threshold $\tau$, but the business logic, factual parameters, or temporal entities diverge.
*   **Severity 1 (P1):** Cache hit returns cross-tenant data, leaks PII, or answers a security-sensitive prompt with another user's credential details. (Requires emergency global invalidation).
*   **Severity 2 (P2):** Cache hit returns structurally valid responses that contain factual contradictions (e.g., returning "Linux install commands" when the user asked for "macOS install commands").
*   **Severity 3 (P3):** Cache hit returns slightly stale conversational tone or outdated formatting that does not violate factual requirements.

### Step-by-Step Triage Protocol

```
[ALERT: False Positive Detected]
               │
               ▼
   [1. Isolate Hit by Request ID]
               │
               ├─► Extract Request Vector & Query Payload
               └─► Pull Matched Vector ID and Match Score
               │
               ▼
   [2. Classify Divergence Type]
               │
               ├─► Entity Inversion (iOS vs. Android, Single vs. Plural)
               ├─► Temporal Drift (Today's date, 2023 vs 2024 metrics)
               ├─► Parameter Negation ("with auth" vs "without auth")
               └─► Scope Contamination (Tenant A query matching Tenant B cache)
               │
               ▼
   [3. Emergency Containment]
               │
               ├─► Hard Purge matched Vector ID from L2 Index
               ├─► Elevate Similarity Threshold (τ) via Redis Configuration
               └─► Inject Exclusion Filter Rule into Gateway
               │
               ▼
   [4. Root Cause Verification]
               │
               ├─► Execute triage_false_positive.py
               └─► Recalculate Vector Cosine vs. Dot Product vs. Euclidean
               │
               ▼
   [5. Permanent Resolution]
               │
               ├─► Add Negative Regex Constraint / Metadata Tag
               └─► Append Edge Case to CI/CD Semantic Assertion Test Suite
```

### Forensic Triaging Tool: `triage_false_positive.py`

Execute this script immediately upon receiving a reported bad hit to evaluate mathematical divergence and payload metadata:

```python
import argparse
import json
import numpy as np
from qdrant_client import QdrantClient
from sentence_transformers import SentenceTransformer

def cosine_similarity(a: np.ndarray, b: np.ndarray) -> float:
    return float(np.dot(a, b) / (np.linalg.norm(a) * np.linalg.norm(b)))

def run_triage(
    query_text: str,
    cached_point_id: str,
    qdrant_host: str,
    qdrant_port: int,
    collection_name: str,
    model_name: str
):
    print(f"[*] Initializing forensic analysis for Point ID: {cached_point_id}")
    client = QdrantClient(host=qdrant_host, port=qdrant_port)
    encoder = SentenceTransformer(model_name)

    # 1. Fetch the cached entry
    points = client.retrieve(
        collection_name=collection_name,
        ids=[cached_point_id],
        with_payload=True,
        with_vectors=True
    )

    if not points:
        print(f"[!] ERROR: Point ID {cached_point_id} not found in collection {collection_name}")
        return

    cached_point = points[0]
    cached_text = cached_point.payload.get("raw_prompt", "")
    cached_response = cached_point.payload.get("raw_response", "")
    cached_vector = np.array(cached_point.vector, dtype=np.float32)

    # 2. Re-compute input embedding
    fresh_vector = np.array(encoder.encode(query_text), dtype=np.float32)

    # 3. Calculate mathematical metrics
    raw_cosine = cosine_similarity(fresh_vector, cached_vector)
    l2_distance = float(np.linalg.norm(fresh_vector - cached_vector))
    dot_product = float(np.dot(fresh_vector, cached_vector))

    print("\n================ FORENSIC REPORT ================")
    print(f"Reported Query:      {query_text}")
    print(f"Cached Query:        {cached_text}")
    print("-------------------------------------------------")
    print(f"Cosine Similarity:   {raw_cosine:.6f}")
    print(f"L2 Euclidean Dist:   {l2_distance:.6f}")
    print(f"Dot Product:         {dot_product:.6f}")
    print("-------------------------------------------------")
    print("Payload Metadata:")
    print(json.dumps(cached_point.payload, indent=2))
    print("=================================================\n")

    # 4. Diagnostic heuristics
    if raw_cosine > 0.95 and query_text.strip().lower() != cached_text.strip().lower():
        print("[ANALYSIS] Ultra-high similarity (> 0.95) with text mismatch.")
        print("[CAUSE] Embedding model collapse on syntax or negation tokens.")
        print("[ACTION] Check if key qualifiers ('not', 'without', 'never') are absent in token attention.")
    elif 0.85 <= raw_cosine <= 0.92:
        print("[ANALYSIS] Hit occurred in the fuzzy boundary window (0.85 - 0.92).")
        print("[CAUSE] Global collection threshold set too low.")
        print(f"[ACTION] Elevate namespace threshold to at least {raw_cosine + 0.02:.4f}")
    else:
        print("[ANALYSIS] Cosine similarity within normal bounds.")
        print("[CAUSE] Semantic overlap present, but context metadata (e.g., user role, OS, environment) missing.")
        print("[ACTION] Ensure metadata filtering is enforced alongside vector similarity.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Triage semantic cache false positives.")
    parser.add_argument("--query", required=True, help="The query that generated the bad hit")
    parser.add_argument("--point-id", required=True, help="The vector ID in Qdrant that was hit")
    parser.add_argument("--host", default="localhost", help="Qdrant host")
    parser.add_argument("--port", type=int, default=6333, help="Qdrant port")
    parser.add_argument("--collection", default="production_semantic_cache", help="Qdrant collection name")
    parser.add_argument("--model", default="BAAI/bge-small-en-v1.5", help="HuggingFace model string")

    args = parser.parse_args()
    run_triage(args.query, args.point_id, args.host, args.port, args.collection, args.model)
```

### Immediate Mitigation CLI Commands

**1. Hot-Purge the Bad Point from Qdrant Immediately:**
```bash
curl -X POST "http://localhost:6333/collections/production_semantic_cache/points/delete" \
  -H "Content-Type: application/json" \
  -d '{
    "points": ["<BAD_POINT_UUID>"]
  }'
```

**2. Invalidate Identical Query Hash in L1 Redis:**
```bash
redis-cli -u redis://localhost:6379 -n 0 DEL "l1:exact:$(echo -n 'The problematic query text' | sha256sum | awk '{print $1}')"
```

**3. Dynamically Raise Similarity Threshold via Runtime Configuration:**
```bash
# Push dynamic update to Redis Configuration Key monitored by Semantic Cache Proxy
redis-cli -u redis://localhost:6379 -n 0 HSET "config:cache_policy:v1" "similarity_threshold" "0.935"
```

---

## 3. Embedding & Semantic Drift Monitoring Checklist

Vector spaces degrade over time not because the embedding model changes, but because human language, user intents, product names, and vocabulary drift away from the distribution present when the index was initially generated and thresholded.

### Weekly Drift Verification Checklist

- [ ] **1. Vector Centroid Shift Audit**
  - Calculate the centroid vector of queries received over the last 7 rolling days:
    $$\vec{\mu}_{\text{week}} = \frac{1}{N}\sum_{i=1}^N \vec{v}_i$$
  - Compute cosine distance between $\vec{\mu}_{\text{week}}$ and the baseline centroid $\vec{\mu}_{\text{baseline}}$ established at launch.
  - **Threshold:** If $1 - \cos(\vec{\mu}_{\text{week}}, \vec{\mu}_{\text{baseline}}) > 0.08$, trigger warning. If $> 0.15$, trigger re-indexing and threshold recalibration.

- [ ] **2. Cache Invalidation Rate (Self-Correcting Drift)**
  - Verify if explicit eviction rates (due to user thumbs-down or upstream system regenerations) exceed **1.2%** of total hits.
  - Isolate top 20 evicted keys and perform n-gram cluster analysis on raw queries.

- [ ] **3. Distance Margin Compression Analysis**
  - Measure the average gap between the top nearest neighbor ($k_1$) and the runner-up neighbor ($k_2$):
    $$\Delta_k = \text{Sim}(q, k_1) - \text{Sim}(q, k_2)$$
  - A narrowing $\Delta_k$ indicates index overcrowding, where semantically distinct queries crowd into tight vector neighborhoods, increasing false-positive propensity.

- [ ] **4. Out-of-Vocabulary (OOV) and Tokenizer Truncation Audit**
  - Scan the input log for queries where subword tokenization splits words into $> 4$ fragments per word (e.g., new internal code names, new products, hash signatures).
  - High fragmentation drives false matches toward semantic zero vectors.

### Production Script: Golden Set Drift Evaluator

Run this continuous evaluation script against a verified "Golden Test Dataset" to catch threshold degradation during pipeline updates:

```python
import json
import sys
from typing import List, Dict, Any
import numpy as np
from sentence_transformers import SentenceTransformer

def run_golden_drift_eval(
    golden_dataset_path: str,
    model_name: str,
    base_threshold: float = 0.88
) -> bool:
    print(f"[*] Loading Golden Evaluation Dataset: {golden_dataset_path}")
    with open(golden_dataset_path, "r", encoding="utf-8") as f:
        golden_set: List[Dict[str, Any]] = json.load(f)

    encoder = SentenceTransformer(model_name)
    total_samples = len(golden_set)
    false_positives = 0
    false_negatives = 0
    true_positives = 0
    true_negatives = 0

    print(f"[*] Running inference across {total_samples} golden control pairs...")

    for case in golden_set:
        query_a = case["query_a"]
        query_b = case["query_b"]
        expected_match = case["should_match"]  # Boolean

        vec_a = encoder.encode(query_a)
        vec_b = encoder.encode(query_b)

        similarity = float(np.dot(vec_a, vec_b) / (np.linalg.norm(vec_a) * np.linalg.norm(vec_b)))
        predicted_match = similarity >= base_threshold

        if predicted_match and not expected_match:
            false_positives += 1
            print(f"[DRIFT DETECTED: FALSE POSITIVE] Score: {similarity:.4f} >= {base_threshold}")
            print(f"  Query A: {query_a}")
            print(f"  Query B: {query_b}")
        elif not predicted_match and expected_match:
            false_negatives += 1
            print(f"[EFFICIENCY DROP: FALSE NEGATIVE] Score: {similarity:.4f} < {base_threshold}")
            print(f"  Query A: {query_a}")
            print(f"  Query B: {query_b}")
        elif predicted_match and expected_match:
            true_positives += 1
        else:
            true_negatives += 1

    accuracy = (true_positives + true_negatives) / total_samples
    fp_rate = false_positives / (false_positives + true_negatives) if (false_positives + true_negatives) > 0 else 0.0

    print("\n================ EVALUATION SUMMARY ================")
    print(f"Total Test Cases:      {total_samples}")
    print(f"True Positives:        {true_positives}")
    print(f"True Negatives:        {true_negatives}")
    print(f"False Positives:       {false_positives}")
    print(f"False Negatives:       {false_negatives}")
    print(f"System Accuracy:       {accuracy * 100:.2f}%")
    print(f"False Positive Rate:   {fp_rate * 100:.2f}%")
    print("====================================================")

    # Enforcement: If False Positive Rate exceeds 0.5%, fail the build/check
    if fp_rate > 0.005:
        print("[!] CI/CD CRITICAL FAILURE: Semantic False Positive Rate exceeded 0.5% threshold.")
        return False
    
    print("[+] DRIFT CHECK PASSED: Vector distributions and thresholds conform to safety tolerances.")
    return True

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python golden_eval.py <golden_dataset.json> <model_name>")
        sys.exit(1)
    
    success = run_golden_drift_eval(sys.argv[1], sys.argv[2])
    sys.exit(0 if success else 1)
```

---

## 4. Enterprise ROI & Token Reduction Financial Model (Swipe File)

### Mathematical Formulation for Blended Unit Cost

The Blended Cost per Query ($C_{\text{blended}}$) calculates the amortized dollar cost per execution when accounting for multi-tier cache hits, compression reductions, and proxy compute overhead:

$$C_{\text{blended}} = (1 - R_{\text{hit}}) \cdot \left[ C_{\text{LLM\_Input}} \cdot (1 - \alpha) + C_{\text{LLM\_Output}} \right] + R_{\text{hit}} \cdot C_{\text{cache\_hit}} + C_{\text{embed\_overhead}}$$

Where:
*   $R_{\text{hit}}$: Aggregate Cache Hit Ratio ($0.0 \le R_{\text{hit}} \le 1.0$)
*   $\alpha$: Prompt Token Pruning/Compression Ratio ($0.0 \le \alpha \le 1.0$)
*   $C_{\text{LLM\_Input}}$: Baseline raw input token cost from upstream LLM provider.
*   $C_{\text{LLM\_Output}}$: Baseline raw output token cost from upstream LLM provider.
*   $C_{\text{cache\_hit}}$: Redis + Vector Search I/O read cost amortized per request ($\approx \$0.000002$).
*   $C_{\text{embed\_overhead}}$: Local or API cost to produce the vector embedding ($\approx \$0.00000013$ using `bge-small` self-hosted on CPU/T4).

---

### Monthly Financial Projection Table

*Assumptions: 100,000,000 requests per month. Average prompt size: 1,500 input tokens. Average completion size: 500 output tokens. Standard pricing: GPT-4o (\$2.50/M input, \$10.00/M output). Claude 3.5 Sonnet (\$3.00/M input, \$15.00/M output).*

| Architecture Scenario | Aggregate Hit Rate ($R_{\text{hit}}$) | Token Compression ($\alpha$) | GPT-4o Monthly Spend | Claude 3.5 Sonnet Monthly Spend | Cache Infrastructure Cost | Net Monthly Savings (GPT-4o) | Net Monthly Savings (Claude) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Baseline (No Cache)** | 0.0% | 0.0% | \$875,000 | \$1,200,000 | \$0 | \$0 (0%) | \$0 (0%) |
| **Tier 1 (L1 Exact Match Only)** | 18.0% | 0.0% | \$717,500 | \$984,000 | \$1,450 | \$156,050 (17.8%) | \$214,550 (17.9%) |
| **Tier 2 (L1 + L2 Semantic Cache)** | 48.0% | 0.0% | \$455,000 | \$624,000 | \$3,800 | \$416,200 (47.6%) | \$572,200 (47.7%) |
| **Tier 3 (Semantic Cache + Pruning)**| **58.0%** | **28.0%** | **\$307,860** | **\$422,040** | **\$4,600** | **\$562,540 (64.3%)** | **\$773,360 (64.4%)** |
| **Tier 4 (Maximized Optimization)** | **72.0%** | **35.0%** | **\$191,100** | **\$261,900** | **\$5,900** | **\$677,900 (77.5%)** | **\$932,200 (77.7%)** |

---

### Executive Swipe File: CFO & VP of Engineering Justification Memo

```markdown
MEMORANDUM

TO: CFO, VP of Engineering
FROM: Principal AI Systems Architect
DATE: October 24, 2024
SUBJECT: Enterprise LLM Cost Optimization & P99 Latency Mitigation Architecture

EXECUTIVE SUMMARY:
Our production generative AI pipelines currently incur $875,000 per month in upstream 
API billing at 100M monthly requests, with an average P99 Time-to-First-Token (TTFT) of 
1,850ms. 

By deploying an in-line, proxy-based L1/L2 Semantic Caching and Token Pruning Engine, 
we can permanently reduce LLM API expenditures by 64.3% to 77.5%, yielding a net minimum 
savings of $562,540 monthly ($6.75M annualized), while collapsing P99 response latencies 
for cached queries from 1,850ms down to 28ms.

FINANCIAL IMPACT:
1. Current Run-Rate: $10,500,000 / year on upstream model providers.
2. Fully Loaded Infrastructure Cost: Operating a dedicated 3-node Redis cluster and a 
   3-node Qdrant vector cluster requires $4,600/month ($55,200/year) in compute and 
   RAM allocations.
3. Net Annualized Bottom-Line Savings: $6,695,280 (121x ROI on infrastructure overhead).
4. Amortization / Payback Period: Immediate (< 4 days post-cutover).

SYSTEM RELIABILITY & USER EXPERIENCE GAINS:
- Downstream Fallback Rate: Overall traffic routed to OpenAI/Anthropic will decrease by 
  up to 72%, directly insulating our core product from third-party outages, tier-based 
  rate limits, and upstream degradation incidents.
- Edge Latency: P50 latency drops from 820ms to 11.7ms; P99 latency drops from 1,850ms 
  to 70.7ms for cached requests.
- Safety & Precision Guarantee: The semantic threshold is cryptographically isolated via 
  role-based and tenant-isolated metadata partitions, guaranteeing zero cross-tenant 
  data leakage and an audited False Positive Rate (FPR) below 0.5%.

IMPLEMENTATION PHASING:
- Phase 1 (Week 1-2): Passive dark-launch routing behind feature flag; shadow vector 
  indexing without cache egress (determines production similarity distribution).
- Phase 2 (Week 3): Activate L1 exact-match cache (immediate 18% cost reduction).
- Phase 3 (Week 4): Activate L2 semantic cache at high threshold (τ = 0.92); enable 
  dynamic prompt token pruning.

RECOMMENDATION:
Authorize procurement of the dedicated caching tier instances ($4,600/mo) and schedule 
Phase 1 deployment for immediate implementation.
```

---

## 5. Production Prometheus Alerts & Grafana Dashboard JSON Specs

### Production Alerting Rules (`prometheus_alerts.yml`)

Save this file to your Prometheus rule configuration directory (e.g., `/etc/prometheus/rules/semantic_cache.yml`):

```yaml
groups:
  - name: semantic_cache_performance_and_safety
    rules:
      - alert: SemanticCacheHitRatioDegradation
        expr: (sum(rate(semantic_cache_requests_total{status="hit"}[15m])) / sum(rate(semantic_cache_requests_total[15m]))) < 0.25
        for: 10m
        labels:
          severity: warning
          team: platform-ai
        annotations:
          summary: "Semantic cache hit ratio dropped below 25%"
          description: "Aggregate cache hit ratio over the last 15 minutes is {{ $value | humanizePercentage }}. Check for upstream query pattern shifts, embedding drift, or invalid threshold updates."

      - alert: L2VectorSearchLatencySpike
        expr: histogram_quantile(0.95, sum(rate(semantic_cache_stage_duration_seconds_bucket{stage="l2_vector_search"}[5m

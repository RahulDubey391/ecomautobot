# Module 1: Complete Semantic Caching Architecture & Mental Models

Production-grade semantic caching is not a simple key-value lookaside layer. When operating at enterprise throughput (5,000+ requests per second), semantic caching functions as an autonomous, multi-tiered decision engine. It evaluates query intent, input canonicalization, multi-tenant boundaries, vector proximity, and dynamic staleness—all within a strict sub-15ms budget.

This playbook provides the complete systems architecture, underlying mathematical invariants, and zero-compromise production code required to deploy a dual-tier (L1 Blake3 / L2 HNSW) semantic cache.

---

## 1. Executive Systems Architecture

### 1.1 Dual-Tier Cache Topology

The engine splits retrieval into two discrete physical tiers:

1. **L1 Tier (Deterministic Blake3 Exact Match):** Operates entirely in memory (Redis Cluster / RAM). It executes in under **1.2ms** by evaluating a 256-bit Blake3 cryptographic hash generated from a canonicalized payload string (prompt text, temperature, system instructions, and target model identifier).
2. **L2 Tier (HNSW Vector Semantic Match):** Operates within an approximate nearest neighbor (ANN) vector database (e.g., Qdrant, Redis Vector Search, Milvus). It maps high-dimensional dense embeddings (`text-embedding-3-small` at 1536 dimensions) using Hierarchical Navigable Small World (HNSW) graphs. It resolves semantically equivalent prompts in **8ms to 14ms**, subject to strict cosine similarity thresholds and metadata access-control pre-filters.

```
Incoming Request: {tenant_id, prompt, model, temperature, tools}
                               │
                               ▼
        ┌──────────────────────────────────────────────┐
        │ 1. Canonicalizer & Parameter Normalizer      │
        └──────────────────────┬───────────────────────┘
                               │ Canonical String
                               ▼
        ┌──────────────────────────────────────────────┐
        │ 2. Blake3 Fast Fingerprinting (L1 Key Gen)   │
        └──────────────────────┬───────────────────────┘
                               │
               L1 Cache Read (Redis RAM Lookup)
                               │
                 ┌─────────────┴─────────────┐
                 │                           │
          [Cache Hit (P99: 1.2ms)]    [Cache Miss]
                 │                           │
                 │ Embed Prompt Payload      │
                 ▼                           ▼
        ┌──────────────────────────────────────────────┐
        │ 3. Generate Dense Embedding Vector           │
        └──────────────────────┬───────────────────────┘
                               │ 1536-dim Float32 Vector
                               ▼
        ┌──────────────────────────────────────────────┐
        │ 4. L2 HNSW ANN Search (Tenant Scoped)        │
        └──────────────────────┬───────────────────────┘
                               │
          Evaluate Cosine Distance vs Threshold (τ)
                               │
                 ┌─────────────┴─────────────┐
                 │                           │
       Sim >= τ [L2 Cache Hit]     Sim < τ [L2 Cache Miss]
       (Latency: 9ms - 14ms)                 │
                 │                           ▼
                 │            ┌────────────────────────────────┐
                 │            │ 5. Upstream LLM Fallback Call  │
                 │            │    (OpenAI, Anthropic, vLLM)   │
                 │            │    Latency: 600ms - 3,500ms    │
                 │            └──────────────┬─────────────────┘
                 │                           │
                 │                     Write Response
                 │                           │
                 │            ┌──────────────┴─────────────────┐
                 │            │ 6. Async L1/L2 Write-Through   │
                 │            │    + Dynamic TTL Attribution   │
                 │            └──────────────┬─────────────────┘
                 │                           │
                 ▼                           ▼
        ┌──────────────────────────────────────────────┐
        │ 7. Construct & Return Standard ChatResponse  │
        └──────────────────────────────────────────────┘
```

### 1.2 Latency Budgets & SLA Allocations

Every microsecond spent in the caching infrastructure reduces the real-time buffer of your application. The strict latency allocation budget must be maintained across the execution pipeline:

| Pipeline Stage | P50 Latency | P95 Latency | P99 Latency | Failure Fallback Mode |
| :--- | :--- | :--- | :--- | :--- |
| Canonicalization & Normalization | 0.08ms | 0.15ms | 0.25ms | Bypass L1; proceed directly to L2 |
| L1 Redis Cluster Exact Read | 0.45ms | 0.90ms | 1.20ms | Degrade to L2 Semantic Check |
| Embedding Generation (`text-embedding-3-small`) | 4.50ms | 7.50ms | 9.80ms | Degrade to Upstream LLM Fallback |
| L2 HNSW Graph ANN Read (Pre-filtered) | 2.10ms | 4.20ms | 5.50ms | Fallback to Upstream LLM |
| Complete Cache Retrieval Path (L1 Hit) | 0.53ms | 1.05ms | 1.45ms | N/A (Response Returned) |
| Complete Cache Retrieval Path (L2 Hit) | 7.13ms | 12.75ms | 16.95ms | N/A (Response Returned) |
| Upstream LLM Fallback Call | 850.00ms | 2,100.00ms | 4,200.00ms | Downstream Circuit Breaker Error |

---

## 2. L1 Exact Match Tier: Deterministic Blake3 Pipeline

### 2.1 Why Blake3 Over SHA-256 or MD5?

* **SIMD Parallelism:** Blake3 operates via tree hashing, dynamically leveraging AVX-512 and AVX2 registers. It processes up to 6.8 GB/sec per core, compared to 0.45 GB/sec for standard SHA-256 and 0.55 GB/sec for MD5.
* **Cryptographic Collision Resistance:** Blake3 maintains a strict 128-bit security level against collision attacks (equivalent to standard SHA-256), entirely eliminating the risk of synthetic hash collision exploits across user prompts.
* **Deterministic Output Stability:** Its continuous Merkle-tree design eliminates output variances across arbitrary buffer sizing.

```
Hash Algorithm Throughput Comparison (Single-Thread, Standard x86_64 Core):

Blake3    [████████████████████████████████████████] ~6,800 MB/s
MD5       [███                                     ] ~550 MB/s
SHA-1     [████                                    ] ~720 MB/s
SHA-256   [██                                      ] ~450 MB/s
```

### 2.2 Input Canonicalization Engine

Exact matching fails in production if queries like `{"prompt": "Hello world"}` and `{"prompt": "hello world  \n"}` generate different keys. The canonicalization engine guarantees deterministic outputs across arbitrary incoming JSON structures.

#### Canonicalization Rules

1. **Role Flattening & Token Concatenation:** Normalize system, user, and assistant message objects into continuous sequences delimited by strictly unreserved ASCII delimiters (`\x1E` Record Separator).
2. **Whitespace Normalization:** Strip leading, trailing, and repeated sequential whitespace tokens (`[ \t\r\n]+` mapped to single space `' '`), unless enclosed within explicit code block enclosures (triple backticks).
3. **Hyperparameter Sorting & Rounding:** Hyperparameters (`temperature`, `top_p`, `presence_penalty`) directly alter generation distributions. Round float values to two decimal points and sort keys alphabetically. Floating point variance (`0.70000001` vs `0.7`) must resolve identically.
4. **Tool/Function Signature Hashing:** Sort schemas for external tools by `function.name` prior to hashing to prevent random dictionary ordering from invalidating the cache.

### 2.3 Production Implementation: Canonicalizer & L1 Cache Worker

Below is the complete, self-contained Python production module implementing the Canonicalizer and L1 Blake3 Cache Driver with Redis.

```python
"""
core_l1_canonicalizer.py
Production-grade Canonicalization and L1 Blake3 Exact Match Engine.
Dependencies: redis>=5.0.0, blake3>=0.3.3, pydantic>=2.0.0
"""

import json
import re
from typing import Any, Dict, List, Optional
from blake3 import blake3
import redis


class LLMRequestPayload:
    """Standardized representation of an inbound LLM invocation payload."""
    def __init__(
        self,
        tenant_id: str,
        model: str,
        messages: List[Dict[str, str]],
        temperature: float = 0.0,
        top_p: float = 1.0,
        tools: Optional[List[Dict[str, Any]]] = None,
    ):
        self.tenant_id = tenant_id
        self.model = model.strip().lower()
        self.messages = messages
        self.temperature = round(float(temperature), 2)
        self.top_p = round(float(top_p), 2)
        self.tools = tools or []


class L1Canonicalizer:
    """Serializes arbitrary prompt parameters into a strictly uniform canonical byte string."""
    
    RECORD_SEPARATOR = "\x1E"
    UNIT_SEPARATOR = "\x1F"

    @classmethod
    def _clean_whitespace(cls, text: str) -> str:
        # Preserve code blocks (triple backticks) while normalizing running prose
        parts = re.split(r"(```[\s\S]*?```)", text)
        for i in range(len(parts)):
            if not parts[i].startswith("```"):
                parts[i] = re.sub(r"\s+", " ", parts[i]).strip()
        return "".join(parts)

    @classmethod
    def canonicalize(cls, payload: LLMRequestPayload) -> bytes:
        # Step 1: Normalize Messages
        normalized_messages = []
        for msg in payload.messages:
            role = msg.get("role", "").strip().lower()
            content = cls._clean_whitespace(msg.get("content", ""))
            normalized_messages.append(f"{role}{cls.UNIT_SEPARATOR}{content}")
        serialized_messages = cls.RECORD_SEPARATOR.join(normalized_messages)

        # Step 2: Normalize and sort tools
        sorted_tools = []
        if payload.tools:
            sorted_tools = sorted(payload.tools, key=lambda x: x.get("function", {}).get("name", ""))
        serialized_tools = json.dumps(sorted_tools, sort_keys=True, separators=(",", ":"))

        # Step 3: Construct the immutable signature block
        signature = (
            f"tenant:{payload.tenant_id}{cls.RECORD_SEPARATOR}"
            f"model:{payload.model}{cls.RECORD_SEPARATOR}"
            f"temp:{payload.temperature:.2f}{cls.RECORD_SEPARATOR}"
            f"top_p:{payload.top_p:.2f}{cls.RECORD_SEPARATOR}"
            f"tools:{serialized_tools}{cls.RECORD_SEPARATOR}"
            f"messages:{serialized_messages}"
        )
        return signature.encode("utf-8")

    @classmethod
    def compute_hash(cls, payload: LLMRequestPayload) -> str:
        canonical_bytes = cls.canonicalize(payload)
        hasher = blake3(canonical_bytes)
        return hasher.hexdigest()


class L1CacheManager:
    """Executes high-throughput L1 deterministic reads and writes against Redis."""
    
    def __init__(self, redis_client: redis.Redis, default_ttl_seconds: int = 86400):
        self.redis = redis_client
        self.default_ttl = default_ttl_seconds

    def _build_redis_key(self, tenant_id: str, hash_signature: str) -> str:
        return f"llm_cache:l1:{tenant_id}:{hash_signature}"

    def get(self, payload: LLMRequestPayload) -> Optional[Dict[str, Any]]:
        hash_signature = L1Canonicalizer.compute_hash(payload)
        key = self._build_redis_key(payload.tenant_id, hash_signature)
        cached_bytes = self.redis.get(key)
        if not cached_bytes:
            return None
        return json.loads(cached_bytes.decode("utf-8"))

    def set(
        self,
        payload: LLMRequestPayload,
        response_payload: Dict[str, Any],
        ttl_seconds: Optional[int] = None,
    ) -> None:
        hash_signature = L1Canonicalizer.compute_hash(payload)
        key = self._build_redis_key(payload.tenant_id, hash_signature)
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl
        serialized = json.dumps(response_payload, separators=(",", ":"))
        self.redis.setex(name=key, time=ttl, value=serialized)
```

---

## 3. L2 Semantic Tier: HNSW Vector Search & Math Engine

When queries differ by syntax, phrasing, or formatting, L1 misses. The request drops to the L2 Vector Tier, which projects the semantic intent into $\mathbb{R}^D$ and queries an approximate nearest neighbor (ANN) index.

### 3.1 Vector Index Geometry: HNSW Configurations

The Hierarchical Navigable Small World (HNSW) graph organizes vectors across multi-layered skip-lists. The bottom layer ($l_0$) contains all vectors; each ascending layer contains an exponentially decaying subset, creating highway links for fast routing.

```
Layer 2: [ Node A ] ---------------------------------------------> [ Node Z ]
               │                                                          │
Layer 1: [ Node A ] ---------------> [ Node M ] -----------------> [ Node Z ]
               │                          │                               │
Layer 0: [ Node A ] -> [ Node D ] -> [ Node M ] -> [ Node P ] -> [ Node Z ]
```

To configure HNSW for semantic caching at sub-10ms latencies without recall collapse, use these production parameters:

* `M` (Max bidirectional links per node per layer): Set to `32`. (Range: 16–64). Higher values improve recall for high-dimensional vectors (e.g., 1536 dims) at the cost of higher index build times and memory overhead.
* `efConstruction` (Size of the dynamic candidate list during graph indexing): Set to `256`. Ensures that the indexing engine checks 256 nearest neighbors when creating edges, preventing orphaned nodes and broken clustering.
* `efSearch` (Size of the dynamic candidate list during query runtime): Set to `64`. Strips unnecessary branch sweeps while maintaining $>99.1\%$ recall relative to exact $k$-NN searches.

### 3.2 Metric Selection: Cosine vs. Inner Product vs. Euclidean

Semantic embeddings generated by OpenAI (`text-embedding-3-small`, `text-embedding-3-large`) and open-weights alternatives (`bge-large-en-v1.5`) are **unit-normalized** to an $L2$ length of 1.0 ($\|\mathbf{u}\|_2 = 1$).

Given normalized vectors $\mathbf{u}$ and $\mathbf{v}$:

$$\|\mathbf{u}\|_2 = \sqrt{\sum_{i=1}^{D} u_i^2} = 1.0, \quad \|\mathbf{v}\|_2 = 1.0$$

The relationships between Cosine Similarity ($S_C$), Inner Product ($IP$), and Squared Euclidean Distance ($D_E^2$) are:

$$S_C(\mathbf{u}, \mathbf{v}) = \frac{\mathbf{u} \cdot \mathbf{v}}{\|\mathbf{u}\|_2 \|\mathbf{v}\|_2} = \mathbf{u} \cdot \mathbf{v} = \sum_{i=1}^D u_i v_i$$

$$D_E^2(\mathbf{u}, \mathbf{v}) = \|\mathbf{u} - \mathbf{v}\|_2^2 = \|\mathbf{u}\|_2^2 + \|\mathbf{v}\|_2^2 - 2(\mathbf{u} \cdot \mathbf{v}) = 2 - 2(\mathbf{u} \cdot \mathbf{v}) = 2(1 - S_C(\mathbf{u}, \mathbf{v}))$$

**Production Choice:** Configure your vector engine to use **Cosine Similarity** or **Inner Product (Dot Product)** directly. Because unit-normalized vectors make Inner Product mathematically equivalent to Cosine Similarity, Inner Product avoids runtime vector magnitude calculations, saving CPU cycles at scale.

```
Vector Metric Performance Trade-Off:

Metric         Math Complexity                 Memory Overhead   Engine Native Optimization
──────────────────────────────────────────────────────────────────────────────────────────
Cosine         Dot Product / (||u|| * ||v||)   High (needs norm) AVX-512 SIMD
Inner Product  Sum(u_i * v_i)                  Low (no norm)     AVX-512 / BLAS GEMM (Fastest)
Euclidean (L2) Sqrt(Sum((u_i - v_i)^2))        Medium            Auto-vectorized
```

### 3.3 Similarity Threshold Calibration Matrix

Setting similarity thresholds requires balancing **False Positives (Type I: semantic mismatch returned to user)** and **False Negatives (Type II: missed cache hit, triggering unnecessary upstream LLM costs)**.

```
         Threshold Too Loose (< 0.88)           Optimal Zone (0.92 - 0.96)        Threshold Too Strict (> 0.98)
[ ---------------------------------------- | ------------------------------- | ------------------------------------- ]
  High False Positives (Hallucinated Hits)    Balanced Recall & Precision        Zero False Positives; High LLM Spend
  User gets incorrect, stale data             Cost slashed; accuracy preserved   Degrades to exact-match behavior
```

Use this calibration matrix based on prompt domain and functional risk:

| Domain / Workload | Strict Threshold ($\tau$) | Metric | Target SLA | Risk Profile / Notes |
| :--- | :--- | :--- | :--- | :--- |
| **Deterministic Code Gen / SQL** | **0.985** | Cosine | 12ms | Micro-changes (e.g., `ASC` vs `DESC` or variable renaming) completely change execution semantics. |
| **Legal / Compliance / Regulated**| **0.970** | Cosine | 14ms | Subtle semantic drift introduces compliance failure risks. High penalty for false positives. |
| **Medical / Clinical Advice** | **0.990** | Cosine | 10ms | Requires near-exact semantic matches. Any ambiguity must drop to upstream models. |
| **Factual QA / Product Support** | **0.935** | Cosine | 12ms | Matches paraphrased queries (e.g., "How do I reset my pass?" vs "I forgot my password"). |
| **Open-Ended Creative / Brainstorming**| **0.890** | Cosine | 15ms | High tolerance for variation. Maximizes cache hits and cost savings. |

### 3.4 Production Implementation: L2 Vector Cache (Qdrant Python Client)

The following production driver handles tenant-isolated collections, runs pre-filtered HNSW queries, and executes strict cosine threshold matches.

```python
"""
core_l2_vector_engine.py
Production L2 Vector Cache Engine utilizing Qdrant.
Dependencies: qdrant-client>=1.8.0, pydantic>=2.0.0
"""

from typing import Any, Dict, List, Optional
import uuid
from qdrant_client import QdrantClient
from qdrant_client.http import models


class L2VectorCacheManager:
    COLLECTION_NAME = "llm_semantic_cache_v1"
    VECTOR_DIMENSION = 1536  # Matches text-embedding-3-small

    def __init__(self, qdrant_url: str, api_key: Optional[str] = None):
        self.client = QdrantClient(url=qdrant_url, api_key=api_key, timeout=5.0)
        self._ensure_collection_exists()

    def _ensure_collection_exists(self) -> None:
        """Bootstraps the HNSW index schema if it does not already exist."""
        collections = self.client.get_collections().collections
        exists = any(c.name == self.COLLECTION_NAME for c in collections)
        
        if not exists:
            self.client.create_collection(
                collection_name=self.COLLECTION_NAME,
                vectors_config=models.VectorParams(
                    size=self.VECTOR_DIMENSION,
                    distance=models.Distance.COSINE,
                    on_disk=False,  # Keep graph in RAM for low latency
                ),
                hnsw_config=models.HnswConfigDiff(
                    m=32,
                    ef_construct=256,
                    full_scan_threshold=1000,
                ),
                optimizers_config=models.OptimizersConfigDiff(
                    indexing_threshold=20000,
                    memmap_threshold=50000,
                ),
            )
            # Create payload indexes to enable fast tenant-scoped pre-filtering
            self.client.create_payload_index(
                collection_name=self.COLLECTION_NAME,
                field_name="tenant_id",
                field_schema=models.PayloadSchemaType.KEYWORD,
            )
            self.client.create_payload_index(
                collection_name=self.COLLECTION_NAME,
                field_name="model",
                field_schema=models.PayloadSchemaType.KEYWORD,
            )

    def search_semantic_hit(
        self,
        tenant_id: str,
        model: str,
        query_vector: List[float],
        similarity_threshold: float = 0.935,
    ) -> Optional[Dict[str, Any]]:
        """
        Executes an L2 HNSW pre-filtered search. Returns the cached response payload 
        only if the score meets or exceeds the similarity threshold.
        """
        # Define strict tenant and model boundaries (pre-filter)
        tenant_filter = models.Filter(
            must=[
                models.FieldCondition(
                    key="tenant_id",
                    match=models.MatchValue(value=tenant_id),
                ),
                models.FieldCondition(
                    key="model",
                    match=models.MatchValue(value=model),
                ),
            ]
        )

        search_results = self.client.search(
            collection_name=self.COLLECTION_NAME,
            query_vector=query_vector,
            query_filter=tenant_filter,
            limit=1,
            score_threshold=similarity_threshold,
            search_params=models.SearchParams(
                hnsw_ef=64,  # Dynamic search window
                exact=False,  # Approximate nearest neighbor
            ),
        )

        if not search_results:
            return None

        top_match = search_results[0]
        return {
            "cached_response": top_match.payload.get("response"),
            "similarity_score": top_match.score,
            "original_prompt": top_match.payload.get("prompt"),
            "vector_id": top_match.id,
        }

    def write_semantic_entry(
        self,
        tenant_id: str,
        model: str,
        prompt: str,
        embedding: List[float],
        response: Dict[str, Any],
        ttl_epoch_seconds: int,
    ) -> str:
        """Writes an embedding and its payload to the vector store."""
        point_id = str(uuid.uuid4())
        self.client.upsert(
            collection_name=self.COLLECTION_NAME,
            points=[
                models.PointStruct(
                    id=point_id,
                    vector=embedding,
                    payload={
                        "tenant_id": tenant_id,
                        "model": model,
                        "prompt": prompt,
                        "response": response,
                        "expires_at": ttl_epoch_seconds,
                    },
                )
            ],
        )
        return point_id
```

---

## 4. Multi-Tenant Isolation & Zero-Trust Access Control (ABAC)

Data leaks between tenants via a shared semantic cache can cause severe security and compliance failures. For example, if Tenant B receives a cached response to an internal query run by Tenant A containing proprietary code or trade secrets, this constitutes a serious vulnerability.

### 4.1 Tenant Partitioning Architecture

A production semantic cache must strictly enforce namespace isolation across every tier:

1. **L1 Storage Layer:** Every key stored in Redis uses a composite key format containing the validated tenant identifier: `llm_cache:l1:<tenant_id>:<blake3_hash>`. Even if a Blake3 collision occurred, memory access is strictly segregated by the tenant's key prefix.
2. **L2 Vector Layer (Pre-Filtering vs. Post-Filtering):**
   * *Never use post-filtering* (searching the top $K$ nearest neighbors globally and then discarding results that do not belong to the tenant). Post-filtering can drop all results if other tenants dominate the neighborhood, causing high cache misses despite valid cached data existing deeper in the graph.
   * *Always use pre-filtering.* The vector engine evaluates the payload boolean filter `tenant_id == X` during graph traversal, ensuring it only considers nodes belonging to that tenant.
3. **Cryptographic Salt Separation:** In high-compliance environments, each tenant has a distinct cryptographic salt appended to their payload during L1 canonicalization, preventing identical prompts across different tenants from generating identical keys.

```
Multi-Tenant Request Isolation Topology:

[Inbound Request] ──> Extract & Validate JWT Auth Context
                            │
                            ├───> Tenant A: Inject salt_A -> Partition: "tenant_A"
                            │      └──> Redis: "llm_cache:l1:tenant_A:*"
                            │      └──> HNSW: Search WHERE tenant_id == "tenant_A"
                            │
                            └───> Tenant B: Inject salt_B -> Partition: "tenant_B"
                                   └──> Redis: "llm_cache:l1:tenant_B:*"
                                   └──> HNSW: Search WHERE tenant_id == "tenant_B"
```

### 4.2 Attribute-Based Access Control (ABAC) Metadata Schema

Every vector written to the L2 cache must include an authorization payload. When an incoming query executes, user-level security roles are resolved and applied directly to the vector query's pre-filter expression:

```json
{
  "id": "e581e18e-4a61-46bb-8e34-5858cfd3dcf7",
  "vector": [-0.0124, 0.0451, "...", 0.0089],
  "payload": {
    "tenant_id": "org_enterprise_acme",
    "project_id": "proj_internal_analytics",
    "acl_roles": ["finance_read", "executive_board"],
    "data_classification": "confidential",
    "model": "gpt-4o",
    "created_at": 1718000000,
    "expires_at": 1718086400,
    "response": {
      "role": "assistant",
      "content": "Q2 operational EBITDA finalized at $4.2M."
    }
  }
}
```

```python
# Translating user context into a secure L2 search filter
def construct_secure_abac_filter(
    tenant_id: str,
    project_id: str,
    user_roles: List[str]
) -> models.Filter:
    return models.Filter(
        must=[
            models.FieldCondition(
                key="tenant_id",
                match=models.MatchValue(value=tenant_id)
            ),
            models.FieldCondition(
                key="project_id",
                match=models.MatchValue(value=project_id)
            ),
            # ABAC Intersect: vector must have at least one role matching the user's roles
            models.FieldCondition(
                key="acl_roles",
                match=models.MatchAny(any=user_roles)
            ),
        ]
    )
```

---

## 5. Dynamic TTL Governance & Cache Invalidation Strategies

Static TTL setups (such as setting an arbitrary 24-hour expiration across all items) lead to either stale data issues or low cache hit rates. Production semantic caching uses dynamic, content-aware TTLs combined with event-driven invalidation paths.

### 5.1 Dynamic TTL Calculation Formula

Dynamic TTLs scale based on three factors: prompt volatility, temperature settings, and query complexity.

$$\text{TTL}_{\text{effective}} = \text{TTL}_{\text{base}} \times \Phi_{\text{volatility}} \times \left(1.0 - \frac{\text{Temperature}}{2.0}\right) \times \Psi_{\text{intent}}$$

* $\text{TTL}_{\text{base}}$: Base duration assigned to the organizational tier (e.g., standard defaults to 86,400 seconds).
* $\Phi_{\text{volatility}}$: Domain classification modifier:
  * Static definitions, code documentation, system prompts: `2.0` (extends TTL up to 48 hours).
  * Product inventory, general customer support QA: `1.0` (standard 24 hours).
  * Market data, financial updates, news-sensitive entities: `0.05` (drops TTL to ~1.2 hours).
* Temperature Penalty $\left(1.0 - \frac{\text{Temperature}}{2.0}\right)$: Reflects deterministic intent. Queries with `temperature: 0.0` maintain a full multiplier of `1.0`. Highly creative queries (`temperature: 1.0`) receive a multiplier of `0.5`, reducing cache retention to prioritize freshness.
* $\Psi_{\text{intent}}$: Adjusts for prompt length and token investment:
  * Queries exceeding 2,000 input tokens receive a `1.5` multiplier to prioritize cost savings on expensive

---
title: Building a Dual-Tier LLM Semantic Cache with Blake3 and HNSW Vector Search
published: true
tags: ai, python, machinelearning, devops
---

High-throughput LLM architectures frequently hit a double bottleneck: redundant upstream token consumption and unpredictable inference latency. When serving repetitive requests across automated workflows or conversational agents, naive in-memory string caching quickly breaks down. Subtle variances in whitespace, parameter ordering, or phrasing cause direct lookups to miss, sending unnecessary calls to upstream foundation models.

Conversely, generating a 1536-dimensional embedding on *every single* incoming prompt introduces vector compute latency that ruins real-time SLA targets. 

To bridge this gap at scale, production infrastructure requires a **dual-tier L1/L2 semantic cache** capable of sub-15ms response times while safely handling tenant isolation and non-deterministic prompts.

---

### ⚡ The Dual-Tier Topology

Instead of treating cache lookup as a single vector query, split the retrieval pipeline into two physical tiers:

1. **L1 Deterministic Tier (Blake3 Fast Fingerprint):** Evaluates a cryptographically strong, canonicalized hash of the payload in `< 1.5ms` via Redis RAM.
2. **L2 Semantic Tier (HNSW Vector Match):** Embeds the prompt and executes an approximate nearest neighbor (ANN) search across a Hierarchical Navigable Small World (HNSW) graph in `8ms - 14ms` when L1 misses.

```
Incoming Request: {tenant_id, prompt, model, temperature, tools}
                               │
                               ▼
        ┌──────────────────────────────────────────────┐
        │ 1. Canonicalizer & Parameter Normalizer      │
        └──────────────────────┬───────────────────────┘
                               │ Canonical Payload String
                               ▼
        ┌──────────────────────────────────────────────┐
        │ 2. Blake3 Fast Fingerprinting (L1 Key Gen)   │
        └──────────────────────┬───────────────────────┘
                               │
               L1 Cache Read (Redis RAM Lookup)
                               │
                 ┌─────────────┴─────────────┐
                 │                           │
          [Cache Hit: ~1.2ms]         [Cache Miss]
                                             │
                                             ▼
                                   Embed & Query L2 (HNSW)
```

---

### 🛠️ Step 1: Canonicalization & Blake3 L1 Hashing

Variations in JSON key ordering, trailing whitespace, and floating-point parameters can trigger false cache misses. Canonicalizing the request fingerprint ensures deterministic hashing before hitting Redis.

```python
import blake3
import json
from typing import Dict, Any

def canonicalize_request(tenant_id: str, payload: Dict[str, Any]) -> str:
    """
    Produces a deterministic string representation of the request context.
    """
    normalized_payload = {
        "tenant_id": tenant_id,
        "model": payload.get("model", "gpt-4o-mini").strip().lower(),
        "temperature": round(float(payload.get("temperature", 0.0)), 2),
        "prompt": " ".join(payload.get("prompt", "").split()).strip(),
        "tools": sorted(payload.get("tools", []))
    }
    return json.dumps(normalized_payload, sort_keys=True, separators=(",", ":"))

def generate_l1_cache_key(canonical_str: str) -> str:
    hasher = blake3.blake3(canonical_str.encode("utf-8"))
    return f"cache:l1:{hasher.hexdigest()}"
```

If the L1 key exists, return the cached completion immediately with a deterministic zero-token overhead.

---

### 🛠️ Step 2: HNSW L2 Semantic Similarity Routing

When L1 misses, check if an existing response is semantically equivalent within a tight cosine distance threshold (e.g., `>= 0.94` similarity). Guard against multi-tenant leaks by applying hard metadata pre-filters before vector traversal.

```python
import numpy as np

def evaluate_l2_semantic_hit(
    vector_store,
    query_embedding: list[float],
    tenant_id: str,
    similarity_threshold: float = 0.94
) -> dict | None:
    # Metadata pre-filtering guarantees multi-tenant isolation
    search_filter = {"tenant_id": {"$eq": tenant_id}}
    
    results = vector_store.search(
        query_vector=query_embedding,
        filter=search_filter,
        limit=1,
        score_threshold=similarity_threshold
    )
    
    if results:
        candidate = results[0]
        return {
            "completion": candidate.payload["completion"],
            "similarity": candidate.score,
            "cached": True
        }
    return None
```

---

### 📌 Production Architecture Rules

When deploying semantic caching microservices in high-concurrency systems, keep these guardrails in mind:

1. **Dynamic Temperature Thresholds:** Never perform semantic L2 lookups on requests where `temperature > 0.7`. High-entropy requests demand diverse outputs; semantic hits here lead to stale or repetitive responses.
2. **Tool-Call Signature Binding:** If your agent uses tool calling, serialize function declarations and arguments into the vector metadata. A query requesting JSON schema output must not match a plain-text prompt.
3. **TTL Asymmetry:** Assign shorter Time-to-Live (TTL) values to L2 vector indices (e.g., 24 hours) compared to high-confidence L1 hash keys to prevent drift across updated system prompts.

---

### 🚀 Ready to Deploy an End-to-End Optimization Layer?

If you want full, production-ready microservices equipped with FastAPI proxies, RedisVL integrations, token compression pipelines, and Docker deployment configs:

👉 **Explore the complete system:** [Production LLM Semantic Cache & Token Optimization Engine](https://pallavipanda.gumroad.com/l/semantic-cache-token-engine)
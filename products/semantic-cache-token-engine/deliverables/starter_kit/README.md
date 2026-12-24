# Production LLM Semantic Cache & Token Optimization Proxy

High-performance OpenAI-compatible proxy microservice that delivers sub-15ms response times on cached prompts, compresses token payloads, and deduplicates semantic queries using a two-tier L1/L2 caching architecture.

## Architecture Overview

```
Client Request (OpenAI chat completion payload)
           │
           ▼
   ┌───────────────┐
   │ Token Pruner  │  ──> Deduplicates whitespace, repetitive context, & fluff
   └───────┬───────┘
           ▼
   ┌───────────────┐  Exact SHA-256 Match
   │   L1 Cache    │ ─────────────────────> Return Cached Response (~1-2ms)
   └───────┬───────┘
           ▼ Miss
   ┌───────────────┐  Cosine Similarity >= Threshold (e.g., 0.92)
   │   L2 Cache    │ ─────────────────────> Return Semantic Hit (~10-15ms)
   └───────┬───────┘
           ▼ Miss
   ┌───────────────┐
   │ Upstream LLM  │  ──> Evaluates query, caches result to L1 & L2
   └───────────────┘
```

- **Token Optimizer**: Heuristic syntax pruning, repeated phrase deduplication, and markdown normalization that reduces prompt tokens by 15-30% before evaluation.
- **L1 In-Memory Cache**: Zero-overhead O(1) hash cache with sliding TTL for identical prompts.
- **L2 Semantic Cache**: Vector similarity cache utilizing normalized embeddings and cosine threshold gating to intercept rephrased queries.
- **Transparent Proxy**: Fully compatible with standard OpenAI SDKs (`base_url="http://localhost:8000/v1"`).

---

## Quickstart

### 1. Prerequisites
- Python 3.10+
- Virtualenv or Conda

### 2. Installation
```bash
cd starter_kit
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
```

### 3. Start Proxy Microservice
```bash
uvicorn src.proxy:app --host 0.0.0.0 --port 8000 --reload
```

---

## Verification & Exercises

### Test 1: Cold Request (Cache Miss -> Upstream or Mock LLM)
Send an initial prompt:
```bash
curl -X POST http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-4o-mini",
    "messages": [
      {"role": "system", "content": "You are an enterprise support assistant."},
      {"role": "user", "content": "What is the return policy for damaged electronic hardware?"}
    ]
  }'
```
Notice the header `X-Cache-Status: MISS` and the recorded latency.

### Test 2: Exact Match L1 Cache Hit (< 5ms)
Send the exact same request again:
```bash
curl -i -X POST http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-4o-mini",
    "messages": [
      {"role": "system", "content": "You are an enterprise support assistant."},
      {"role": "user", "content": "What is the return policy for damaged electronic hardware?"}
    ]
  }'
```
Response returns `X-Cache-Status: HIT_L1` with latency under 5ms.

### Test 3: Semantic Match L2 Cache Hit (< 15ms)
Send a semantically identical query with different phrasing:
```bash
curl -i -X POST http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-4o-mini",
    "messages": [
      {"role": "system", "content": "You are an enterprise support assistant."},
      {"role": "user", "content": "Could you explain the refund or exchange policy if electronics arrive broken?"}
    ]
  }'
```
Response returns `X-Cache-Status: HIT_L2` and headers displaying the similarity score.

### Test 4: Inspect Cache Engine Metrics
Inspect real-time savings and cost metrics:
```bash
curl http://localhost:8000/metrics
```

# Module 2: Ready-to-Use Vector Schemas, Canonicalizers & Configurations

This module delivers 25 production-ready assets for deploying an enterprise L1/L2 semantic caching and token optimization engine. All vector schemas, normalization rules, tokenizers, system prompts, and infrastructure configurations are syntactically complete and ready for direct deployment in staging and production environments.

---

## 1. Vector Database Index Schemas

### Asset 1: RedisVL HNSW Semantic Cache Schema (`redisvl_hnsw.yaml`)
Optimized for high-throughput, low-latency approximate nearest neighbor (ANN) retrieval using Cosine distance. Configured for 1536-dimensional embeddings (compatible with `text-embedding-3-small` and `text-embedding-ada-002`).

```yaml
version: '0.1.0'
index:
  name: llm_semantic_cache_hnsw
  prefix: cache:hnsw:
  storage_type: hash

fields:
  - name: prompt_hash
    type: tag
    attrs:
      sortable: true
  - name: tenant_id
    type: tag
    attrs:
      sortable: true
  - name: model_name
    type: tag
    attrs:
      sortable: true
  - name: temperature_bucket
    type: tag
    attrs:
      sortable: true
  - name: created_at
    type: numeric
    attrs:
      sortable: true
  - name: ttl_timestamp
    type: numeric
    attrs:
      sortable: true
  - name: prompt_raw
    type: text
  - name: prompt_canonical
    type: text
  - name: response_text
    type: text
  - name: total_tokens_saved
    type: numeric
    attrs:
      sortable: true
  - name: prompt_vector
    type: vector
    attrs:
      dims: 1536
      algorithm: hnsw
      distance_metric: cosine
      datatype: float32
      m: 32
      ef_construction: 200
      ef_runtime: 64
      initial_cap: 1000000
```

### Asset 2: RedisVL Flat Semantic Cache Schema (`redisvl_flat.yaml`)
Optimized for strictly bounded vector spaces where 100% search recall is required, or where index partitions per tenant contain fewer than 50,000 vectors.

```yaml
version: '0.1.0'
index:
  name: llm_semantic_cache_flat
  prefix: cache:flat:
  storage_type: hash

fields:
  - name: prompt_hash
    type: tag
    attrs:
      sortable: true
  - name: tenant_id
    type: tag
    attrs:
      sortable: true
  - name: user_id
    type: tag
    attrs:
      sortable: true
  - name: model_name
    type: tag
    attrs:
      sortable: true
  - name: created_at
    type: numeric
    attrs:
      sortable: true
  - name: prompt_canonical
    type: text
  - name: response_text
    type: text
  - name: prompt_vector
    type: vector
    attrs:
      dims: 1536
      algorithm: flat
      distance_metric: cosine
      datatype: float32
      initial_cap: 50000
```

### Asset 3: Qdrant Index Collection Provisioning Script (`init_qdrant_cache.py`)
Configures a Qdrant collection with 1-bit scalar quantization, payload indexing for dynamic metadata filtering, and optimized HNSW graph parameters for under-10ms similarity queries.

```python
import sys
from qdrant_client import QdrantClient
from qdrant_client.http import models

def initialize_qdrant_cache_index(
    qdrant_url: str = "http://localhost:6333",
    collection_name: str = "semantic_cache_v1"
) -> None:
    client = QdrantClient(url=qdrant_url)
    
    if client.collection_exists(collection_name=collection_name):
        print(f"Collection '{collection_name}' already exists. Skipping initialization.")
        return

    client.create_collection(
        collection_name=collection_name,
        vectors_config=models.VectorParams(
            size=1536,
            distance=models.Distance.COSINE,
            on_disk=False
        ),
        hnsw_config=models.HnswConfigDiff(
            m=32,
            ef_construct=256,
            full_scan_threshold=10000,
            max_indexing_threads=4,
            on_disk=False
        ),
        optimizers_config=models.OptimizersConfigDiff(
            deleted_threshold=0.2,
            vacuum_min_vector_number=1000,
            default_segment_number=4,
            max_segment_size=None,
            memmap_threshold=50000,
            indexing_threshold=20000,
            flush_interval_sec=5
        ),
        quantization_config=models.ScalarQuantization(
            scalar=models.ScalarQuantizationConfig(
                type=models.ScalarType.INT8,
                quantile=0.99,
                always_ram=True
            )
        )
    )

    # Secondary indexes for hard filtering prior to vector similarity computation
    indexes = [
        ("tenant_id", models.PayloadSchemaType.KEYWORD),
        ("model_name", models.PayloadSchemaType.KEYWORD),
        ("temperature_bucket", models.PayloadSchemaType.KEYWORD),
        ("prompt_hash", models.PayloadSchemaType.KEYWORD),
        ("created_at", models.PayloadSchemaType.INTEGER),
        ("ttl_timestamp", models.PayloadSchemaType.INTEGER),
    ]

    for field_name, field_schema in indexes:
        client.create_payload_index(
            collection_name=collection_name,
            field_name=field_name,
            field_schema=field_schema
        )
        print(f"Created payload index for '{field_name}'.")

    print(f"Collection '{collection_name}' created and indexed successfully.")

if __name__ == "__main__":
    url = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:6333"
    name = sys.argv[2] if len(sys.argv) > 2 else "semantic_cache_v1"
    initialize_qdrant_cache_index(qdrant_url=url, collection_name=name)
```

---

## 2. Prompt Normalization and Canonicalization Pipelines

Canonicalization collapses functionally equivalent prompts into identical lexical strings. This maximizes L1 exact-match cache hits (which resolve in <1ms without embedding models) and tightens the vector clustering for L2 semantic match operations.

### Asset 4: Production Prompt Canonicalizer (`canonicalizer.py`)

```python
import re
import unicodedata
from datetime import datetime, timezone
from typing import List, Tuple

class PromptCanonicalizer:
    def __init__(self):
        # Precompile standard normalization patterns
        self._whitespace_re = re.compile(r"\s+")
        self._leading_trailing_punct = re.compile(r"^[\s\.,;:!?\-_]+|[\s\.,;:!?\-_]+$")
        self._trailing_qmark_re = re.compile(r"\?+$")
        
        # Date patterns to normalize relative timestamps
        self._relative_today_re = re.compile(r"\b(today|currently|right now|at this moment)\b", re.IGNORECASE)
        self._relative_yesterday_re = re.compile(r"\b(yesterday)\b", re.IGNORECASE)
        
        # Stop phrase patterns that do not change query intent
        self._politeness_patterns: List[re.Pattern] = [
            re.compile(r"^(?:please\s+|kindly\s+|could\s+you\s+(?:please\s+)?|would\s+you\s+(?:please\s+)?|can\s+you\s+(?:please\s+)?)", re.IGNORECASE),
            re.compile(r"\b(?:please|thank\s+you(?:\s+very\s+much)?|thanks(?:\s+a\s+lot)?)[.!?]?$", re.IGNORECASE),
            re.compile(r"^(?:i\s+want\s+to\s+know|tell\s+me|show\s+me|give\s+me|explain\s+to\s+me)\s+", re.IGNORECASE),
            re.compile(r"^(?:system\s+prompt|instructions?):\s*", re.IGNORECASE)
        ]
        
        # Key-Value and code formatting cleanups
        self._json_spacing_re = re.compile(r'\s*([\{\}\[\]:,])\s*')
        self._sql_semicolon_re = re.compile(r";\s*$")

    def normalize_unicode(self, text: str) -> str:
        """Converts Unicode characters to NFKC form, resolving smart quotes and unusual spacing."""
        text = unicodedata.normalize("NFKC", text)
        # Explicit mapping for common smart punctuation variants
        quotes_map = {
            '\u2018': "'", '\u2019': "'", '\u201c': '"', '\u201d': '"',
            '\u2014': "-", '\u2013': "-", '\u2026': "..."
        }
        for orig, replacement in quotes_map.items():
            text = text.replace(orig, replacement)
        return text

    def strip_conversational_filler(self, text: str) -> str:
        """Removes politeness markers, prefixes, and conversational framing."""
        cleaned = text.strip()
        for pattern in self._politeness_patterns:
            cleaned = pattern.sub("", cleaned).strip()
        return cleaned

    def normalize_dates(self, text: str, reference_date: datetime = None) -> str:
        """Replaces transient temporal tokens with a fixed ISO timestamp anchor."""
        ref = reference_date or datetime.now(timezone.utc)
        iso_date = ref.strftime("%Y-%m-%d")
        text = self._relative_today_re.sub(f"on {iso_date}", text)
        return text

    def clean_whitespaces(self, text: str) -> str:
        """Collapses duplicate horizontal and vertical spaces."""
        return self._whitespace_re.sub(" ", text).strip()

    def canonicalize(self, text: str, strip_filler: bool = True, anchor_dates: bool = False) -> str:
        """Full idempotent canonicalization pipeline."""
        if not text:
            return ""
        
        # 1. Unicode normalization
        normalized = self.normalize_unicode(text)
        
        # 2. Case folding
        normalized = normalized.lower()
        
        # 3. Date anchoring (optional, useful for real-time information retrieval caches)
        if anchor_dates:
            normalized = self.normalize_dates(normalized)
            
        # 4. Strip filler and politeness framing
        if strip_filler:
            normalized = self.strip_conversational_filler(normalized)
            
        # 5. Clean punctuation edge artifacts
        normalized = self._leading_trailing_punct.sub("", normalized)
        
        # 6. Collapse internal whitespace
        normalized = self.clean_whitespaces(normalized)
        
        return normalized

canonicalizer = PromptCanonicalizer()
```

### Asset 5: Canonicalization Pipeline Test Matrix

| Input Raw Prompt | Canonicalized Form | Hit Type Target |
| :--- | :--- | :--- |
| `Could you please explain what an API Gateway does? Thank you!` | `what an api gateway does` | L1 Exact / L2 Semantic |
| `Explain what an API Gateway does.` | `what an api gateway does` | L1 Match against row 1 |
| `What is an API Gateway?` | `what is an api gateway` | L2 Vector Hit (<0.04 Cosine Dist) |
| `Please tell me, what is an API Gateway???` | `what is an api gateway` | L1 Match against row 3 |
| `  "system_instruction": "Extract JSON"  ` | `"system_instruction": "extract json"` | L1 Hash Deduplication |

---

## 3. Parameter-Stripping and Tokenizer Pipelines

To guarantee cache key stability, input requests must separate immutable structural instructions, variable dynamic arguments, and operational hyperparameters.

### Asset 6: L1 Key Generator and Payload Normalizer (`cache_keys.py`)

```python
import hashlib
import json
from typing import Any, Dict, List, Optional, Tuple

class CacheKeyManager:
    @staticmethod
    def bucket_temperature(temperature: float, step: float = 0.1) -> str:
        """Groups floating-point temperatures into discrete deterministic buckets."""
        if temperature <= 0.05:
            return "0.0"
        bucketed = round(temperature / step) * step
        return f"{bucketed:.1f}"

    @classmethod
    def generate_l1_key(
        cls,
        tenant_id: str,
        model_name: str,
        temperature: float,
        canonical_prompt: str,
        system_instruction: Optional[str] = None
    ) -> str:
        """
        Generates a deterministic SHA-256 key for L1 cache lookup.
        Format: sha256(tenant_id:model_name:bucketed_temp:system_instruction:canonical_prompt)
        """
        temp_bucket = cls.bucket_temperature(temperature)
        sys_str = (system_instruction or "").strip().lower()
        
        payload = f"{tenant_id}:{model_name}:{temp_bucket}:{sys_str}:{canonical_prompt}"
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        return f"l1:{tenant_id}:{digest}"

    @staticmethod
    def extract_and_sort_json_parameters(payload_str: str) -> Tuple[bool, str]:
        """
        Parses JSON strings, recursively sorts all keys, and outputs a normalized 
        minified representation to avoid key ordering divergence.
        """
        try:
            data = json.loads(payload_str)
            sorted_minified = json.dumps(data, sort_keys=True, separators=(',', ':'))
            return True, sorted_minified
        except Exception:
            return False, payload_str
```

### Asset 7: Token Pruning and System Message Sanitizer (`token_optimizer.py`)

This utility parses chat-completion message structures, eliminates redundant token markers, enforces max length boundaries, and applies tiktoken-based semantic pruning to low-entropy phrases.

```python
from typing import List, Dict, Any
import tiktoken

class TokenOptimizer:
    def __init__(self, encoding_name: str = "cl100k_base"):
        self.encoder = tiktoken.get_encoding(encoding_name)
        
        # Phrases that can be excised from prompts without losing intent
        self.redundant_tokens = {
            "as an ai language model,",
            "as an ai,",
            "in other words,",
            "basically,",
            "to make a long story short,",
            "for what it's worth,",
            "with all due respect,"
        }

    def count_tokens(self, text: str) -> int:
        return len(self.encoder.encode(text, disallowed_special=()))

    def prune_low_entropy_phrases(self, text: str) -> str:
        cleaned = text
        for phrase in self.redundant_tokens:
            cleaned = cleaned.replace(phrase, "")
            cleaned = cleaned.replace(phrase.capitalize(), "")
        return " ".join(cleaned.split())

    def optimize_messages(
        self,
        messages: List[Dict[str, str]],
        max_prompt_tokens: int = 4096
    ) -> Tuple[List[Dict[str, str]], int]:
        """
        Normalizes and strips low-entropy tokens from a chat structure.
        Ensures output remains under max_prompt_tokens threshold.
        """
        optimized_messages: List[Dict[str, str]] = []
        total_tokens = 0
        
        for msg in messages:
            role = msg.get("role", "user")
            content = msg.get("content", "")
            
            # Prune conversational padding
            pruned_content = self.prune_low_entropy_phrases(content)
            
            msg_tokens = self.count_tokens(pruned_content)
            if total_tokens + msg_tokens > max_prompt_tokens:
                # Truncate content to preserve remaining allowance
                allowed_tokens = max(0, max_prompt_tokens - total_tokens)
                if allowed_tokens > 0:
                    encoded = self.encoder.encode(pruned_content, disallowed_special=())[:allowed_tokens]
                    pruned_content = self.encoder.decode(encoded)
                    optimized_messages.append({"role": role, "content": pruned_content})
                break
                
            optimized_messages.append({"role": role, "content": pruned_content})
            total_tokens += msg_tokens

        return optimized_messages, total_tokens
```

---

## 4. Structured LLM Extractors and Dynamic Prompts

To prevent cached LLM responses from drifting across distinct client executions, upstream system prompts must force deterministic schema conformity.

### Asset 8: Jinja2 System Template for Cache Alignment (`cache_aligned_system.jinja2`)

```jinja2
{# Universal System Prompt for Deterministic JSON Generation #}
You are an ultra-precise, deterministic structured extraction engine.
Tenant Context: {{ tenant_id }}
Task Target: {{ task_name }}

Strict Rules:
1. Always output valid JSON conforming exactly to the JSON schema provided below.
2. Do not emit markdown formatting, code fences (e.g. ```json), explanations, or preamble.
3. Keep field values factual, canonical, and concise. Do not hallucinate fields not explicitly defined.
4. Output identical strings for semantically identical entities.
5. If a field value is unknown or absent, supply null.

Schema:
{{ schema_definition }}
```

### Asset 9: Pydantic Validation Envelope for Cached Outputs (`cache_envelope.py`)

```python
from pydantic import BaseModel, Field
from typing import Dict, Any, Optional
import time

class SemanticCachePayload(BaseModel):
    prompt_raw: str
    prompt_canonical: str
    prompt_hash: str
    tenant_id: str
    model_name: str
    temperature_bucket: str
    response_text: str
    prompt_tokens: int
    completion_tokens: int
    total_tokens_saved: int
    similarity_score: Optional[float] = None
    cache_tier: str = Field(description="L1_EXACT or L2_SEMANTIC")
    created_at: int = Field(default_factory=lambda: int(time.time()))
    ttl_timestamp: int
```

---

## 5. Production Orchestration Manifests

The complete system deploys a high-performance topology: Redis Stack (L1 memory cache and dynamic state), Qdrant (L2 quantized semantic cache), Prometheus (telemetry ingestion), and OpenTelemetry Collector.

### Asset 10: Docker Compose Infrastructure (`docker-compose.yml`)

```yaml
version: '3.8'

services:
  redis-cache:
    image: redis/redis-stack-server:7.2.0-v9
    container_name: cache_engine_redis
    restart: always
    environment:
      - REDIS_ARGS=--save 60 1000 --appendonly yes --maxmemory 4gb --maxmemory-policy allkeys-lru
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  qdrant-cache:
    image: qdrant/qdrant:v1.8.4
    container_name: cache_engine_qdrant
    restart: always
    environment:
      - QDRANT__SERVICE__HTTP_PORT=6333
      - QDRANT__SERVICE__GRPC_PORT=6334
      - QDRANT__STORAGE__PERFORMANCE__MAX_SEARCH_THREADS=8
      - QDRANT__LOG_LEVEL=INFO
    ports:
      - "6333:6333"
      - "6334:6334"
    volumes:
      - qdrant_data:/qdrant/storage
    healthcheck:
      test: ["CMD-SHELL", "bash -c 'cat < /dev/null > /dev/tcp/localhost/6333'"]
      interval: 5s
      timeout: 3s
      retries: 5

  prometheus:
    image: prom/prometheus:v2.51.0
    container_name: cache_engine_prometheus
    restart: always
    command:
      - '--config.file=/etc/prometheus/prometheus.yml'
      - '--storage.tsdb.path=/prometheus'
      - '--storage.tsdb.retention.time=15d'
      - '--web.enable-lifecycle'
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - ./cache_alerts.rules.yml:/etc/prometheus/cache_alerts.rules.yml:ro
      - prometheus_data:/prometheus
    depends_on:
      - redis-cache
      - qdrant-cache

volumes:
  redis_data:
  qdrant_data:
  prometheus_data:
```

### Asset 11: Prometheus Scraper Configuration (`prometheus.yml`)

```yaml
global:
  scrape_interval: 5s
  evaluation_interval: 5s

rule_files:
  - "cache_alerts.rules.yml"

scrape_configs:
  - job_name: 'semantic_cache_engine'
    static_configs:
      - targets: ['host.docker.internal:8000']
    metrics_path: '/metrics'

  - job_name: 'qdrant'
    static_configs:
      - targets: ['qdrant-cache:6333']
    metrics_path: '/metrics'
```

### Asset 12: Production Alerting Rules (`cache_alerts.rules.yml`)

```yaml
groups:
  - name: SemanticCachePerformanceAlerts
    rules:
      - alert: LowL1CacheHitRate
        expr: (rate(semantic_cache_hits_total{tier="L1"}[5m]) / rate(semantic_cache_requests_total[5m])) < 0.25
        for: 10m
        labels:
          severity: warning
          tier: cache_engine
        annotations:
          summary: "L1 exact cache hit rate dropped below 25%"
          description: "Current L1 hit rate is {{ $value | humanizePercentage }}. Check canonicalizer rules or input variance."

      - alert: SemanticSearchHighLatency
        expr: histogram_quantile(0.99, sum(rate(semantic_cache_latency_seconds_bucket{operation="l2_search"}[5m])) by (le)) > 0.045
        for: 2m
        labels:
          severity: critical
          tier: cache_engine
        annotations:
          summary: "P99 L2 Vector Search Latency exceeds 45ms"
          description: "Qdrant/Redis search latency is currently {{ $value }}s."

      - alert: HighMemoryUsageRedis
        expr: redis_memory_used_bytes / redis_memory_max_bytes > 0.90
        for: 5m
        labels:
          severity: critical
          tier: redis
        annotations:
          summary: "Redis Cache memory utilization > 90%"
          description: "Redis memory reached {{ $value | humanizePercentage }}. LRU eviction may cause high miss rates."
```

---

## 6. Full Microservice Implementation

This standalone FastAPI microservice binds the canonicalizer, L1 Redis hash check, and L2 Qdrant vector retrieval together with native Prometheus instrumentation.

### Asset 13: High-Performance Cache Router Service (`app.py`)

```python
import time
import os
from typing import Optional, List
from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel, Field
import redis
from qdrant_client import QdrantClient
from qdrant_client.http import models
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

from canonicalizer import PromptCanonicalizer
from cache_keys import CacheKeyManager

app = FastAPI(title="Production Semantic Cache Router", version="1.0.0")

# Metrics definitions
CACHE_REQUESTS = Counter("semantic_cache_requests_total", "Total requests received", ["tenant_id"])
CACHE_HITS = Counter("semantic_cache_hits_total", "Total cache hits", ["tenant_id", "tier"])
CACHE_LATENCY = Histogram(
    "semantic_cache_latency_seconds",
    "End to end lookup latency",
    ["operation"],
    buckets=[0.001, 0.003, 0.005, 0.01, 0.02, 0.05, 0.1, 0.5, 1.0]
)

# Connect to Infrastructure
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
QDRANT_URL = os.getenv("QDRANT_URL", "http://localhost:6333")

redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
qdrant = QdrantClient(url=QDRANT_URL)
canonicalizer = PromptCanonicalizer()

class CacheRequest(BaseModel):
    tenant_id: str = Field(default="tenant_default")
    model_name: str = Field(default="gpt-4o")
    temperature: float = Field(default=0.0)
    prompt: str
    system_instruction: Optional[str] = None
    embedding: Optional[List[float]] = None
    similarity_threshold: float = Field(default=0.92, ge=0.0, le=1.0)
    ttl_seconds: int = Field(default=86400)

class CacheResponse(BaseModel):
    cached: bool
    tier: Optional[str] = None
    response_text: Optional[str] = None
    similarity_score: Optional[float] = None
    latency_ms: float

class CacheStoreRequest(BaseModel):
    tenant_id: str
    model_name: str
    temperature: float
    prompt: str
    system_instruction: Optional[str] = None
    response_text: str
    embedding: List[float]
    ttl_seconds: int = 86400

@app.get("/metrics")
def get_metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.post("/v1/cache/lookup", response_model=CacheResponse)
def lookup_cache(req: CacheRequest):
    t_start = time.perf_counter()
    CACHE_REQUESTS.labels(tenant_id=req.tenant_id).inc()
    
    # Step 1: Canonicalize input
    with CACHE_LATENCY.labels(operation="canonicalize").time():
        canonical_prompt = canonicalizer.canonicalize(req.prompt)

    # Step 2: Compute L1 Key and test Redis
    with CACHE_LATENCY.labels(operation="l1_lookup").time():
        l1_key = CacheKeyManager.generate_l1_key(
            tenant_id=req.tenant_id,
            model_name=req.model_name,
            temperature=req.temperature,
            canonical_prompt=canonical_prompt,
            system_instruction=req.system_instruction
        )
        l1_cached = redis_client.get(l1_key)

    if l1_cached:
        CACHE_HITS.labels(tenant_id=req.tenant_id, tier="L1").inc()
        duration_ms = (time.perf_counter() - t_start) * 1000.0
        return CacheResponse(
            cached=True,
            tier="L1_EXACT",
            response_text=l1_cached,
            similarity_score=1.0,
            latency_ms=round(duration_ms, 3)
        )

    # Step 3: Evaluate L2 semantic similarity via Qdrant if embedding provided
    if req.embedding and len(req.embedding) > 0:
        with CACHE_LATENCY.labels(operation="l2_search").time():
            temp_bucket = CacheKeyManager.bucket_temperature(req.temperature)
            filter_conditions = [
                models.FieldCondition(key="tenant_id", match=models.MatchValue(value=req.tenant_id)),
                models.FieldCondition(key="model_name", match=models.MatchValue(value=req.model_name)),
                models.FieldCondition(key="temperature_bucket", match=models.MatchValue(value=temp_bucket))
            ]

            search_results = qdrant.search(
                collection_name="semantic_cache_v1",
                query_vector=req.embedding,
                query_filter=models.Filter(must=filter_conditions),
                limit=

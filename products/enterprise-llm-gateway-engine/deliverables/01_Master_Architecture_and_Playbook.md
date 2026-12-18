# Module 1: Complete Architecture & Core Playbook

This playbook provides the end-to-end production architecture, system design specifications, and deployment runbooks for an enterprise-grade LLM Gateway and Semantic Routing Engine. Built on top of an orchestrated layer utilizing LiteLLM Proxy, Redis Stack (RediSearch/HNSW vector indexes), and dynamic model provider fallbacks, this infrastructure handles mission-critical traffic across OpenAI, Anthropic, AWS Bedrock, and self-hosted vLLM clusters.

---

## 1. Enterprise LLM Gateway Architecture Blueprint

The enterprise AI gateway sits between upstream internal client applications (microservices, agents, internal tools) and downstream model providers. It acts as an authoritative reverse proxy responsible for:
- **Zero-Trust Token Management & Quota Enforcement:** Cryptographic validation of API keys and real-time ledger accounting.
- **Sub-50ms Semantic Vector Caching:** Bypassing inference pipelines entirely for semantically equivalent queries using exact-match and Cosine/HNSW vector caching.
- **Latency-Budget Aware Routing:** Dynamic target selection based on active circuit breakers, round-trip latency (p95/p99), and enterprise service level agreements (SLAs).
- **Graceful Failover Execution:** Deterministic routing cascades preventing customer-facing downtime during regional provider outages or rate-limit saturation.

### Complete System Topology

```
                                  [ Upstream Client Applications ]
                                                 │
                                                 │ (HTTPS / Bearer Virtual Key)
                                                 ▼
               ┌──────────────────────────────────────────────────────────────────┐
               │              Edge Ingress & TLS Termination (Envoy)              │
               └─────────────────────────────────┬────────────────────────────────┘
                                                 │
                                                 ▼
┌───────────────────────────────────────────────────────────────────────────────────────────────────┐
│                          ENTERPRISE LLM GATEWAY (LiteLLM Proxy Tier)                              │
│                                                                                                   │
│  ┌────────────────────────┐  ┌───────────────────────────┐  ┌──────────────────────────────────┐  │
│  │ Authenticator & Quota  │  │   Semantic Vector Cache   │  │ Dynamic SLA & Latency Router     │  │
│  │ Interceptor            │  │   Interceptor             │  │ Engine                           │  │
│  │ (Sliding Window Redis) │  │ (FastEmbed + Redis Vector)│  │ (p95 SLA Budget Watcher)         │  │
│  └───────────┬────────────┘  └─────────────┬─────────────┘  └────────────────┬─────────────────┘  │
└──────────────┼─────────────────────────────┼─────────────────────────────────┼────────────────────┘
               │                             │                                 │
               ▼                             ▼                                 ▼
┌───────────────────────────────┐ ┌──────────────────────────────────────┐     │
│       Redis Stack Clustered   │ │       Enterprise Telemetry           │     │
│ - Virtual Key Token Buckets   │ │ - Prometheus Metrics Exporter        │     │
│ - Team Spend Accruals         │ │ - OpenTelemetry Distributed Traces   │     │
│ - Vector Index (HNSW, Cosine) │ │ - Long-Term S3/Postgres Audit Logs   │     │
│ - 384-dim / 1536-dim Embeddings│ └──────────────────────────────────────┘     │
└───────────────────────────────┘                                              │
                                                                               │
               ┌───────────────────────────────────────────────────────────────┴─┐
               │                 Dynamic Provider Routing Matrix                 │
               └───────┬─────────────────┬───────────────────┬───────────────────┘
                       │                 │                   │
                       ▼                 ▼                   ▼
             ┌─────────────────┐ ┌───────────────┐ ┌─────────────────┐ ┌────────────────────┐
             │ Primary Tier    │ │ Secondary     │ │ Local Sovereign │ │ Fallback Degrad.   │
             │                 │ │ Cloud Mirror  │ │ Engine          │ │ Tier               │
             │ Anthropic Direct│ │ AWS Bedrock   │ │ vLLM Cluster    │ │ Azure OpenAI       │
             │ Claude 3.5      │ │ Claude 3.5    │ │ Llama-3.1-70B   │ │ GPT-4o-Mini        │
             │ Sonnet          │ │ Sonnet        │ │ (Local TensorRT)│ │ (Strict Quota Res) │
             └─────────────────┘ └───────────────┘ └─────────────────┘ └────────────────────┘
```

### Architectural Tenets
1. **Never Block on Observability:** Metrics, tracing, and token billing ledger writes are performed out-of-band via asynchronous background workers to maintain a gateway overhead target under 15 milliseconds.
2. **Deterministic Fallbacks:** Fallback paths are strictly pre-calculated. A 429 (Rate Limit) or 503 (Provider Unavailable) triggers instant zero-delay failover to the designated secondary route without bouncing errors back to the caller.
3. **Cache Exact and Semantic Separately:** High-frequency, deterministic queries bypass the embedding model entirely using SHA-256 exact match keys in Redis; unstructured natural language requests invoke the local/embedded vector similarity lookup.

---

## 2. Production LiteLLM Configuration: Multi-Provider Engine

The core gateway runtime is defined in the configuration below. It configures multi-region provider fallbacks, routing strategies based on latency, model retry profiles, and rate-limiting triggers.

Save this file directly to `/etc/litellm/config.yaml`.

```yaml
general_settings:
  master_key: "sk-enterprise-admin-master-key-must-be-changed"
  store_model_in_db: true
  proxy_batch_write_at: 10
  database_url: "postgresql://postgres:production_db_password@postgres.internal:5432/litellm_proxy"
  telemetry: false

litellm_settings:
  drop_params: true
  set_verbose: false
  request_timeout: 45.0
  json_logs: true
  num_retries: 2
  retry_after: 1.0
  allowed_fails: 3
  cooldown_time: 30.0
  routing_strategy: "latency-based-routing"

router_settings:
  routing_strategy: "latency-based-routing"
  model_group_alias:
    "enterprise-reasoning": "claude-3-5-sonnet"
    "enterprise-fast": "gpt-4o-mini"
    "enterprise-sovereign": "vllm-llama-3-1-70b"

model_list:
  # --- PRIMARY MODEL GROUP: enterprise-reasoning ---
  - model_name: "claude-3-5-sonnet"
    litellm_params:
      model: "anthropic/claude-3-5-sonnet-20241022"
      api_key: "os.environ/ANTHROPIC_API_KEY"
      rpm: 4000
      tpm: 400000
      timeout: 30
      stream_timeout: 10

  - model_name: "claude-3-5-sonnet"
    litellm_params:
      model: "bedrock/anthropic.claude-3-5-sonnet-20241022-v2:0"
      aws_access_key_id: "os.environ/AWS_ACCESS_KEY_ID"
      aws_secret_access_key: "os.environ/AWS_SECRET_ACCESS_KEY"
      aws_region_name: "us-east-1"
      rpm: 3000
      tpm: 300000
      timeout: 30

  - model_name: "claude-3-5-sonnet"
    litellm_params:
      model: "azure/gpt-4o"
      api_base: "https://enterprise-eastus.openai.azure.com/"
      api_key: "os.environ/AZURE_OPENAI_KEY"
      api_version: "2024-08-01-preview"
      rpm: 5000
      tpm: 500000
      timeout: 35

  # --- SOVEREIGN ON-PREMISE ENGINE ---
  - model_name: "vllm-llama-3-1-70b"
    litellm_params:
      model: "openai/meta-llama/Llama-3.1-70B-Instruct"
      api_base: "http://vllm-cluster.internal:8000/v1"
      api_key: "none"
      rpm: 10000
      tpm: 1000000
      timeout: 60

  # --- LOW-COST TIER: enterprise-fast ---
  - model_name: "gpt-4o-mini"
    litellm_params:
      model: "openai/gpt-4o-mini-2024-07-18"
      api_key: "os.environ/OPENAI_API_KEY"
      rpm: 10000
      tpm: 2000000
      timeout: 20

  - model_name: "gpt-4o-mini"
    litellm_params:
      model: "azure/gpt-4o-mini"
      api_base: "https://enterprise-secondary.openai.azure.com/"
      api_key: "os.environ/AZURE_SECONDARY_KEY"
      api_version: "2024-08-01-preview"
      rpm: 8000
      tpm: 1500000
      timeout: 20

  # --- EMBEDDING ENGINE FOR CACHING & SEARCH ---
  - model_name: "text-embedding-3-small"
    litellm_params:
      model: "openai/text-embedding-3-small"
      api_key: "os.environ/OPENAI_API_KEY"
      rpm: 10000
      tpm: 5000000

# Strict Fallback Hierarchies across Providers
fallbacks:
  - "claude-3-5-sonnet": ["bedrock/anthropic.claude-3-5-sonnet-20241022-v2:0", "azure/gpt-4o", "vllm-llama-3-1-70b"]
  - "gpt-4o-mini": ["azure/gpt-4o-mini", "vllm-llama-3-1-70b"]
```

---

## 3. Low-Latency Semantic Vector Caching with Redis Stack

Traditional exact-match caches fail on prompts that differ by formatting, trivial tokens, or punctuation. The gateway utilizes a two-tier cache strategy:
1. **Tier 1 (L1):** Cryptographic SHA-256 exact match over `(model, temperature, system_prompt, sanitized_input)`. Latency: `< 2ms`.
2. **Tier 2 (L2):** Cosine Similarity Vector Search using RediSearch on normalized prompt embeddings. Latency: `< 35ms`.

The following self-contained script handles index initialization, vector inference using ONNX locally (avoiding remote API embedding latency overhead), and continuous proxy interception.

### Production Semantic Cache Engine: `semantic_cache.py`

```python
import hashlib
import json
import logging
import os
import time
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import redis
from redis.commands.search.field import (
    NumericField,
    TextField,
    VectorField,
)
from redis.commands.search.indexDefinition import IndexDefinition, IndexType
from redis.commands.search.query import Query

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("semantic-cache")

class EnterpriseSemanticCache:
    def __init__(
        self,
        redis_host: str = "redis-stack.internal",
        redis_port: int = 6379,
        redis_password: Optional[str] = "redis_secure_password",
        embedding_dim: int = 384,
        similarity_threshold: float = 0.88,
        ttl_seconds: int = 86400 * 7,  # 7-day retention
    ):
        self.similarity_threshold = similarity_threshold
        # Distance threshold = 1 - Cosine Similarity
        self.distance_threshold = 1.0 - self.similarity_threshold
        self.ttl_seconds = ttl_seconds
        self.index_name = "idx:llm_semantic_cache"
        self.embedding_dim = embedding_dim

        self.r = redis.Redis(
            host=redis_host,
            port=redis_port,
            password=redis_password,
            decode_responses=False,
            socket_timeout=2.0,
            socket_connect_timeout=2.0,
        )

        self._init_local_embedder()
        self._ensure_index_exists()

    def _init_local_embedder(self):
        """Initializes a local ONNX embedding engine to prevent upstream dependencies."""
        try:
            from fastembed import TextEmbedding
            # BAAI/bge-small-en-v1.5 produces 384-dimensional embeddings locally
            self.embedder = TextEmbedding(model_name="BAAI/bge-small-en-v1.5")
            logger.info("Local ONNX text embedder (bge-small-en-v1.5) initialized successfully.")
        except ImportError:
            raise RuntimeError("FastEmbed is required. Install via: pip install fastembed")

    def _get_embedding(self, text: str) -> np.ndarray:
        """Converts input text into a normalized float32 vector embedding."""
        embeddings_generator = self.embedder.embed([text])
        vector = list(embeddings_generator)[0]
        norm = np.linalg.norm(vector)
        if norm > 0:
            vector = vector / norm
        return vector.astype(np.float32)

    def _ensure_index_exists(self):
        """Creates the RediSearch HNSW vector index if it does not already exist."""
        try:
            self.r.ft(self.index_name).info()
            logger.info(f"RediSearch index '{self.index_name}' already exists.")
        except redis.exceptions.ResponseError:
            logger.warning(f"Index '{self.index_name}' not found. Creating HNSW index schema...")
            schema = (
                TextField("exact_hash", no_stem=True),
                TextField("model"),
                NumericField("created_at"),
                TextField("response_payload"),
                VectorField(
                    "prompt_vector",
                    "HNSW",
                    {
                        "TYPE": "FLOAT32",
                        "DIM": self.embedding_dim,
                        "DISTANCE_METRIC": "COSINE",
                        "M": 16,
                        "EF_CONSTRUCTION": 200,
                    },
                ),
            )
            definition = IndexDefinition(prefix=["cache:"], index_type=IndexType.HASH)
            self.r.ft(self.index_name).create_index(schema, definition=definition)
            logger.info(f"Index '{self.index_name}' created successfully.")

    @staticmethod
    def _compute_exact_hash(model: str, messages: List[Dict[str, str]]) -> str:
        serialized = json.dumps({"model": model, "messages": messages}, sort_keys=True)
        return hashlib.sha256(serialized.encode("utf-8")).hexdigest()

    def lookup(
        self, model: str, messages: List[Dict[str, str]]
    ) -> Tuple[Optional[Dict[str, Any]], str]:
        """
        Runs dual-tier cache verification:
        Returns: (CachedPayload, HitType) where HitType is 'EXACT', 'SEMANTIC', or 'MISS'
        """
        # Formulate representation from last user input
        query_text = messages[-1].get("content", "")
        exact_hash = self._compute_exact_hash(model, messages)

        # 1. Tier 1: Exact Match Check via Primary Key Search
        exact_record = self.r.hgetall(f"cache:{exact_hash}".encode("utf-8"))
        if exact_record:
            try:
                payload = json.loads(exact_record[b"response_payload"].decode("utf-8"))
                return payload, "EXACT"
            except Exception as e:
                logger.error(f"Failed to decode exact match cache: {e}")

        # 2. Tier 2: Vector Search via RediSearch HNSW Index
        query_vector = self._get_embedding(query_text)
        q = (
            Query(f"(@model:{model})=>[KNN 1 @prompt_vector $BLOB AS score]")
            .sort_by("score")
            .return_fields("response_payload", "score")
            .dialect(2)
        )
        params = {"BLOB": query_vector.tobytes()}

        try:
            results = self.r.ft(self.index_name).search(q, query_params=params)
            if results and len(results.docs) > 0:
                top_doc = results.docs[0]
                cosine_distance = float(top_doc.score)
                # Redis HNSW Cosine distance: 0 = identical, 2 = opposite
                if cosine_distance <= self.distance_threshold:
                    payload = json.loads(top_doc.response_payload)
                    return payload, "SEMANTIC"
        except Exception as e:
            logger.error(f"Vector search failed during cache lookup: {e}")

        return None, "MISS"

    def store(
        self,
        model: str,
        messages: List[Dict[str, str]],
        response_payload: Dict[str, Any],
    ) -> None:
        """Persists successful completion into both Exact and Vector indexes."""
        query_text = messages[-1].get("content", "")
        exact_hash = self._compute_exact_hash(model, messages)
        query_vector = self._get_embedding(query_text)
        key = f"cache:{exact_hash}"

        mapping = {
            "exact_hash": exact_hash,
            "model": model,
            "created_at": int(time.time()),
            "response_payload": json.dumps(response_payload),
            "prompt_vector": query_vector.tobytes(),
        }

        pipe = self.r.pipeline()
        pipe.hset(key, mapping=mapping)
        pipe.expire(key, self.ttl_seconds)
        pipe.execute()
```

---

## 4. Tiered Rate Limiting & Team Token Quota Management

Enforcing rate limits at the model API layer leads to catastrophic cascading failure under traffic spikes. The gateway uses an upstream Sliding Window Counter and Token Bucket strategy via Redis.

### Team Hierarchy & Quota Matrix

| Tier Level | Application Profile | Guaranteed RPM | Maximum TPM | Monthly Spend Cap (USD) | Over-Budget Policy |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Tier 1 (Core)** | Real-time Customer Copilot, Payments API | 5,000 | 1,000,000 | $25,000.00 | Failover to Azure Mirror, Alert PagerDuty |
| **Tier 2 (Internal)** | Internal BI, Slack Bots, Executive Search | 500 | 150,000 | $3,500.00 | Degrade to `vllm-llama-3-1-70b` (Zero Cost) |
| **Tier 3 (Batch)** | Nightly ETL, Synthetic Data, R&D Labs | 100 | 50,000 | $1,000.00 | HTTP 429 Throttle; Sleep/Retry Header |

### Virtual Key Database & Ledger Initialization Script

Execute this Python script during tenant provisioning to register a team, instantiate their quotas, and issue a cryptographic, trackable gateway virtual key.

```python
import uuid
import psycopg2
import redis
import requests

def provision_enterprise_tenant(
    team_name: str,
    tier_level: str,
    monthly_budget_usd: float,
    tpm_limit: int,
    rpm_limit: int,
    litellm_proxy_admin_url: str = "http://localhost:4000",
    master_key: str = "sk-enterprise-admin-master-key-must-be-changed",
) -> str:
    """
    Provisions a virtual API key configured with strict token limits and spend trackers.
    """
    endpoint = f"{litellm_proxy_admin_url}/key/generate"
    headers = {
        "Authorization": f"Bearer {master_key}",
        "Content-Type": "application/json",
    }
    
    payload = {
        "key_alias": f"{team_name}_{tier_level.lower()}",
        "duration": "720h",  # 30-day lease
        "max_budget": monthly_budget_usd,
        "budget_duration": "30d",
        "tpm_limit": tpm_limit,
        "rpm_limit": rpm_limit,
        "metadata": {
            "team": team_name,
            "tier": tier_level,
            "cost_center": f"CC-{uuid.uuid4().hex[:6].upper()}",
            "enforce_degrade": tier_level == "TIER_2",
        },
    }
    
    response = requests.post(endpoint, json=payload, headers=headers)
    if response.status_code != 200:
        raise RuntimeError(f"Tenant provisioning failed: {response.text}")
        
    data = response.json()
    virtual_key = data["key"]
    print(f"Provisioned key for {team_name} [{tier_level}]: {virtual_key}")
    return virtual_key

if __name__ == "__main__":
    # Example execution provisioning standard teams
    provision_enterprise_tenant("CheckoutEngine", "TIER_1", 25000.0, 1000000, 5000)
    provision_enterprise_tenant("DataAnalyticsBI", "TIER_2", 3500.0, 150000, 500)
    provision_enterprise_tenant("ExperimentalLabs", "TIER_3", 1000.0, 50000, 100)
```

---

## 5. Latency-Budget SLA Optimization & Fallback Routing Matrices

When customer-facing endpoints have strict latency targets (e.g., SLAs where P95 must be under $1,200\text{ ms}$), queries cannot wait for Anthropic's multi-step timeouts before attempting a fallback. 

The SLA Router continuously computes remaining latency capacity using the formula:

$$\text{Budget}_{\text{Remaining}} = \text{SLA}_{\text{Allocated}} - (\Delta T_{\text{Ingress}} + \Delta T_{\text{SemanticCache}})$$

If $\text{Budget}_{\text{Remaining}} < 800\text{ ms}$, the gateway dynamically routes around slow, high-tier reasoning engines (e.g., Claude 3.5 Sonnet cold start) directly to ultra-fast local engines or low-parameter variants.

### Production Incident Routing Matrix

| Trigger Condition | Primary Status | Instant Action / Next Route | Cooldown Period | Automated Alert Severity |
| :--- | :--- | :--- | :--- | :--- |
| **HTTP 429 (Rate Limit)** | Claude-Direct | Fallback to Bedrock Claude 3.5 Sonnet | 60 seconds | P3 (Info - Auto Remediated) |
| **HTTP 500 / 503** | Any Provider | Fallback to Azure OpenAI GPT-4o Mirror | 120 seconds | P2 (Degraded Performance) |
| **P95 Latency > 2,000ms** | Claude-Direct | Switch model alias to Azure GPT-4o | 300 seconds | P2 (SLA Degradation) |
| **Provider Auth Failure** | Bedrock | Quarantine Bedrock, route to Direct Anthropic | Indefinite | P1 (Urgent Secret Invalidation) |
| **Monthly Budget Reached** | Tier 2 Tenant | Force route rewrite to `vllm-llama-3-1-70b` | Billing Cycle | P4 (Accounting Advisory) |

### Dynamic Latency Watcher & Model Decider

The following middleware interceptor determines whether an upstream call may proceed to the requested model group, or if it must be downgraded due to an exhausted latency budget.

```python
import time
from typing import Dict, Any

class LatencyBudgetExceeded(Exception):
    """Raised when the downstream SLA budget cannot accommodate the primary target."""
    pass

class LatencyBudgetOptimizer:
    def __init__(self, target_sla_ms: float = 1200.0):
        self.target_sla_ms = target_sla_ms

    def evaluate_route(
        self,
        request_start_timestamp: float,
        requested_model: str,
        current_p95_latencies: Dict[str, float],
    ) -> str:
        """
        Determines the viable model target given the remaining execution window.
        """
        now = time.time()
        elapsed_ms = (now - request_start_timestamp) * 1000.0
        remaining_budget_ms = self.target_sla_ms - elapsed_ms

        primary_expected_p95 = current_p95_latencies.get(requested_model, 1500.0)

        # Sufficient latency budget remains
        if remaining_budget_ms >= primary_expected_p95:
            return requested_model

        # Budget is constrained, evaluate fast fallbacks
        logger.warning(
            f"Latency budget breached! Remaining: {remaining_budget_ms:.1f}ms, "
            f"Expected {requested_model}: {primary_expected_p95:.1f}ms. Executing SLA Divert."
        )

        if remaining_budget_ms > 450.0:
            # Medium-tier fallback (Azure GPT-4o-Mini)
            return "enterprise-fast"
        
        # Ultra-low latency emergency sovereignty tier (vLLM on NVMe/Infiniband)
        return "enterprise-sovereign"
```

---

## 6. Production Deployment & Verification Playbook

### Infrastructure Deployment: `docker-compose.yml`

This manifest defines the multi-container stack: the LiteLLM Proxy core engine, Redis Stack with persistent vector storage, and Prometheus for monitoring.

```yaml
version: '3.8'

services:
  redis-stack:
    image: redis/redis-stack-server:7.2.0-v9
    container_name: enterprise-llm-redis
    restart: always
    environment:
      - REDIS_ARGS=--requirepass redis_secure_password --save 60 1
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "-a", "redis_secure_password", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  litellm-proxy:
    image: ghcr.io/berriai/litellm:main-v1.50.0
    container_name: enterprise-llm-gateway
    restart: always
    depends_on:
      redis-stack:
        condition: service_healthy
    ports:
      - "4000:4000"
    environment:
      - DATABASE_URL=postgresql://postgres:production_db_password@postgres.internal:5432/litellm_proxy
      - REDIS_HOST=redis-stack
      - REDIS_PORT=6379
      - REDIS_PASSWORD=redis_secure_password
      - ANTHROPIC_API_KEY=sk-ant-prod-live-example-key-value
      - AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE
      - AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
      - OPENAI_API_KEY=sk-proj-live-openai-key-value
      - AZURE_OPENAI_KEY=live-azure-key-value
      - AZURE_SECONDARY_KEY=live-secondary-key-value
      - MASTER_KEY=sk-enterprise-admin-master-key-must-be-changed
    volumes:
      - ./config.yaml:/etc/litellm/config.yaml
    command: ["--config", "/etc/litellm/config.yaml", "--port", "4000", "--num_workers", "8"]

volumes:
  redis_data:
    driver: local
```

### Verification and Operational Test Suite

Run these validation commands from a bastion or operator node to verify routing, semantic caching, rate limiting, and failover behavior.

#### 1. Initial Request (Cold Miss, High Upstream Inference Latency)
```bash
curl -i -X POST http://localhost:4000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer sk-enterprise-admin-master-key-must-be-changed" \
  -d '{
    "model": "enterprise-reasoning",
    "messages": [
      {"role": "system", "content": "You are an enterprise support architect."},
      {"role": "user", "content": "How do we rotate an expired TLS cert

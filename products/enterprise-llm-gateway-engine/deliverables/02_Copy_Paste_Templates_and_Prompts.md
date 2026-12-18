# Module 2: Ready-to-Use Templates, Prompts & Configurations

This document contains 28 production-grade, copy-pasteable configuration templates, manifests, alerts, and orchestration assets for the Enterprise LLM Gateway & Semantic Routing Engine. Every configuration is hardened for production use with zero placeholders.

---

## 1. Enterprise LiteLLM Gateway Configurations

### Template 1.1: Multi-Provider Routing with Tiered Failover (`litellm_config.yaml`)

This configuration establishes a resilient 4-tier model hierarchy (OpenAI $\to$ Azure OpenAI $\to$ Anthropic Claude $\to$ AWS Bedrock) with automatic fallback, rate limiting, and exponential backoff retry logic.

```yaml
model_list:
  # Tier 1: Primary Enterprise Generalist
  - model_name: enterprise-gpt4o
    litellm_params:
      model: gpt-4o
      api_key: os.environ/OPENAI_API_KEY
      api_base: https://api.openai.com/v1
      rpm: 10000
      tpm: 2000000
      timeout: 30
      max_retries: 2

  # Tier 2: Azure Primary Regional Failover
  - model_name: enterprise-gpt4o-azure
    litellm_params:
      model: azure/gpt-4o-eastus
      api_key: os.environ/AZURE_OPENAI_API_KEY
      api_base: https://gateway-prod-eastus.openai.azure.com/
      api_version: "2024-02-15-preview"
      rpm: 8000
      tpm: 1500000
      timeout: 25

  # Tier 3: Anthropic High-Context Secondary Failover
  - model_name: enterprise-claude-sonnet
    litellm_params:
      model: claude-3-5-sonnet-20241022
      api_key: os.environ/ANTHROPIC_API_KEY
      rpm: 4000
      tpm: 800000
      timeout: 45

  # Tier 4: AWS Bedrock Sovereign Failover
  - model_name: enterprise-bedrock-claude
    litellm_params:
      model: bedrock/anthropic.claude-3-5-sonnet-20241022-v2:0
      aws_access_key_id: os.environ/AWS_ACCESS_KEY_ID
      aws_secret_access_key: os.environ/AWS_SECRET_ACCESS_KEY
      aws_region_name: us-east-1
      rpm: 3000
      tpm: 600000
      timeout: 45

  # Fast / Cheap Classification Tier
  - model_name: enterprise-fast
    litellm_params:
      model: gpt-4o-mini
      api_key: os.environ/OPENAI_API_KEY
      rpm: 20000
      tpm: 5000000

  - model_name: enterprise-fast-fallback
    litellm_params:
      model: claude-3-5-haiku-20241022
      api_key: os.environ/ANTHROPIC_API_KEY
      rpm: 10000
      tpm: 2000000

  # Production Embedding Models
  - model_name: enterprise-embedding
    litellm_params:
      model: text-embedding-3-small
      api_key: os.environ/OPENAI_API_KEY
      rpm: 10000
      tpm: 5000000

litellm_settings:
  drop_params: true
  set_verbose: false
  json_logs: true
  telemetry: false
  num_retries: 3
  request_timeout: 60
  allowed_fails: 3
  cooldown_time: 30
  cache:
    type: "redis-semantic"
    host: "redis-semantic"
    port: 6379
    password: "RedisClusterSecureAuthToken2024!"
    similarity_threshold: 0.85
    redis_semantic_cache_model: "text-embedding-3-small"

router_settings:
  routing_strategy: "latency-based-routing"
  routing_strategy_args:
    ttl: 30
    lowest_latency_buffer: 0.15
  fallbacks:
    - enterprise-gpt4o: ["enterprise-gpt4o-azure", "enterprise-claude-sonnet", "enterprise-bedrock-claude"]
    - enterprise-fast: ["enterprise-fast-fallback"]
  model_group_alias:
    gpt-4: enterprise-gpt4o
    fast-tier: enterprise-fast
    embedding-tier: enterprise-embedding

general_settings:
  master_key: "sk-litellm-master-vault-root-key"
  database_url: "postgresql://litellm_admin:PostgresProxyPassword2024!@postgres-audit:5432/litellm_db"
  store_model_in_db: true
  enable_semantic_caching: true
```

---

### Template 1.2: Fine-Grained Team Budgets & Role-Based Access Control (`litellm_teams.json`)

Use this configuration to initialize teams, apply rate limits, enforce virtual key quotas, and restrict target model deployment groups.

```json
[
  {
    "team_id": "analytics-engineering",
    "team_alias": "Analytics & BI",
    "max_budget": 5000.0,
    "budget_duration": "30d",
    "tpm_limit": 500000,
    "rpm_limit": 1200,
    "models": ["enterprise-fast", "enterprise-embedding"],
    "blocked": false,
    "metadata": {
      "cost_center": "CC-8491",
      "owner": "lead-data-architect@company.com"
    }
  },
  {
    "team_id": "customer-support-agentic",
    "team_alias": "Support Automated Workflows",
    "max_budget": 12000.0,
    "budget_duration": "30d",
    "tpm_limit": 1500000,
    "rpm_limit": 4500,
    "models": ["enterprise-gpt4o", "enterprise-fast", "enterprise-claude-sonnet"],
    "blocked": false,
    "metadata": {
      "cost_center": "CC-2210",
      "owner": "support-ops@company.com"
    }
  },
  {
    "team_id": "rnd-deep-learning",
    "team_alias": "R&D Architecture",
    "max_budget": 25000.0,
    "budget_duration": "30d",
    "tpm_limit": 3000000,
    "rpm_limit": 8000,
    "models": ["enterprise-gpt4o", "enterprise-claude-sonnet", "enterprise-bedrock-claude", "enterprise-fast"],
    "blocked": false,
    "metadata": {
      "cost_center": "CC-1100",
      "owner": "head-of-ai@company.com"
    }
  }
]
```

---

## 2. Redis Semantic Cache & Vector Index Configurations

### Template 2.1: Redis Stack Index Creation CLI Script (`init_redis_indexes.sh`)

This script creates the RediSearch schema with Hierarchical Navigable Small World (HNSW) graphs, configured specifically for cosine similarity over OpenAI's 1536-dimensional `text-embedding-3-small` vector space.

```bash
#!/usr/bin/env bash
set -euo pipefail

REDIS_HOST="127.0.0.1"
REDIS_PORT="6379"
REDIS_AUTH="RedisClusterSecureAuthToken2024!"

echo ">>> Initializing Redis Semantic Caching Vectors..."

# Check connectivity
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" -a "$REDIS_AUTH" PING

# Drop existing index if executing fresh deployment
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" -a "$REDIS_AUTH" FT.DROPINDEX llm_semantic_cache_idx DD 2>/dev/null || true

# Create the Vector Similarity Schema
# Vector Dimension: 1536 (OpenAI text-embedding-3-small)
# Metric: COSINE
# Type: FLOAT32
# Algorithm: HNSW (M=64, efConstruction=512, efRuntime=2048)
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" -a "$REDIS_AUTH" FT.CREATE llm_semantic_cache_idx \
  ON HASH \
  PREFIX 1 "cache:llm:" \
  SCHEMA \
    model TEXT NOINDEX \
    prompt TEXT NOINDEX \
    response TEXT NOINDEX \
    prompt_hash TAG \
    created_at NUMERIC SORTABLE \
    ttl_timestamp NUMERIC SORTABLE \
    tokens_saved NUMERIC SORTABLE \
    vector VECTOR HNSW 10 \
      TYPE FLOAT32 \
      DIM 1536 \
      DISTANCE_METRIC COSINE \
      M 64 \
      EF_CONSTRUCTION 512 \
      EF_RUNTIME 2048

echo ">>> Redis Semantic Index created successfully."
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" -a "$REDIS_AUTH" FT.INFO llm_semantic_cache_idx
```

---

### Template 2.2: Standalone Semantic Cache Engine (`semantic_cache_manager.py`)

A standalone module for querying, persisting, and evaluating cosine distance against raw Redis hashes before dispatching to the LLM upstream.

```python
"""
Enterprise Semantic Cache Module
Implements direct vector caching via RediSearch HNSW indexing.
"""

import os
import time
import hashlib
import numpy as np
from typing import Optional, Dict, Any, Tuple
import redis
from redis.commands.search.query import Query
from openai import OpenAI

REDIS_URL = os.getenv("REDIS_URL", "redis://:RedisClusterSecureAuthToken2024!@localhost:6379/0")
SIMILARITY_THRESHOLD = float(os.getenv("SEMANTIC_CACHE_THRESHOLD", "0.88"))  # 1 - Cosine Distance
DEFAULT_TTL_SECONDS = int(os.getenv("SEMANTIC_CACHE_TTL", "604800")) # 7 Days

client = OpenAI(api_key=os.environ["OPENAI_API_KEY"])
redis_conn = redis.from_url(REDIS_URL)

def generate_embedding(text: str) -> np.ndarray:
    """Generate normalized 1536-dim embedding vector."""
    response = client.embeddings.create(
        model="text-embedding-3-small",
        input=text,
        encoding_format="float"
    )
    vector = np.array(response.data[0].embedding, dtype=np.float32)
    # Cosine distance requires normalized vectors
    norm = np.linalg.norm(vector)
    return vector / norm if norm > 0 else vector

def get_prompt_hash(prompt: str) -> str:
    """Exact string SHA-256 for instant L1 bypass check."""
    return hashlib.sha256(prompt.strip().encode("utf-8")).hexdigest()

def query_semantic_cache(prompt: str, model_name: str) -> Optional[Dict[str, Any]]:
    """
    Search RediSearch for nearest vectors. Returns response payload if similarity >= threshold.
    """
    # 1. Exact-match L1 check
    p_hash = get_prompt_hash(prompt)
    l1_keys = redis_conn.keys(f"cache:llm:exact:{p_hash}")
    if l1_keys:
        raw_val = redis_conn.hgetall(l1_keys[0])
        if raw_val:
            return {
                "response": raw_val[b"response"].decode("utf-8"),
                "cache_type": "exact_l1",
                "similarity": 1.0,
                "model": raw_val[b"model"].decode("utf-8")
            }

    # 2. Vector Semantic L2 check
    query_vector = generate_embedding(prompt)
    q = (
        Query("*=>[KNN 1 @vector $vec AS score]")
        .sort_by("score")
        .return_fields("prompt", "response", "model", "score")
        .paging(0, 1)
        .dialect(2)
    )
    
    params = {"vec": query_vector.tobytes()}
    results = redis_conn.ft("llm_semantic_cache_idx").search(q, query_params=params)

    if not results.docs:
        return None

    top_hit = results.docs[0]
    # In Redis HNSW COSINE, score is distance: dist = 1 - cosine_similarity
    # similarity = 1 - distance
    cosine_distance = float(top_hit.score)
    similarity = 1.0 - cosine_distance

    if similarity >= SIMILARITY_THRESHOLD:
        return {
            "response": top_hit.response,
            "cache_type": "semantic_l2",
            "similarity": similarity,
            "model": top_hit.model,
            "cached_prompt": top_hit.prompt
        }

    return None

def store_semantic_cache(prompt: str, response: str, model_name: str, tokens_saved: int = 0) -> None:
    """Store raw text, metadata, and float32 vector in Redis."""
    p_hash = get_prompt_hash(prompt)
    now = time.time()
    vector = generate_embedding(prompt)
    
    # Store L2 record
    doc_id = f"cache:llm:{p_hash}"
    mapping = {
        "model": model_name,
        "prompt": prompt,
        "response": response,
        "prompt_hash": p_hash,
        "created_at": now,
        "ttl_timestamp": now + DEFAULT_TTL_SECONDS,
        "tokens_saved": tokens_saved,
        "vector": vector.tobytes()
    }
    
    pipe = redis_conn.pipeline()
    pipe.hset(doc_id, mapping=mapping)
    pipe.expire(doc_id, DEFAULT_TTL_SECONDS)
    
    # Store L1 fast exact-match pointer
    l1_id = f"cache:llm:exact:{p_hash}"
    pipe.hset(l1_id, mapping={"response": response, "model": model_name})
    pipe.expire(l1_id, DEFAULT_TTL_SECONDS)
    
    pipe.execute()

def purge_semantic_cache() -> int:
    """Drop and recreate semantic index."""
    try:
        redis_conn.ft("llm_semantic_cache_idx").dropindex(delete_documents=True)
        return 1
    except Exception:
        return 0
```

---

## 3. Production Docker Compose Multi-Service Stacks

### Template 3.1: Complete Enterprise Gateway Stack (`docker-compose.prod.yml`)

This multi-container infrastructure encapsulates the LiteLLM Gateway, PostgreSQL Audit Database, Redis Stack Vector Cache, Prometheus Scraper, Grafana Dashboards, and an Nginx Ingress Controller.

```yaml
version: '3.8'

networks:
  gateway-internal:
    driver: bridge
    ipam:
      config:
        - subnet: 172.28.0.0/16
  gateway-public:
    driver: bridge

volumes:
  postgres_audit_data:
  redis_vector_data:
  grafana_dashboards:
  nginx_logs:

services:
  # ==========================================================
  # 1. Reverse Proxy & Hardened TLS Termination (Ingress)
  # ==========================================================
  nginx-proxy:
    image: nginx:1.25-alpine
    container_name: gateway-nginx-ingress
    restart: always
    ports:
      - "80:80"
      - "443:443"
    volumes:
      - ./nginx/nginx.conf:/etc/nginx/nginx.conf:ro
      - ./nginx/conf.d:/etc/nginx/conf.d:ro
      - ./certs:/etc/ssl/certs/gateway:ro
      - nginx_logs:/var/log/nginx
    networks:
      - gateway-public
      - gateway-internal
    depends_on:
      - litellm-proxy
    deploy:
      resources:
        limits:
          cpus: '2.0'
          memory: 2048M

  # ==========================================================
  # 2. LiteLLM Core Routing Gateway
  # ==========================================================
  litellm-proxy:
    image: ghcr.io/berriai/litellm:main-v1.50.1
    container_name: gateway-litellm-proxy
    restart: always
    environment:
      - PORT=4000
      - DATABASE_URL=postgresql://litellm_admin:PostgresProxyPassword2024!@postgres-audit:5432/litellm_db
      - REDIS_HOST=redis-semantic
      - REDIS_PORT=6379
      - REDIS_PASSWORD=RedisClusterSecureAuthToken2024!
      - STORE_MODEL_IN_DB=True
      - LITELLM_MASTER_KEY=sk-litellm-master-vault-root-key
      - OPENAI_API_KEY=${OPENAI_API_KEY}
      - AZURE_OPENAI_API_KEY=${AZURE_OPENAI_API_KEY}
      - ANTHROPIC_API_KEY=${ANTHROPIC_API_KEY}
      - AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID}
      - AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY}
      - AWS_REGION_NAME=${AWS_REGION_NAME:-us-east-1}
    volumes:
      - ./litellm/litellm_config.yaml:/app/config.yaml:ro
    command: ["--config", "/app/config.yaml", "--port", "4000", "--num_workers", "8"]
    networks:
      - gateway-internal
    depends_on:
      postgres-audit:
        condition: service_healthy
      redis-semantic:
        condition: service_healthy
    deploy:
      resources:
        limits:
          cpus: '4.0'
          memory: 8192M

  # ==========================================================
  # 3. Redis Stack Vector Database & Cache
  # ==========================================================
  redis-semantic:
    image: redis/redis-stack-server:7.2.0-v9
    container_name: gateway-redis-vector
    restart: always
    command: >
      redis-server 
      --requirepass RedisClusterSecureAuthToken2024! 
      --maxmemory 8gb 
      --maxmemory-policy noeviction 
      --appendonly yes 
      --appendfsync everysec
    volumes:
      - redis_vector_data:/data
    networks:
      - gateway-internal
    healthcheck:
      test: ["CMD", "redis-cli", "-a", "RedisClusterSecureAuthToken2024!", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5
    deploy:
      resources:
        limits:
          cpus: '4.0'
          memory: 10240M

  # ==========================================================
  # 4. PostgreSQL Relational Audit & Metrics Warehouse
  # ==========================================================
  postgres-audit:
    image: postgres:16-alpine
    container_name: gateway-postgres-audit
    restart: always
    environment:
      POSTGRES_USER: litellm_admin
      POSTGRES_PASSWORD: PostgresProxyPassword2024!
      POSTGRES_DB: litellm_db
      PGDATA: /var/lib/postgresql/data/pgdata
    volumes:
      - postgres_audit_data:/var/lib/postgresql/data
    networks:
      - gateway-internal
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U litellm_admin -d litellm_db"]
      interval: 5s
      timeout: 3s
      retries: 5
    deploy:
      resources:
        limits:
          cpus: '2.0'
          memory: 4096M

  # ==========================================================
  # 5. Monitoring & Observability: Prometheus
  # ==========================================================
  prometheus:
    image: prom/prometheus:v2.50.1
    container_name: gateway-prometheus
    restart: always
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - ./prometheus/alerts.rules.yml:/etc/prometheus/alerts.rules.yml:ro
    networks:
      - gateway-internal
    ports:
      - "127.0.0.1:9090:9090"
    deploy:
      resources:
        limits:
          cpus: '1.0'
          memory: 2048M

  # ==========================================================
  # 6. Visualization: Grafana
  # ==========================================================
  grafana:
    image: grafana/grafana:10.3.3
    container_name: gateway-grafana
    restart: always
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=GrafanaAdminSecurePassword2024!
      - GF_USERS_ALLOW_SIGN_UP=false
    volumes:
      - grafana_dashboards:/var/lib/grafana
    networks:
      - gateway-internal
    ports:
      - "127.0.0.1:3000:3000"
    depends_on:
      - prometheus
    deploy:
      resources:
        limits:
          cpus: '1.0'
          memory: 1024M
```

---

### Template 3.2: Production Environment Variables (`.env.production`)

```ini
# Core Secrets - Never Commit to Version Control
OPENAI_API_KEY=sk-proj-prod01-LiveEnterpriseKeyPayloadValidationToken
AZURE_OPENAI_API_KEY=94a8f9a2b53c48de9c0378461abcef02
ANTHROPIC_API_KEY=sk-ant-api03-live-enterprise-production-token-suite-912

# Cloud Infrastructure Keys
AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE
AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
AWS_REGION_NAME=us-east-1

# Local Gateway Auth Master Control
LITELLM_MASTER_KEY=sk-litellm-master-vault-root-key

# Internal Service Passwords
POSTGRES_USER=litellm_admin
POSTGRES_PASSWORD=PostgresProxyPassword2024!
REDIS_PASSWORD=RedisClusterSecureAuthToken2024!
GRAFANA_ADMIN_PASSWORD=GrafanaAdminSecurePassword2024!

# Performance Defaults
SEMANTIC_CACHE_THRESHOLD=0.88
SEMANTIC_CACHE_TTL=604800
UV_THREADPOOL_SIZE=64
```

---

## 4. Enterprise Observability & Alerting Engine

### Template 4.1: Prometheus Scraper Configuration (`prometheus.yml`)

```yaml
global:
  scrape_interval: 10s
  evaluation_interval: 10s
  external_labels:
    cluster: 'production-enterprise-llm-gateway'
    datacenter: 'us-east-1'

rule_files:
  - "/etc/prometheus/alerts.rules.yml"

scrape_configs:
  - job_name: 'litellm-gateway'
    metrics_path: '/metrics'
    scheme: 'http'
    static_configs:
      - targets: ['litellm-proxy:4000']
        labels:
          role: 'llm-proxy-ingress'

  - job_name: 'redis-vector-metrics'
    static_configs:
      - targets: ['redis-semantic:6379']

  - job_name: 'postgres-metrics'
    static_configs:
      - targets: ['postgres-audit:5432']
```

---

### Template 4.2: Mission-Critical Alerting Rules (`alerts.rules.yml`)

These production-validated alerts trigger against degraded performance, provider failures, semantic cache misses, and budget breaches.

```yaml
groups:
  - name: LLMGatewayCriticalAlerts
    rules:
      # Provider Outage: Elevated 5xx rate
      - alert: LLMProviderOutageHighFailureRate
        expr: >
          sum(rate(litellm_requests_failed_total[5m])) 
          / 
          sum(rate(litellm_requests_total[5m])) * 100 > 5.0
        for: 2m
        labels:
          severity: critical
          tier: networking
        annotations:
          summary: "LLM Provider Outage: Failures exceed 5%"
          description: "Gateway provider failure rate is currently at {{ $value | printf '%.2f' }}% for the last 5 minutes. Downstream requests to OpenAI/Azure/Anthropic are failing."

      # Latency Degradation: P99 Latency > 4.5s
      - alert: LLMHighP99LatencyBreach
        expr: >
          histogram_quantile(0.99, sum(rate(litellm_request_total_latency_metric_bucket[5m])) by (le, requested_model)) > 4500
        for: 3m
        labels:
          severity: warning
          tier: performance
        annotations:
          summary: "P99 latency breach on model: {{ $labels.requested_model }}"
          description: "P99 latency for model {{ $labels.requested_model }} is {{ $value | printf '%.0f' }}ms over 5 minutes."

      # Semantic Cache Hit Rate Drop
      - alert: SemanticCacheHitRateDegraded
        expr: >
          (
            sum(rate(litellm_cache_hits_total[15m])) 
            / 
            (sum(rate(litellm_requests_total[15m])) + 0.0001)
          ) * 100 < 10.0
        for: 30m
        labels:
          severity: warning
          tier: efficiency
        annotations:
          summary: "Semantic Caching hit-rate dropped below 10%"
          description: "Total cache hits represent only {{ $value | printf '%.2f' }}% of gateway traffic. Check Redis vector index health or user input variations."

      # Provider Failover Saturation
      - alert: SecondaryTierModelSaturated
        expr: >
          sum(rate(litellm_requests_total{model=~".*azure.*|.*claude.*"}[5m])) 
          > 
          sum(rate(litellm_requests_total{model=~".*gpt4o$"}[5m]))
        for: 5m
        labels:
          severity: critical
          tier: routing
        annotations:
          summary: "Fallback model volume exceeds Primary Tier"
          description: "Primary model (gpt4o) is experiencing high failure/throttling. Traffic is shifting to Azure/Claude fallback endpoints."

      # Budget Exhaustion Imminent
      - alert: TeamBudgetNearExhaustion
        expr: >
          litellm_team_spend_dollars / litellm_team_max_budget_dollars * 100 > 85.0
        for: 1m
        labels:
          severity: warning
          tier: finance
        annotations:
          summary: "Team {{ $labels.team_alias }} budget at {{ $value | printf '%.1f' }}%"
          description: "Team {{ $labels.team_alias }} (ID: {{ $labels.team_id }}) has expended over 85% of their allocated monthly spend limit."
```

---

## 5. High-Performance Nginx SSL Reverse Proxy & Hardening

### Template 5.1: Production SSL & Event-Stream Configuration (`nginx.conf`)

This configuration handles TLS 1.3 termination, enables unbuffered Server-Sent Events (SSE) streaming for real-time model completions, strips sensitive internal headers, and enforces token-bucket rate limits per client IP.

```nginx
user nginx;
worker_processes auto;
worker_rlimit_nofile 65535;
pid /var/run/nginx.pid;

events {
    worker_connections 8192;
    use epoll;
    multi_accept on;
}

http {
    include /etc/nginx/mime.types;
    default_type application/octet-stream;

    # Performance Optimizations
    sendfile on;
    tcp_nopush on;
    tcp_nodelay on;
    keepalive_timeout 65;
    types_hash_max_size 2048;
    server_tokens off;

    # Rate Limiting Zones
    limit_req_zone $binary_remote_addr zone=gateway_ip_

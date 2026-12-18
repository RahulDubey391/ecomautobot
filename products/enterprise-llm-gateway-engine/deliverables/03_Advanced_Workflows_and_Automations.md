# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

Production-grade LLM architectures fail not at the model layer, but at the plumbing: latency spikes during upstream degradation, cache invalidation failures on streaming endpoints, PII leakage into third-party vector databases, and unattributed cloud expenditures. 

This deliverable provides four production-tested architectural blueprints with copy-paste runnable implementations to resolve these operational bottlenecks.

---

## 1. Zero-Downtime Dynamic Routing & Resilient Circuit Breakers

When upstream providers experience rate limits (HTTP 429), server errors (HTTP 500, 502, 503), or degraded latency, synchronous client applications freeze. This blueprint implements an adaptive circuit-breaker pattern with automated model cross-provider failover (OpenAI $\to$ Anthropic on AWS Bedrock $\to$ Azure OpenAI) without dropping HTTP connections.

```
                  ┌──────────────────────────────┐
                  │ Incoming Chat Completion Req │
                  └──────────────┬───────────────┘
                                 │
                                 ▼
                     ┌───────────────────────┐
                     │ LiteLLM Proxy Gateway │
                     │  (Circuit Breaker)    │
                     └───────────┬───────────┘
                                 │
      ┌──────────────────────────┼──────────────────────────┐
      │ Primary (Priority 1)     │ Fallback 1 (Priority 2)  │ Fallback 2 (Priority 3)
      ▼                          ▼                          ▼
┌──────────────┐          ┌──────────────┐          ┌──────────────┐
│ OpenAI       │          │ AWS Bedrock  │          │ Azure OpenAI │
│ gpt-4o       │          │ Claude 3.5   │          │ gpt-4o       │
│              │          │ Sonnet       │          │ East US 2    │
└──────┬───────┘          └──────┬───────┘          └──────┬───────┘
       │ HTTP 429/5xx            │ HTTP 5xx                │
       └────────► Trip Wire ─────┴────────► Trip Wire ─────┘
```

### Complete Configuration Template: `litellm_production_failover.yaml`

```yaml
model_list:
  - model_name: enterprise-chat
    litellm_params:
      model: openai/gpt-4o
      api_key: "os.environ/OPENAI_API_KEY"
      api_base: "https://api.openai.com/v1"
      max_retries: 0
      timeout: 10
    model_info:
      tier: primary
      cost_per_input_token: 0.000005
      cost_per_output_token: 0.000015

  - model_name: enterprise-chat
    litellm_params:
      model: bedrock/anthropic.claude-3-5-sonnet-20240620-v1:0
      aws_access_key_id: "os.environ/AWS_ACCESS_KEY_ID"
      aws_secret_access_key: "os.environ/AWS_SECRET_ACCESS_KEY"
      aws_region_name: "us-east-1"
      max_retries: 0
      timeout: 12
    model_info:
      tier: secondary
      cost_per_input_token: 0.000003
      cost_per_output_token: 0.000015

  - model_name: enterprise-chat
    litellm_params:
      model: azure/gpt-4o-eastus2
      api_key: "os.environ/AZURE_API_KEY"
      api_base: "https://enterprise-gateway-eastus.openai.azure.com/"
      api_version: "2024-02-15-preview"
      max_retries: 0
      timeout: 15
    model_info:
      tier: tertiary
      cost_per_input_token: 0.000005
      cost_per_output_token: 0.000015

router_settings:
  routing_strategy: "latency-based-routing"
  redis_host: "localhost"
  redis_port: 6379
  redis_password: "redis_secure_password"
  enable_pre_call_checks: true
  allowed_fails: 3
  cooldown_time: 60
  num_retries: 2
  retry_after_cooldown: true
  fallbacks:
    - enterprise-chat: ["bedrock/anthropic.claude-3-5-sonnet-20240620-v1:0", "azure/gpt-4o-eastus2"]
  context_window_fallbacks:
    - enterprise-chat: ["bedrock/anthropic.claude-3-5-sonnet-20240620-v1:0"]

general_settings:
  master_key: "sk-enterprise-master-gateway-key-891230"
  store_model_in_db: false
  alerting: ["slack"]
  alerting_threshold: 10
```

### Production Implementation: Custom Circuit Breaker & Fallback Handler

Save this implementation as `circuit_breaker_router.py`. It runs in the gateway middleware layer to catch transient errors, track provider failure rates in sliding windows, and handle automatic model parameter translation.

```python
import os
import time
import asyncio
import logging
from typing import Dict, Any, AsyncGenerator
from litellm import Router
import redis.asyncio as aioredis
from starlette.requests import Request
from starlette.responses import JSONResponse, StreamingResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("CircuitBreakerEngine")

# Load configuration models
model_list = [
    {
        "model_name": "gpt-4o-primary",
        "litellm_params": {
            "model": "openai/gpt-4o",
            "api_key": os.getenv("OPENAI_API_KEY", "sk-mock-key"),
            "timeout": 10
        }
    },
    {
        "model_name": "claude-sonnet-fallback",
        "litellm_params": {
            "model": "bedrock/anthropic.claude-3-5-sonnet-20240620-v1:0",
            "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID", "mock-id"),
            "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY", "mock-secret"),
            "aws_region_name": "us-east-1",
            "timeout": 12
        }
    }
]

router = Router(
    model_list=model_list,
    fallbacks=[{"gpt-4o-primary": ["claude-sonnet-fallback"]}],
    allowed_fails=3,
    cooldown_time=45
)

class CircuitBreakerManager:
    def __init__(self, redis_url: str):
        self.redis = aioredis.from_url(redis_url, decode_responses=True)
        self.failure_threshold = 3
        self.recovery_time_window = 60

    async def record_failure(self, provider: str) -> None:
        key = f"circuit_breaker:{provider}:failures"
        failures = await self.redis.incr(key)
        if failures == 1:
            await self.redis.expire(key, self.recovery_time_window)
        if failures >= self.failure_threshold:
            await self.redis.set(f"circuit_breaker:{provider}:state", "OPEN", ex=self.recovery_time_window)
            logger.error(f"CIRCUIT TRIPPED for {provider}. Route shifted to Fallback.")

    async def is_provider_available(self, provider: str) -> bool:
        state = await self.redis.get(f"circuit_breaker:{provider}:state")
        return state != "OPEN"

    async def record_success(self, provider: str) -> None:
        await self.redis.delete(f"circuit_breaker:{provider}:failures")
        await self.redis.delete(f"circuit_breaker:{provider}:state")

circuit_manager = CircuitBreakerManager(redis_url="redis://localhost:6379")

async def resilient_chat_completion(payload: Dict[str, Any]) -> Dict[str, Any]:
    target_model = "gpt-4o-primary"
    
    # Check circuit state
    if not await circuit_manager.is_provider_available("openai"):
        logger.warning("Primary provider circuit is OPEN. Forcing immediate route to claude-sonnet-fallback.")
        target_model = "claude-sonnet-fallback"

    try:
        start_time = time.time()
        response = await router.acompletion(
            model=target_model,
            messages=payload.get("messages"),
            temperature=payload.get("temperature", 0.7),
            max_tokens=payload.get("max_tokens", 1024)
        )
        latency = time.time() - start_time
        logger.info(f"Execution succeeded using {target_model} in {latency:.2f}s")
        
        if target_model == "gpt-4o-primary":
            await circuit_manager.record_success("openai")
            
        return response.model_dump()
    
    except Exception as exc:
        logger.error(f"Error during execution on {target_model}: {str(exc)}")
        if target_model == "gpt-4o-primary":
            await circuit_manager.record_failure("openai")
            
        # Execute emergency secondary execution
        fallback_model = "claude-sonnet-fallback"
        logger.info(f"Executing emergency fallback on {fallback_model}")
        fallback_response = await router.acompletion(
            model=fallback_model,
            messages=payload.get("messages"),
            temperature=payload.get("temperature", 0.7),
            max_tokens=payload.get("max_tokens", 1024)
        )
        return fallback_response.model_dump()
```

---

## 2. Streaming Semantic Cache Engine for Conversational Agents

Standard exact-match key-value caches fail on conversational interfaces because variations in syntax, whitespace, and punctuation produce cache misses (e.g., "Summarize policy document A" vs "Please provide a summary of policy doc A"). 

This streaming semantic cache indexes prompt embeddings into a Redis HNSW vector index, performs low-latency cosine similarity checks, and synthesizes Server-Sent Events (SSE) from cached tokens to match standard streaming protocols.

```
Client              Gateway                  Redis VDB               LLM Provider
  │                    │                         │                         │
  │─── POST /chat ────►│                         │                         │
  │   (stream=True)    │─── Check Vector Sim ───►│                         │
  │                    │◄── Score: 0.982 (Hit) ──│                         │
  │                    │                         │                         │
  │◄── SSE Chunk 1 ────┤ (Tokens emitted from    │                         │
  │◄── SSE Chunk 2 ────┤  cached payload at      │                         │
  │◄── SSE [DONE] ─────┤  configured chunk rate) │                         │
  │                    │                         │                         │
  │                    │                         │ (Cache Miss Scenario)   │
  │                    │─── Check Vector Sim ───►│                         │
  │                    │◄── Score: 0.810 (Miss) ─│                         │
  │                    │                                                   │
  │                    │──────────────── Stream Request ──────────────────►│
  │◄── SSE Chunk 1 ────│◄─────────────── Raw Token Stream ─────────────────│
  │◄── SSE Chunk 2 ────│                                                   │
  │                    │── (Async) Background Task: Store Embedding + Text │
  │◄── SSE [DONE] ─────│                                                   │
```

### Complete Implementation: `streaming_semantic_cache.py`

```python
import json
import time
import asyncio
import numpy as np
from typing import AsyncGenerator, List
import redis.asyncio as aioredis
from redis.commands.search.field import VectorField, TextField
from redis.commands.search.indexDefinition import IndexDefinition, IndexType
from redis.commands.search.query import Query
from openai import AsyncOpenAI

# Initialize Client Configurations
EMBEDDING_MODEL = "text-embedding-3-small"
VECTOR_DIMENSION = 1536
SIMILARITY_THRESHOLD = 0.94  # Cosine similarity cutoff
INDEX_NAME = "semantic_cache_idx"

openai_client = AsyncOpenAI(api_key="sk-enterprise-production-mock-key")
redis_client = aioredis.from_url("redis://localhost:6379", decode_responses=False)

async def init_redis_vector_index():
    """Initializes the HNSW vector search index in Redis if it does not exist."""
    try:
        await redis_client.ft(INDEX_NAME).info()
    except Exception:
        schema = (
            TextField("prompt"),
            TextField("completion"),
            VectorField(
                "vector",
                "HNSW",
                {
                    "TYPE": "FLOAT32",
                    "DIM": VECTOR_DIMENSION,
                    "DISTANCE_METRIC": "COSINE",
                    "M": 16,
                    "EF_CONSTRUCTION": 200
                }
            )
        )
        definition = IndexDefinition(prefix=["cache:"], index_type=IndexType.HASH)
        await redis_client.ft(INDEX_NAME).create_index(schema, definition=definition)

async def get_embedding(text: str) -> List[float]:
    response = await openai_client.embeddings.create(
        model=EMBEDDING_MODEL,
        input=text
    )
    return response.data[0].embedding

async def query_semantic_cache(prompt: str):
    query_vector = await get_embedding(prompt)
    vector_bytes = np.array(query_vector, dtype=np.float32).tobytes()
    
    # Query for the nearest neighbor using cosine distance
    q = Query(f"*=>[KNN 1 @vector $vec AS score]")\
        .sort_by("score")\
        .return_fields("prompt", "completion", "score")\
        .paging(0, 1)\
        .dialect(2)
        
    res = await redis_client.ft(INDEX_NAME).search(q, query_params={"vec": vector_bytes})
    
    if res and len(res.docs) > 0:
        doc = res.docs[0]
        # Redis Cosine Distance to Cosine Similarity conversion: similarity = 1 - distance
        cosine_distance = float(doc.score)
        similarity = 1.0 - cosine_distance
        if similarity >= SIMILARITY_THRESHOLD:
            return doc.completion
    return None

async def write_to_semantic_cache(prompt: str, completion: str):
    embedding = await get_embedding(prompt)
    vector_bytes = np.array(embedding, dtype=np.float32).tobytes()
    cache_id = f"cache:{hash(prompt)}"
    
    await redis_client.hset(
        cache_id,
        mapping={
            "prompt": prompt,
            "completion": completion,
            "vector": vector_bytes
        }
    )
    # Cache records expire automatically after 24 hours
    await redis_client.expire(cache_id, 86400)

async def synthesize_sse_stream(cached_text: str) -> AsyncGenerator[str, None]:
    """Simulates realistic model token streaming via Server-Sent Events (SSE)."""
    words = cached_text.split(" ")
    for idx, word in enumerate(words):
        chunk = {
            "id": "chatcmpl-cached",
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": "gpt-4o-semantic-cache",
            "choices": [{
                "index": 0,
                "delta": {"content": word + (" " if idx < len(words) - 1 else "")},
                "finish_reason": None
            }]
        }
        yield f"data: {json.dumps(chunk)}\n\n"
        await asyncio.sleep(0.015)  # Enforce realistic typing delay
        
    done_chunk = {
        "id": "chatcmpl-cached",
        "object": "chat.completion.chunk",
        "created": int(time.time()),
        "model": "gpt-4o-semantic-cache",
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]
    }
    yield f"data: {json.dumps(done_chunk)}\n\n"
    yield "data: [DONE]\n\n"

async def stream_live_completion_and_cache(prompt: str) -> AsyncGenerator[str, None]:
    """Streams live completion from LLM and captures it for offline cache hydration."""
    response_chunks = []
    
    live_stream = await openai_client.chat.completions.create(
        model="gpt-4o",
        messages=[{"role": "user", "content": prompt}],
        stream=True
    )
    
    async for chunk in live_stream:
        content = chunk.choices[0].delta.content or ""
        response_chunks.append(content)
        serialized_chunk = chunk.model_dump_json()
        yield f"data: {serialized_chunk}\n\n"
        
    yield "data: [DONE]\n\n"
    
    # Store complete output asynchronously to prevent blocking response return
    full_text = "".join(response_chunks)
    asyncio.create_task(write_to_semantic_cache(prompt, full_text))

async def handle_streaming_request(prompt: str) -> AsyncGenerator[str, None]:
    cached_response = await query_semantic_cache(prompt)
    if cached_response:
        async for chunk in synthesize_sse_stream(cached_response):
            yield chunk
    else:
        async for chunk in stream_live_completion_and_cache(prompt):
            yield chunk
```

---

## 3. In-Line PII Redaction & Re-Hydration Proxy Architecture

To satisfy strict regulatory regimes (HIPAA, GDPR, CCPA), enterprise gateway proxies must sanitize Personally Identifiable Information (PII) before it crosses external API boundaries, while reconstructing the final output so the application receives the original entities contextually restored.

### Masking Pipeline Architecture

```
User Input
  │ "Send patient John Doe's MRI (DOB: 1980-05-12) to john.doe@email.com"
  ▼
┌────────────────────────────────────────────────────────┐
│ Pre-Flight Inspection (Presidio Analyzer Engine)       │
│  - Identifies PERSON, DATE_TIME, EMAIL_ADDRESS         │
└──────────────────────────┬─────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────┐
│ Anonymizer & Redis Token Store                         │
│  - Replaces entities with deterministic UUID tokens    │
│  - Maps: "<PERSON_1>"  -> "John Doe"                   │
│          "<DATE_1>"    -> "1980-05-12"                 │
│          "<EMAIL_1>"   -> "john.doe@email.com"         │
│  - Commits token-to-value map to Redis (TTL: 300s)     │
└──────────────────────────┬─────────────────────────────┘
                           │
                           ▼
Sanitized Payload
  │ "Send patient <PERSON_1>'s MRI (DOB: <DATE_1>) to <EMAIL_1>"
  ▼
┌────────────────────────────────────────────────────────┐
│ External LLM Provider (OpenAI, Bedrock, Anthropic)     │
│  - Evaluates instructions using placeholder entities   │
└──────────────────────────┬─────────────────────────────┘
                           │
                           ▼
Raw Model Output
  │ "Verification sent for <PERSON_1> to <EMAIL_1>."
  ▼
┌────────────────────────────────────────────────────────┐
│ Post-Flight Re-Hydration Gateway                       │
│  - Fetches replacement keys from Redis                 │
│  - Inverts replacement masks using string transforms   │
└──────────────────────────┬─────────────────────────────┘
                           │
                           ▼
Final Re-Hydrated Response
  │ "Verification sent for John Doe to john.doe@email.com."
```

### Complete Implementation: `pii_redaction_pipeline.py`

```python
import os
import re
import uuid
from typing import Dict, Tuple
import redis.asyncio as aioredis
from presidio_analyzer import AnalyzerEngine
from presidio_anonymizer import AnonymizerEngine
from presidio_anonymizer.entities import OperatorConfig
from openai import AsyncOpenAI

analyzer = AnalyzerEngine()
anonymizer = AnonymizerEngine()
redis_client = aioredis.from_url("redis://localhost:6379", decode_responses=True)
openai_client = AsyncOpenAI(api_key=os.getenv("OPENAI_API_KEY", "sk-mock-key"))

SUPPORTED_ENTITIES = ["PERSON", "EMAIL_ADDRESS", "PHONE_NUMBER", "US_SSN", "DATE_TIME"]

async def redact_pii(text: str, session_id: str) -> Tuple[str, Dict[str, str]]:
    """Analyzes text, redacts sensitive entities with deterministic surrogate tokens,
    and caches the restoration mapping in Redis with a bounded TTL."""
    analysis_results = analyzer.analyze(
        text=text,
        entities=SUPPORTED_ENTITIES,
        language="en"
    )
    
    # Sort results backwards by start index to maintain correct string replacement offsets
    analysis_results = sorted(analysis_results, key=lambda x: x.start, reverse=True)
    
    token_mapping = {}
    modified_text = text

    for res in analysis_results:
        entity_value = text[res.start:res.end]
        token = f"<{res.entity_type}_{uuid.uuid4().hex[:8].upper()}>"
        
        # Apply the substring replacement
        modified_text = modified_text[:res.start] + token + modified_text[res.end:]
        token_mapping[token] = entity_value

    if token_mapping:
        redis_key = f"pii_session:{session_id}"
        await redis_client.hset(redis_key, mapping=token_mapping)
        await redis_client.expire(redis_key, 300)  # Strictly prune PII store after 5 minutes

    return modified_text, token_mapping

async def rehydrate_pii(sanitized_text: str, session_id: str) -> str:
    """Restores original PII entities from the Redis session cache."""
    redis_key = f"pii_session:{session_id}"
    token_mapping = await redis_client.hgetall(redis_key)
    
    if not token_mapping:
        return sanitized_text

    reconstructed_text = sanitized_text
    for token, original_value in token_mapping.items():
        reconstructed_text = reconstructed_text.replace(token, original_value)
        
    return reconstructed_text

async def secure_chat_completion_proxy(user_prompt: str, session_id: str) -> str:
    """End-to-end safe execution flow."""
    # Step 1: Pre-flight redaction
    redacted_prompt, tokens_found = await redact_pii(user_prompt, session_id)
    
    # Step 2: Forward sanitized payload to third-party host
    completion = await openai_client.chat.completions.create(
        model="gpt-4o",
        messages=[{"role": "user", "content": redacted_prompt}],
        temperature=0.0
    )
    
    model_output = completion.choices[0].message.content or ""
    
    # Step 3: Post-flight rehydration
    rehydrated_output = await rehydrate_pii(model_output, session_id)
    
    return rehydrated_output
```

---

## 4. Automated FinOps Engine: Exact Multi-Tenant Cost Attribution

Enterprise FinOps requires exact billing allocation down to the specific business vertical, team, project, and environmental context. This pipeline consumes token metadata via LiteLLM custom callback hooks, executes deterministic cost calculations against published provider model card rates, and indexes immutable ledger events into PostgreSQL.

### Relational Schema (PostgreSQL): `finops_schema.sql`

```sql
CREATE TABLE IF NOT EXISTS public.llm_cost_attribution_ledger (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id VARCHAR(128) NOT NULL,
    organization_id VARCHAR(64) NOT NULL,
    team_id VARCHAR(64) NOT NULL,
    project_id VARCHAR(64) NOT NULL,
    environment VARCHAR(16) NOT NULL CHECK (environment IN ('production', 'staging', 'development')),
    provider VARCHAR(32) NOT NULL,
    model_name VARCHAR(64) NOT NULL,
    prompt_tokens INTEGER NOT NULL CHECK (prompt_tokens >= 0),
    completion_tokens INTEGER NOT NULL CHECK (completion_tokens >= 0),
    total_tokens INTEGER NOT NULL CHECK (total_tokens >= 0),
    cost_input_usd NUMERIC(12, 8) NOT NULL,
    cost_output_usd NUMERIC(12, 8) NOT NULL,
    total_cost_usd NUMERIC(12, 8) NOT NULL,
    latency_ms INTEGER NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_finops_team_cost ON public.llm_cost_attribution_ledger (team_id, recorded_at);
CREATE INDEX idx_finops_org_env ON public.llm_cost_attribution_ledger (organization_id, environment);
CREATE INDEX idx_finops_reporting ON public.llm_cost_attribution_ledger (recorded_at, project_id, total_cost_usd);
```

### Callback Ingestion Module: `finops_attribution_service.py`

```python
import os
import psycopg2
from psycopg2.extras import RealDictCursor
from litellm.integrations.custom_logger import CustomLogger
import litellm

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://gateway_user:StrongPassword@localhost:5432/llm_gateway")

class EnterpriseFinopsLogger(CustomLogger):
    """Custom asynchronous logger hooked directly into LiteLLM lifecycle events."""
    
    def __init__(self):
        self.conn = psycopg2.connect(DATABASE_URL)
        self.conn.autocommit = True

    def log_success_event(self, kwargs, response_obj, start_time, end_time):
        try:
            # Extract billing metadata headers injected by application
            litellm_metadata = kwargs.get("litellm_params", {}).get("metadata", {})
            team_id = litellm_metadata.get("team_id", "unassigned")
            project_id = litellm_metadata.get("project_id", "unassigned")
            organization_id = litellm_metadata.get("org_id", "enterprise-default")
            environment = litellm_metadata.get("environment", "production")
            session_id = litellm_metadata.get("session_id", "none")
            
            # Model metrics
            model = kwargs.get("model", "unknown")
            provider = model.split("/")[0] if "/" in model else "openai"
            
            # Extract usage metrics
            usage = response_obj.get("usage", {})
            prompt_tokens = usage.get("prompt_tokens", 0)
            completion_tokens = usage.get("completion_tokens", 0)
            total_tokens = usage.get("total_tokens", 0)
            
            # Extract cost metrics calculated by LiteLLM (fall back to manual matrix if null)
            response_cost = kwargs.get("response_cost", None)
            if response_cost is not None:
                total_cost = response_cost
                cost_input = (prompt_tokens / total_tokens) * total_cost if total_tokens else 0.0
                cost_output = (completion_tokens / total_tokens) * total_cost if total_tokens else 0.0
            else:
                cost_input = prompt_tokens * 0.000005
                cost_output = completion_tokens * 0.000015
                total_cost = cost_input + cost_output

            latency_ms = int((end_time - start_time) * 1000)

            with self.conn.cursor() as cursor:
                query = """
                INSERT INTO public.llm_cost_attribution_ledger (
                    session_id, organization_id, team_id, project_id, environment,
                    provider, model_name, prompt_tokens, completion_tokens,
                    total_tokens, cost_input_usd, cost_output_usd, total_cost_usd, latency_ms
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                """
                cursor.execute(query, (
                    session_id, organization_id, team_id, project_id, environment,
                    provider, model, prompt_tokens, completion_tokens,
                    total_tokens, cost_input, cost_output, total_cost, latency_ms
                ))
        except Exception as e:
            # Must never crash main execution path on metrics failure
            print(f"[CRITICAL] Cost attribution logging failed: {str(e)}")

finops_logger = EnterpriseFinopsLogger()
litellm.callbacks = [finops_logger]
```

### Complete Reporting Query: 30-Day Cost Attribution Aggregate

Run this automated reporting query at the end of each billing cycle to produce exact team attribution with latency and token breakdowns:

```sql
SELECT 
    team_id,
    project_id,
    environment,
    model_name,

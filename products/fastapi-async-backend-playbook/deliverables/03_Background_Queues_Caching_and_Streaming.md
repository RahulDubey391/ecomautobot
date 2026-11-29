# Module 3: Background Queues, Redis Caching & Server-Sent Events

High-throughput FastAPI microservices cannot afford to block event loops with computationally expensive tasks, slow third-party API integrations, or un-cached downstream database reads. To achieve sub-10ms p95 latencies under peak load, you must decouple synchronous request-response lifecycles from resource execution through three fundamental patterns:

1. **Non-blocking background job queues** leveraging Redis-backed async workers.
2. **Distributed cache layers** that eliminate the "dogpile effect" (cache stampedes) via distributed locks and deterministic serialization.
3. **Continuous streaming interfaces** via Server-Sent Events (SSE) that handle client disconnects, backpressure, and real-time token delivery without thread starvation.

---

## 1. Asynchronous Job Processing with ARQ

While Celery remains common in legacy Python systems, its synchronous core requires thread pools or gevent patches that conflict with native `asyncio` event loops. **ARQ** is built directly on `asyncio` and `redis.asyncio`, offering native async/await syntax, significantly lower task enqueue overhead (<1.5ms), and native task cancellation.

### 1.1 Architecture & Lifespan Pool Integration

Do not create an ARQ Redis connection pool per request. Initialize the pool once inside FastAPI’s application `lifespan` context, bind it to `app.state`, and yield it down through FastAPI dependencies.

#### `app/core/arq_pool.py`
```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any
from arq import create_pool
from arq.connections import ArqRedis, RedisSettings
from fastapi import FastAPI, Request
from pydantic_settings import BaseSettings

class QueueSettings(BaseSettings):
    REDIS_QUEUE_HOST: str = "127.0.0.1"
    REDIS_QUEUE_PORT: int = 6379
    REDIS_QUEUE_PASSWORD: str | None = None
    REDIS_QUEUE_DATABASE: int = 0
    REDIS_QUEUE_TIMEOUT: float = 10.0

    @property
    def arq_redis_settings(self) -> RedisSettings:
        return RedisSettings(
            host=self.REDIS_QUEUE_HOST,
            port=self.REDIS_QUEUE_PORT,
            password=self.REDIS_QUEUE_PASSWORD,
            database=self.REDIS_QUEUE_DATABASE,
            conn_timeout=self.REDIS_QUEUE_TIMEOUT,
        )

queue_settings = QueueSettings()

@asynccontextmanager
async def arq_lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    pool: ArqRedis = await create_pool(queue_settings.arq_redis_settings)
    app.state.arq_pool = pool
    try:
        yield
    finally:
        await pool.close()

async def get_arq_pool(request: Request) -> ArqRedis:
    return request.app.state.arq_pool
```

### 1.2 Resilient Worker Definition with Exponential Backoff and DLQ

Below is the production-grade worker script. It configures concurrency, handles transient errors via backoff, captures poison pills to a Dead Letter Queue (DLQ), and exposes health checks.

#### `app/workers/worker.py`
```python
import asyncio
import logging
import json
import traceback
from typing import Any
from arq.connections import ArqRedis, RedisSettings
from arq.worker import Retry
from app.core.arq_pool import queue_settings

logger = logging.getLogger("worker")
logging.basicConfig(level=logging.INFO)

DLQ_KEY = "arq:queue:dead_letter"

async def push_to_dlq(ctx: dict[Any, Any], job_id: str, function: str, args: tuple, kwargs: dict, exc: Exception) -> None:
    redis: ArqRedis = ctx["redis"]
    payload = {
        "job_id": job_id,
        "function": function,
        "args": args,
        "kwargs": kwargs,
        "exception": str(exc),
        "traceback": traceback.format_exc(),
    }
    await redis.rpush(DLQ_KEY, json.dumps(payload))
    logger.error("Job %s moved to DLQ: %s", job_id, exc)

async def dispatch_webhook_task(ctx: dict[Any, Any], target_url: str, payload: dict[str, Any], attempt: int = 1) -> dict[str, Any]:
    job_id = ctx.get("job_id", "unknown")
    max_retries = 3
    base_delay_seconds = 2.0

    logger.info("Executing job %s (attempt %s/%s) -> URL: %s", job_id, attempt, max_retries, target_url)

    try:
        # Simulate an external HTTP push that might encounter transient network failures
        if "fail" in target_url and attempt < 3:
            raise ConnectionError(f"Transient network drop while connecting to {target_url}")
        
        if "fatal" in target_url:
            raise ValueError(f"HTTP 400: Malformed downstream payload schema for {target_url}")

        # Simulated successful HTTP response
        return {"status_code": 200, "url": target_url, "delivered": True}

    except ConnectionError as transient_exc:
        if attempt < max_retries:
            backoff = base_delay_seconds ** attempt
            logger.warning("Job %s failed transiently: %s. Retrying in %ss...", job_id, transient_exc, backoff)
            raise Retry(defer=backoff)
        else:
            await push_to_dlq(ctx, job_id, "dispatch_webhook_task", (target_url, payload), {"attempt": attempt}, transient_exc)
            raise transient_exc

    except Exception as fatal_exc:
        logger.critical("Job %s unrecoverable failure: %s", job_id, fatal_exc)
        await push_to_dlq(ctx, job_id, "dispatch_webhook_task", (target_url, payload), {"attempt": attempt}, fatal_exc)
        raise fatal_exc

async def startup(ctx: dict[Any, Any]) -> None:
    logger.info("Worker booting up. Pre-allocating shared resources...")

async def shutdown(ctx: dict[Any, Any]) -> None:
    logger.info("Worker shutting down. Draining connections...")

class WorkerSettings:
    functions = [dispatch_webhook_task]
    redis_settings = queue_settings.arq_redis_settings
    max_jobs = 50
    job_timeout = 60
    keep_result = 3600
    on_startup = startup
    on_shutdown = shutdown
```

### 1.3 Triggering Tasks from FastAPI

#### `app/routers/webhooks.py`
```python
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, HttpUrl
from arq.connections import ArqRedis
from app.core.arq_pool import get_arq_pool

router = APIRouter(prefix="/api/v1/jobs", tags=["Jobs"])

class WebhookRequest(BaseModel):
    target_url: HttpUrl
    payload: dict

class WebhookEnqueuedResponse(BaseModel):
    job_id: str
    status: str

@router.post(
    "/enqueue-webhook",
    response_model=WebhookEnqueuedResponse,
    status_code=status.HTTP_202_ACCEPTED
)
async def enqueue_webhook(
    item: WebhookRequest,
    arq_pool: ArqRedis = Depends(get_arq_pool)
) -> WebhookEnqueuedResponse:
    job = await arq_pool.enqueue_job(
        "dispatch_webhook_task",
        str(item.target_url),
        item.payload,
        _job_id=f"webhook_{hash(str(item.target_url) + str(sorted(item.payload.items())))}"
    )
    if not job:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="A job with this unique identity is currently queued or active."
        )
    return WebhookEnqueuedResponse(job_id=job.job_id, status="queued")
```

---

## 2. Zero-Lag Redis Caching & Cache Stampede Defense

Basic key-value caching decorators fail disastrously during high-traffic spikes: when an expensive cache key expires, hundreds of concurrent requests simultaneously hit the database to recalculate the same value. This failure mode is known as the **Cache Stampede (or Dogpile Effect)**.

```
Request 1  ─────────── Cache MISS ───────────► Database Query (Slow) ───► Redis SET
Request 2  ─────────── Cache MISS ───────────► Database Query (Slow) ────|
Request 3  ─────────── Cache MISS ───────────► Database Query (Slow) ────| [DB Collapses]
Request 4  ─────────── Cache MISS ───────────► Database Query (Slow) ────|
```

### 2.1 Stampede Prevention: Distributed Mutex vs. Probabilistic Early Recomputation

| Strategy | p99 Latency Overhead | Complexity | Redis CPU Cost | Failure Mode |
| :--- | :--- | :--- | :--- | :--- |
| **Naive TTL Cache** | High (Periodic Spikes) | Minimal | Lowest | DB Cascade Outage |
| **Distributed Mutex (Redlock/Single Flight)** | Medium (Lock Waiters) | Moderate | Low | Lock contention delays |
| **Probabilistic XFetch (Optimal)** | Absolute Zero (Zero-Lag) | High | Minimal | Extra worker writes |

Below is a production-grade Redis decorator that combines **Pydantic v2 deterministic JSON serialization** with a **Distributed Single-Flight Mutex** to guarantee that exactly **one** worker queries the database on cache miss, while all other requests wait for the updated cache.

### 2.2 Production-Grade `@cached` Decorator

#### `app/core/cache.py`
```python
import functools
import hashlib
import json
import logging
from typing import Any, Callable, TypeVar, cast
from redis.asyncio import Redis
from pydantic import BaseModel, TypeAdapter

logger = logging.getLogger("cache")

T = TypeVar("T")

def generate_cache_key(prefix: str, func: Callable, args: tuple, kwargs: dict) -> str:
    # Filter out FastAPI dependency objects like 'Request' or database sessions
    filtered_kwargs = {
        k: v for k, v in kwargs.items() 
        if not hasattr(v, "scope") and not hasattr(v, "execute")
    }
    raw_key = f"{func.__module__}:{func.__name__}:{args}:{sorted(filtered_kwargs.items())}"
    digest = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
    return f"{prefix}:{digest}"

def cached(
    redis_client: Redis,
    prefix: str,
    ttl: int = 300,
    lock_timeout: int = 10,
    schema: type[T] | None = None
):
    """
    Robust cache-aside decorator with distributed single-flight locks to stop dogpiling.
    Supports Pydantic v2 schemas and native serializable types.
    """
    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> T:
            cache_key = generate_cache_key(prefix, func, args, kwargs)
            lock_key = f"lock:{cache_key}"

            # Step 1: Check existing cache
            cached_data = await redis_client.get(cache_key)
            if cached_data is not None:
                if schema and issubclass(schema, BaseModel):
                    return schema.model_validate_json(cached_data)
                elif schema:
                    adapter = TypeAdapter(schema)
                    return adapter.validate_json(cached_data)
                return json.loads(cached_data)

            # Step 2: Acquire distributed lock to compute missing key
            async with redis_client.lock(lock_key, timeout=lock_timeout, blocking=True, sleep=0.05):
                # Double-check inside the lock to see if another concurrent call filled it
                cached_data = await redis_client.get(cache_key)
                if cached_data is not None:
                    if schema and issubclass(schema, BaseModel):
                        return schema.model_validate_json(cached_data)
                    elif schema:
                        adapter = TypeAdapter(schema)
                        return adapter.validate_json(cached_data)
                    return json.loads(cached_data)

                # Compute value
                result = await func(*args, **kwargs)

                # Serialize using Pydantic v2 TypeAdapter or model dump
                if isinstance(result, BaseModel):
                    serialized = result.model_dump_json()
                elif schema:
                    adapter = TypeAdapter(schema)
                    serialized = adapter.dump_json(result).decode("utf-8")
                else:
                    serialized = json.dumps(result)

                # Atomically set key with TTL
                await redis_client.set(cache_key, serialized, ex=ttl)
                return result

        return wrapper
    return decorator
```

### 2.3 Deterministic Cache Invalidation

Pattern-matching keys with Redis `KEYS` blocks the Redis single-threaded runtime. Use non-blocking `SCAN` iteration for tag or prefix-based invalidation.

#### `app/core/invalidation.py`
```python
from redis.asyncio import Redis

async def invalidate_cache_prefix(redis_client: Redis, prefix: str) -> int:
    """
    Safely iterates through keys using SCAN and removes them in non-blocking batches.
    """
    cursor = 0
    deleted_keys_count = 0
    pattern = f"{prefix}:*"

    while True:
        cursor, keys = await redis_client.scan(cursor=cursor, match=pattern, count=100)
        if keys:
            deleted_keys_count += await redis_client.delete(*keys)
        if cursor == 0:
            break

    return deleted_keys_count
```

---

## 3. Server-Sent Events (SSE) for Real-Time Streaming & LLMs

Server-Sent Events (SSE) provide high-efficiency, unidirectional HTTP streaming via the standard `text/event-stream` MIME specification. SSE is the architectural foundation for generative AI (LLM token streaming) and real-time backend metric streams.

### 3.1 Strict Protocol Specifications

An SSE stream must obey exact byte patterns:
* Each field starts with `<field_name>: <data>\n`.
* Valid field names: `id`, `event`, `data`, `retry`.
* A message is terminated **exclusively by a double newline (`\n\n`)**.
* Keep-alive comments begin with a colon: `: ping\n\n`.

### 3.2 SSE Stream Generator Handling Backpressure and Disconnections

A major operational failure mode in FastAPI streaming endpoints is **orphaned infinite loops**: if an HTTP client drops connection (e.g., closes a browser tab), the underlying Python generator continues running and consuming database or external LLM tokens unless explicitly polled via `request.is_disconnected()`.

#### `app/routers/streaming.py`
```python
import asyncio
import json
import logging
from collections.abc import AsyncGenerator
from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

logger = logging.getLogger("streaming")
router = APIRouter(prefix="/api/v1/stream", tags=["Streaming"])

async def mock_llm_token_generator(prompt: str) -> AsyncGenerator[str, None]:
    """Simulates an external LLM provider streaming chunks of text."""
    tokens = f"Executing processing pipeline for query: '{prompt}'. Generating step-by-step vector search response.".split(" ")
    for token in tokens:
        await asyncio.sleep(0.08)  # Network / Inference latency simulation
        yield token

async def sse_event_stream(request: Request, prompt: str) -> AsyncGenerator[str, None]:
    """
    Consumes generator and yields strict SSE formatted payloads.
    Monitors client connection state on every iteration.
    """
    yield ": keep-alive\n\n"
    
    event_id = 0
    try:
        async for token in mock_llm_token_generator(prompt):
            # Crucial check: Terminate loop immediately if client disconnects
            if await request.is_disconnected():
                logger.warning("Client disconnected prematurely. Aborting execution loop.")
                break

            event_id += 1
            payload = json.dumps({"token": token, "index": event_id})
            
            # Formatted exactly to standard: data: {payload}\n\n
            yield f"id: {event_id}\nevent: message\ndata: {payload}\n\n"

        # Signal completion to client
        if not await request.is_disconnected():
            yield "event: close\ndata: {}\n\n"

    except asyncio.CancelledError:
        logger.info("Client stream task explicitly cancelled by async runtime.")
        raise
    finally:
        logger.info("Cleaning up streaming resources for request.")

@router.get("/llm")
async def stream_llm_output(request: Request, prompt: str) -> StreamingResponse:
    return StreamingResponse(
        sse_event_stream(request, prompt),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "Content-Type": "text/event-stream",
            "X-Accel-Buffering": "no",  # Disables response buffering in NGINX
        }
    )
```

### 3.3 Fan-Out Real-Time Events Using Redis Pub/Sub and SSE

For horizontally scalable broadcast networks (e.g., order tracking or live notifications), multi-pod deployments must broadcast messages via Redis Pub/Sub channels to connected client streams.

#### `app/routers/broadcast.py`
```python
import asyncio
import logging
from collections.abc import AsyncGenerator
from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
import redis.asyncio as aioredis

router = APIRouter(prefix="/api/v1/broadcast", tags=["Broadcast"])
logger = logging.getLogger("broadcast")

REDIS_URL = "redis://127.0.0.1:6379/0"

async def pubsub_event_stream(request: Request, channel_name: str) -> AsyncGenerator[str, None]:
    client = aioredis.from_url(REDIS_URL)
    pubsub = client.pubsub()
    await pubsub.subscribe(channel_name)

    logger.info("Subscribed to channel: %s", channel_name)
    try:
        while True:
            if await request.is_disconnected():
                logger.info("Client dropped connection from channel: %s", channel_name)
                break

            # Poll for messages with a timeout to allow ping/pong checking
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message is not None:
                data = message["data"].decode("utf-8")
                yield f"event: notification\ndata: {data}\n\n"
            else:
                # Send periodic SSE comments to keep the socket alive through firewalls/proxies
                yield ": ping\n\n"

            await asyncio.sleep(0.1)

    except asyncio.CancelledError:
        pass
    finally:
        await pubsub.unsubscribe(channel_name)
        await pubsub.close()
        await client.close()
        logger.info("Fully detached and closed Redis Pub/Sub resources.")

@router.get("/channels/{channel_name}")
async def listen_to_channel(request: Request, channel_name: str) -> StreamingResponse:
    return StreamingResponse(
        pubsub_event_stream(request, channel_name),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        }
    )
```

---

## 4. Production Integration: Complete Application Example

Here is an end-to-end FastAPI setup integrating ARQ, the custom cached layer, and SSE streaming with a functional lifecycle manager.

#### `app/main.py`
```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends, Query
from pydantic import BaseModel
import redis.asyncio as aioredis

from app.core.arq_pool import arq_lifespan, get_arq_pool
from app.core.cache import cached
from app.routers import webhooks, streaming, broadcast

class UserStats(BaseModel):
    user_id: int
    total_orders: int
    engagement_score: float

# Global Redis instance for cache
redis_cache = aioredis.from_url("redis://127.0.0.1:6379/1", encoding="utf-8", decode_responses=True)

@asynccontextmanager
async def combined_lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    # Bootstrap ARQ pool
    async with arq_lifespan(app):
        yield
    # Teardown Cache Client
    await redis_cache.close()

app = FastAPI(title="Production Asynchronous Backbone", lifespan=combined_lifespan)

app.include_router(webhooks.router)
app.include_router(streaming.router)
app.include_router(broadcast.router)

# Example: Dogpile-protected cached resource
@app.get("/users/{user_id}/stats", response_model=UserStats)
@cached(redis_client=redis_cache, prefix="stats", ttl=60, schema=UserStats)
async def get_user_stats(user_id: int) -> UserStats:
    # Simulating intensive aggregation query on Postgres
    import asyncio
    await asyncio.sleep(1.5)
    return UserStats(user_id=user_id, total_orders=42, engagement_score=98.6)
```

---

## 5. Production Operations & Hardening Checklist

Use this execution checklist before deploying your asynchronous queue and streaming layer to staging or production environments.

### 5.1 Infrastructure Configuration

```
[ ] Redis maxmemory policy: Ensure your cache instance is configured with:
    maxmemory-policy volatile-lru
    (Prevents memory exhaustion crashes on un-invalidated cache keys).

[ ] Queue/Cache Isolation: Never share a single Redis DB number for ARQ task processing and 
    ephemeral key caching. Partition them logically or physically:
    - Redis DB 0: ARQ Background Queues (No Eviction: noeviction)
    - Redis DB 1: Shared Application Cache (volatile-lru)
    - Redis DB 2: Ephemeral Pub/Sub Channels

[ ] Reverse Proxy (NGINX/Cloudflare) Buffering:
    Ensure proxy buffering is disabled for streaming endpoints. Add these upstream headers:
    proxy_set_header Connection '';
    proxy_http_version 1.1;
    chunked_transfer_encoding off;
    proxy_buffering off;
    proxy_cache off;
```

### 5.2 Failure Analysis Matrix

| Failure Mode | Symptoms | Root Cause | Engineering Solution |
| :--- | :--- | :--- | :--- |
| **Worker OOM** | Worker exits abruptly with SIGKILL | Unbounded concurrent tasks consuming memory | Set strict `WorkerSettings.max_jobs` limit; use streaming reads for large bulk jobs. |
| **Silent Disconnect Leaks** | High worker CPU; lingering tasks after SSE clients drop | Generator loop not polling connection state | Enforce `await request.is_disconnected()` inside all async continuous generators. |
| **Queue Starvation** | Enqueue latency > 500ms | Giant payload strings stored directly in Redis | Push large assets to Object Storage (S3/GCS); queue only resource IDs and pointers. |
| **Cache Stampede Outage** | Database CPU 100% every 5 minutes on TTL expiration | Concurrent cache misses requesting expensive calculation | Wrap reads inside distributed mutex with double-check locking (`@cached`). |

### 5.3 ARQ Worker Systemd Unit

Save as `/etc/systemd/system/arq-worker.service`:

```ini
[Unit]
Description=ARQ Worker Service
After=network.target redis.target

[Service]
Type=simple
User=appuser
Group=appuser
WorkingDirectory=/opt/app
Environment=PYTHONPATH=/opt/app
Environment=REDIS_QUEUE_HOST=127.0.0.1
ExecStart=/opt/app/.venv/bin/arq app.workers.worker.WorkerSettings
Restart=always
RestartSec=5s
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target

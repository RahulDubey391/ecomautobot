import os
import time
import uuid
from typing import List, Dict, Any, Optional
from fastapi import FastAPI, HTTPException, Header, Depends, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import redis
import litellm
from litellm import Router

from src.semantic_cache import SemanticCacheManager

app = FastAPI(
    title="Enterprise LLM Gateway",
    version="1.0.0",
    description="Resilient AI gateway with semantic caching, failover routing, and budget enforcement."
)

# Configuration
GATEWAY_AUTH_KEY = os.getenv("GATEWAY_AUTH_KEY", "sk-enterprise-gw-12345")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
SIMILARITY_THRESHOLD = float(os.getenv("SEMANTIC_SIMILARITY_THRESHOLD", "0.88"))
DEFAULT_TEAM_BUDGET = int(os.getenv("DEFAULT_TEAM_BUDGET", "100000"))
MOCK_MODE = os.getenv("MOCK_MODE", "true").lower() == "true"

# Redis connection & cache manager
redis_pool = redis.ConnectionPool.from_url(REDIS_URL)
r = redis.Redis(connection_pool=redis_pool)
cache_manager = SemanticCacheManager(redis_client=r, threshold=SIMILARITY_THRESHOLD)

# Multi-provider Failover Router Configuration
model_list = [
    {
        "model_name": "gpt-4o",
        "litellm_params": {
            "model": "openai/gpt-4o",
            "api_key": os.getenv("OPENAI_API_KEY", "mock-key")
        }
    },
    {
        "model_name": "claude-3-5-sonnet",
        "litellm_params": {
            "model": "anthropic/claude-3-5-sonnet-20240620",
            "api_key": os.getenv("ANTHROPIC_API_KEY", "mock-key")
        }
    }
]

router = Router(
    model_list=model_list,
    fallbacks=[{"gpt-4o": ["claude-3-5-sonnet"]}],
    num_retries=2,
    timeout=10.0
)


# --- Request / Response Models ---
class Message(BaseModel):
    role: str
    content: str


class ChatCompletionRequest(BaseModel):
    model: str = "gpt-4o"
    messages: List[Message]
    temperature: Optional[float] = 0.7
    max_tokens: Optional[int] = 512


class BudgetTopupRequest(BaseModel):
    tokens: int = Field(gt=0, description="Number of tokens to add to team balance")


# --- Security & Ledger Dependencies ---
def verify_auth(authorization: str = Header(...)):
    if not authorization.startswith("Bearer "):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid auth header")
    token = authorization.split(" ")[1]
    if token != GATEWAY_AUTH_KEY:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Forbidden: Invalid Gateway Key")
    return token


def get_or_init_budget(team_id: str) -> int:
    budget_key = f"ledger:budget:{team_id}"
    current = r.get(budget_key)
    if current is None:
        r.set(budget_key, DEFAULT_TEAM_BUDGET)
        return DEFAULT_TEAM_BUDGET
    return int(current)


def deduct_budget(team_id: str, tokens: int) -> int:
    budget_key = f"ledger:budget:{team_id}"
    return int(r.decrby(budget_key, tokens))


# --- Endpoints ---
@app.get("/health")
def health():
    r.ping()
    return {"status": "healthy", "redis": "connected", "mock_mode": MOCK_MODE}


@app.get("/v1/budgets/{team_id}")
def get_budget(team_id: str, _: str = Depends(verify_auth)):
    balance = get_or_init_budget(team_id)
    return {"team_id": team_id, "tokens_remaining": balance}


@app.post("/v1/budgets/{team_id}/topup")
def topup_budget(team_id: str, req: BudgetTopupRequest, _: str = Depends(verify_auth)):
    budget_key = f"ledger:budget:{team_id}"
    new_balance = r.incrby(budget_key, req.tokens)
    return {"team_id": team_id, "tokens_remaining": new_balance, "topup_amount": req.tokens}


@app.post("/v1/chat/completions")
async def chat_completions(
    request: ChatCompletionRequest,
    x_team_id: Optional[str] = Header(default="default-team"),
    _: str = Depends(verify_auth)
):
    start_time = time.time()

    # 1. Budget Authorization Check
    balance = get_or_init_budget(x_team_id)
    if balance <= 0:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=f"Token budget exhausted for team '{x_team_id}'. Contact gateway admin to replenish."
        )

    # Combine last user prompt for semantic evaluation
    user_prompts = [m.content for m in request.messages if m.role == "user"]
    query_text = user_prompts[-1] if user_prompts else ""

    # 2. Semantic Cache Check
    if query_text:
        cached_hit = cache_manager.get(query_text)
        if cached_hit:
            cached_payload, score = cached_hit
            cached_payload["cached"] = True
            cached_payload["similarity_score"] = score
            return JSONResponse(
                content=cached_payload,
                headers={
                    "X-Cache-Status": "HIT",
                    "X-Similarity-Score": str(score),
                    "X-Provider-Used": "semantic-cache",
                    "X-Tokens-Remaining": str(balance),
                    "X-Latency-Ms": f"{(time.time() - start_time) * 1000:.2f}"
                }
            )

    # 3. Dynamic Execution & Failover
    provider_used = request.model
    if MOCK_MODE:
        # Local simulated fallback execution
        tokens_used = 42
        response_content = f"[Gateway Mock Response] Processed prompt successfully via fallback engine: {query_text[:40]}..."
        response_data = {
            "id": f"chatcmpl-{uuid.uuid4().hex[:8]}",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": request.model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": response_content},
                "finish_reason": "stop"
            }],
            "usage": {
                "prompt_tokens": 18,
                "completion_tokens": 24,
                "total_tokens": tokens_used
            }
        }
    else:
        try:
            raw_response = await router.acompletion(
                model=request.model,
                messages=[m.model_dump() for m in request.messages],
                temperature=request.temperature,
                max_tokens=request.max_tokens
            )
            response_data = raw_response.model_dump()
            tokens_used = response_data.get("usage", {}).get("total_tokens", 50)
            provider_used = response_data.get("model", request.model)
        except Exception as exc:
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=f"All LLM providers in fallback chain failed: {str(exc)}"
            )

    # 4. Token Ledger Settlement
    new_balance = deduct_budget(x_team_id, tokens_used)

    # 5. Populate Semantic Cache
    if query_text:
        cache_manager.set(query_text, response_data)

    return JSONResponse(
        content=response_data,
        headers={
            "X-Cache-Status": "MISS",
            "X-Provider-Used": provider_used,
            "X-Tokens-Remaining": str(new_balance),
            "X-Latency-Ms": f"{(time.time() - start_time) * 1000:.2f}"
        }
    )

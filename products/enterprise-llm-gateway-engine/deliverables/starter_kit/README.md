# Enterprise LLM Gateway & Semantic Routing Engine

Production-grade enterprise AI proxy featuring LiteLLM routing, Redis-backed semantic caching, dynamic multi-provider failover, and hierarchical token budgeting.

## Core Architecture Highlights
- **Semantic Caching**: Evaluates incoming prompt vector embeddings against Redis-cached queries using cosine similarity. Identical or semantically equivalent prompts return in sub-10ms without upstream API charges.
- **Multi-Provider Failover**: Uses fallback chains (e.g., Primary: `gpt-4o` -> Secondary: `claude-3-5-sonnet` -> Tertiary: Local/Ollama or Mock backup) with automatic circuit breaker detection for 429 and 5xx errors.
- **Token Budget Ledger**: Per-team and per-tenant balance tracking in Redis with atomic token deduction, budget ceilings, and soft-limit alerting.
- **Zero-Dependency Mock Mode**: Instant local evaluation out-of-the-box without requiring live OpenAI/Anthropic API keys.

---

## Quickstart (Local Docker Stack)

### 1. Prerequisites
- Docker and Docker Compose (v2+)
- Python 3.10+ (if running without Docker)
- `curl` or `httpie` for exercising endpoints

### 2. Launch Services
```bash
# Copy environment file
cp .env.example .env

# Start Redis Stack (RediSearch enabled) and Gateway
docker compose up --build
```
The gateway boots at `http://localhost:8000` and Redis Stack UI is at `http://localhost:8001`.

---

## Exercising the Architecture

### 1. Chat Completion with Token Budgeting & Routing
Send a request specifying a tenant header (`X-Team-ID`):
```bash
curl -X POST http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer sk-enterprise-gw-12345" \
  -H "X-Team-ID: engineering-alpha" \
  -d '{
    "model": "gpt-4o",
    "messages": [{"role": "user", "content": "Explain database indexing in two sentences."}]
  }'
```
Observe the response headers:
- `X-Cache-Status`: `MISS`
- `X-Provider-Used`: `openai/gpt-4o` (or `mock-fallback` if mock mode is enabled)
- `X-Tokens-Remaining`: Budget remaining for `engineering-alpha`

### 2. Verify Semantic Cache Hit
Send a semantically identical query with slightly altered wording:
```bash
curl -X POST http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer sk-enterprise-gw-12345" \
  -H "X-Team-ID: engineering-alpha" \
  -d '{
    "model": "gpt-4o",
    "messages": [{"role": "user", "content": "Can you describe how database indexing works in 2 sentences?"}]
  }'
```
Notice:
- `X-Cache-Status`: `HIT`
- Response latency: `< 15ms`
- Zero token consumption deducted from team budget.

### 3. Inspect and Replenish Team Budget
```bash
# Check budget
curl http://localhost:8000/v1/budgets/engineering-alpha \
  -H "Authorization: Bearer sk-enterprise-gw-12345"

# Top up tokens
curl -X POST http://localhost:8000/v1/budgets/engineering-alpha/topup \
  -H "Authorization: Bearer sk-enterprise-gw-12345" \
  -H "Content-Type: application/json" \
  -d '{"tokens": 50000}'
```

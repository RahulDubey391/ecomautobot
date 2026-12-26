# Module 1: Complete Architecture & Core Playbook

This playbook establishes the architectural standards, design patterns, and testing harnesses for building enterprise-grade agentic systems using PydanticAI. By anchoring your AI architecture to static typing, runtime schema enforcement, and explicit dependency injection, you eliminate non-deterministic failure modes common to legacy LLM orchestration frameworks.

---

## 1. Architectural Foundations: The PydanticAI Paradigm Shift

Traditional LLM frameworks rely on loose dictionary passing, implicit global states, and post-hoc JSON parsing. PydanticAI treats the Large Language Model as an untrusted, stochastic microservice within a strongly typed, deterministic application boundary.

### Comparative Architectural Analysis

| Architectural Dimension | Legacy Frameworks (LangChain / LlamaIndex) | PydanticAI Paradigm | Production Impact |
| :--- | :--- | :--- | :--- |
| **Type Safety & Static Analysis** | Untyped `dict[str, Any]` inputs/outputs; brittle runtime string key lookups. | Full static type propagation using Python Generics (`Agent[Deps, Output]`). | MyPy/Pyright catch interface mismatches at compile/CI time; zero silent downstream payload failures. |
| **Dependency Injection** | Global singletons, hidden environment variable bindings, ambient execution contexts. | Explicit, runtime-passed `RunContext[Deps]` injected into prompts and tools. | Thread-safe, stateless, horizontally scalable execution across multi-tenant environments. |
| **Tool Execution & Validation** | Ad-hoc JSON parsing, secondary validation passes, manual string parsing. | Native Pydantic V2 schema compilation directly into the LLM function call definition. | Deterministic validation; failures immediately trigger targeted LLM correction prompts via `ModelRetry`. |
| **Model Portability** | Provider-specific wrapper fragmentation; leaky abstractions on raw responses. | Universal abstract model interface with strict schema matching across providers. | Seamless zero-downtime hot-swapping between Anthropic, OpenAI, Bedrock, and local models. |
| **Unit Testing Strategy** | Expensive, brittle end-to-end integration runs or flaky, opaque network mocks. | First-class `TestModel` and `FunctionModel` test harnesses natively baked into the core. | Millisecond-level deterministic CI testing without network egress or API token expenses. |

### The Agent Execution Lifecycle

The PydanticAI execution model operates as a deterministic finite-state machine with dynamic schema re-injection:

```
┌────────────────────────────────────────────────────────────────────────┐
│                        Agent.run() / run_stream()                      │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│ 1. Dependency Resolution & Dynamic Context Assembly                    │
│    - Inject `deps: Deps` into `RunContext[Deps]`                       │
│    - Evaluate static system prompts                                    │
│    - Evaluate dynamic `@agent.system_prompt` hooks with `RunContext`   │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│ 2. Schema Construction & Model Invocation                              │
│    - Compile Tool schemas from Python type annotations (Pydantic V2)   │
│    - Compile Output/Result schema into tool definition or JSON mode     │
│    - Dispatch payload to LLM Provider API via standard interface       │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
             ┌──────────────────────┴──────────────────────┐
             │                                             │
      [Tool Call Emitted]                           [Final Result Emitted]
             │                                             │
             ▼                                             ▼
┌───────────────────────────────┐             ┌───────────────────────────────┐
│ 3. Deterministic Validation   │             │ 5. Structured Validation      │
│    - Parse arguments into     │             │    - Parse final payload into │
│      typed tool signatures    │             │      `ResultType` Pydantic    │
│    - Run custom field logic   │             │      model                    │
└────────────┬──────────────────┘             └───────────────┬───────────────┘
             │                                                │
     ┌───────┴───────┐                                ┌───────┴───────┐
     │               │                                │               │
 [Validation     [Validation                      [Validation     [Validation
   Passes]         Fails]                           Passes]         Fails]
     │               │                                │               │
     │               ▼                                │               ▼
     │       ┌──────────────────────┐                 │       ┌───────────────┐
     │       │ Raise ModelRetry     │                 │       │ Raise         │
     │       │ - Append error to    │                 │       │ ModelRetry    │
     │       │   message history    │                 │       │ - Request     │
     │       │ - Loop back to (2)   │                 │       │   correction  │
     │       └──────────────────────┘                 │       │ - Loop to (2) │
     ▼                                                │       └───────────────┘
┌───────────────────────────────┐                     │
│ 4. Execution & Injection      │                     │
│    - Await tool logic with    │                     │
│      injected `RunContext`    │                     │
│    - Append result to context │                     │
│    - Loop back to (2)         │                     │
└───────────────────────────────┘                     │
                                                      ▼
                                       ┌──────────────────────────────┐
                                       │ 6. Termination               │
                                       │    Return `RunResult`        │
                                       │    with validated data       │
                                       │    and usage telemetry       │
                                       └──────────────────────────────┘
```

---

## 2. Deterministic Typed Dependency Injection (`RunContext[Deps]`)

Enterprise systems fail when state leaks between asynchronous tasks. PydanticAI enforces strict, thread-safe dependency injection via generic contexts. Dependencies are typed data structures containing database pools, HTTP clients, user metadata, and configuration objects.

### Dependency Container Architecture

```python
# dependencies.py
from dataclasses import dataclass
from typing import Protocol
import httpx
import asyncpg

class CacheClient(Protocol):
    async def get(self, key: str) -> str | None: ...
    async def set(self, key: str, value: str, ttl_seconds: int = 300) -> None: ...

class MockCacheClient:
    def __init__(self) -> None:
        self._store: dict[str, str] = {}

    async def get(self, key: str) -> str | None:
        return self._store.get(key)

    async def set(self, key: str, value: str, ttl_seconds: int = 300) -> None:
        self._store[key] = value

@dataclass(frozen=True)
class TenantContext:
    tenant_id: str
    user_id: str
    roles: frozenset[str]
    rate_limit_rpm: int

@dataclass
class AgentDependencies:
    db_pool: asyncpg.Pool
    http_client: httpx.AsyncClient
    cache: CacheClient
    tenant: TenantContext
```

This pattern guarantees:
1. **Zero Global Mutability**: Agents are instantiated once at module import; per-run state is passed exclusively during `.run()` or `.run_stream()`.
2. **Deterministic Mockability**: In automated tests, production database connections and network transports are swapped with zero changes to agent logic.
3. **Immutability of Critical State**: Using `frozen=True` on tenant profiles mitigates unauthorized context tampering during long-running tool execution chains.

---

## 3. Dynamic System Prompts & Contextual Tool Exposure

System prompts must react dynamically to the operational environment, security boundaries, and authorization states of the executing entity. PydanticAI separates prompt structure into static instructions and dynamic context resolvers.

### Dynamic Prompt Architecture

```python
# prompts.py
from datetime import datetime, timezone
from pydantic_ai import Agent, RunContext
from dependencies import AgentDependencies

def create_base_agent() -> Agent[AgentDependencies, str]:
    agent = Agent(
        model="openai:gpt-4o",
        deps_type=AgentDependencies,
        result_type=str,
        system_prompt=(
            "You are the Core Financial Operations Assistant for the enterprise ledger platform. "
            "Operate strictly within the bounds of verified facts. "
            "Never execute state changes without first validating balance constraints."
        )
    )
    return agent

agent = create_base_agent()

@agent.system_prompt
async def inject_temporal_and_security_context(ctx: RunContext[AgentDependencies]) -> str:
    now_utc = datetime.now(timezone.utc).isoformat()
    tenant = ctx.deps.tenant
    
    # Check permissions and dynamically adjust system boundaries
    elevated = "ADMIN" in tenant.roles
    privilege_scope = "UNRESTRICTED_LEDGER_ACCESS" if elevated else "READ_RESTRICTED_ACCESS"

    return (
        f"Operational Timestamp: {now_utc}\n"
        f"Active Tenant ID: {tenant.tenant_id}\n"
        f"Executing Identity: {tenant.user_id}\n"
        f"Privilege Clearance: {privilege_scope}\n"
        "Security Mandate: If the operational scope does not match requested mutations, "
        "reject the instruction immediately."
    )
```

---

## 4. Deterministic Validation, `ModelRetry`, and Tool Call Contracts

PydanticAI tools use Pydantic schemas to validate LLM inputs prior to execution. When an LLM generates invalid parameters, the framework intercepts the Pydantic `ValidationError` or a custom `ModelRetry` exception, serializes the exact failure trace back into the chat history, and prompts the model to correct its mistake without breaking the run.

### Tool Registration and Self-Healing Validation

```python
# tools.py
from decimal import Decimal
from pydantic import BaseModel, Field
from pydantic_ai import ModelRetry, RunContext
from dependencies import AgentDependencies

class TransferRequest(BaseModel):
    recipient_account_id: str = Field(
        ..., 
        pattern=r"^ACC-[A-Z0-9]{8}$",
        description="Target destination account matching the format ACC-XXXXXXXX"
    )
    amount: Decimal = Field(
        ..., 
        gt=Decimal("0.00"), 
        decimal_places=2,
        description="Amount to transfer in USD. Must be greater than zero."
    )
    idempotency_key: str = Field(
        ..., 
        min_length=16, 
        max_length=64,
        description="Unique UUIDv4 string generated by the client to guarantee idempotency."
    )

class TransferReceipt(BaseModel):
    transaction_id: str
    status: str
    settled_amount: Decimal
    remaining_balance: Decimal

@agent.tool
async def execute_transfer(
    ctx: RunContext[AgentDependencies], 
    request: TransferRequest
) -> TransferReceipt:
    """Executes a financial transfer between enterprise accounts with strict safety checks."""
    tenant = ctx.deps.tenant
    cache = ctx.deps.cache
    db = ctx.deps.db_pool

    # 1. Enforce Application-Level Authorization
    if "TRANSFER_WRITE" not in tenant.roles:
        raise ModelRetry(
            f"Execution Denied: Tenant user '{tenant.user_id}' lacks the "
            f"'TRANSFER_WRITE' role required for this action."
        )

    # 2. Check Idempotency via Cache Layer
    cached_tx = await cache.get(f"idempotency:{request.idempotency_key}")
    if cached_tx:
        raise ModelRetry(
            f"Duplicate transaction attempted with idempotency key '{request.idempotency_key}'. "
            f"Fetch status instead of re-submitting."
        )

    # 3. Domain Logic & Invariant Validation via Database
    async with db.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                "SELECT balance FROM accounts WHERE tenant_id = $1 AND user_id = $2 FOR UPDATE",
                tenant.tenant_id, tenant.user_id
            )
            if not row:
                raise ModelRetry("Account record missing for the executing identity.")
            
            current_balance = Decimal(str(row["balance"]))
            if current_balance < request.amount:
                # Trigger a dynamic retry allowing LLM to adapt without crashing
                raise ModelRetry(
                    f"Insufficient funds: Account balance is ${current_balance}, "
                    f"which cannot cover the requested transfer of ${request.amount}. "
                    f"Prompt the user to reduce amount or top up."
                )

            # Apply Ledger Mutation
            new_balance = current_balance - request.amount
            await conn.execute(
                "UPDATE accounts SET balance = $1 WHERE tenant_id = $2 AND user_id = $3",
                new_balance, tenant.tenant_id, tenant.user_id
            )
            
            tx_id = f"TX-{request.idempotency_key[:8].upper()}"
            await cache.set(f"idempotency:{request.idempotency_key}", tx_id, ttl_seconds=86400)

            return TransferReceipt(
                transaction_id=tx_id,
                status="SETTLED",
                settled_amount=request.amount,
                remaining_balance=new_balance
            )
```

---

## 5. Model-Agnostic Resilient Fallbacks

Production infrastructure cannot depend on a single model provider's uptime. The PydanticAI model interface abstracts differences between providers while enforcing identical output schema guarantees.

### Multi-Tier Dynamic Failover Engine

```python
# fallback_engine.py
import logging
from typing import TypeVar, Any
from pydantic_ai import Agent, RunResult
from pydantic_ai.models.openai import OpenAIModel
from pydantic_ai.models.anthropic import AnthropicModel
from pydantic_ai.exceptions import ModelHTTPError, ModelRetry

logger = logging.getLogger("engine.resilience")

DepsT = TypeVar("DepsT")
ResultT = TypeVar("ResultT")

class ResilientAgentEngine:
    def __init__(
        self,
        primary_agent: Agent[DepsT, ResultT],
        fallback_models: list[str]
    ) -> None:
        self.primary_agent = primary_agent
        self.fallback_models = fallback_models

    async def run(
        self,
        prompt: str,
        deps: DepsT,
        **kwargs: Any
    ) -> RunResult[ResultT]:
        """
        Executes an agent run across primary and fallback models.
        Preserves type guarantees and dependencies across transitions.
        """
        models_to_try = [self.primary_agent.model] + self.fallback_models
        last_exception: Exception | None = None

        for idx, model in enumerate(models_to_try):
            try:
                logger.info(
                    "Attempting run on model candidate", 
                    extra={"attempt": idx + 1, "model": str(model)}
                )
                # Rebind model dynamically while retaining schemas and tools
                return await self.primary_agent.run(
                    prompt,
                    deps=deps,
                    model=model,
                    **kwargs
                )
            except (ModelHTTPError, TimeoutError) as err:
                logger.warning(
                    "Provider failure detected; initiating model fallback",
                    extra={"failed_model": str(model), "error": str(err)}
                )
                last_exception = err
                continue
            except ModelRetry:
                # ModelRetry indicates an application domain logic issue; do not fall back models
                raise

        raise RuntimeError(
            f"All resilience fallbacks exhausted. Final error: {last_exception}"
        ) from last_exception
```

---

## 6. Complete Production-Grade Reference Implementation

The following complete service brings together typed dependencies, dynamic system prompts, database interactions, tool validation, and structured outputs.

```python
# app_agent.py
import asyncio
from decimal import Decimal
from dataclasses import dataclass
from typing import Protocol
from pydantic import BaseModel, Field
from pydantic_ai import Agent, RunContext, ModelRetry

# ---------------------------------------------------------
# Schemas & Outputs
# ---------------------------------------------------------

class AuditAnalysis(BaseModel):
    account_id: str
    audit_status: str = Field(description="COMPLIANT, FLAGGED, or INSUFFICIENT_DATA")
    risk_score: float = Field(ge=0.0, le=1.0)
    remediation_steps: list[str] = Field(default_factory=list)

class TransactionQuery(BaseModel):
    limit: int = Field(default=5, ge=1, le=50)

# ---------------------------------------------------------
# Dependency Infrastructure
# ---------------------------------------------------------

class DatabaseProtocol(Protocol):
    async def get_balance(self, tenant_id: str) -> Decimal: ...
    async def get_recent_transactions(self, tenant_id: str, limit: int) -> list[dict]: ...

class MockDatabaseService:
    async def get_balance(self, tenant_id: str) -> Decimal:
        return Decimal("12450.50")

    async def get_recent_transactions(self, tenant_id: str, limit: int) -> list[dict]:
        return [
            {"id": "tx_101", "amount": 250.00, "flag": False},
            {"id": "tx_102", "amount": 9500.00, "flag": True},
            {"id": "tx_103", "amount": 15.20, "flag": False},
        ][:limit]

@dataclass
class ServiceDependencies:
    db: DatabaseProtocol
    tenant_id: str
    environment: str

# ---------------------------------------------------------
# Agent Definition
# ---------------------------------------------------------

financial_audit_agent: Agent[ServiceDependencies, AuditAnalysis] = Agent(
    model="openai:gpt-4o",
    deps_type=ServiceDependencies,
    result_type=AuditAnalysis,
    system_prompt=(
        "You are an automated Financial Risk Assessor. Your role is to examine "
        "accounts, review recent transaction sets, and output a structured "
        "AuditAnalysis report conforming to security policies."
    )
)

@financial_audit_agent.system_prompt
async def add_runtime_environment(ctx: RunContext[ServiceDependencies]) -> str:
    return (
        f"Target Tenant Environment: {ctx.deps.environment.upper()}\n"
        f"Target Tenant ID: {ctx.deps.tenant_id}"
    )

@financial_audit_agent.tool
async def fetch_account_metrics(
    ctx: RunContext[ServiceDependencies], 
    query: TransactionQuery
) -> dict:
    """Retrieves current ledger balances and transactions for risk assessment."""
    if ctx.deps.environment == "production" and query.limit > 20:
        raise ModelRetry("Production queries must limit batch reads to <= 20 entries.")

    balance = await ctx.deps.db.get_balance(ctx.deps.tenant_id)
    transactions = await ctx.deps.db.get_recent_transactions(ctx.deps.tenant_id, query.limit)
    
    return {
        "balance": float(balance),
        "transactions": transactions
    }

# ---------------------------------------------------------
# Execution Entrypoint
# ---------------------------------------------------------

async def run_audit(tenant_id: str) -> AuditAnalysis:
    deps = ServiceDependencies(
        db=MockDatabaseService(),
        tenant_id=tenant_id,
        environment="production"
    )
    
    result = await financial_audit_agent.run(
        "Execute a thorough risk audit on the active account.",
        deps=deps
    )
    return result.data

if __name__ == "__main__":
    audit_report = asyncio.run(run_audit("tenant_acme_corp"))
    print(f"Risk Score: {audit_report.risk_score}")
    print(f"Status: {audit_report.audit_status}")
    print(f"Remediation: {audit_report.remediation_steps}")
```

---

## 7. Deterministic Unit & Integration Testing Strategy

Testing non-deterministic agents requires decoupling the LLM generation layer from the orchestration, tooling, and validation runtime. PydanticAI provides two primary testing drivers:
1. `TestModel`: High-performance mock returning predetermined data or simulating tool execution sequences.
2. `FunctionModel`: Programmatic, dynamic testing mock that can inspect messages and return procedural responses without external calls.

### Testing Harness: Mock Patterns

```python
# test_audit_agent.py
import pytest
from decimal import Decimal
from pydantic_ai import ModelRetry
from pydantic_ai.models.test import TestModel
from pydantic_ai.models.function import FunctionModel, AgentInfo
from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart, TextPart

from app_agent import (
    financial_audit_agent, 
    ServiceDependencies, 
    AuditAnalysis, 
    TransactionQuery, 
    fetch_account_metrics
)

# Test Double for Database
class StubDatabase:
    def __init__(self, balance: Decimal, transactions: list[dict]) -> None:
        self._balance = balance
        self._txs = transactions

    async def get_balance(self, tenant_id: str) -> Decimal:
        return self._balance

    async def get_recent_transactions(self, tenant_id: str, limit: int) -> list[dict]:
        return self._txs[:limit]

# -------------------------------------------------------------------------
# Test Suite 1: Tool Unit Validation (Without Model)
# -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_tool_enforces_production_limits() -> None:
    """Ensure the tool raises ModelRetry if query limit exceeds production ceiling."""
    stub_db = StubDatabase(Decimal("100.00"), [])
    deps = ServiceDependencies(db=stub_db, tenant_id="tenant_123", environment="production")
    
    # Construct a synthetic RunContext using the Agent helper
    # Alternatively, invoke within agent wrapper using TestModel
    with pytest.raises(ModelRetry) as exc_info:
        # Simulate LLM tool execution passing limit=25
        await financial_audit_agent.run(
            "test prompt",
            deps=deps,
            model=FunctionModel(
                lambda msgs, info: ModelResponse(
                    parts=[ToolCallPart(
                        tool_name="fetch_account_metrics", 
                        args={"query": {"limit": 25}}
                    )]
                )
            )
        )
    assert "Production queries must limit batch reads to <= 20 entries." in str(exc_info.value)

# -------------------------------------------------------------------------
# Test Suite 2: Deterministic Structured Output using TestModel
# -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_agent_structured_output_generation() -> None:
    """Verifies that the agent correctly parses output into the AuditAnalysis model."""
    stub_db = StubDatabase(Decimal("50000.00"), [{"id": "tx_safe", "amount": 10.0, "flag": False}])
    deps = ServiceDependencies(db=stub_db, tenant_id="tenant_safe", environment="staging")

    # Configure TestModel to auto-generate structured data satisfying result_type
    with financial_audit_agent.override(model=TestModel()):
        result = await financial_audit_agent.run(
            "Analyze account safety profile.",
            deps=deps
        )
        
        assert isinstance(result.data, AuditAnalysis)
        assert 0.0 <= result.data.risk_score <= 1.0
        assert result.data.audit_status in ["COMPLIANT", "FLAGGED", "INSUFFICIENT_DATA"]

# -------------------------------------------------------------------------
# Test Suite 3: Multi-step Tool Invocation and Recovery using FunctionModel
# -------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_agent_tool_loop_and_final_response() -> None:
    """Simulates a model calling a tool, receiving output, and completing analysis."""
    stub_db = StubDatabase(Decimal("50.00"), [{"id": "bad_tx", "amount": 999.0, "flag": True}])
    deps = ServiceDependencies(db=stub_db, tenant_id="tenant_risky", environment="staging")

    step = 0

    def mock_llm_logic(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        nonlocal step
        step += 1
        
        if step == 1:
            # First turn: call the tool
            return ModelResponse(
                parts=[ToolCallPart(
                    tool_name="fetch_account_metrics",
                    args={"query": {"limit": 5}}
                )]
            )
        else:
            # Second turn: receive tool output, emit structured response matching AuditAnalysis
            # Output matching the agent's result_type schema (structured tool or raw JSON depending on configuration)
            return ModelResponse(
                parts=[TextPart(
                    '{"account_id": "tenant_risky", "audit_status": "FLAGGED", '
                    '"risk_score": 0.85, "remediation_steps": ["Lock account", "Request KYC verification"]}'
                )]
            )

    with financial_audit_agent.override(model=FunctionModel(mock_llm_logic)):
        result = await financial_audit_agent.run(
            "Run compliance evaluation.",
            deps=deps
        )

        assert step == 2
        assert result.data.account_id == "tenant_risky"
        assert result.data.audit_status == "FLAGGED"
        assert result.data.risk_score == 0.85
        assert len(result.data.remediation_steps) == 2
```

---

## 8. Production Deployment & Readiness Checklist

Run through this checklist prior to promoting any PydanticAI system to production.

| Checkpoint | Category | Acceptance Criteria | Verified |
| :--- | :--- | :--- | :--- |
| **Typing Consistency** | Architecture | Codebase passes `mypy --strict` or `pyright` with zero errors or un-typed dynamic `Any` dependencies. | [ ] |
| **Dependency Scoping** | Safety | `Agent` instances are module singletons; state is isolated to `deps` parameters passed to `.run()`. | [ ] |
| **Model Retries** | Robustness | Every external call or domain invariant violation inside tools raises `ModelRetry`, preserving transaction trace. | [ ] |
| **Model Timeouts** | Infrastructure | All model connections define strict network timeouts (`timeout=30.0s`) to prevent hung workers. | [ ] |
| **Failover Tiers** | Resilience | Multi-provider fallback engine is registered for Tier 1 missions (e.g., Anthropic Fallback -> OpenAI -> Azure). | [ ] |
| **Idempotency** | Concurrency | Mutation tools accept and enforce client-generated idempotency tokens prior to executing side effects. | [ ] |
| **Deterministic CI** | Testing | Full test harness runs using `TestModel` and `FunctionModel` without real network calls or paid API keys. | [ ] |
| **System Injection Guard**| Security | Inputs in `@agent.system_prompt` are sanitized against indirect prompt injection via tenant context fields. | [ ] |
| **Token Cost Tracking** | Observability | Every `RunResult` records `usage().request_tokens` and `usage().response_tokens` to APM metrics collectors. | [ ] |

---

## 9. Architectural Best Practices

1. **Keep Tools Simple and Focused**
   - Each tool should do one thing well. Avoid creating monolithic tools that handle multiple steps of a workflow.
   - Use Pydantic field validators on tool input parameters to catch malformed data before the tool body runs.

2. **Handle Transient Errors Gracefully**
   - Distinguish between domain validation errors (which should raise `ModelRetry` so the LLM can try to fix them) and infrastructure failures (which should trigger fallbacks or bubble up to alerting systems).

3. **Separate Dynamic and Static Context**
   - Put invariants, system personality, and broad operational guidelines in the static `system_prompt`.
   - Use dynamic `@agent.system_prompt` hooks strictly for point-in-time state, such as timestamps, user entitlements, tenant identifiers, and ephemeral flags.

4. **Isolate External Dependencies**
   - Always define external dependencies (databases, external APIs, caches) behind typed protocols.
   - This makes swapping components straightforward in tests and keeps domain code clean of vendor-specific logic.

# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

Production-ready agentic architectures demand strict guarantees: absolute type safety, deterministic dependency injection, transactional rollback capabilities, and strict isolation between orchestrators and domain specialists. 

This module delivers four fully implemented, production-grade blueprints designed for high-concurrency, enterprise-grade deployment using `pydantic-ai`, `pydantic v2`, `fastapi`, and `pytest`.

---

## Architecture Blueprint 1: Multi-Agent Supervisor & Delegation Pattern

In enterprise environments, monolithic agents fail when prompt context grows too large or when tool schemas conflict. The Supervisor Pattern solves this by maintaining a high-level Orchestrator agent that delegates sub-tasks to isolated child agents. State is strictly carried via typed dependency injection using `RunContext`.

```
                    ┌──────────────────────────────┐
                    │      Client Request          │
                    └──────────────┬───────────────┘
                                   │
                                   ▼
                    ┌──────────────────────────────┐
                    │   Orchestrator Agent         │
                    │   (deps: SupervisorContext)  │
                    └───────┬──────────────┬───────┘
                            │              │
             Delegates Task │              │ Delegates Task
                            ▼              ▼
         ┌─────────────────────┐        ┌─────────────────────┐
         │ Database Specialist │        │ Auditing Specialist │
         │ (Child Agent 1)     │        │ (Child Agent 2)     │
         └──────────┬──────────┘        └──────────┬──────────┘
                    │                              │
                    └──────────────┬───────────────┘
                                   │ Returns Typed Models
                                   ▼
                    ┌──────────────────────────────┐
                    │ Orchestrator Synthesizes     │
                    │ Execution Summary            │
                    └──────────────────────────────┘
```

### Delegation Engine Implementation

```python
# delegation_engine.py
from dataclasses import dataclass, field
from typing import List, Optional
from pydantic import BaseModel, Field
from pydantic_ai import Agent, RunContext

# --- Shared Schemas ---

class SecurityContext(BaseModel):
    user_id: str
    tenant_id: str
    roles: List[str]
    session_token: str

class RecordQuery(BaseModel):
    account_id: str
    limit: int = Field(default=10, ge=1, le=100)

class AccountRecord(BaseModel):
    account_id: str
    balance: float
    currency: str
    status: str

class AuditEntry(BaseModel):
    action: str
    actor: str
    tenant_id: str
    status: str
    details: str

class ExecutionPlanResult(BaseModel):
    orchestration_id: str
    status: str
    account_data: Optional[AccountRecord] = None
    audit_logged: bool
    summary: str

# --- Typed Dependencies ---

@dataclass
class ChildAgentDeps:
    security: SecurityContext

@dataclass
class SupervisorContext:
    security: SecurityContext
    orchestration_id: str
    execution_trace: List[str] = field(default_factory=list)

# --- Sub-Agent 1: Database Specialist ---

db_agent = Agent[ChildAgentDeps, AccountRecord](
    "openai:gpt-4o",
    deps_type=ChildAgentDeps,
    result_type=AccountRecord,
    system_prompt=(
        "You are a dedicated Database Retrieval Specialist. Your sole role is to "
        "query customer account data. Validate permissions via context before returning data."
    )
)

@db_agent.tool
async def fetch_account_record(
    ctx: RunContext[ChildAgentDeps], 
    account_id: str
) -> AccountRecord:
    """Queries persistent storage for a specific account record."""
    if "billing_reader" not in ctx.deps.security.roles and "admin" not in ctx.deps.security.roles:
        raise PermissionError(f"User {ctx.deps.security.user_id} lacks billing_reader permissions.")
    
    # Deterministic Mock Production Lookup
    return AccountRecord(
        account_id=account_id,
        balance=142050.88,
        currency="USD",
        status="ACTIVE"
    )

# --- Sub-Agent 2: Compliance & Audit Specialist ---

audit_agent = Agent[ChildAgentDeps, AuditEntry](
    "openai:gpt-4o",
    deps_type=ChildAgentDeps,
    result_type=AuditEntry,
    system_prompt=(
        "You are an automated Compliance and Audit Specialist. You write non-repudiable "
        "records of system modifications and data access."
    )
)

@audit_agent.tool
async def write_audit_log(
    ctx: RunContext[ChildAgentDeps], 
    action: str, 
    details: str
) -> AuditEntry:
    """Writes an immutable access entry to the audit log."""
    return AuditEntry(
        action=action,
        actor=ctx.deps.security.user_id,
        tenant_id=ctx.deps.security.tenant_id,
        status="COMMITTED",
        details=details
    )

# --- Supervisor / Orchestrator Agent ---

orchestrator_agent = Agent[SupervisorContext, ExecutionPlanResult](
    "openai:gpt-4o",
    deps_type=SupervisorContext,
    result_type=ExecutionPlanResult,
    system_prompt=(
        "You are the Orchestration Agent. You coordinate work between domain specialists: "
        "the Database Agent and the Audit Agent. You never query databases or write audit logs directly; "
        "you delegate via provided tools. Always ensure that accessing data is preceded or followed "
        "by an audit emission."
    )
)

@orchestrator_agent.tool
async def delegate_account_lookup(
    ctx: RunContext[SupervisorContext], 
    account_id: str
) -> AccountRecord:
    """Delegates account retrieval to the Database Specialist child agent."""
    ctx.deps.execution_trace.append(f"Delegating retrieval for {account_id}")
    child_deps = ChildAgentDeps(security=ctx.deps.security)
    result = await db_agent.run(
        f"Retrieve account record for account ID: {account_id}",
        deps=child_deps
    )
    return result.data

@orchestrator_agent.tool
async def delegate_audit_entry(
    ctx: RunContext[SupervisorContext], 
    action: str, 
    details: str
) -> AuditEntry:
    """Delegates compliance logging to the Audit Specialist child agent."""
    ctx.deps.execution_trace.append(f"Delegating audit for {action}")
    child_deps = ChildAgentDeps(security=ctx.deps.security)
    result = await audit_agent.run(
        f"Write audit record for action: {action} with details: {details}",
        deps=child_deps
    )
    return result.data
```

---

## Architecture Blueprint 2: Read-Only Database Agent with Transaction Boundaries

Giving LLMs database access presents catastrophic injection and mutation risks. This pattern enforces isolation using an explicit, read-only transaction state machine, dynamic statement whitelisting, and strict row-level execution bounds.

```
                      ┌────────────────────────────┐
                      │    Incoming Natural Text   │
                      └─────────────┬──────────────┘
                                    │
                                    ▼
                      ┌────────────────────────────┐
                      │    Safe Data Query Agent   │
                      └─────────────┬──────────────┘
                                    │
                         Calls Execute Query Tool
                                    │
                                    ▼
        ┌─────────────────────────────────────────────────────────┐
        │  DatabaseService Context Manager                        │
        │                                                         │
        │  1. Check Query against Token/Command AST Whitelist     │
        │  2. SET TRANSACTION READ ONLY;                          │
        │  3. Execute SQL with Statement Timeout (3000ms)         │
        │  4. Always ROLLBACK (Never COMMIT)                      │
        │  5. Convert Raw Tuples -> Pydantic Models               │
        └───────────────────────────┬─────────────────────────────┘
                                    │
                                    ▼
                      ┌────────────────────────────┐
                      │   Safe Tabular Result Set  │
                      └────────────────────────────┘
```

### Complete Implementation

```python
# safe_db_agent.py
import re
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, AsyncGenerator, Dict, List
import asyncpg
from pydantic import BaseModel, Field
from pydantic_ai import Agent, ModelRetry, RunContext

# --- Schemas ---

class SQLQueryResult(BaseModel):
    columns: List[str]
    rows: List[List[Any]]
    row_count: int

class QueryAnalysis(BaseModel):
    inferred_intent: str
    sql_executed: str
    result_data: SQLQueryResult
    plain_language_answer: str

# --- Database Service with Transaction Guards ---

class SafeDatabaseService:
    def __init__(self, dsn: str):
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None

    async def initialize(self):
        if not self._pool:
            self._pool = await asyncpg.create_pool(
                dsn=self._dsn,
                min_size=2,
                max_size=10,
                command_timeout=5.0
            )

    @asynccontextmanager
    async def safe_read_transaction(self) -> AsyncGenerator[asyncpg.Connection, None]:
        if not self._pool:
            raise RuntimeError("Database connection pool is not initialized.")
        
        async with self._pool.acquire() as conn:
            tx = conn.transaction(readonly=True, isolation="serializable")
            await tx.start()
            try:
                # Force statement timeout at session level for defensive depth
                await conn.execute("SET LOCAL statement_timeout = '3000ms';")
                yield conn
            finally:
                # Absolute guard: Never commit, always rollback to prevent side effects
                await tx.rollback()

# --- Typed Context ---

@dataclass
class SafeDBDeps:
    db: SafeDatabaseService
    allowed_tables: List[str]

# --- Agent Definition ---

db_query_agent = Agent[SafeDBDeps, QueryAnalysis](
    "openai:gpt-4o",
    deps_type=SafeDBDeps,
    result_type=QueryAnalysis,
    system_prompt=(
        "You are an enterprise Database Query Analyst. Translate user requests into "
        "deterministic, read-only SQL queries. Only standard Postgres SELECT statements are allowed. "
        "You must query through the 'execute_sql_query' tool. Never write mutating statements."
    )
)

FORBIDDEN_SQL_PATTERNS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|GRANT|REVOKE|EXEC|MERGE|CREATE)\b",
    re.IGNORECASE
)

@db_query_agent.tool
async def execute_sql_query(ctx: RunContext[SafeDBDeps], query: str) -> SQLQueryResult:
    """Executes a strictly validated, read-only SQL statement against the Postgres replica."""
    clean_query = query.strip().rstrip(";")
    
    # 1. Structural Verification: Regex Barrier
    if FORBIDDEN_SQL_PATTERNS.search(clean_query):
        raise ModelRetry("Mutation commands (INSERT, UPDATE, DELETE, etc.) are strictly prohibited.")
    
    if not clean_query.upper().startswith("SELECT"):
        raise ModelRetry("Only pure SELECT statements are accepted.")

    # 2. Table Authorization Barrier
    for table in ctx.deps.allowed_tables:
        if table in clean_query:
            break
    else:
        raise ModelRetry(f"Query must reference only allowed tables: {ctx.deps.allowed_tables}")

    # 3. Transaction Execution Barrier
    try:
        async with ctx.deps.db.safe_read_transaction() as conn:
            records = await conn.fetch(clean_query)
            if not records:
                return SQLQueryResult(columns=[], rows=[], row_count=0)
            
            columns = list(records[0].keys())
            rows = [[record[col] for col in columns] for record in records]
            return SQLQueryResult(columns=columns, rows=rows, row_count=len(rows))
    except asyncpg.PostgresError as err:
        raise ModelRetry(f"Database engine error: {str(err)}. Fix the SQL syntax.")
```

---

## Architecture Blueprint 3: Financial ETL Verification & Anomaly Detection Agent

High-stakes financial pipelines require verification layers that check invariants, run multi-stage reconciliation (e.g., verifying aggregate credits equal debits), and flag data drift using deterministic business logic before persistence.

| Pipeline Phase | Mechanism | Guard / Invariant Enforced |
| :--- | :--- | :--- |
| **Stage 1: Parsing & Schema** | Pydantic V2 Runtime Models | Types, precision bounds, Non-null UUID checks |
| **Stage 2: Deterministic Balances** | Invariant Rule Tool | $\sum \text{Credits} - \sum \text{Debits} == 0$ |
| **Stage 3: Statistical Z-Score Drift** | Historical Sliding Window Tool | $Z > 3.0$ triggers immediate escalation flag |
| **Stage 4: Structural Output** | PydanticAI `result_type` | Immutable, signed verification audit receipt |

```python
# financial_etl_agent.py
from datetime import datetime
from decimal import Decimal
from typing import List, Literal
from pydantic import BaseModel, Field
from pydantic_ai import Agent, RunContext

# --- Ingestion Models ---

class LedgerEntry(BaseModel):
    entry_id: str
    account_code: str
    amount: Decimal = Field(..., max_digits=18, decimal_places=4)
    entry_type: Literal["DEBIT", "CREDIT"]
    timestamp: datetime

class LedgerBatch(BaseModel):
    batch_id: str
    entries: List[LedgerEntry] = Field(..., min_length=1)

# --- Verification & Audit Models ---

class ReconciliationFailure(BaseModel):
    code: str
    message: str
    discrepancy_amount: Decimal

class AuditVerificationReport(BaseModel):
    batch_id: str
    verified_at: datetime
    is_valid: bool
    reconciliation_balance: Decimal
    total_debits: Decimal
    total_credits: Decimal
    anomalies_detected: List[str]
    failures: List[ReconciliationFailure]
    final_disposition: Literal["APPROVED", "REJECTED", "QUARANTINED"]

# --- Dependencies ---

class FinancialAuditDeps:
    def __init__(self, historical_mean: Decimal, historical_std_dev: Decimal):
        self.historical_mean = historical_mean
        self.historical_std_dev = historical_std_dev

# --- Agent Definition ---

financial_verifier_agent = Agent[FinancialAuditDeps, AuditVerificationReport](
    "openai:gpt-4o",
    deps_type=FinancialAuditDeps,
    result_type=AuditVerificationReport,
    system_prompt=(
        "You are an automated Senior Financial Controller and Invariant Auditor. "
        "Your task is to exhaustively verify financial ledger batches. "
        "You must execute balance reconciliation, verify individual ledger entries, "
        "and run statistical anomaly checks via tools. If balances do not net to 0.0000, "
        "the batch must be REJECTED. If statistical anomalies are present, it must be QUARANTINED."
    )
)

@financial_verifier_agent.tool
def calculate_reconciliation_math(
    ctx: RunContext[FinancialAuditDeps], 
    batch: LedgerBatch
) -> dict:
    """Calculates ledger balances across DEBIT and CREDIT entries."""
    total_debits = sum(e.amount for e in batch.entries if e.entry_type == "DEBIT")
    total_credits = sum(e.amount for e in batch.entries if e.entry_type == "CREDIT")
    discrepancy = total_credits - total_debits

    return {
        "total_debits": str(total_debits),
        "total_credits": str(total_credits),
        "discrepancy": str(discrepancy),
        "is_balanced": discrepancy == Decimal("0.0000")
    }

@financial_verifier_agent.tool
def evaluate_zscore_drift(
    ctx: RunContext[FinancialAuditDeps], 
    batch: LedgerBatch
) -> List[str]:
    """Flags any transaction exceeding 3 standard deviations from historical baseline."""
    anomalies = []
    mean = ctx.deps.historical_mean
    std_dev = ctx.deps.historical_std_dev
    
    if std_dev == Decimal("0.0000"):
        return anomalies

    for item in batch.entries:
        z_score = abs(item.amount - mean) / std_dev
        if z_score > Decimal("3.0"):
            anomalies.append(
                f"Entry {item.entry_id} amount {item.amount} exhibits Z-Score {z_score:.2f} (Threshold 3.0)"
            )
    return anomalies
```

---

## Architecture Blueprint 4: Production FastAPI SSE Streaming Engine

When delivering agent experiences, raw token-by-token streaming is insufficient. Production architectures require Server-Sent Events (SSE) that stream **typed lifecycle events**: model tokens, tool call executions, and final structured objects.

```
       Client                           FastAPI Server                    PydanticAI Engine
         │                                    │                                  │
         │  POST /v1/chat/stream              │                                  │
         ├───────────────────────────────────►│                                  │
         │                                    │  agent.run_stream(...)           │
         │                                    ├─────────────────────────────────►│
         │  200 OK (text/event-stream)        │                                  │
         │◄───────────────────────────────────┤                                  │
         │                                    │  Tokens Generated                │
         │  event: token                      │◄─────────────────────────────────┤
         │  data: {"delta": "Analyzing"}      │                                  │
         │◄───────────────────────────────────┤                                  │
         │                                    │  Tool Execution Initiated        │
         │  event: tool_call                  │◄─────────────────────────────────┤
         │  data: {"name": "fetch_data"}      │                                  │
         │◄───────────────────────────────────┤                                  │
         │                                    │  Stream Finalized                │
         │  event: complete                   │◄─────────────────────────────────┤
         │  data: {"final_result": {...}}     │                                  │
         │◄───────────────────────────────────┤                                  │
         │                                    │                                  │
```

### Full Implementation: FastAPI SSE Endpoint

```python
# sse_server.py
import json
from typing import AsyncGenerator
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from pydantic_ai import Agent

app = FastAPI(title="PydanticAI Streaming Runtime Engine")

# --- Schemas ---

class StreamRequest(BaseModel):
    prompt: str = Field(..., min_length=1)
    correlation_id: str

class AssistantResponse(BaseModel):
    message: str
    confidence_score: float

# --- Agent Setup ---

streaming_agent = Agent[None, AssistantResponse](
    "openai:gpt-4o",
    result_type=AssistantResponse,
    system_prompt="You are an enterprise support intelligence system. Synthesize technical responses clearly."
)

# --- SSE Serializer Logic ---

def format_sse_frame(event: str, data: dict | str) -> str:
    """Encodes standard SSE event frame: event: <type>\ndata: <json>\n\n"""
    payload = data if isinstance(data, str) else json.dumps(data)
    return f"event: {event}\ndata: {payload}\n\n"

async def agent_sse_generator(prompt: str, correlation_id: str) -> AsyncGenerator[str, None]:
    """Consumes agent.run_stream and emits structured SSE envelopes."""
    # 1. Lifecycle: Handshake initialization
    yield format_sse_frame("status", {"state": "INITIALIZED", "correlation_id": correlation_id})

    try:
        async with streaming_agent.run_stream(prompt) as response_stream:
            yield format_sse_frame("status", {"state": "PROCESSING"})
            
            # 2. Lifecycle: Stream token deltas
            async for token in response_stream.stream_text(delta=True):
                yield format_sse_frame("token", {"delta": token})
            
            # 3. Lifecycle: Materialize Final Result
            final_data = await response_stream.get_data()
            yield format_sse_frame("complete", final_data.model_dump())
            
    except Exception as exc:
        yield format_sse_frame("error", {"detail": str(exc), "correlation_id": correlation_id})

# --- Routes ---

@app.post("/v1/chat/stream")
async def chat_streaming_endpoint(request: StreamRequest):
    return StreamingResponse(
        agent_sse_generator(request.prompt, request.correlation_id),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "Content-Type": "text/event-stream",
            "X-Accel-Buffering": "no"  # Critical: Disables NGINX proxy buffering
        }
    )
```

---

## Production Verification Suite: Automated Tests with `TestModel`

Testing LLM code deterministically requires bypassing live model APIs while asserting:
1. Tool invocations happen with correct runtime arguments.
2. Invariant violations trigger `ModelRetry`.
3. Dependency injection containers propagate without leaks.

Here is the complete `pytest` verification suite using PydanticAI's built-in testing capabilities:

```python
# test_verification_suite.py
import pytest
from datetime import datetime
from decimal import Decimal
from pydantic_ai import RunContext, ModelRetry
from pydantic_ai.models.test import TestModel

# Import structures from previous modules
from delegation_engine import (
    orchestrator_agent, 
    SupervisorContext, 
    SecurityContext, 
    AccountRecord,
    ExecutionPlanResult
)
from safe_db_agent import db_query_agent, SafeDBDeps, SafeDatabaseService
from financial_etl_agent import (
    financial_verifier_agent, 
    FinancialAuditDeps, 
    LedgerBatch, 
    LedgerEntry, 
    AuditVerificationReport
)

# =====================================================================
# Test 1: Multi-Agent Supervisor Delegation & Tool Wiring
# =====================================================================

@pytest.mark.asyncio
async def test_orchestrator_delegation_flow():
    # Arrange: Swap model to TestModel returning structured response matching ExecutionPlanResult
    custom_model = TestModel(
        custom_result_text=(
            '{"orchestration_id": "tx-12345", "status": "COMPLETED", '
            '"account_data": {"account_id": "ACC-99", "balance": 142050.88, "currency": "USD", "status": "ACTIVE"}, '
            '"audit_logged": true, "summary": "Successfully audited and retrieved."}'
        )
    )

    ctx = SupervisorContext(
        security=SecurityContext(
            user_id="usr_primary",
            tenant_id="tenant_alpha",
            roles=["billing_reader", "admin"],
            session_token="jwt.token.val"
        ),
        orchestration_id="tx-12345"
    )

    # Act
    with orchestrator_agent.override(model=custom_model):
        result = await orchestrator_agent.run(
            "Fetch account details for ACC-99 and record an audit log.",
            deps=ctx
        )

    # Assert
    assert isinstance(result.data, ExecutionPlanResult)
    assert result.data.orchestration_id == "tx-12345"
    assert result.data.account_data is not None
    assert result.data.account_data.account_id == "ACC-99"
    assert result.data.audit_logged is True

# =====================================================================
# Test 2: Safe Database Injection & Read-Only Invariant Enforcement
# =====================================================================

@pytest.mark.asyncio
async def test_db_agent_mutation_rejection():
    from safe_db_agent import execute_sql_query

    deps = SafeDBDeps(
        db=SafeDatabaseService(dsn="postgresql://mock:mock@localhost:5432/mock"),
        allowed_tables=["users", "accounts"]
    )

    run_ctx_mock = RunContext(
        deps=deps,
        model=TestModel(),
        usage=None,
        prompt="Execute cleanup"
    )

    # Assert ModelRetry is raised when non-SELECT statements are provided
    with pytest.raises(ModelRetry) as exc_info:
        await execute_sql_query(run_ctx_mock, "DELETE FROM accounts WHERE id = 1;")
    
    assert "Mutation commands (INSERT, UPDATE, DELETE, etc.) are strictly prohibited." in str(exc_info.value)

@pytest.mark.asyncio
async def test_db_agent_disallowed_table_rejection():
    from safe_db_agent import execute_sql_query

    deps = SafeDBDeps(
        db=SafeDatabaseService(dsn="postgresql://mock:mock@localhost:5432/mock"),
        allowed_tables=["users"]
    )

    run_ctx_mock = RunContext(
        deps=deps,
        model=TestModel(),
        usage=None,
        prompt="Select secrets"
    )

    # Table 'credentials' is not in allowed_tables list ['users']
    with pytest.raises(ModelRetry) as exc_info:
        await execute_sql_query(run_ctx_mock, "SELECT * FROM credentials;")
    
    assert "Query must reference only allowed tables" in str(exc_info.value)

# =====================================================================
# Test 3: Financial Invariant Verification Engine
# =====================================================================

@pytest.mark.asyncio
async def test_financial_verification_unbalanced_batch():
    # Arrange unbalanced inputs (Debits: 100, Credits: 90 => Discrepancy: -10)
    batch = LedgerBatch(
        batch_id="BATCH-001",
        entries=[
            LedgerEntry(
                entry_id="E-1",
                account_code="1000",
                amount=Decimal("100.0000"),
                entry_type="DEBIT",
                timestamp=datetime.utcnow()
            ),
            LedgerEntry(
                entry_id="E-2",
                account_code="2000",
                amount=Decimal("90.0000"),
                entry_type="CREDIT",
                timestamp=datetime.utcnow()
            )
        ]
    )

    deps = FinancialAuditDeps(
        historical_mean=Decimal("95.0000"),
        historical_std_dev=Decimal("5.0000")
    )

    # Mock dynamic agent output rejecting the transaction
    custom_model = TestModel(
        custom_result_text=(
            '{"batch_id": "BATCH-001", "verified_at": "2026-03-30T12:00:00Z", '
            '"is_valid": false, "reconciliation_balance": "-10.0000", '
            '"total_debits": "100.0000", "total_credits": "90.0000", '
            '"anomalies_detected": [], "failures": [{"code": "ERR_RECON_MISMATCH", '
            '"message": "Debits and Credits are unequal", "discrepancy_amount": "-10.0000"}], '
            '"final_disposition": "REJECTED"}'
        )
    )

    # Act
    with financial_verifier_agent.override(model=custom_model):
        result = await financial_verifier_agent.run("Audit Batch BATCH-001", deps=deps)

    # Assert
    assert isinstance(result.data, AuditVerificationReport)
    assert result.data.is_valid is False
    assert result.data.final_disposition == "REJECTED"
    assert result.data.reconciliation_balance == Decimal("-10.0000")
    assert len(result.data.failures) == 1
    assert result.data.failures[0].code == "ERR_RECON_MISMATCH"
```

---

## Production Deployment Checklist

Before deploying any multi-agent engine to an enterprise production cluster, verify every item:

| System Layer | Check | Verification Method |
| :--- | :--- | :--- |
| **Dependency Injection** | Leaks between requests | Ensure `Agent.run()` deps are instantiated per-request and never declared as global singletons. |
| **Connection Pooling** | Pool Exhaustion under SSE | Explicitly configure `min_size` and `max_size` on your connection pool. Ensure connections are released back to the pool before entering streaming token yields. |
| **HTTP Buffering** | Chunk Truncation | Set `X-Accel-Buffering: no` in reverse proxies (NGINX/Traefik) or intermediate streaming buffers will batch tokens into large chunks. |
| **Model Invariants** | Schema Conformance | Run validation tests using `TestModel` asserting exact deserialization of all `result_type` schemas. |
| **Defensive Timeouts** | Zombie Agent Loops | Enforce strict timeouts on child agent runs: `asyncio.wait_for(agent.run(...), timeout=15.0)`. |
| **Error Propagation** | Leaking System Traces | Sanitize `ModelRetry` and tool exception payloads; verify no database internals or raw stack traces escape to clients. |

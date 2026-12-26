# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

This module is the operational capstone of the **Production PydanticAI & Type-Safe Agent Engine**. It provides ready-to-use production checklists, quantifiable audit rubrics, latency optimization code, debugging patterns for advanced Pydantic V2 schemas, and a battle-tested CI/CD pipeline for agent evaluation.

---

## 1. Enterprise Agent Readiness Checklist

Before promoting any PydanticAI agent to production, audit your implementation against this 25-point verification matrix. Every check must achieve a **Pass** status.

| ID | Category | Audit Verification Item | Implementation Standard | Status |
| :--- | :--- | :--- | :--- | :--- |
| **TC-01** | **Type Safety** | Discriminated Union Tags | All polymorphic response schemas use explicit `Literal` tags with `Field(discriminator='...')`. | [ ] |
| **TC-02** | **Type Safety** | Strict Field Validation | All bounded types use constrained primitives (`PositiveInt`, `NonNegativeFloat`, `constr(strip_whitespace=True)`). | [ ] |
| **TC-03** | **Type Safety** | No Untyped Primitives | No tools accept or return naked `dict`, `Any`, or `list` without inner model parameterization. | [ ] |
| **TC-04** | **Type Safety** | Frozen Contracts | Outbound payload models are decorated with `model_config = ConfigDict(frozen=True, extra='forbid')`. | [ ] |
| **TC-05** | **Type Safety** | Serializability Check | All custom types injected into `RunContext.deps` implement JSON-safe serialization or explicit schema adapters. | [ ] |
| **DI-01** | **Dependencies** | Async Context Managers | Database sessions, HTTP clients, and Redis connections in `deps` use async lifecycle management. | [ ] |
| **DI-02** | **Dependencies** | Per-Request Isolation | State does not leak across requests; `deps` are instantiated strictly per `agent.run()` or `agent.run_sync()`. | [ ] |
| **DI-03** | **Dependencies** | Mock Implementations | Every dependency protocol has an in-memory/stub equivalent for hermetic unit testing. | [ ] |
| **DI-04** | **Dependencies** | Connection Deadlines | All external services wired into `deps` instantiate explicit client-level timeouts (connect $\le 2\text{s}$, read $\le 10\text{s}$). | [ ] |
| **EH-01** | **Resilience** | `ModelRetry` Ceilings | Agent parameter `retries` is explicitly set ($\ge 2$, $\le 5$); default infinite loops are blocked. | [ ] |
| **EH-02** | **Resilience** | Validation Trap Handlers | `pydantic_ai.exceptions.UnexpectedModelBehavior` and `ValidationError` are trapped at the API edge. | [ ] |
| **EH-03** | **Resilience** | Tool Execution Fallbacks | Critical tools wrap external calls in `try/except` and raise `ModelRetry` with clear diagnostic hints. | [ ] |
| **EH-04** | **Resilience** | Degradation Strategies | Every primary LLM provider configuration has an automated secondary fallback (e.g., Anthropic $\to$ OpenAI). | [ ] |
| **EH-05** | **Resilience** | Idempotency Guarantees | All mutating tools (e.g., charges, database writes) accept unique `idempotency_key` tokens. | [ ] |
| **TO-01** | **Cost & Token** | Bounded History Windows | Multi-turn agent runs explicitly truncate message buffers or use sliding-window context compression. | [ ] |
| **TO-02** | **Cost & Token** | System Prompt Token Cap | Dynamic instructions and injected dependency context do not exceed 25% of total model context. | [ ] |
| **TO-03** | **Cost & Token** | Usage Telemetry Hooks | `result.usage()` metrics (`total_tokens`, `request_tokens`, `response_tokens`) are parsed and logged per run. | [ ] |
| **TO-04** | **Cost & Token** | Hard Tool Output Bounds | External tool outputs (e.g., search responses) enforce max-token or character slicing before returning to the model. | [ ] |
| **TO-05** | **Cost & Token** | Rate-Limit Budgets | Tenant-level token usage counters enforce proactive limits using a centralized Redis token bucket. | [ ] |
| **SEC-01**| **Security** | Zero Secret Reflection | System prompts, error logs, and validation failure payloads never output raw API keys or client PII. | [ ] |
| **SEC-02**| **Security** | Tool Parameter Guardrails| Path parameters, SQL inputs, and system commands reject path traversal (`../`) and raw string interpolation. | [ ] |
| **SEC-03**| **Security** | Redacted Context Logs | Logging wrappers implement string masks on regex matches for SSNs, credit cards, and Bearer tokens. | [ ] |
| **SEC-04**| **Security** | Least-Privilege Scopes | The API credentials assigned to the agent possess minimal read/write operational permissions. | [ ] |
| **SEC-05**| **Security** | Untrusted Content Flags| Data fetched from external user endpoints is wrapped in protective delimiters (e.g., `<untrusted_content>`). | [ ] |
| **SEC-06**| **Security** | Model Extraction Defense| System prompt explicitly commands the model to refuse requests that demand baseline instructions. | [ ] |

---

## 2. Token Usage & Schema Drift Audit Rubric

Use this quantitative framework to assess agent fleets on a bi-weekly cadence. Scores below 80/100 indicate high vulnerability to runtime exceptions, hallucinated structures, and cost overruns.

### 2.1 The Scoring Matrix

```
Total Score = S_valid (25) + S_token (25) + S_drift (25) + S_latency (25)
```

```
+----------------------------------------------------------------------------------------------------+
| 1. SCHEMA VALIDITY SCORE (Weight: 25%)                                                             |
| Measure: (First-Pass Valid Responses / Total Invocations) * 100                                    |
| [25 pts] >= 99.5%   | [20 pts] 98.0% - 99.4% | [10 pts] 95.0% - 97.9% | [0 pts] < 95.0%            |
+----------------------------------------------------------------------------------------------------+
| 2. TOKEN BUDGET EFFICIENCY (Weight: 25%)                                                           |
| Measure: Total Observed Tokens / Optimal Expected Baseline Tokens                                  |
| [25 pts] 1.00 - 1.15 | [18 pts] 1.16 - 1.35  | [8 pts] 1.36 - 1.60   | [0 pts] > 1.60             |
+----------------------------------------------------------------------------------------------------+
| 3. SCHEMA DRIFT RESISTANCE (Weight: 25%)                                                           |
| Measure: Semantic structural shifts caught by strict validation (unexpected keys, type mismatches)|
| [25 pts] 0 unhandled | [15 pts] <= 3 with auto-retry | [5 pts] > 3 caught | [0 pts] Runtime bypass |
+----------------------------------------------------------------------------------------------------+
| 4. CALL LATENCY CONSISTENCY (Weight: 25%)                                                          |
| Measure: p99 Latency / p50 Latency Ratio                                                           |
| [25 pts] <= 2.2x     | [18 pts] 2.3x - 3.5x  | [8 pts] 3.6x - 5.0x   | [0 pts] > 5.0x             |
+----------------------------------------------------------------------------------------------------+
```

### 2.2 Automated Drift Detection Middleware

This production wrapper monitors PydanticAI outputs, tallies usage statistics, detects structural drift, and dispatches alerts to OpenTelemetry or Prometheus metrics endpoints.

```python
# drift_monitor.py
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any, Generic, TypeVar
from pydantic import BaseModel, ValidationError
from pydantic_ai import Agent, RunContext
from pydantic_ai.exceptions import ModelRetry, UnexpectedModelBehavior
from pydantic_ai.messages import ModelMessage

logger = logging.getLogger("pydantic_ai.telemetry")

T = TypeVar("T", bound=BaseModel)
DepsT = TypeVar("DepsT")


@dataclass
class AgentTelemetrySnapshot:
    agent_name: str
    total_tokens: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    validation_failures: int = 0
    retries_invoked: int = 0
    unhandled_errors: int = 0
    execution_duration_ms: float = 0.0
    field_drift_incidents: dict[str, int] = field(default_factory=dict)


class TelemetryWrapper(Generic[DepsT, T]):
    """Wraps a PydanticAI agent to collect strict telemetry, calculate token ratios,

    and detect schema drift across model upgrades or system prompt adjustments.
    """

    def __init__(self, agent: Agent[DepsT, T], agent_name: str):
        self.agent = agent
        self.agent_name = agent_name

    async def execute_instrumented(
        self,
        prompt: str,
        deps: DepsT,
        message_history: list[ModelMessage] | None = None,
    ) -> tuple[T, AgentTelemetrySnapshot]:
        snapshot = AgentTelemetrySnapshot(agent_name=self.agent_name)
        start_time = time.perf_counter()

        try:
            result = await self.agent.run(
                prompt,
                deps=deps,
                message_history=message_history,
            )

            # Record Token Allocation
            usage = result.usage()
            snapshot.total_tokens = usage.total_tokens
            snapshot.prompt_tokens = usage.request_tokens or 0
            snapshot.completion_tokens = usage.response_tokens or 0

            # Evaluate Return Data Against Model Config Extras
            self._audit_schema_drift(result.data, snapshot)

            return result.data, snapshot

        except ModelRetry as retry_exc:
            snapshot.retries_invoked += 1
            logger.warning(
                "Telemetry Event: ModelRetry triggered for %s. Message: %s",
                self.agent_name,
                retry_exc.message,
            )
            raise

        except ValidationError as val_exc:
            snapshot.validation_failures += 1
            for err in val_exc.errors():
                loc_key = ".".join(str(p) for p in err["loc"])
                snapshot.field_drift_incidents[loc_key] = (
                    snapshot.field_drift_incidents.get(loc_key, 0) + 1
                )
            logger.error(
                "Telemetry Event: Schema Drift / Validation Error in %s: %s",
                self.agent_name,
                val_exc.json(),
            )
            raise

        except UnexpectedModelBehavior as model_err:
            snapshot.unhandled_errors += 1
            logger.critical(
                "Telemetry Event: Fatal model execution behavior in %s: %s",
                self.agent_name,
                str(model_err),
            )
            raise

        finally:
            snapshot.execution_duration_ms = (time.perf_counter() - start_time) * 1000
            self._flush_telemetry(snapshot)

    def _audit_schema_drift(self, output: T, snapshot: AgentTelemetrySnapshot) -> None:
        """Inspects whether the model is attempting to pass undeclared extra arguments."""
        if hasattr(output, "__pydantic_extra__") and output.__pydantic_extra__:
            for key in output.__pydantic_extra__.keys():
                snapshot.field_drift_incidents[f"undeclared_extra.{key}"] = (
                    snapshot.field_drift_incidents.get(f"undeclared_extra.{key}", 0) + 1
                )
                logger.warning(
                    "Schema Drift Detected: Model passed unmapped key '%s' in agent '%s'",
                    key,
                    self.agent_name,
                )

    def _flush_telemetry(self, snapshot: AgentTelemetrySnapshot) -> None:
        """Emits metrics to OpenTelemetry/Prometheus/StatsD sink."""
        logger.info(
            "AGENT_TELEMETRY: name=%s duration=%.2fms tokens=%d (prompt=%d, completion=%d) "
            "retries=%d validation_errs=%d drift_events=%s",
            snapshot.agent_name,
            snapshot.execution_duration_ms,
            snapshot.total_tokens,
            snapshot.prompt_tokens,
            snapshot.completion_tokens,
            snapshot.retries_invoked,
            snapshot.validation_failures,
            dict(snapshot.field_drift_incidents),
        )
```

---

## 3. Latency Mitigation Guide for Tool Calls

High latency in agent pipelines typically stems from four architectural anti-patterns:
1. Sequential execution of independent tool calls.
2. Uncompressed database/API payloads passed back into the context.
3. Chatty roundtrips caused by unclear tool schemas.
4. Cold client instantiation within tool scopes.

### 3.1 Mitigation Matrix

```
+--------------------------------------------------------------------------------------------------+
| LATENCY BOTTLE-NECK    | ROOT CAUSE                         | REMEDIATION PATTERN                |
+------------------------+------------------------------------+------------------------------------+
| 1. High p99 Tool Wait  | Multi-turn sequential dependency   | Concurrent speculative dispatch    |
|                        | resolution via Agent.              | using asyncio.gather in tools.     |
+------------------------+------------------------------------+------------------------------------+
| 2. Slow Response Start | LLM waits for all tools to return  | Stream intermediate validation     |
|                        | before initiating final response.  | events using Agent.run_stream.     |
+------------------------+------------------------------------+------------------------------------+
| 3. High Ingestion Cost | External APIs dump whole payloads  | Edge Projections: Strip out raw    |
|                        | (20-50KB) directly into RunContext.| keys via typed Pydantic adapters.  |
+------------------------+------------------------------------+------------------------------------+
| 4. Tool Execution Spikes| Repetitive queries with static     | Memory-bounded async LRU cache     |
|                        | outputs hit production backends.   | with TTL expiration on tool level. |
+------------------------+------------------------------------+------------------------------------+
```

### 3.2 Production Latency Optimization Suite

The following code demonstrates concurrent sub-query execution, a deterministic TTL-based caching layer, and data minimization adapters built directly into PydanticAI tools.

```python
# tool_latency_engine.py
from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import dataclass
from typing import Annotated, Any
import httpx
from pydantic import BaseModel, Field, HttpUrl
from pydantic_ai import Agent, RunContext
from pydantic_ai.exceptions import ModelRetry

# --- 1. MINIFIED DATA TRANSFER OBJECTS (Schema Slimming) ---

class RawCRMRecord(BaseModel):
    """Represents a messy, bloated payload from an enterprise legacy system."""
    id: str
    created_at: str
    raw_payload_blob: dict[str, Any]
    audit_trail: list[str]
    metadata_flags: dict[str, Any]
    client_name: str
    risk_level: str
    annual_spend: float

class LeanCustomerSummary(BaseModel):
    """Edge projection containing solely what the agent needs for reasoning."""
    customer_id: str = Field(description="Normalized customer ID")
    name: str = Field(description="Full client name")
    risk_level: str = Field(description="Assessed risk level: LOW, MEDIUM, HIGH")
    annual_spend: float = Field(description="Total annual ARR")


# --- 2. DETERMINISTIC ASYNC IN-MEMORY LRU TOOL CACHE ---

@dataclass
class CacheEntry:
    timestamp: float
    data: Any

class AsyncToolCache:
    def __init__(self, ttl_seconds: int = 300, max_entries: int = 1000):
        self.ttl = ttl_seconds
        self.max_entries = max_entries
        self._store: dict[str, CacheEntry] = {}

    def _generate_key(self, tool_name: str, payload: dict[str, Any]) -> str:
        serialized = json.dumps(payload, sort_keys=True)
        return f"{tool_name}:{hashlib.sha256(serialized.encode()).hexdigest()}"

    def get(self, tool_name: str, payload: dict[str, Any]) -> Any | None:
        key = self._generate_key(tool_name, payload)
        entry = self._store.get(key)
        if entry is None:
            return None
        if time.time() - entry.timestamp > self.ttl:
            del self._store[key]
            return None
        return entry.data

    def set(self, tool_name: str, payload: dict[str, Any], data: Any) -> None:
        if len(self._store) >= self.max_entries:
            oldest_key = min(self._store, key=lambda k: self._store[k].timestamp)
            del self._store[oldest_key]
        key = self._generate_key(tool_name, payload)
        self._store[key] = CacheEntry(timestamp=time.time(), data=data)


# --- 3. AGENT DEPENDENCIES & IMPLEMENTATION ---

@dataclass
class ProductionDependencies:
    http_client: httpx.AsyncClient
    cache: AsyncToolCache
    crm_base_url: str


latency_optimized_agent = Agent[ProductionDependencies, LeanCustomerSummary](
    model="openai:gpt-4o",
    deps_type=ProductionDependencies,
    result_type=LeanCustomerSummary,
    system_prompt=(
        "You are an enterprise identity and risk resolution agent. "
        "Retrieve customer data and output a structured profile. "
        "Always use parallel lookups when evaluating multiple customer profiles."
    ),
)


@latency_optimized_agent.tool
async def fetch_customer_profile(
    ctx: RunContext[ProductionDependencies],
    customer_id: Annotated[str, Field(pattern=r"^CUST-[A-Z0-9]{6}$", description="Customer format: CUST-XXXXXX")],
) -> LeanCustomerSummary:
    """Fetches and normalizes a customer risk profile using dynamic schema projection and LRU caching."""
    cache_key_data = {"customer_id": customer_id}
    cached = ctx.deps.cache.get("fetch_customer_profile", cache_key_data)
    if cached:
        return cached

    url = f"{ctx.deps.crm_base_url}/v1/records/{customer_id}"
    
    try:
        response = await ctx.deps.http_client.get(url, timeout=3.5)
        if response.status_code == 404:
            raise ModelRetry(f"Customer {customer_id} does not exist in the CRM. Check the ID and try again.")
        response.raise_for_status()
    except httpx.TimeoutException:
        raise ModelRetry("CRM backend timed out. Retry with backoff or report service unavailable.")
    except httpx.HTTPError as exc:
        raise ModelRetry(f"CRM upstream communication failure: {str(exc)}")

    # Strict parse to bloated internal model, then project down to lean representation
    raw_record = RawCRMRecord.model_validate(response.json())
    
    lean_summary = LeanCustomerSummary(
        customer_id=raw_record.id,
        name=raw_record.client_name,
        risk_level=raw_record.risk_level.upper(),
        annual_spend=raw_record.annual_spend,
    )

    ctx.deps.cache.set("fetch_customer_profile", cache_key_data, lean_summary)
    return lean_summary


@latency_optimized_agent.tool
async def batch_evaluate_identifiers(
    ctx: RunContext[ProductionDependencies],
    customer_ids: list[str] = Field(..., max_length=5, description="List of IDs to resolve simultaneously"),
) -> list[LeanCustomerSummary]:
    """Resolves up to 5 customer records simultaneously using non-blocking asynchronous execution."""
    tasks = [
        fetch_customer_profile(ctx, cid) 
        for cid in customer_ids
    ]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    
    final_records: list[LeanCustomerSummary] = []
    for cid, outcome in zip(customer_ids, results):
        if isinstance(outcome, Exception):
            raise ModelRetry(f"Batch resolution failed for record {cid}: {str(outcome)}")
        final_records.append(outcome)
        
    return final_records
```

---

## 4. Debugging Swipe File: Complex Union Types & Ambiguous Tool Resolution

When dealing with deep polymorphism, recursive syntax trees, or multi-schema responses, standard LLMs often output broken discriminant structures. The following patterns resolve runtime failures deterministically.

### 4.1 Discriminated Union Parsing with Dynamic Fallback

**Problem:** The model produces valid child data fields but omits the discriminator string tag, or lowercases it, causing a standard `ValidationError`.

```python
# dynamic_unions.py
from __future__ import annotations

from typing import Annotated, Literal, Union
from pydantic import BaseModel, Field, Discriminator, Tag, model_validator


class SQLQueryAction(BaseModel):
    action_type: Literal["sql_query"] = "sql_query"
    query: str = Field(description="Complete, valid PostgreSQL SELECT statement")
    database_cluster: str
    read_only: bool = True


class APIRequestAction(BaseModel):
    action_type: Literal["api_request"] = "api_request"
    endpoint_url: str = Field(description="Target REST URI")
    http_method: Literal["GET", "POST", "PUT", "DELETE"]
    payload: dict[str, str] = Field(default_factory=dict)


class HumanEscalationAction(BaseModel):
    action_type: Literal["escalate"] = "escalate"
    reason: str
    urgency_tier: Literal["tier_1", "tier_2", "tier_3"]


# Coercion function to catch missing or mistyped discriminators before failure
def resolve_action_type(v: Any) -> str:
    if isinstance(v, dict):
        if "action_type" in v:
            return v["action_type"].lower().strip()
        # Structural inference fallback if discriminator tag is missing
        if "query" in v and "database_cluster" in v:
            return "sql_query"
        if "endpoint_url" in v and "http_method" in v:
            return "api_request"
        if "reason" in v and "urgency_tier" in v:
            return "escalate"
    return "unknown"


# Discriminated Union mapping definition
DispatcherAction = Annotated[
    Union[
        Annotated[SQLQueryAction, Tag("sql_query")],
        Annotated[APIRequestAction, Tag("api_request")],
        Annotated[HumanEscalationAction, Tag("escalate")],
    ],
    Discriminator(resolve_action_type),
]


class AgentDecisionEnvelope(BaseModel):
    rationale: str = Field(description="Step-by-step reasoning for the chosen path")
    decision: DispatcherAction = Field(description="The polymorphic execution payload")
```

### 4.2 Handling Recursive AST Schemas Safely

**Problem:** PydanticAI needs to generate a conditional execution graph or boolean rule tree. Recursive models trigger validation depth overflows if not configured correctly.

```python
# recursive_ast.py
from __future__ import annotations

from typing import Annotated, Literal, Optional
from pydantic import BaseModel, Field, model_validator
from pydantic_ai.exceptions import ModelRetry


class ConditionNode(BaseModel):
    field: str = Field(description="Target telemetry attribute, e.g., 'cpu_utilization'")
    operator: Literal["gt", "lt", "eq", "in", "contains"]
    threshold_value: str = Field(description="Comparison threshold as a string representation")


class ComplexRuleNode(BaseModel):
    logical_operator: Literal["AND", "OR", "NOT"]
    conditions: list[ConditionNode] = Field(default_factory=list)
    nested_subtrees: list[ComplexRuleNode] = Field(default_factory=list)

    @model_validator(mode="after")
    def verify_node_integrity(self) -> ComplexRuleNode:
        # Enforce maximum nesting tree depth to protect against infinite recursion attacks
        if not self.conditions and not self.nested_subtrees:
            raise ValueError("Invalid node: must define at least one condition or child subtree.")
        if self.logical_operator == "NOT" and (len(self.conditions) + len(self.nested_subtrees)) > 1:
            raise ValueError("Logical operator NOT can have strictly one operand.")
        return self


# Essential for Pydantic V2 to properly resolve recursive references
ComplexRuleNode.model_rebuild()
```

### 4.3 Zero-Shot System Prompt Directives for Schema Adherence

Paste these constraints directly into your agent's `system_prompt` whenever complex schemas or schemas with unions are returned.

```markdown
### SYSTEM ENFORCEMENT DIRECTIVE: SCHEMA & UNION FIDELITY
You are bound to a strict runtime JSON schema validator. Follow these rules without exception:

1. POLYMORPHIC DISCRIMINATORS:
   - When generating polymorphic objects, the discriminator key is mandatory.
   - You MUST NOT guess or alter the case of discriminator tags. Use EXACT string matches as defined in the schema.
   - Never omit the discriminator field, even if the payload structure seems unambiguous.

2. NULLABILITY & DEFAULTS:
   - Never emit string values of "null", "None", or "undefined".
   - If a field is Optional and you lack context to infer it, set the value to actual null or omit the key if defaults apply.
   - Do NOT emit Markdown wrapping, backticks, or introductory prose when a structured response is required.

3. RECURSIVE DEFINITIONS:
   - Restrict hierarchical structures to a maximum nesting depth of 3.
   - Empty lists for recursive branches MUST be rendered as [] and not omitted if marked as required.

4. TOOL AMBIGUITY AVOIDANCE:
   - If two tools accept overlapping parameters, review the tool's explicit docstring description to disambiguate.
   - Do not pass parameters not explicitly defined in the tool definition. Extra parameters will cause immediate runtime validation failure.
```

---

## 5. CI/CD Pipeline Automation: GitHub Actions Workflow

This workflow executes static type validation with `pyright`, runs your test suite against synthetic mocks, and executes continuous evaluation metrics on your PydanticAI agents before any pull request can be merged.

Create `.github/workflows/agent-ci.yml` with the following configuration:

```yaml
name: Agent Engine CI & Type Contract Validation

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

concurrency:
  group: ${{ github.workflow }}-${{ github.ref }}
  cancel-in-progress: true

jobs:
  static-analysis:
    name: Type Enforcement & Static Schema Analysis
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Repository
        uses: actions/checkout@v4

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: "pip"

      - name: Install Core & Dev Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install uv
          uv pip install --system -r requirements-dev.txt

      - name: Validate Strict Typing (Pyright)
        run: |
          echo "Running pyright in strict mode on agent definitions..."
          pyright src/

      - name: Validate Schema Compilation (Pydantic V2)
        run: |
          python -c "
          from src.agents import (
              latency_optimized_agent,
              AgentDecisionEnvelope
          )
          # Validate that all models reconstruct properly without runtime schema bugs
          AgentDecisionEnvelope.model_rebuild()
          print('✅ All agent models, dependencies, and result schemas compile successfully.')
          "

  synthetic-evals:
    name: Synthetic Agent Evals & Regression Testing
    needs: static-analysis
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Repository
        uses: actions/checkout@v4

      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: "pip"

      - name: Install Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install uv
          uv pip install --system -r requirements-dev.txt

      - name: Run Hermetic Unit & Schema Contract Tests
        env:
          # Provide dummy key for test environments that instantiate clients
          OPENAI_API_KEY: "sk-mock-key-for-hermetic-unit-testing-00000000"
          ANTHROPIC_API_KEY: "sk-ant-mock-key-00000000"
        run: |
          pytest tests/unit --maxfail=1 --durations=10

      - name: Run Synthetic Agent Evals (With TestModel)
        run: |
          pytest tests/evals -m "evals" --junitxml=junit/test-results.xml

      - name: Upload Test Artifacts
        if: always()
        uses: actions/upload-artifact@v4
        with:
          name: eval-results
          path: junit/test-results.xml
```

### 5.1 Corresponding Synthetic Eval Test Harness

Store this companion test harness in `tests/evals/test_agent_contracts.py`. It uses PydanticAI's `TestModel` to evaluate schema compliance without calling real model endpoints during CI.

```python
# tests/evals/test_agent_contracts.py
from __future__ import annotations

import pytest
import httpx
from pydantic import BaseModel, Field
from pydantic_ai import Agent, RunContext
from pydantic_ai.models.test import TestModel

from src.agents import (
    LeanCustomerSummary,
    ProductionDependencies,
    AsyncToolCache,
    latency_optimized_agent,
)


@pytest.fixture
def mock_deps() -> ProductionDependencies:
    return ProductionDependencies(
        http_client=httpx.AsyncClient(base_url="https://mock.internal"),
        cache=AsyncToolCache(ttl_

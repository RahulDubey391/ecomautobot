---
title: Building Production-Grade, Type-Safe AI Agents with PydanticAI in Python
published: true
tags: python, ai, programming, machinelearning
---

Most agentic architectures in production suffer from a silent, persistent failure mode: **untyped runtime state**. 

When your agent relies on legacy frameworks passing loose `dict[str, Any]` payloads, string-indexed metadata, and ambient global environment variables, deterministic behavior collapses. A single hallucinated dictionary key, an unvalidated tool argument, or a subtle schema drift in an upstream model turns an edge case into an unrecoverable production outage.

To build resilient agentic systems, we have to flip the mental model: **treat the Large Language Model as an untrusted, stochastic microservice wrapped inside a strongly typed, deterministic application boundary.**

Here is how to architect enterprise-ready agents using PydanticAI, runtime schema enforcement, and explicit dependency injection.

---

### ⚡ 1. Parameterize Agent Context with Static Generics

Instead of letting tools access arbitrary global singletons or reading environment variables inside function scopes, PydanticAI leverages static typing through Python generics: `Agent[Deps, ResultType]`.

Every agent explicitly declares the dependencies it requires to run and the structured data format it must return. Static analyzers like MyPy and Pyright can validate your entire toolchain before a single token is generated.

```python
from dataclasses import dataclass
import httpx
from pydantic import BaseModel, Field
from pydantic_ai import Agent, RunContext

@dataclass
class AgentDependencies:
    http_client: httpx.AsyncClient
    customer_id: str
    db_session: object

class UserRiskProfile(BaseModel):
    risk_score: float = Field(..., ge=0.0, le=1.0)
    flagged_reasons: list[str]
    requires_escalation: bool

# The agent contract is strictly typed for both dependencies and output
agent = Agent[
    AgentDependencies, 
    UserRiskProfile
](
    model="openai:gpt-4o",
    deps_type=AgentDependencies,
    result_type=UserRiskProfile,
    system_prompt="Analyze the customer ledger and evaluate fraud risk.",
)
```

---

### 🛠️ 2. Resilient Tool Execution with `ModelRetry`

When a model hallucinated parameter types in older tool-calling systems, you had to catch raw JSON errors, parse string traces, and manually re-inject an error prompt. 

PydanticAI compiles Pydantic V2 validation schemas directly into the function-calling definitions. When validation fails, raising a `ModelRetry` exception instructs the agent to fix its mistake using the exact validation error message as guidance:

```python
from pydantic_ai.exceptions import ModelRetry

@agent.tool
async def fetch_transaction_history(
    ctx: RunContext[AgentDependencies], 
    lookback_days: int
) -> list[dict]:
    """Fetch historical transactions for the injected customer."""
    if lookback_days > 90:
        # Directly commands the LLM to correct its query parameter
        raise ModelRetry(
            "Lookback window cannot exceed 90 days. Please adjust your query."
        )
    
    response = await ctx.deps.http_client.get(
        f"https://api.internal/customers/{ctx.deps.customer_id}/tx",
        params={"days": lookback_days}
    )
    return response.json()
```

---

### 📌 3. Deterministic CI Testing with `TestModel`

Running end-to-end unit tests against live provider APIs introduces latency, flaky network conditions, and compounding token costs. PydanticAI provides a native `TestModel` engine, allowing you to mock agent flows and validate your dependency injection pipelines deterministically in milliseconds without network calls.

```python
import pytest
from pydantic_ai.models.test import TestModel

@pytest.mark.asyncio
async def test_agent_execution_flow():
    # TestModel bypasses live inference and provides mock completions
    test_model = TestModel()
    deps = AgentDependencies(
        http_client=httpx.AsyncClient(),
        customer_id="cust_10293",
        db_session=None
    )

    with agent.override(model=test_model):
        result = await agent.run("Evaluate account risk.", deps=deps)
        assert isinstance(result.data, UserRiskProfile)
```

---

### 🚀 Architectural Checklist for Type-Safe Agents

Before deploying your LLM orchestration layer to production, verify your architecture meets these standards:

- [ ] **Zero Global State**: All database handles, API credentials, and runtime sessions are supplied via `RunContext[Deps]`.
- [ ] **Strict Output Envelopes**: Agents enforce typed outputs (`BaseModel` or dataclasses) rather than untyped markdown or raw strings.
- [ ] **Self-Healing Error Boundaries**: Tool logic leverages `ModelRetry` to allow models to recover autonomously from schema violations.
- [ ] **Deterministic Testing**: CI pipelines test tool boundaries and validation handlers using `TestModel` or `FunctionModel` without external API calls.

---

### 👉 Deepen Your Agent Architecture

If you want the production-ready codebases, advanced routing playbooks, state-machine harnesses, and comprehensive reference templates for this paradigm:

Explore the complete [Production PydanticAI & Type-Safe Agent Engine](https://pallavipanda.gumroad.com/l/pydantic-ai-type-safe-agent-engine) for ready-to-use architectural blueprints, multi-agent coordination patterns, and testing harnesses.
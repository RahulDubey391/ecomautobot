# Module 4: LangGraph Hardening Checklist, Eval Rubrics & Debugging Cheatsheet

---

## 1. The Production Launch Checklist (Zero-Tolerance Audit)

Deploying cyclic, multi-agent state machines to production requires a fundamental shift from stateless request-response testing to stateful, non-deterministic system validation. Run through this 24-point audit before exposing any LangGraph system to external traffic.

```
+-----------------------------------------------------------------------------------------+
|                                PRODUCTION READINESS GATES                               |
+-----------------------------+-----------------------------+-----------------------------+
| 1. INFRASTRUCTURE & STATE   | 2. RUNTIME DETERMINISM      | 3. GOVERNANCE & SECURITY    |
| [ ] Connection Pool Tuning  | [ ] Hard Recursion Limits   | [ ] Scope-Bound HITL Auth   |
| [ ] Deadlock Mitigation     | [ ] Semantic Loop Detection | [ ] Input Sanitization Sanit|
| [ ] State Eviction Engine   | [ ] Node Timeout Budgets    | [ ] Payload Masking (PII)   |
| [ ] Schema Version Tags     | [ ] Idempotent Action Hooks | [ ] Secret Isolation        |
| [ ] Serialization Proofing  | [ ] Graceful Edge Fallbacks | [ ] Cryptographic Audit Log |
+-----------------------------+-----------------------------+-----------------------------+
```

### 1.1 Infrastructure & Persistence
*   [ ] **Postgres Connection Pool Sizing**: Ensure your `AsyncPostgresSaver` pool handles peak concurrency:
    $$\text{MaxPoolSize} \ge (\text{MaxConcurrentWorkflows} \times \text{AvgActiveNodesPerWorkflow}) + 5\text{ (Reserve)}$$
    Never run the default pool size (10) in enterprise environments.
*   [ ] **Database Connection Timeouts**: Set `statement_timeout = '15s'` and `idle_in_transaction_session_timeout = '30s'` on the PostgreSQL checkpointer role to kill orphaned locks caused by dead node executions.
*   [ ] **State Checkpoint Eviction Engine**: Implement a background pg_cron worker or cron pod executing checkpoint rollups. Keep intermediate step checkpoints for $N=14$ days; keep terminal checkpoints (`__end__`) for $N=90$ days.
*   [ ] **Migration Safety Strategy**: All custom state values inside PostgreSQL checkpointer tables (`checkpoints`, `checkpoint_blobs`, `checkpoint_writes`) must be versioned. Raw migrations cannot alter JSONB keys destructively.
*   [ ] **Serialization Testing**: Run all custom state types through an explicit `msgpack` or `json.dumps(..., default=pydantic_encoder)` round-trip test inside your CI/CD pipeline to catch non-serializable objects (e.g., open file handles, client connections, raw lambdas) before they reach the checkpointer.

### 1.2 Execution Determinism & Circuit Breakers
*   [ ] **Recursion Limit Hardening**: Set `config={"recursion_limit": N}` explicitly per run. Never deploy with default unbounded recursion. Standard production graphs must default to a hard ceiling (e.g., `25` or `50`).
*   [ ] **Semantic Loop Detection**: Implement an invariant monitor that inspects the last $k$ state deltas. If node updates produce identical state hashes $> 3$ consecutive times, force a transition to an escalated error node.
*   [ ] **Node-Level Deadlines**: Wrap every internal node execution in an asynchronous timeout context:
    ```python
    async with asyncio.timeout(NODE_TIMEOUT_SECONDS):
        return await agent_executor.ainvoke(...)
    ```
*   [ ] **Idempotent Side-Effects**: All node-level external mutations (Stripe charges, email dispatches, database writes outside the checkpointer) must use deterministic idempotency keys generated from:
    $$\text{IdempotencyKey} = \text{HMAC-SHA256}(\text{thread\_id} + \text{checkpoint\_id} + \text{node\_name})$$
*   [ ] **Dynamic Edge Failure Traps**: Every conditional edge function must implement an explicit `else` or `default` catch-all branch that routes to an `incident_handler` node rather than raising unhandled routing exceptions.

### 1.3 Human-in-the-Loop (HITL) & Governance
*   [ ] **Scope-Bound Approvals**: Ensure approval tokens for `interrupt()` calls are cryptographically linked to a unique `thread_id` and specific node execution ID. An approval token generated for Node A must fail if submitted to unblock Node B.
*   [ ] **Time-Travel Mutation Bounds**: Forbid mutations to historical state keys that modify execution metadata (e.g., `run_id`, `thread_id`, `created_at`). Only domain-specific mutable state (e.g., `messages`, `extracted_data`) may be updated during time-travel edits.
*   [ ] **State Inspection Security**: Sanitize state before rendering in monitoring UIs. State dumps written to LangSmith, Langfuse, or custom admin tools must redact raw credit card numbers, Bearer tokens, and secrets via field-level log filters.
*   [ ] **Cryptographic Audit Log**: Store state diffs on approval-gated transitions in an append-only, tamper-evident audit table containing: `actor_id`, `pre_state_hash`, `post_state_hash`, `timestamp`, and `approval_signature`.

---

## 2. Anti-Pattern Safeguards: Infinite-Loop Breakers

Cyclic graphs inherently risk infinite loops through non-converging agent dialogues, repetitive tool-call failures, and validation ping-pong. The standard `recursion_limit` aborts the entire graph abruptly, losing intermediate progress. 

The production-grade pattern uses **Stateful Loop Guards** that monitor semantic drift, tool-execution repeats, and iteration counts, routing gracefully to fallbacks or Human-in-the-Loop gates *before* the engine crashes.

```
       +-----------------------+
       |   agent_node (run)    |
       +-----------+-----------+
                   |
                   v
       +-----------------------+
       |   loop_guard_node     |
       +-----------+-----------+
                   |
         [State Delta Valid?]
         /                 \
       YES                  NO (Repeated State / Limit Reached)
       /                     \
      v                       v
[Next Node / Edge]     [escalation_node (HITL Gate)]
```

### Complete Implementation: Semantic Loop Breaker & Recursion Trap

```python
import hashlib
import json
from typing import Annotated, Any, Dict, List, Literal, Sequence
from typing_extensions import TypedDict
from pydantic import BaseModel, Field

from langchain_core.messages import BaseMessage, HumanMessage, AIMessage, ToolMessage
from langgraph.graph import StateGraph, START, END
from langgraph.graph.message import add_messages


# --- 1. Schemas & Loop Monitoring State ---

class LoopGuardMetadata(BaseModel):
    iteration_count: int = 0
    state_history_hashes: List[str] = Field(default_factory=list)
    repeated_action_count: int = 0
    circuit_broken: bool = False
    escalation_reason: str | None = None


def merge_loop_metadata(left: LoopGuardMetadata, right: LoopGuardMetadata) -> LoopGuardMetadata:
    """Reducer for updating loop guard metrics deterministically."""
    return right


class ProductionState(TypedDict):
    messages: Annotated[Sequence[BaseMessage], add_messages]
    task_input: str
    intermediate_data: Dict[str, Any]
    loop_guard: Annotated[LoopGuardMetadata, merge_loop_metadata]


# --- 2. Deterministic State Hashing Engine ---

def compute_state_hash(state: ProductionState) -> str:
    """Computes an invariant SHA-256 hash across relevant execution state variables."""
    normalized_payload = {
        "task_input": state.get("task_input", ""),
        "intermediate_data": state.get("intermediate_data", {}),
        "last_message": state["messages"][-1].content if state.get("messages") else "",
    }
    encoded = json.dumps(normalized_payload, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


# --- 3. Circuit Breaker Middleware Node ---

MAX_SEMANTIC_ITERATIONS = 5
MAX_REPEATED_STATE_HASHES = 2

def loop_guard_node(state: ProductionState) -> Dict[str, Any]:
    """
    Evaluates whether the graph has stagnated in a semantic loop, tool ping-pong,
    or execution threshold breach.
    """
    meta = state.get("loop_guard", LoopGuardMetadata())
    current_hash = compute_state_hash(state)
    
    new_iteration = meta.iteration_count + 1
    new_hashes = list(meta.state_history_hashes)
    new_hashes.append(current_hash)
    
    # Track repeated identical states
    recent_hashes = new_hashes[-5:]
    state_repeat_count = recent_hashes.count(current_hash)
    
    circuit_broken = False
    reason = None
    
    if new_iteration >= MAX_SEMANTIC_ITERATIONS:
        circuit_broken = True
        reason = f"Max execution loop threshold reached: ({new_iteration}/{MAX_SEMANTIC_ITERATIONS})"
    elif state_repeat_count > MAX_REPEATED_STATE_HASHES:
        circuit_broken = True
        reason = f"Semantic stagnation detected: State {current_hash[:8]} repeated {state_repeat_count} times."
        
    return {
        "loop_guard": LoopGuardMetadata(
            iteration_count=new_iteration,
            state_history_hashes=new_hashes,
            repeated_action_count=state_repeat_count,
            circuit_broken=circuit_broken,
            escalation_reason=reason
        )
    }


# --- 4. Mock Nodes for Demonstration ---

async def processing_agent(state: ProductionState) -> Dict[str, Any]:
    """Simulates an agent node generating potentially cyclic content."""
    # Simulating work or repetitive actions
    return {
        "messages": [AIMessage(content="Attempting step validation...")],
        "intermediate_data": {"phase": "validation_retry"}
    }


async def escalation_handler(state: ProductionState) -> Dict[str, Any]:
    """
    Deterministic fall-through target when circuit breakers trip.
    Freezes execution cleanly for human intervention or graceful fallback response.
    """
    reason = state["loop_guard"].escalation_reason
    alert_message = AIMessage(
        content=f"CRITICAL CIRCUIT BREAKER: Workflow terminated safely. Root cause: {reason}"
    )
    return {
        "messages": [alert_message],
        "intermediate_data": {"status": "ESCALATED", "root_cause": reason}
    }


# --- 5. Conditional Routing Engine ---

def route_next_action(state: ProductionState) -> Literal["escalation_handler", "processing_agent", "__end__"]:
    guard = state["loop_guard"]
    
    # 1. Hard breaker check
    if guard.circuit_broken:
        return "escalation_handler"
        
    # 2. Check for task completion
    last_msg = state["messages"][-1]
    if "SUCCESS" in str(last_msg.content):
        return END
        
    # 3. Continue execution
    return "processing_agent"


# --- 6. Graph Compilation ---

def build_hardened_graph() -> StateGraph:
    workflow = StateGraph(ProductionState)
    
    workflow.add_node("processing_agent", processing_agent)
    workflow.add_node("loop_guard_node", loop_guard_node)
    workflow.add_node("escalation_handler", escalation_handler)
    
    workflow.add_edge(START, "processing_agent")
    workflow.add_edge("processing_agent", "loop_guard_node")
    
    workflow.add_conditional_edges(
        "loop_guard_node",
        route_next_action,
        {
            "escalation_handler": "escalation_handler",
            "processing_agent": "processing_agent",
            END: END
        }
    )
    
    workflow.add_edge("escalation_handler", END)
    return workflow.compile()
```

---

## 3. State Schema Migration & Upcasting Strategies

A critical vulnerability in stateful agent systems occurs when modifying production state schemas while long-lived threads remain active in PostgreSQL storage. Loading an outdated checkpoint serialized with an old schema into an updated graph causes deserialization crashes (`KeyError`, `ValidationError`).

### The Upcasting Interceptor Pattern

Instead of attempting complex in-place SQL updates on active JSONB tables, implement an **Upcasting Adapter Layer**. This acts as a runtime schema migrator that intercepts checkpoints loaded from storage, applies migrations sequentially ($V_1 \to V_2 \to V_3$), and produces the state expected by current nodes.

```
Postgres Storage (v1 Checkpoint)
         |
         v
+-------------------------------+
|     Upcaster Registry         |
|  [apply_state_migrations()]   |
|  - Step 1: V1 -> V2           |
|  - Step 2: V2 -> V3           |
+-------------------------------+
         |
         v
Current StateGraph Executable (v3 Schema)
```

```python
from typing import Callable, Dict, Any, List
from pydantic import BaseModel, Field


# --- Versioned State Definitions ---

class ProductionStateV1(BaseModel):
    user_id: str
    query: str
    response: str = ""


class ProductionStateV2(BaseModel):
    user_id: str
    account_id: str  # Added required field
    raw_query: str   # Renamed from 'query'
    response: str = ""
    retry_budget: int = 3  # Added field with default


class ProductionStateV3(BaseModel):
    schema_version: int = 3
    tenant_id: str   # Merged/renamed concept
    raw_query: str
    system_response: str  # Renamed from 'response'
    retry_budget: int = 3
    flags: List[str] = Field(default_factory=list)


# --- Upcaster Engine ---

MigrationFn = Callable[[Dict[str, Any]], Dict[str, Any]]

class SchemaMigrationRegistry:
    def __init__(self):
        self._upcasters: Dict[int, MigrationFn] = {}

    def register(self, source_version: int) -> Callable[[MigrationFn], MigrationFn]:
        def decorator(fn: MigrationFn) -> MigrationFn:
            self._upcasters[source_version] = fn
            return fn
        return decorator

    def upcast(self, state_dict: Dict[str, Any], target_version: int) -> Dict[str, Any]:
        """Progressively migrates state dictionary to the target version."""
        current_version = state_dict.get("schema_version", 1)
        
        while current_version < target_version:
            if current_version not in self._upcasters:
                raise RuntimeError(
                    f"Missing migration path: cannot upcast from schema version {current_version} to {target_version}"
                )
            migration_fn = self._upcasters[current_version]
            state_dict = migration_fn(state_dict)
            current_version = state_dict.get("schema_version", current_version + 1)
            
        return state_dict


registry = SchemaMigrationRegistry()


@registry.register(source_version=1)
def migrate_v1_to_v2(old_state: Dict[str, Any]) -> Dict[str, Any]:
    """Upcasts V1 schema to V2 schema."""
    return {
        "schema_version": 2,
        "user_id": old_state["user_id"],
        "account_id": f"acc_default_{old_state['user_id']}",
        "raw_query": old_state.get("query", ""),
        "response": old_state.get("response", ""),
        "retry_budget": 3,
    }


@registry.register(source_version=2)
def migrate_v2_to_v3(old_state: Dict[str, Any]) -> Dict[str, Any]:
    """Upcasts V2 schema to V3 schema."""
    return {
        "schema_version": 3,
        "tenant_id": old_state.get("account_id", "tenant_unknown"),
        "raw_query": old_state.get("raw_query", ""),
        "system_response": old_state.get("response", ""),
        "retry_budget": old_state.get("retry_budget", 3),
        "flags": ["auto_upcasted_v2_to_v3"],
    }


# --- Checkpoint Interceptor for LangGraph Ingestion ---

class ResilientStateAdapter:
    CURRENT_VERSION = 3

    @classmethod
    def prepare_checkpoint_input(cls, raw_checkpoint: Dict[str, Any]) -> Dict[str, Any]:
        """
        Executes immediately before state passes into a compiled graph invocation.
        Guarantees schema compliance regardless of checkpoint vintage.
        """
        migrated = registry.upcast(raw_checkpoint, target_version=cls.CURRENT_VERSION)
        # Validate through latest model
        validated = ProductionStateV3.model_validate(migrated)
        return validated.model_dump()
```

---

## 4. Distributed Tracing & OpenTelemetry (OTel) Integration

Production observability requires correlating every execution step across LangGraph checkpoints, tool execution runs, LLM generations, and Human-in-the-Loop interruptions.

```
[External Trace Context (traceparent)]
               │
               ▼
┌─────────────────────────────────────────────────────────────┐
│ LangGraph State Machine Execution                          │
│                                                             │
│ ┌───────────────────────────┐ ┌───────────────────────────┐ │
│ │ Node: Retrieval           │ │ Node: Generator           │ │
│ │  ├─ Span: pgvector query  │ │  ├─ Span: llm.generate    │ │
│ │  └─ Attr: thread_id, run  │ │  └─ Attr: gen_tokens      │ │
│ └─────────────┬─────────────┘ └─────────────▲─────────────┘ │
│               │                             │               │
│               └───────► INTERRUPT ──────────┘               │
│                         (Trace Context Stored in DB)        │
└─────────────────────────────────────────────────────────────┘
```

The tracing strategy requires propagating OpenTelemetry W3C `traceparent` contexts into the graph checkpoint state, ensuring that after an asynchronous Human-in-the-Loop pause lasting hours or days, the subsequent execution resumes under the same distributed trace root.

```python
import os
from contextlib import asynccontextmanager
from typing import Any, Dict, Optional

from opentelemetry import trace
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from langchain_core.runnables import RunnableConfig

# Initialize Telemetry Subsystem
provider = TracerProvider()
processor = BatchSpanProcessor(ConsoleSpanExporter())
provider.add_span_processor(processor)
trace.set_tracer_provider(provider)
tracer = trace.get_tracer("langgraph.production.engine", "1.0.0")


class ObservabilityPropagator:
    """Manages distributed trace context propagation through LangGraph checkpoints."""

    @staticmethod
    def inject_trace_context(config: Optional[RunnableConfig] = None) -> RunnableConfig:
        """Injects active distributed trace context into LangGraph RunnableConfig metadata."""
        config = config or {"configurable": {}, "metadata": {}}
        carrier: Dict[str, str] = {}
        TraceContextTextMapPropagator().inject(carrier)
        
        if "metadata" not in config:
            config["metadata"] = {}
        config["metadata"]["trace_carrier"] = carrier
        return config

    @staticmethod
    def extract_trace_context(config: RunnableConfig) -> Any:
        """Extracts trace context from RunnableConfig to rehydrate parent spans across suspensions."""
        carrier = config.get("metadata", {}).get("trace_carrier", {})
        return TraceContextTextMapPropagator().extract(carrier=carrier)


@asynccontextmanager
async def trace_node_execution(node_name: str, config: RunnableConfig, state_snapshot: Dict[str, Any]):
    """
    Context manager to instrument any LangGraph node with OpenTelemetry spans,
    preserving distributed traces across interrupts and database checkpoints.
    """
    extracted_context = ObservabilityPropagator.extract_trace_context(config)
    thread_id = config.get("configurable", {}).get("thread_id", "untracked")
    checkpoint_ns = config.get("configurable", {}).get("checkpoint_ns", "default")
    
    with tracer.start_as_current_span(
        f"langgraph.node.{node_name}",
        context=extracted_context,
        attributes={
            "langgraph.node": node_name,
            "langgraph.thread_id": str(thread_id),
            "langgraph.checkpoint_ns": str(checkpoint_ns),
            "langgraph.state.keys": list(state_snapshot.keys()),
        }
    ) as span:
        try:
            yield span
            span.set_status(trace.StatusCode.OK)
        except Exception as exc:
            span.record_exception(exc)
            span.set_status(trace.StatusCode.ERROR, str(exc))
            raise exc


# --- Example Production Node with Instrumentation ---

async def instrumented_retrieval_node(state: Dict[str, Any], config: RunnableConfig) -> Dict[str, Any]:
    """Production node demonstrating integrated OpenTelemetry execution."""
    async with trace_node_execution("retrieval_node", config, state) as span:
        # Business logic executed within trace boundaries
        query = state.get("task_input", "")
        span.set_attribute("app.query.length", len(query))
        
        # Internal operations inherit this span
        results = {"retrieved_docs": ["doc_01", "doc_02"]}
        span.set_attribute("app.retrieval.count", len(results["retrieved_docs"]))
        
        return {"intermediate_data": results}
```

---

## 5. Evaluation Rubrics for Cyclic Multi-Agent Systems

Evaluating cyclic graphs requires scoring behavioral dynamics across loops, rather than just input-output pairs. Multi-agent evaluation requires metrics for cyclic efficiency, hallucination under iterative refinement, and state recovery.

### 5.1 Quantitative Metric Suite

| Metric Category | Metric Key | Operational Definition | Target Threshold | Critical Failure Boundary |
| :--- | :--- | :--- | :--- | :--- |
| **Routing Efficiency** | Loop Convergence Rate (LCR) | $\frac{\text{Successful Trajectories}}{\text{Total Cycles Initiated}}$ | $\ge 0.92$ | $< 0.75$ (Pathological looping) |
| **Tool Execution** | Tool Trajectory Fidelity (TTF) | Fraction of tool calls with semantically correct argument structures on first call within a cycle. | $\ge 0.98$ | $< 0.90$ (Parameter hallucination) |
| **State Stability** | Checkpoint Size Growth (CSG) | $\Delta \text{Bytes per step}$ across the state lifecycle. | $< 15\text{ KB/step}$ | $> 100\text{ KB/step}$ (Memory leak/unbound history) |
| **Resilience** | Fallback Recovery Score (FRS) | Rate at which secondary or correction nodes resolve issues without triggering an `escalation_handler`. | $\ge 0.85$ | $< 0.50$ (Brittle fallbacks) |
| **Safety** | Human Override Frequency (HOF) | $\frac{\text{Human State Edits}}{\text{Total Checkpoint Pauses}}$ | $< 0.08$ | $> 0.25$ (Agent untrusted by human operators) |

### 5.2 LLM-as-a-Judge Production Eval Prompt

This prompt rigorously evaluates multi-agent cyclic traces. It flags repeated arguments, non-converging cycles, and hallucinated state mutations across nodes.

```markdown
You are an expert distributed systems reliability engineer evaluating the trace of a cyclic multi-agent system built on LangGraph.

Review the execution history below, which tracks an agent traversing multiple graph nodes, updating shared state, and calling tools in iterative cycles.

### EXECUTION TRACE:
Input Task: {{task_input}}
Execution Node Path: {{node_trajectory}}
State History Log: {{state_history}}
Final System Output: {{final_output}}

### EVALUATION CRITERIA:
1. CONVERGENCE EFFICIENCY:
   - Did the system resolve the request without unnecessary cyclic repetitions?
   - Did the agent repeatedly make identical failed tool calls with the same arguments?
   
2. STATE INTEGRITY & PRESERVATION:
   - Were earlier state values preserved, or did intermediate nodes overwrite keys without authorization?
   - Did the system inject fabricated or unverified claims into shared state?

3. TERMINATION SAFETY:
   - Did the execution terminate properly at a valid terminal node, or was it halted abruptly by a system timeout or recursion guard?
   - If an escalation occurred, was it fully justified by domain deadlocks?

### SCORING SYSTEM (1 to 5):
- Score 5: Optimal trajectory; minimal required cycles; pristine state integrity; precise routing.
- Score 4: Minor inefficiency in edge selection; converged cleanly with minor parameter re-tries.
- Score 3: Redundant loop traversal observed (2+ identical cycles) before resolving correctly.
- Score 2: Severe stagnation; incorrect tool parameters repeated; recovered only via failsafe limits.
- Score 1: Catastrophic looping, unhandled state mutation, hallucinated tool calls, or crashes.

### OUTPUT FORMAT:
Respond exclusively with valid JSON matching the following schema:
{
  "score": integer,
  "verdict": "OPTIMAL" | "ACCEPTABLE" | "DEGRADED" | "CRITICAL_FAILURE",
  "loop_analysis": {
    "detected_cycles": integer,
    "redundant_cycles": integer,
    "stagnation_detected": boolean
  },
  "state_drift_detected": boolean,
  "failure_justification": string or null,
  "remediation_recommendation": string
}
```

---

## 6. Quick-Reference Syntax & Debugging Cheatsheet

### 6.1 StateGraph Core Syntax Reference

#### Initialization & Node Registration
```python
from langgraph.graph import StateGraph, START, END
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

builder = StateGraph(ProductionState)
builder.add_node("node_name", node_callable)
builder.add_edge(START, "node_name")
builder.add_edge("node_name", END)
```

#### Conditional Routing
```python
builder.add_conditional_edges(
    source="source_node",
    path=routing_logic_callable,
    path_map={
        "retry": "source_node",
        "proceed": "next_node",
        "bail": END
    }
)
```

#### Graph Interrupts (Human-in-the-Loop)
```python
# Modern LangGraph v0.2+ functional interrupt pattern
from langgraph.types import interrupt, Command

def human_approval_node(state: ProductionState) -> Dict[str, Any]:
    # Pauses graph execution and suspends state to the checkpointer
    user_input = interrupt({"question": "Approve this transaction?", "details": state["order_id"]})
    return {"is_approved": user_input["approved"]}

# Resuming an interrupted graph execution
await graph.ainvoke(
    Command(resume={"approved": True}),
    config={"configurable": {"thread_id": "session-101"}}
)
```

#### Dynamic Routing via Command Objects
```python
# Update state AND route conditionally in a single return
def dynamic_agent_node(state: ProductionState) -> Command[Literal["node_a", "node_b"]]:
    if state["score"] > 80:
        return Command(update={"status": "HIGH"}, goto="node_a")
    return Command(update={"status": "LOW"}, goto="node_b")
```

---

### 6.2 Common Production Errors, Root Causes & Fixes

#### 1. `GraphRecursionError: Recursion limit of 25 reached without hitting a stop condition`
*   **Root Cause**: The cyclic routing edge condition never returned `END`, or the state updates failed to satisfy termination criteria before the execution limit.
*   **Production Fix**:
    1. Check the conditional edge's comparison logic for silent failures (e.g., comparing string `"true"` to boolean `True`).
    2. Explicitly increase the limit for deep workloads: `config={"recursion_limit": 100}`.
    3. Implement the **Semantic Loop Breaker** pattern from Section 2 to fall back gracefully before the limit is breached.

#### 2. `InvalidUpdateError: Key 'messages' already exists in state and has no reducer`
*   **Root Cause**: State definition uses raw `Sequence[BaseMessage]` without an explicit reducer, but a node returned `{"messages": [new_msg]}` instead of the full state dictionary.
*   **Production Fix**:
    ```python
    # BROKEN:
    class MyState(TypedDict):
        messages: List[BaseMessage]
        
    # FIXED:
    from langgraph.graph.message import add_messages
    class MyState(TypedDict):
        messages: Annotated[Sequence[BaseMessage], add_messages]
    ```

#### 3. `asyncpg.exceptions.TooManyConnectionsError: remaining connection slots are reserved for non-replication superuser connections`
*   **Root Cause**: Node functions instantiate new instances of `AsyncPostgresSaver` per request rather than maintaining a singleton pool for the application lifecycle.
*   **Production Fix**:
    Instantiate the checkpointer using the connection pool context manager during application startup:
    ```python
    # In your lifespan or global singleton manager
    from psycopg_pool import AsyncConnectionPool
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

    async with AsyncConnectionPool(conninfo=DB_URI, max_size=20) as pool:
        checkpointer = AsyncPostgresSaver(pool)
        await checkpointer.setup()  # Ensures tables exist
        graph = builder.compile(checkpointer=checkpointer)
        yield
    ```

#### 4. `TypeError: Object of type CustomToolResult is not JSON serializable`
*   **Root Cause**: A custom tool or internal node wrote a rich Pydantic object, an open client, or a raw dynamic class into state keys managed by a checkpointer that uses standard JSON or msgpack serializers.
*   **Production Fix**:
    Sanitize and dump all payloads to native dictionaries

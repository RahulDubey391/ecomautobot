# Module 1: Event-Driven LlamaIndex Workflows & Agentic Architecture

## 1. Executive Architectural Blueprint

The evolution of agentic systems has revealed fundamental limitations in static Directed Acyclic Graph (DAG) query engines and linear chaining pipelines. In high-throughput, nondeterministic enterprise environments, DAG-based pipelines fail because they assume deterministic execution topologies, treat intermediate state as a secondary concern, and struggle with dynamic branching, cyclic error recovery, and human-in-the-loop (HITL) checkpoints.

LlamaIndex Workflows replaces static execution graphs with an **asynchronous, event-driven state machine**. Instead of coupling steps through rigid input-output links, steps are isolated execution units that subscribe to and emit strongly typed events across an operational bus.

```
                  ┌────────────────────────────────────────┐
                  │             Context Memory             │
                  │   (Key-Value State + Event Buffer)     │
                  └──────▲───────────────────────────▲─────┘
                         │                           │
                   Read/Write                     Read/Write
                         │                           │
┌──────────────┐  Event  │   ┌───────────────────┐   │  Event   ┌──────────────┐
│  StartEvent  ├─────────┴──►│   Planning Step   ├───┴─────────►│ QueryPlan-   │
└──────────────┘             └───────────────────┘              │ Event        │
                                                                └──────┬───────┘
                                                                       │
                         ┌─────────────────────────────────────────────┘
                         ▼ Fan-Out (Parallel Dispatch)
       ┌───────────────────────────────────┬───────────────────────────────────┐
       ▼                                   ▼                                   ▼
┌───────────────┐                   ┌───────────────┐                   ┌───────────────┐
│ RetrieveStep  │                   │ RetrieveStep  │                   │ RetrieveStep  │
│  (Sub-Query A)│                   │  (Sub-Query B)│                   │  (Sub-Query C)│
└──────┬────────┘                   └───────┬───────┘                   └───────┬───────┘
       │                                    │                                   │
       └───────────────────────────────────┼───────────────────────────────────┘
                                           ▼ Fan-In (ctx.collect_events)
                                ┌───────────────────────┐
                                │ Verification Step     │◄────────────┐
                                └──────────┬────────────┘             │ Loop on
                                           │                          │ Rejection
                                   Passes Validation?                 │ (Critique)
                                           ├─────────── No ───────────┘
                                           │
                                          Yes
                                           ▼
                                ┌───────────────────────┐
                                │ Synthesis Step        │
                                └──────────┬────────────┘
                                           │
                                           ▼
                                ┌───────────────────────┐
                                │ StopEvent (Final Node)│
                                └───────────────────────┘
```

### Core Architecture Primitives

1. **Events (`Event`)**: Strongly typed data contracts carrying payload between execution boundaries. Events are decoupled from the origin and destination steps.
2. **Steps (`@step`)**: Discrete, asynchronous worker functions that subscribe to one or more event types and emit one or more event types.
3. **Execution Context (`Context`)**: The thread-safe session layer managing global/local state variables, event aggregation across steps, streaming outputs, and event bus emissions (`ctx.send_event()`).
4. **The Workflow Engine (`Workflow`)**: The runtime manager handling event dispatching, task concurrency, execution timeouts, recursion limits, and lifecycle hooks.

### Execution Paradigm Comparison

| Architectural Vector | Legacy Query Pipelines (`QueryPipeline`) | Fixed Agent Loops (`OpenAIAgent`, `ReActAgent`) | Event-Driven Workflows (`llama-index-core` Workflows) |
| :--- | :--- | :--- | :--- |
| **Topology** | Static DAG / Strict input-to-output links | Single-loop agent control (While loop over LLM) | Dynamic, asynchronous state machine (Event-driven) |
| **State Tracking** | Ephemeral, passed sequentially through links | Memory buffers injected directly into prompt context | Thread-safe `Context` object with arbitrary typing & persistence |
| **Branching & Loops** | Complex conditional links; prone to deadlocks | Native LLM-driven loops, hard to enforce hard-coded rules | Native fan-out/fan-in via event typing and conditional steps |
| **Parallel Execution** | Limited to explicit batch parallel links | Sequential tool invocation (mostly) | Native `asyncio` parallel execution with `ctx.collect_events()` |
| **Observability** | Granular per-node callbacks | Monolithic run tracing | Event-level tracing, exact step-level instrumentation |
| **Human-in-the-Loop** | Not natively supported without breaks | Requires custom execution pauses | Native interruptibility through event dispatching |

---

## 2. Complete Production Implementation: Enterprise Research & Verification Agent

The following architecture implements an enterprise-grade research and fact-verification engine featuring dynamic query planning, parallel retrieval fan-out, automated fact-checking, self-correcting validation loops, and dynamic state management.

```python
"""
production_research_workflow.py
Enterprise-grade research and fact-verification agent built on LlamaIndex Workflows.
"""

import asyncio
from typing import List, Dict, Any, Optional
from pydantic import BaseModel, Field

from llama_index.core.workflow import (
    Workflow,
    Event,
    StartEvent,
    StopEvent,
    step,
    Context
)
from llama_index.core.llms import LLM, ChatMessage, MessageRole
from llama_index.llms.openai import OpenAI


# =====================================================================
# 1. EVENT CONTRACT DEFINITIONS
# =====================================================================

class QueryPlanEvent(Event):
    """Contains the decomposed sub-queries generated by the planner."""
    sub_queries: List[str]
    original_query: str


class SearchDispatchedEvent(Event):
    """Dispatched per sub-query to allow concurrent execution."""
    sub_query: str
    query_id: int


class SearchResultEvent(Event):
    """Contains retrieved context for an individual sub-query."""
    query_id: int
    sub_query: str
    raw_content: str


class ValidationRequestEvent(Event):
    """Aggregated contexts ready for factual consistency verification."""
    original_query: str
    aggregated_contexts: List[Dict[str, Any]]
    attempt: int = 1


class ValidationPassedEvent(Event):
    """Signifies context satisfies factual rigor checks."""
    original_query: str
    validated_contexts: List[Dict[str, Any]]


class ValidationFailedEvent(Event):
    """Triggers self-correction and query refinement."""
    original_query: str
    failed_reasons: str
    attempt: int


# =====================================================================
# 2. STRUCTURED SCHEMAS FOR LLM RESPONSES
# =====================================================================

class QueryDecompositionSchema(BaseModel):
    sub_queries: List[str] = Field(
        ..., 
        min_length=1, 
        max_length=4, 
        description="Independent search queries targeting specific factual dimensions."
    )


class FactCheckSchema(BaseModel):
    is_sufficient: bool = Field(
        ..., 
        description="True if context fully answers the question with verifiable facts."
    )
    critique: str = Field(
        ..., 
        description="Detailed diagnostic of missing information or contradictory facts."
    )


# =====================================================================
# 3. WORKFLOW IMPLEMENTATION
# =====================================================================

class EnterpriseResearchWorkflow(Workflow):
    """
    Stateful, fault-tolerant workflow orchestrating query planning, 
    concurrent retrieval, critique-driven self-correction, and synthesis.
    """

    def __init__(
        self,
        llm: Optional[LLM] = None,
        max_validation_attempts: int = 3,
        timeout: float = 120.0,
        **kwargs: Any
    ):
        super().__init__(timeout=timeout, **kwargs)
        self.llm = llm or OpenAI(model="gpt-4o", temperature=0.1)
        self.max_validation_attempts = max_validation_attempts

    @step
    async def generate_query_plan(
        self, 
        ctx: Context, 
        ev: StartEvent
    ) -> QueryPlanEvent:
        """
        Decomposes the high-level input query into discrete operational sub-queries.
        """
        query = ev.get("query")
        if not query:
            raise ValueError("StartEvent must contain a 'query' key.")

        # Persist base state to context
        await ctx.set("original_query", query)
        await ctx.set("validation_attempts", 0)

        prompt = (
            "You are an expert research planner. Decompose the following strategic "
            "question into 2-4 distinct, search-engine optimized sub-queries. "
            "Ensure no overlap and exhaustive coverage.\n\n"
            f"Query: {query}"
        )

        sllm = self.llm.as_structured_llm(QueryDecompositionSchema)
        response = await sllm.acomplete(prompt)
        parsed: QueryDecompositionSchema = response.raw

        return QueryPlanEvent(
            sub_queries=parsed.sub_queries,
            original_query=query
        )

    @step
    async def dispatch_retrieval(
        self, 
        ctx: Context, 
        ev: QueryPlanEvent
    ) -> SearchDispatchedEvent:
        """
        Fans out decomposed queries into parallel retrieval events.
        """
        # Store expected count for downstream synchronization
        await ctx.set("expected_search_count", len(ev.sub_queries))

        for idx, sub_query in enumerate(ev.sub_queries):
            ctx.send_event(
                SearchDispatchedEvent(
                    sub_query=sub_query,
                    query_id=idx
                )
            )
        return None

    @step
    async def execute_search(
        self, 
        ctx: Context, 
        ev: SearchDispatchedEvent
    ) -> SearchResultEvent:
        """
        Simulates enterprise index retrieval. In production, invoke a VectorIndex,
        BM25, or hybrid SearchEngine instance here.
        """
        # Mock retrieval engine delay and response
        await asyncio.sleep(0.5)
        
        # Production equivalent:
        # retriever = index.as_retriever(similarity_top_k=3)
        # nodes = await retriever.aretrieve(ev.sub_query)
        mock_retrieved_data = (
            f"Retrieved context for [{ev.sub_query}]: Enterprise workflows must decouple "
            f"execution state from transport logic to maintain horizontal scalability. "
            f"State synchronization requires thread-safe primitives. Timestamp: 2026-Q1."
        )

        return SearchResultEvent(
            query_id=ev.query_id,
            sub_query=ev.sub_query,
            raw_content=mock_retrieved_data
        )

    @step
    async def aggregate_search_results(
        self, 
        ctx: Context, 
        ev: SearchResultEvent
    ) -> Optional[ValidationRequestEvent]:
        """
        Fans in search results. Emits ValidationRequestEvent strictly when all 
        dispatched queries have completed their search execution.
        """
        expected_count: int = await ctx.get("expected_search_count")
        
        # Collects all instances of SearchResultEvent up to expected_count
        events: List[SearchResultEvent] = ctx.collect_events(
            ev, [SearchResultEvent] * expected_count
        )

        if events is None:
            # Barrier synchronization: not all events are ready yet
            return None

        aggregated = [
            {"query": e.sub_query, "content": e.raw_content}
            for e in events
        ]

        original_query: str = await ctx.get("original_query")
        return ValidationRequestEvent(
            original_query=original_query,
            aggregated_contexts=aggregated,
            attempt=1
        )

    @step
    async def validate_evidence(
        self, 
        ctx: Context, 
        ev: ValidationRequestEvent | ValidationFailedEvent
    ) -> ValidationPassedEvent | ValidationFailedEvent | StopEvent:
        """
        Inspects retrieval quality. If insufficient, re-enters verification loop 
        up to the configured maximum attempts.
        """
        current_attempts: int = await ctx.get("validation_attempts")
        current_attempts += 1
        await ctx.set("validation_attempts", current_attempts)

        if current_attempts > self.max_validation_attempts:
            # Fallback path: Maximum retries exceeded, route to terminal error state
            return StopEvent(
                result={
                    "status": "FAILED",
                    "error": "Exceeded maximum fact-validation loops without obtaining reliable context."
                }
            )

        # Context normalization
        if isinstance(ev, ValidationFailedEvent):
            original_query = ev.original_query
            contexts = await ctx.get("last_aggregated_context")
            critique_context = f"\nPrevious Critique: {ev.failed_reasons}"
        else:
            original_query = ev.original_query
            contexts = ev.aggregated_contexts
            await ctx.set("last_aggregated_context", contexts)
            critique_context = ""

        formatted_context = "\n---\n".join(
            [f"Source [{c['query']}]: {c['content']}" for c in contexts]
        )

        prompt = (
            "You are a strict compliance auditor. Determine if the provided context "
            "contains complete, unambiguous facts to resolve the user's inquiry.\n\n"
            f"User Query: {original_query}\n"
            f"Context Data:\n{formatted_context}{critique_context}\n\n"
            "Evaluate strictly based on the provided text."
        )

        sllm = self.llm.as_structured_llm(FactCheckSchema)
        eval_result = await sllm.acomplete(prompt)
        evaluation: FactCheckSchema = eval_result.raw

        if evaluation.is_sufficient:
            return ValidationPassedEvent(
                original_query=original_query,
                validated_contexts=contexts
            )
        else:
            return ValidationFailedEvent(
                original_query=original_query,
                failed_reasons=evaluation.critique,
                attempt=current_attempts
            )

    @step
    async def refine_search(
        self, 
        ctx: Context, 
        ev: ValidationFailedEvent
    ) -> SearchDispatchedEvent:
        """
        Executes an targeted query refinement using the validation critique.
        """
        refinement_prompt = (
            "You are a retrieval repair engine. A previous retrieval failed to answer the query.\n"
            f"Original Query: {ev.original_query}\n"
            f"Failure Critique: {ev.failed_reasons}\n\n"
            "Generate exactly one targeted query that directly resolves the critique."
        )
        
        response = await self.llm.acomplete(refinement_prompt)
        refined_query = response.text.strip().replace('"', '')

        # Reset aggregation expectations to 1 for this self-correction pass
        await ctx.set("expected_search_count", 1)

        return SearchDispatchedEvent(
            sub_query=refined_query,
            query_id=999
        )

    @step
    async def synthesize_output(
        self, 
        ctx: Context, 
        ev: ValidationPassedEvent
    ) -> StopEvent:
        """
        Synthesizes validated facts into the final analytical output deliverable.
        """
        formatted_context = "\n\n".join(
            [f"Verified Source Content:\n{c['content']}" for c in ev.validated_contexts]
        )

        synthesis_prompt = (
            "You are an executive analyst. Synthesize a professional, cited analytical brief "
            "based strictly on the validated context below. Include explicit fact foundations.\n\n"
            f"Inquiry: {ev.original_query}\n\n"
            f"Verified Evidence:\n{formatted_context}"
        )

        final_response = await self.llm.acomplete(synthesis_prompt)
        attempts = await ctx.get("validation_attempts")

        return StopEvent(
            result={
                "status": "SUCCESS",
                "analysis": final_response.text,
                "validation_cycles_required": attempts,
                "source_count": len(ev.validated_contexts)
            }
        )


# =====================================================================
# 4. EXECUTION DRIVER
# =====================================================================

async def main():
    workflow = EnterpriseResearchWorkflow(
        max_validation_attempts=2,
        timeout=60.0,
        verbose=True
    )

    result = await workflow.run(
        query="What are the horizontal scalability guarantees and state synchronization constraints in event-driven LlamaIndex Workflows?"
    )

    print("\n================== WORKFLOW EXECUTION COMPLETE ==================")
    print(f"Status: {result.get('status')}")
    print(f"Validation Cycles: {result.get('validation_cycles_required')}")
    print(f"Output Payload:\n{result.get('analysis')}")


if __name__ == "__main__":
    asyncio.run(main())
```

---

## 3. State Management & Concurrency Patterns

A primary failure vector in asynchronous agent architectures is state corruption caused by parallel workers writing to unmanaged memory buffers. LlamaIndex Workflows enforces an asynchronous concurrency model via its `Context` primitive.

### State Scope & Isolation Model

```
┌──────────────────────────────────────────────────────────┐
│                      Context Instance                    │
│                                                          │
│  ┌───────────────────────┐    ┌───────────────────────┐  │
│  │     Global State      │    │  Event Buffer         │  │
│  │  ctx.set()            │    │  ctx.collect_events() │  │
│  │  ctx.get()            │    │                       │  │
│  └───────────▲───────────┘    └───────────▲───────────┘  │
└──────────────┼────────────────────────────┼──────────────┘
               │                            │
   Thread-Safe Lock Guarded        Barrier Synchronization
               │                            │
 ┌─────────────┴────────────┐  ┌────────────┴────────────┐
 │  Step Worker A (Async)   │  │  Step Worker B (Async)   │
 └──────────────────────────┘  └──────────────────────────┘
```

#### Global vs. Step-Scoped State
* **Global State (`ctx.set(key, val)`, `ctx.get(key)`)**: Shared across all steps within a single workflow execution run. Operations are internal lock-guarded coroutines. Use this strictly for run-wide metadata, iteration counters, and user session identifiers.
* **Step-Scoped State (Event Payloads)**: Immutable parameters passed explicitly within typed `Event` definitions. Data that dictates downstream logic **must** be stored on the Event, not fetched dynamically from the global context, to preserve deterministic replayability.

### Concurrency Synchronization: Fan-Out / Fan-In

When emitting multiple events concurrently (fan-out), downstream steps requiring all responses must implement barrier synchronization (fan-in). The `ctx.collect_events()` primitive handles this cleanly:

```python
@step
async def fan_in_aggregation_step(self, ctx: Context, ev: WorkerOutputEvent) -> Optional[NextStepEvent]:
    # Retrieve pre-configured barrier threshold
    expected_count: int = await ctx.get("total_worker_tasks")
    
    # Non-blocking accumulation check
    # Returns List[WorkerOutputEvent] when threshold is met; otherwise None
    events: List[WorkerOutputEvent] = ctx.collect_events(
        ev, [WorkerOutputEvent] * expected_count
    )
    
    if events is None:
        # Barrier condition not yet met; step exits without advancing the workflow
        return None
        
    # Synchronization barrier passed; process collected payloads safely
    return NextStepEvent(aggregated_results=[e.data for e in events])
```

### Persistence and State Serialization

For production systems requiring execution pause/resume, audit compliance, or horizontal distribution across worker pods, workflow state must be serialized.

| Component | Serializability | Mechanism | Production Storage Target |
| :--- | :--- | :--- | :--- |
| **Workflow Run Graph** | Stateless Definition | Code artifact deployment | Container Image / Microservice |
| **Global Context State** | Serializable | `ctx.to_dict()` / Custom JSON Serializer | Redis / DynamoDB / PostgreSQL |
| **Events In-Flight** | Serializable | Pydantic Schema Model (`event.json()`) | RabbitMQ / Apache Kafka / AWS SQS |
| **LLM Model Instances** | Non-Serializable | Re-instantiated via Factory on Resume | Application Bootstrap Configuration |

---

## 4. Legacy Migration Matrix & Step-by-Step Playbook

Migrating from legacy LlamaIndex `QueryPipeline` or agent abstractions (`OpenAIAgent`, `ReActAgent`) to Workflows eliminates edge-case freezes and provides deterministic debugging.

### Conceptual Architecture Mapping

| Legacy Primitive (`llama-index <= 0.10.x`) | Modern Primitive (`llama-index-core` Workflows) | Rationale & Behavioral Transformation |
| :--- | :--- | :--- |
| `QueryPipeline(chain=[...])` | `Workflow` with sequential `@step` routing | Decouples step execution from pipeline topologies; allows internal asynchronous retry branches. |
| `Link(node_a, node_b)` | `Event` dispatch / return signatures | Eliminates brittle input/output key mapping bugs; guarantees compile-time schema validation via Pydantic. |
| `AgentRunner` + `OpenAIAgentWorker` | Stateful `Workflow` with tool steps | Direct visibility into the agent loop. Replaces opaque internal state machines with transparent steps. |
| Custom `OutputParser` routing | `@step` routing returning alternate `Event` types | Moves conditional branching directly into clean Python `if/else` control flow rather than declarative edge parsers. |

### Migration Case Study: Legacy Pipeline to Stateful Workflow

#### Legacy Implementation (`QueryPipeline` - Deprecated Anti-Pattern)

```python
# DEPRECATED: Rigid, hard to debug, difficult branching/retry logic
from llama_index.core.query_pipeline import QueryPipeline, InputComponent

pipeline = QueryPipeline()
pipeline.add_modules({
    "input": InputComponent(),
    "prompt": prompt_template,
    "llm": llm,
    "parser": output_parser
})
pipeline.add_link("input", "prompt", dest_key="query_str")
pipeline.add_link("prompt", "llm")
pipeline.add_link("llm", "parser")
# Adding a retry loop or verification step requires complex conditional links
output = pipeline.run(query_str="Analyze market data")
```

#### Modern Event-Driven Implementation (`Workflow` - Enterprise Standard)

```python
# MODERN: Full async support, observable boundaries, native retry/loop
from llama_index.core.workflow import Workflow, Event, StartEvent, StopEvent, step, Context

class MarketAnalysisWorkflow(Workflow):
    @step
    async def construct_prompt(self, ctx: Context, ev: StartEvent) -> PromptPreparedEvent:
        query = ev.get("query_str")
        formatted = prompt_template.format(query_str=query)
        return PromptPreparedEvent(prompt=formatted)

    @step
    async def execute_model(self, ctx: Context, ev: PromptPreparedEvent) -> RawModelOutputEvent:
        response = await llm.acomplete(ev.prompt)
        return RawModelOutputEvent(content=response.text)

    @step
    async def parse_and_validate(self, ctx: Context, ev: RawModelOutputEvent) -> StopEvent | PromptPreparedEvent:
        try:
            parsed = output_parser.parse(ev.content)
            return StopEvent(result=parsed)
        except Exception as err:
            # Deterministic, explicit self-healing loop
            retry_count = await ctx.get("retries", default=0)
            if retry_count > 3:
                return StopEvent(result={"status": "FAILED", "reason": str(err)})
            await ctx.set("retries", retry_count + 1)
            return PromptPreparedEvent(prompt=f"Fix formatting errors: {err}\nOriginal: {ev.content}")
```

### Migration Execution Checklist
- [ ] **Step 1: Interface Audit:** Inventory all existing `QueryPipeline` links, modules, and agent tool definitions.
- [ ] **Step 2: Schema Extraction:** Convert all dictionary-based intermediate link outputs into strongly typed Pydantic `Event` subclasses.
- [ ] **Step 3: Component Encapsulation:** Wrap each pipeline node into an isolated `@step` method. Remove all references to `pipeline.add_link()`.
- [ ] **Step 4: State Migration:** Move ephemeral variable caches and token counters into the workflow's thread-safe `ctx.set()` / `ctx.get()` operations.
- [ ] **Step 5: Control-Flow Conversion:** Convert legacy conditional links (`Link(condition=...)`) into standard native Python conditionals (`if/else`) that emit distinct `Event` types.
- [ ] **Step 6: Telemetry Injection:** Attach custom OpenTelemetry spans or custom hooks directly onto steps to replace brittle monolithic pipeline callbacks.

---

## 5. Operational Production Checklist & Failure Mode Matrix

### Pre-Deployment Production Readiness Checklist

1. **Deterministic Run Boundaries**
   - [ ] Every step has an explicit typing signature (`def step_name(self, ctx: Context, ev: EventType) -> ReturnEventType`).
   - [ ] Every execution path is mathematically guaranteed to hit a `StopEvent` or trigger an explicit workflow timeout.
   - [ ] Workflow instantiated with explicit `timeout` limit (e.g., `Workflow(timeout=60.0)`).

2. **Concurrency & Synchronization**
   - [ ] Dynamic fan-out events set a pre-calculated counter in `Context` before firing emissions.
   - [ ] Fan-in aggregation steps check `ctx.collect_events()` against that exact counter.
   - [ ] Steps with shared resource contention use asynchronous locking primitives (`asyncio.Lock`).

3. **Resilience & Fault Tolerance**
   - [ ] Structured LLM parsing wrapped in explicit validation failure loops.
   - [ ] Downstream API and vector index calls configured with exponential backoff and connection pooling.
   - [ ] Circuit breaker pattern applied to tool execution steps to avoid token exhaustion during upstream outages.

4. **Telemetry & Auditability**
   - [ ] Detailed logs active via `llama_index.core.workflow` logging emission handlers.
   - [ ] Sensitive customer data stripped from Event payloads prior to debug logging or persistence serialization.

---

### Failure Mode & Mitigation Matrix

| Failure Mode | Root Cause Architecture | Real-World Symptom | Mitigation Implementation Pattern |
| :--- | :--- | :--- | :--- |
| **Deadlock / Orphan Execution** | Fan-in step awaits an event count that is never reached (e.g., a worker step threw an unhandled exception). | Workflow runs continuously until hitting hard timeout; memory leaks under high load. | Implement `try/except` in all fan-out workers. If a worker fails, emit a typed `SearchFailedEvent`. The aggregator collects both `Success` and `Failed` event types. |
| **Unbounded Self-Correction Loop** | Validation critiques fail continuously without convergence; step repeatedly emits its own input event. | High LLM API bills, request timeouts, context window saturation. | Bound every loop with a strict monotonically increasing counter on `ctx`. Break immediately to a fallback `StopEvent` when counter exceeds `max_retries`. |
| **Context Mutation Race Conditions** | Parallel fan-out steps executing concurrently attempt unsynchronized read-modify-write cycles to `ctx`. | Intermittent data corruption, inconsistent state depending on race conditions. | Isolate parallel step writes to unique namespaced keys (`f"result_{ev.query_id}"`), or aggregate through `ctx.collect_events()` rather than writing directly to `Context`. |
| **Token Budget Exhaustion** | Re-prompting steps append whole historical dialogues and prior failed outputs on every correction loop. | Context window overflow (`context_length_exceeded` error from LLM provider). | Run context compaction/summarization step before re-routing into verification, retaining only the latest critique and operational payload. |
| **Uncaught Event Dropping** | Step emits an event type for which no `@step` method in the workflow registers an input subscription. | Execution halts abruptly with no terminal output; `workflow.run()` hangs indefinitely. | Set `verbose=True` during testing. Add a catch-all safety validator during CI/CD test phases that reflects across all class methods to verify subscription connectivity. |

---

## 6. Enterprise Configuration Template

Store this configuration contract to enforce consistent production deployments across services running the workflow engine:

```yaml
# config/research_workflow_production.yaml
workflow:
  name: "EnterpriseResearchWorkflow"
  version: "1.4.0"
  timeout_seconds: 120.0
  max_concurrency: 16
  recursion_limit: 25

resilience:
  max_validation_attempts: 3
  retry_backoff_base_seconds: 1.5
  retry_jitter: true
  circuit_breaker:
    failure_threshold: 5
    recovery_time_seconds: 30.0

llm:
  provider: "openai"
  model: "gpt-4o"
  temperature: 0.05
  request_timeout_seconds: 30.0
  max_retries: 3

retrieval:
  top_k_per_subquery: 4
  hybrid_alpha: 0.7
  rerank_top_n: 3
  similarity_cutoff: 0.78

observability:
  log_level: "INFO"
  capture_intermediate_events: true
  trace_provider: "opentelemetry"
  redact_pii: true

---
title: Beyond DAGs: Building Event-Driven Agentic Workflows with LlamaIndex
published: true
tags: ai, python, machinelearning, dataengineering
---

Most teams start their agentic AI journey with simple linear chains or static Directed Acyclic Graph (DAG) engines. In controlled prototypes, this works fine. But once you move into enterprise production with nondeterministic tool calls, multi-turn reasoning, and complex document parsing, static execution graphs fall apart.

DAG-based pipelines assume deterministic execution topologies. They treat intermediate state as an afterthought, fail miserably at handling cyclic error recovery, and make dynamic branching or human-in-the-loop (HITL) checkpoints unnecessarily rigid. When a single retrieval fails or hallucination triggers a rejection, restarting an entire pipeline wastes tokens, introduces latency, and blows past API rate limits.

To build resilient AI agents, we need to shift from rigid pipelines to **asynchronous, event-driven state machines**.

---

### ⚡ The Event-Driven Shift in LlamaIndex Workflows

LlamaIndex Workflows replaces static execution graphs with decoupled steps that communicate across an event bus. Instead of passing tight object references from function to function, steps subscribe to specific event types and emit new events when work completes.

```
┌──────────────┐     StartEvent      ┌──────────────────┐
│  StartEvent  ├────────────────────►│  DecomposeStep   │
└──────────────┘                     └────────┬─────────┘
                                              │ emits QueryPlanEvent
                         ┌────────────────────┴────────────────────┐
                         ▼ Fan-Out (Parallel Workers)             ▼
               ┌───────────────────┐                     ┌───────────────────┐
               │  SubQuery Worker  │                     │  SubQuery Worker  │
               └─────────┬─────────┘                     └─────────┬─────────┘
                         │ emits SubQueryResultEvent               │
                         └────────────────────┬────────────────────┘
                                              ▼ Fan-In (Collect & Synthesize)
                                     ┌──────────────────┐
                                     │  SynthesizeStep  │
                                     └──────────────────┘
```

This architecture isolates failure domains, unlocks native parallelization (fan-out/fan-in), and makes cyclic validation straightforward.

---

### 🛠️ Pattern 1: Strongly-Typed Event Definitions

Rather than passing generic dictionary payloads between pipeline stages, define distinct schemas using LlamaIndex's event primitives. This ensures step contracts are clear and validated at runtime.

```python
from llama_index.core.workflow import Event
from typing import List

class QueryPlanEvent(Event):
    """Emitted when user prompt is decomposed into sub-tasks."""
    tasks: List[str]

class DocumentRetrievedEvent(Event):
    """Emitted by concurrent retrieval workers."""
    task: str
    content: str

class ValidationFailedEvent(Event):
    """Emitted when synthesized response fails citation verification."""
    reason: str
    retry_count: int
```

---

### 🛠️ Pattern 2: Parallel Fan-Out and Fan-In Dispatch

When handling complex comparative queries, an agent shouldn't query sequential vector stores one by one. By leveraging event broadcasting, a single planning step can spawn multiple retrieval events that execute asynchronously, followed by an aggregation step that collects all results before finalizing.

```python
from llama_index.core.workflow import (
    Workflow,
    Context,
    StartEvent,
    StopEvent,
    step,
)

class ProductionRAGWorkflow(Workflow):
    @step
    async def plan_queries(self, ctx: Context, ev: StartEvent) -> QueryPlanEvent:
        # Decompose the incoming query into discrete search queries
        queries = ["infra setup", "compliance policies", "pricing tiers"]
        await ctx.set("expected_results", len(queries))
        return QueryPlanEvent(tasks=queries)

    @step
    async def parallel_retrieve(self, ev: QueryPlanEvent) -> DocumentRetrievedEvent:
        # This step automatically triggers concurrently for each item in the list
        for query in ev.tasks:
            # Simulated retrieval call across vector indexes
            result = f"Results for: {query}"
            self.send_event(DocumentRetrievedEvent(task=query, content=result))

    @step
    async def aggregate_and_synthesize(
        self, ctx: Context, ev: DocumentRetrievedEvent
    ) -> StopEvent | None:
        # Fan-in pattern: Buffer results until all parallel queries finish
        results = ctx.collect_events(ev, [DocumentRetrievedEvent] * await ctx.get("expected_results"))
        if results is None:
            return None  # Wait for remaining events

        combined_context = "\n".join([r.content for r in results])
        # Pass combined context to synthesis model
        final_answer = f"Synthesized response based on: {len(results)} sources."
        return StopEvent(result=final_answer)
```

---

### 📌 Pattern 3: Cyclic Recovery and State Buffers

A critical requirement in enterprise automation is preventing hallucinated output from reaching the user. In an event-driven workflow, you can insert an evaluator step that emits a `ValidationFailedEvent` if source grounding fails, routing execution back into a search-expansion step rather than failing the run.

* **Isolate transient errors:** Only re-run the failed sub-query instead of re-fetching the entire context.
* **Enforce loop counters:** Store attempt counts in the workflow `Context` to prevent infinite reflection loops.
* **Emit observability checkpoints:** Log every emitted event into telemetry backends (like OpenTelemetry or Phoenix) for tracing.

---

### 🚀 Production Checklist for Agentic Workflows

1. **Replace static step calls with events:** Isolate logic so individual steps can be modified or unit-tested independently.
2. **Use bounded context buffers:** Prevent memory leaks in long-running sessions by scoping step memory to the execution lifespan.
3. **Handle timeouts per event:** Set timeouts on external tool calls rather than a blanket timeout on the complete workflow.

👉 If you're building enterprise-grade agentic architectures, explore the complete [Production LlamaIndex Workflows & Agentic Architecture Engine](https://pallavipanda.gumroad.com/l/llamaindex-agentic-workflows-engine) for ready-to-run starter templates, advanced cyclic patterns, and production blueprints.
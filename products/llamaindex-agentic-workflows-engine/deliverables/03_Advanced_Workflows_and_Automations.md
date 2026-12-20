# Module 3: Advanced Multi-Agent Collaboration, HITL & Corrective RAG

Production autonomous systems fail when they assume retrieval is always accurate, external tools are inherently safe, and microservices never crash midway through a task. This module delivers the architectural blueprints and complete, runnable implementations for three non-negotiable enterprise requirements:

1. **Human-in-the-Loop (HITL) Verification Gates** to suspend execution, checkpoint internal context, and safely await authorized external human intervention before high-blast-radius operations.
2. **Corrective RAG (CRAG) Loops with Self-Reflection** that evaluate document relevance dynamically, strip irrelevant tokens, and fall back to public/web search engines when internal vector indices miss the mark.
3. **State Persistence and Resilient Recovery** that guarantees a distributed workflow running across spot instances or Kubernetes pods can survive process termination, restart cleanly, and resume without repeating completed sub-tasks.

---

## 1. Enterprise Event-Driven Workflow Architecture

LlamaIndex Workflows operate on an event-driven, directed acyclic or cyclic graph (DAG/DCG) paradigm. Unlike rigid sequential chains, workflows transition between discrete execution states via strongly typed events (`Event`).

```
                              [StartEvent]
                                   │
                                   ▼
                         ┌───────────────────┐
                         │ Retrieve Documents│
                         └─────────┬─────────┘
                                   │ RetrievalEvent
                                   ▼
                         ┌───────────────────┐
                         │  Evaluate & Grade │◄────────────────┐
                         └─────────┬─────────┘                 │
                                   │                           │
                   ┌───────────────┴───────────────┐           │
        Score ≥ 0.7│                    Score < 0.7│           │ QueryRewriteEvent
                   ▼                               ▼           │
         ┌───────────────────┐           ┌───────────────────┐ │
         │   Synthesize      │           │ Fallback / Web    ├─┘
         │   Candidate       │           │ Retrieval Step    │
         └─────────┬─────────┘           └───────────────────┘
                   │
                   ▼ CandidateAnswerEvent
         ┌───────────────────┐
         │ Check Tool Policy │
         └─────────┬─────────┘
                   │
         ┌─────────┴─────────────────────┐
Risk High│                       Risk Low│
         ▼                               ▼
┌───────────────────┐          ┌───────────────────┐
│  Emit HITL Pause  │          │   Execute Final   │
│ (Await Human Auth)│          │   Tool Mutation   │
└────────┬──────────┘          └─────────┬─────────┘
         │ HumanApprovedEvent            │
         └───────────────┬───────────────┘
                         ▼
                    [StopEvent]
```

### Key Architectural Tenets
- **Decoupled Execution Steps**: Each `@step` function accepts one or more typed event classes and returns an event instance, a stream, or a terminal `StopEvent`.
- **Durable Shared State (`Context`)**: Workflows manage ephemeral and persistent execution memory through the typed `Context` container, decoupling agent memory from Python interpreter memory.
- **Dynamic Routing**: Branching logic is isolated to event returns; steps do not explicitly invoke downstream methods, allowing zero-friction insertion of observability, guardrails, and validation middleware.

---

## 2. Production Pattern 1: Human-in-the-Loop (HITL) Approval Gate

In mission-critical automation (e.g., database mutation, ERP syncs, external communications), an agent must halt execution, notify a reviewer, persist its state, and resume execution without reprocessing prior steps.

The following production implementation creates an interruptible workflow. It validates a generated action against a security policy, halts execution via `ctx.wait_for_event()`, and waits for an explicit `HumanApprovalEvent` before completing the mutation.

```python
"""
File: workflows/hitl_mutation_workflow.py
Description: Production HITL Approval Workflow with durable step waiting and context evaluation.
"""

from typing import Any, Dict, Optional
from pydantic import BaseModel, Field
from llama_index.core.workflow import (
    Workflow,
    Event,
    StartEvent,
    StopEvent,
    step,
    Context,
)
from llama_index.core.llms import ChatMessage, MessageRole
from llama_index.llms.openai import OpenAI


# ==========================================
# Event Definitions
# ==========================================

class ActionProposedEvent(Event):
    """Emitted when an agent generates an external tool action."""
    action_type: str
    target_resource: str
    payload: Dict[str, Any]
    risk_level: str


class HumanApprovalRequiredEvent(Event):
    """Emitted to notify the external system/user that an approval is pending."""
    action_id: str
    action_type: str
    target_resource: str
    payload: Dict[str, Any]
    risk_level: str


class HumanApprovalEvent(Event):
    """External input event injected by an API controller or webhook to resume execution."""
    action_id: str
    approved: bool
    reviewer_id: str
    rejection_reason: Optional[str] = None


class ExecutionCompleteEvent(Event):
    """Emitted when the authorized action is successfully applied."""
    result: Dict[str, Any]


# ==========================================
# Schema Models
# ==========================================

class ActionClassification(BaseModel):
    action_type: str = Field(description="The designated tool: SQL_UPDATE, EMAIL_SEND, or READ_ONLY")
    target_resource: str = Field(description="Target table, mailbox, or API endpoint")
    payload: Dict[str, Any] = Field(description="Parameters to pass to the tool")
    risk_level: str = Field(description="Risk assessment: LOW, MEDIUM, HIGH, CRITICAL")


# ==========================================
# Workflow Implementation
# ==========================================

class EnterpriseHITLWorkflow(Workflow):
    def __init__(
        self,
        llm: Optional[OpenAI] = None,
        timeout: Optional[float] = 3600.0,
        **kwargs: Any
    ) -> None:
        super().__init__(timeout=timeout, **kwargs)
        self.llm = llm or OpenAI(model="gpt-4o", temperature=0.0)

    @step
    async def analyze_and_plan(self, ctx: Context, ev: StartEvent) -> ActionProposedEvent:
        """
        Parses user intent and classifies risk level of the downstream tool action.
        """
        user_request = ev.get("user_request")
        if not user_request:
            raise ValueError("StartEvent requires 'user_request' field.")

        system_prompt = (
            "You are an enterprise orchestrator. Analyze the user request and determine "
            "the precise mutation tool required, its parameters, and the risk level.\n"
            "Risk Rules:\n"
            "- Any database record modification (UPDATE/DELETE/INSERT) is HIGH.\n"
            "- Any bulk communication is CRITICAL.\n"
            "- Read operations are LOW."
        )

        sllm = self.llm.as_structured_llm(ActionClassification)
        response = await sllm.achat(
            messages=[
                ChatMessage(role=MessageRole.SYSTEM, content=system_prompt),
                ChatMessage(role=MessageRole.USER, content=user_request),
            ]
        )
        
        parsed: ActionClassification = response.raw

        # Save operational state in Context
        await ctx.set("action_id", ev.get("action_id", "ACT-DEFAULT-001"))
        await ctx.set("original_request", user_request)

        return ActionProposedEvent(
            action_type=parsed.action_type,
            target_resource=parsed.target_resource,
            payload=parsed.payload,
            risk_level=parsed.risk_level,
        )

    @step
    async def route_by_risk(
        self, ctx: Context, ev: ActionProposedEvent
    ) -> HumanApprovalRequiredEvent | ExecutionCompleteEvent:
        """
        Evaluates risk. If HIGH or CRITICAL, halts and yields HumanApprovalRequiredEvent.
        Otherwise, executes directly.
        """
        action_id = await ctx.get("action_id")

        if ev.risk_level in ["HIGH", "CRITICAL"]:
            # Stash execution parameters for hydration upon human response
            await ctx.set("pending_payload", ev.payload)
            await ctx.set("pending_tool", ev.action_type)
            await ctx.set("pending_target", ev.target_resource)

            return HumanApprovalRequiredEvent(
                action_id=action_id,
                action_type=ev.action_type,
                target_resource=ev.target_resource,
                payload=ev.payload,
                risk_level=ev.risk_level,
            )

        # Bypass approval for LOW/MEDIUM risk
        result = await self._mock_execute_tool(ev.action_type, ev.target_resource, ev.payload)
        return ExecutionCompleteEvent(result=result)

    @step
    async def await_approval_and_execute(
        self, ctx: Context, ev: HumanApprovalRequiredEvent
    ) -> ExecutionCompleteEvent:
        """
        Suspends the step execution until HumanApprovalEvent is injected externally.
        """
        # Step will block here until an external call to workflow.send_event() supplies HumanApprovalEvent
        approval_event: HumanApprovalEvent = await ctx.wait_for_event(
            HumanApprovalEvent,
            requirements={"action_id": ev.action_id}
        )

        if not approval_event.approved:
            return ExecutionCompleteEvent(
                result={
                    "status": "REJECTED",
                    "action_id": ev.action_id,
                    "reviewer": approval_event.reviewer_id,
                    "reason": approval_event.rejection_reason or "No reason provided",
                }
            )

        tool = await ctx.get("pending_tool")
        target = await ctx.get("pending_target")
        payload = await ctx.get("pending_payload")

        result = await self._mock_execute_tool(tool, target, payload)
        result["authorized_by"] = approval_event.reviewer_id
        return ExecutionCompleteEvent(result=result)

    @step
    async def finalize(self, ctx: Context, ev: ExecutionCompleteEvent) -> StopEvent:
        """
        Terminal state handler returning system response.
        """
        return StopEvent(result=ev.result)

    async def _mock_execute_tool(
        self, action_type: str, target: str, payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Simulates external enterprise API/database execution."""
        return {
            "status": "SUCCESS",
            "executed_action": action_type,
            "target": target,
            "applied_changes": payload,
        }
```

### Complete Runtime Invocation Harness (FastAPI/Asynchronous Controller)

To consume this workflow in an API worker where humans approve tasks hours or days later:

```python
"""
File: run_hitl_server.py
Description: Asynchronous execution harness simulating an external webhook resume.
"""

import asyncio
from workflows.hitl_mutation_workflow import (
    EnterpriseHITLWorkflow,
    HumanApprovalRequiredEvent,
    HumanApprovalEvent,
)

async def main():
    wf = EnterpriseHITLWorkflow()

    # 1. Start execution in background task
    print("[1] Submitting high-risk database mutation task...")
    task = asyncio.create_task(
        wf.run(
            user_request="Update salary to $185,000 for employee ID EMP-9920",
            action_id="ACT-TRANS-8874"
        )
    )

    # Allow workflow to run up to the suspension gate
    await asyncio.sleep(2)

    # 2. Simulate webhook/operator inspecting the blocked task and approving it
    print("\n[2] Operator reviews action ACT-TRANS-8874. Sending approval event...")
    wf.send_event(
        HumanApprovalEvent(
            action_id="ACT-TRANS-8874",
            approved=True,
            reviewer_id="sec-compliance-auditor@enterprise.internal"
        )
    )

    # 3. Await final output
    final_output = await task
    print("\n[3] Final Execution Result Received:")
    print(final_output)

if __name__ == "__main__":
    asyncio.run(main())
```

---

## 3. Production Pattern 2: Corrective RAG (CRAG) with Self-Reflection

Standard RAG assumes the retrieval vector index always returns relevant context. When irrelevant or noisy documents enter the generation step, the LLM hallucinates or generates incorrect claims. Corrective RAG (CRAG) introduces:

1. **Relevance Grading**: An automated grading model rates retrieved chunks individually.
2. **Dynamic Knowledge Refinement**: Relevant segments are decomposed and stripped of noisy tokens.
3. **Query Transformation & Fallback Search**: If grading falls below threshold confidence ($< 0.60$), the query is rewritten and routed to an external retrieval engine (e.g., Tavily, DuckDuckGo, or broad search API).

```python
"""
File: workflows/crag_workflow.py
Description: Self-reflecting Corrective RAG workflow with fallback web search.
"""

from typing import Any, List, Optional
from pydantic import BaseModel, Field
from llama_index.core.workflow import (
    Workflow,
    Event,
    StartEvent,
    StopEvent,
    step,
    Context,
)
from llama_index.core.schema import NodeWithScore, TextNode
from llama_index.core.indices import VectorStoreIndex
from llama_index.core.llms import ChatMessage, MessageRole
from llama_index.llms.openai import OpenAI
from llama_index.tools.tavily_research.base import TavilyToolSpec


# ==========================================
# Event Definitions
# ==========================================

class RetrievalCompletedEvent(Event):
    nodes: List[NodeWithScore]


class GradingCompletedEvent(Event):
    relevant_nodes: List[NodeWithScore]
    needs_fallback: bool


class FallbackSearchCompletedEvent(Event):
    fallback_nodes: List[NodeWithScore]


# ==========================================
# Structured Validation Schemas
# ==========================================

class DocumentGrade(BaseModel):
    is_relevant: bool = Field(
        description="True if document contains semantic information answering the query, False otherwise."
    )
    confidence_score: float = Field(
        description="Float between 0.0 and 1.0 indicating relevance confidence."
    )
    rationale: str = Field(
        description="One sentence technical rationale for the grading decision."
    )


class QueryTransform(BaseModel):
    optimized_query: str = Field(
        description="The rephrased query optimized for public web search."
    )


# ==========================================
# CRAG Workflow Implementation
# ==========================================

class CorrectiveRAGWorkflow(Workflow):
    def __init__(
        self,
        index: VectorStoreIndex,
        tavily_api_key: Optional[str] = None,
        llm: Optional[OpenAI] = None,
        confidence_threshold: float = 0.65,
        **kwargs: Any
    ) -> None:
        super().__init__(**kwargs)
        self.index = index
        self.retriever = index.as_retriever(similarity_top_k=4)
        self.llm = llm or OpenAI(model="gpt-4o", temperature=0.0)
        self.confidence_threshold = confidence_threshold
        self.tavily_spec = TavilyToolSpec(api_key=tavily_api_key) if tavily_api_key else None

    @step
    async def retrieve_internal(self, ctx: Context, ev: StartEvent) -> RetrievalCompletedEvent:
        """Step 1: Retrieve candidate nodes from internal vector store."""
        query = ev.get("query")
        if not query:
            raise ValueError("Query string missing in StartEvent.")

        await ctx.set("query", query)
        nodes = await self.retriever.aretrieve(query)
        return RetrievalCompletedEvent(nodes=nodes)

    @step
    async def grade_retrieval(
        self, ctx: Context, ev: RetrievalCompletedEvent
    ) -> GradingCompletedEvent | StopEvent:
        """
        Step 2: Self-reflect and score relevance of each candidate context node.
        """
        query = await ctx.get("query")
        grading_llm = self.llm.as_structured_llm(DocumentGrade)
        
        system_prompt = (
            "You are a strict technical document grader. Assess if the provided document chunk "
            "contains exact, factual information relevant to answering the user's query.\n"
            "Score confidence from 0.0 (entirely useless) to 1.0 (perfect context match)."
        )

        relevant_nodes: List[NodeWithScore] = []
        
        for node in ev.nodes:
            user_eval_prompt = f"Document Chunk:\n{node.node.get_content()}\n\nQuery: {query}"
            response = await grading_llm.achat(
                messages=[
                    ChatMessage(role=MessageRole.SYSTEM, content=system_prompt),
                    ChatMessage(role=MessageRole.USER, content=user_eval_prompt),
                ]
            )
            grade: DocumentGrade = response.raw

            # Strip noisy chunks and keep high-confidence context
            if grade.is_relevant and grade.confidence_score >= self.confidence_threshold:
                relevant_nodes.append(node)

        # Determine if internal index context is sufficient
        needs_fallback = len(relevant_nodes) < 2

        return GradingCompletedEvent(
            relevant_nodes=relevant_nodes,
            needs_fallback=needs_fallback
        )

    @step
    async def execute_fallback_search(
        self, ctx: Context, ev: GradingCompletedEvent
    ) -> FallbackSearchCompletedEvent | StopEvent:
        """
        Step 3 (Conditional): If relevance is poor, optimize the query and search Tavily.
        """
        if not ev.needs_fallback:
            # Context sufficient, bypass search
            await ctx.set("final_context", ev.relevant_nodes)
            return FallbackSearchCompletedEvent(fallback_nodes=[])

        query = await ctx.get("query")
        
        # Query Transformation
        transformer_llm = self.llm.as_structured_llm(QueryTransform)
        system_prompt = (
            "You are an expert search strategist. Given the original query that failed "
            "to find sufficient context in corporate storage, output an optimized search string "
            "suitable for a web engine."
        )
        
        transform_res = await transformer_llm.achat(
            messages=[
                ChatMessage(role=MessageRole.SYSTEM, content=system_prompt),
                ChatMessage(role=MessageRole.USER, content=f"User Query: {query}"),
            ]
        )
        rewritten_query = transform_res.raw.optimized_query
        await ctx.set("rewritten_query", rewritten_query)

        # Web Search Execution
        fallback_nodes: List[NodeWithScore] = []
        if self.tavily_spec:
            search_results = self.tavily_spec.tavily_search(
                query=rewritten_query,
                max_results=3
            )
            for res in search_results:
                node = NodeWithScore(
                    node=TextNode(text=f"[Web Source: {res.url}] {res.text}"),
                    score=0.85
                )
                fallback_nodes.append(node)
        else:
            # Fallback stub if API key is not configured
            fallback_nodes.append(
                NodeWithScore(
                    node=TextNode(text="[Web Stub] No fallback API key supplied. Searching corporate cache."),
                    score=0.5
                )
            )

        # Combine any remaining verified internal nodes with web nodes
        combined_context = ev.relevant_nodes + fallback_nodes
        await ctx.set("final_context", combined_context)

        return FallbackSearchCompletedEvent(fallback_nodes=fallback_nodes)

    @step
    async def synthesize(
        self, ctx: Context, ev: FallbackSearchCompletedEvent
    ) -> StopEvent:
        """
        Step 4: Generate the synthesized answer using filtered context and provenance.
        """
        query = await ctx.get("query")
        final_context: List[NodeWithScore] = await ctx.get("final_context")

        if not final_context:
            return StopEvent(result="I am unable to resolve the query. No verified context was identified.")

        formatted_context = "\n\n---\n\n".join(
            [n.node.get_content() for n in final_context]
        )

        synthesis_prompt = (
            f"You are a factual synthesis engine. Answer the question relying EXCLUSIVELY on the "
            f"provided context chunks. If the answer cannot be deduced, explicitly state so.\n\n"
            f"Context:\n{formatted_context}\n\n"
            f"Question: {query}\n"
            f"Answer:"
        )

        response = await self.llm.acomplete(synthesis_prompt)
        
        return StopEvent(
            result={
                "answer": response.text,
                "context_used_count": len(final_context),
                "used_fallback": len(ev.fallback_nodes) > 0,
            }
        )
```

---

## 4. Production Pattern 3: Hierarchical Multi-Document Router & Summarizer

When queries target thousands of pages across heterogeneous document silos (e.g., balance sheets, legal contracts, tech docs), passing all chunks directly to a synthesis model exhausts context windows and degrades quality. 

The **Hierarchical Map-Reduce Workflow** routes inputs to domain-specific child summaries, executes parallel map extraction across discrete document trees, and aggregates the results in an executive reduce step.

```python
"""
File: workflows/hierarchical_summarizer.py
Description: Parallel map-reduce multi-document synthesis workflow.
"""

import asyncio
from typing import Any, List, Dict
from llama_index.core.workflow import (
    Workflow,
    Event,
    StartEvent,
    StopEvent,
    step,
    Context,
)
from llama_index.core.llms import OpenAI


class DocumentBatchReadyEvent(Event):
    doc_id: str
    chunks: List[str]


class MapSummaryGeneratedEvent(Event):
    doc_id: str
    partial_summary: str


class ReduceProcessingEvent(Event):
    all_summaries: List[str]


class HierarchicalSummarizationWorkflow(Workflow):
    def __init__(
        self,
        llm: Optional[OpenAI] = None,
        max_parallel_workers: int = 5,
        **kwargs: Any
    ) -> None:
        super().__init__(**kwargs)
        self.llm = llm or OpenAI(model="gpt-4o-mini", temperature=0.0)
        self.semaphore = asyncio.Semaphore(max_parallel_workers)

    @step
    async def partition_corpus(
        self, ctx: Context, ev: StartEvent
    ) -> DocumentBatchReadyEvent:
        """
        Accepts heterogeneous document map and fans out partitioned events per document.
        Input format expected: ev.docs = {"doc_1": ["p1...", "p2..."], "doc_2": ["p1..."]}
        """
        docs: Dict[str, List[str]] = ev.get("docs")
        query: str = ev.get("query", "Comprehensive analytical overview")
        
        if not docs:
            raise ValueError("No docs provided in StartEvent.")

        await ctx.set("analysis_query", query)
        await ctx.set("expected_docs_count", len(docs))
        await ctx.set("accumulated_summaries", [])

        # Fan-out: Fire one event per document partition
        for doc_id, chunks in docs.items():
            ctx.send_event(DocumentBatchReadyEvent(doc_id=doc_id, chunks=chunks))

        return None

    @step
    async def map_document_summaries(
        self, ctx: Context, ev: DocumentBatchReadyEvent
    ) -> MapSummaryGeneratedEvent:
        """
        Worker map step: Runs parallel extraction on discrete documents using concurrency limits.
        """
        query = await ctx.get("analysis_query")
        combined_text = "\n".join(ev.chunks)

        prompt = (
            f"Document Source: {ev.doc_id}\n"
            f"Extraction Target: {query}\n"
            f"Extract all relevant technical, quantitative, and factual statements from the document "
            f"pertinent to the Target. Be concise and eliminate noise:\n\n"
            f"{combined_text[:12000]}"
        )

        async with self.semaphore:
            response = await self.llm.acomplete(prompt)

        return MapSummaryGeneratedEvent(
            doc_id=ev.doc_id,
            partial_summary=f"[{ev.doc_id} Insights]\n{response.text}"
        )

    @step
    async def collect_and_reduce(
        self, ctx: Context, ev: MapSummaryGeneratedEvent
    ) -> ReduceProcessingEvent | None:
        """
        State barrier: Collects and buffers parallel summaries until all documents are processed.
        """
        expected_count = await ctx.get("expected_docs_count")
        
        # Safe mutable list update using context
        async with ctx.lock("accumulator"):
            summaries: List[str] = await ctx.get("accumulated_summaries")
            summaries.append(ev.partial_summary)
            await ctx.set("accumulated_summaries", summaries)
            current_count = len(summaries)

        if current_count == expected_count:
            return ReduceProcessingEvent(all_summaries=summaries)

        # Barrier not yet cleared; wait for sibling map executions
        return None

    @step
    async def finalize_executive_reduction(
        self, ctx: Context, ev: ReduceProcessingEvent
    ) -> StopEvent:
        """
        Final reduce step: Combines document-level extractions into a final synthesis.
        """
        query = await ctx.get("analysis_query")
        intermediate_reports = "\n\n".join(ev.all_summaries)

        reduce_prompt = (
            f"You are the Lead Enterprise Analyst.\n"
            f"Strategic Query: {query}\n"
            f"Below are summaries extracted independently from disparate document stores:\n\n"
            f"{intermediate_reports}\n\n"
            f"Synthesize these partial inputs into a coherent, executive-level technical brief. "
            f"Resolve contradictions across documents, highlight dependencies, and structure using "
            f"Markdown headings."
        )

        executive_response = await self.llm.acomplete(reduce_prompt)
        
        return StopEvent(
            result={
                "executive_summary": executive_response.text,
                "sources_aggregated": len(ev.all_summaries),
            }
        )
```

---

## 5. Enterprise Durability: State Persistence Across Service Restarts

Running agent workflows on modern cloud infrastructure (AWS ECS, Kubernetes, EKS) requires surviving pod preemption, container eviction, and rolling deployments. An in-memory workflow loses state upon restart; durable persistence requires:

1. **State Snapshotting**: Serializing the `Context` data and pending step payloads to disk or Redis after every successful step.
2. **Deterministic Session Keys**: Namespacing checkpoints with a stable execution key (e.g., `tenant:tenant_id:wf:wf_uuid`).
3. **Hydration Engine**: Reloading state when recovering a halted or interrupted workflow.

### Durable Redis State Store Implementation

```python
"""
File: infrastructure/durable_redis_store.py
Description: Production Redis snapshotting backend for LlamaIndex Workflow Contexts.
"""

import json
from typing import Any, Dict, Optional
import redis.asyncio as redis


class RedisWorkflowSerializer:
    """
    Serializes and persists workflow context state dictionaries to Redis.
    Handles nested Pydantic structures and JSON strings.
    """
    def __init__(
        self,
        redis_url: str = "redis://localhost:6379/0",
        ttl_seconds: int = 86400  # 24-hour expiration
    ) -> None:
        self.redis_client = redis.from_url(redis_url, decode_responses=True)
        self.ttl = ttl_seconds

    def _build_key(self, workflow_id: str) -> str:
        return f"wf_state:{workflow_id}"

    async def save_checkpoint(self, workflow_id: str, context_state: Dict[str, Any]) -> None:
        """Saves current workflow state snapshot."""
        serialized = json.dumps(context_state, default=str)
        key = self._build_key(workflow_id)
        
        async with self.redis_client.pipeline(transaction=True) as pipe:
            pipe.set(key, serialized)
            pipe.expire(key, self.ttl)
            await pipe.execute()

    async def load_checkpoint(self, workflow_id: str) -> Optional[Dict[str, Any]]:
        """Loads state snapshot to resume execution."""
        key = self._build_key(workflow_id)
        raw_data = await self.redis_client.get(key)
        if not raw_data:
            return None
        return json.loads(raw_data)

    async def clear_checkpoint(self, workflow_id: str) -> None:
        """Deletes checkpoint after terminal StopEvent execution."""
        key = self._build_key(workflow_id)
        await self.redis_client.delete(key)
```

### Checkpointed Workflow Pattern

The following wrapper ensures the workflow writes to Redis after every step and restores context on restart:

```python
"""
File: workflows/persistent_base_workflow.py
Description: Extensible workflow engine featuring transparent state checkpointing.
"""

from typing import Any, Dict
from llama_index.core.workflow import Workflow, Context, StartEvent, StopEvent
from infrastructure.durable_redis_store import RedisWorkflowSerializer


class DurableWorkflowEngine:
    def __init__(
        self,
        workflow_instance: Workflow,
        serializer: RedisWorkflowSerializer
    ) -> None:
        self.wf = workflow_instance
        self.serializer = serializer

    async def run_with_recovery(
        self, workflow_id: str, start_inputs: Dict[str, Any]
    ) -> Any:
        """
        Executes the workflow, re-hydrating context if a prior failure or pause occurred.
        """
        persisted_state = await self.serializer.load

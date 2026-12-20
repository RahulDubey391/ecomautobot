# Module 2: Production Workflow Templates, Event Schemas & Tool Definitions

This module provides copy-pasteable, battle-tested components for building resilient, event-driven workflows with LlamaIndex. Every template, schema, tool wrapper, and system prompt in this guide is designed for enterprise production: strict schema validation, deterministic retry cycles, multi-provider compatibility (OpenAI, Anthropic, vLLM/Ollama), and zero reliance on deprecated abstractions.

---

## 1. Core Event Schema Library

LlamaIndex Workflows communicate via typed events. In production systems, raw dictionaries and loosely typed payloads introduce downstream failures. Below is the standardized enterprise event contract library built on top of Pydantic v2 and LlamaIndex's event framework.

```python
"""
file: event_schemas.py
Production Event Contract Library for LlamaIndex Workflows.
"""

from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field
from llama_index.core.workflow import Event


# --- Routing & Execution Events ---

class RouteDecisionEvent(Event):
    """Fired by an intent router to dictate workflow branching."""
    target_engine: str = Field(..., description="Target engine: 'rag', 'direct_llm', 'sql', 'human_escalation'")
    confidence_score: float = Field(..., ge=0.0, le=1.0, description="Routing certainty")
    reasoning: str = Field(..., description="Explanation for routing path")
    extracted_parameters: Dict[str, Any] = Field(default_factory=dict, description="Parsed route entities")


class ToolExecutionRequestEvent(Event):
    """Dispatched to invoke an external tool or API integration."""
    tool_name: str = Field(..., description="Registered unique tool identifier")
    call_id: str = Field(..., description="Unique tool call execution ID")
    tool_kwargs: Dict[str, Any] = Field(default_factory=dict, description="Validated kwargs for execution")


class ToolExecutionResultEvent(Event):
    """Result emitted after a tool completes execution."""
    call_id: str = Field(..., description="Matching execution ID")
    tool_name: str = Field(..., description="Registered unique tool identifier")
    output: Any = Field(..., description="Raw output from tool execution")
    is_error: bool = Field(default=False, description="Flag indicating if tool execution threw an exception")
    error_message: Optional[str] = Field(default=None, description="Exception traceback or error details")


# --- Validation & Self-Correction Events ---

class ValidationFailedEvent(Event):
    """Emitted when output fails semantic, structural, or business-logic validation."""
    original_output: str = Field(..., description="LLM output that failed validation")
    target_schema_name: str = Field(..., description="Target Pydantic model name")
    validation_errors: List[str] = Field(..., description="List of Pydantic or rule-based error messages")
    attempt_count: int = Field(..., ge=1, description="Current attempt number")


class SelfCorrectionRequestEvent(Event):
    """Dispatched back to the generation step to trigger schema repair."""
    invalid_response: str = Field(..., description="Previous invalid output")
    error_context: str = Field(..., description="Error feedback to steer LLM correction")
    attempt: int = Field(..., ge=1, description="Incremented retry counter")


# --- Human-in-the-Loop & Audit Events ---

class HumanReviewRequiredEvent(Event):
    """Halted state event when a confidence threshold is breached or high-risk action detected."""
    action_type: str = Field(..., description="High-risk action identifier, e.g., 'database_mutation'")
    pending_payload: Dict[str, Any] = Field(..., description="Payload awaiting human review")
    rationale: str = Field(..., description="Trigger reason for human escalation")
    audit_id: str = Field(..., description="Unique idempotency and audit tracking ID")
```

---

## 2. Production Workflow 1: Self-Correcting Reflection Agent

This workflow implements an iterative loop: Generation $\rightarrow$ Tool/Output Validation $\rightarrow$ Reflection/Correction $\rightarrow$ Final Output. If the generated output violates strict structural or business requirements, the workflow loops back up to `max_retries` times, passing precise validation errors back to the model context.

```python
"""
file: self_correcting_workflow.py
Self-Correcting Structured Extraction & Tool Execution Agent.
"""

import json
from typing import Any, Dict, Type
from pydantic import BaseModel, Field, ValidationError

from llama_index.core.workflow import (
    Workflow,
    step,
    Context,
    StartEvent,
    StopEvent
)
from llama_index.core.llms import LLM, ChatMessage, MessageRole
from llama_index.llms.openai import OpenAI

from event_schemas import (
    ValidationFailedEvent,
    SelfCorrectionRequestEvent
)


class InvoiceExtractionSchema(BaseModel):
    vendor_name: str = Field(..., description="Name of the vendor providing goods/services")
    invoice_number: str = Field(..., description="Unique alphanumeric identifier for the invoice")
    invoice_date: str = Field(..., description="Date formatted as YYYY-MM-DD")
    total_amount: float = Field(..., gt=0.0, description="Total balance due")
    tax_amount: float = Field(default=0.0, ge=0.0, description="Total tax applied")
    line_item_count: int = Field(..., ge=1, description="Total count of line items")


class SelfCorrectingExtractionWorkflow(Workflow):
    """
    Workflow that enforces strict schema compliance through a deterministic
    reflection loop without crashing on malformed LLM outputs.
    """

    def __init__(
        self,
        llm: LLM,
        target_schema: Type[BaseModel] = InvoiceExtractionSchema,
        max_retries: int = 3,
        timeout: float = 60.0
    ):
        super().__init__(timeout=timeout)
        self.llm = llm
        self.target_schema = target_schema
        self.max_retries = max_retries

    @step
    async def extract_initial_payload(self, ctx: Context, ev: StartEvent) -> ValidationFailedEvent | StopEvent:
        """Initial attempt to extract schema from raw unstructured text."""
        raw_text: str = ev.get("raw_text")
        if not raw_text:
            return StopEvent(result={"error": "Missing 'raw_text' in StartEvent."})

        # Save initial context state
        await ctx.set("raw_text", raw_text)
        await ctx.set("schema_json", json.dumps(self.target_schema.model_json_schema(), indent=2))

        system_prompt = (
            "You are a strict data extraction engine. Extract information matching "
            "the provided JSON schema exactly. Return ONLY valid JSON with no markdown wrapping.\n"
            f"Schema:\n{await ctx.get('schema_json')}"
        )

        messages = [
            ChatMessage(role=MessageRole.SYSTEM, content=system_prompt),
            ChatMessage(role=MessageRole.USER, content=f"Document:\n{raw_text}")
        ]

        response = await self.llm.achat(messages)
        content = response.message.content.strip()

        # Clean potential markdown fences
        if content.startswith("```json"):
            content = content[7:-3].strip()
        elif content.startswith("```"):
            content = content[3:-3].strip()

        try:
            parsed = self.target_schema.model_validate_json(content)
            return StopEvent(result={"status": "success", "data": parsed.model_dump(), "attempts": 1})
        except (ValidationError, json.JSONDecodeError) as e:
            return ValidationFailedEvent(
                original_output=content,
                target_schema_name=self.target_schema.__name__,
                validation_errors=[str(e)],
                attempt_count=1
            )

    @step
    async def handle_validation_failure(
        self, ctx: Context, ev: ValidationFailedEvent
    ) -> SelfCorrectionRequestEvent | StopEvent:
        """Evaluates retry budget and constructs targeted correction context."""
        if ev.attempt_count >= self.max_retries:
            return StopEvent(
                result={
                    "status": "failed",
                    "error": "Exceeded maximum schema retry limit.",
                    "last_invalid_output": ev.original_output,
                    "validation_errors": ev.validation_errors,
                    "attempts": ev.attempt_count
                }
            )

        error_context = "\n".join(ev.validation_errors)
        return SelfCorrectionRequestEvent(
            invalid_response=ev.original_output,
            error_context=error_context,
            attempt=ev.attempt_count + 1
        )

    @step
    async def repair_generation(
        self, ctx: Context, ev: SelfCorrectionRequestEvent
    ) -> ValidationFailedEvent | StopEvent:
        """Sends targeted error feedback to the LLM to patch the invalid response."""
        raw_text = await ctx.get("raw_text")
        schema_json = await ctx.get("schema_json")

        system_prompt = (
            "You are an automated output correction agent. Your previous output failed validation.\n"
            "Correct the output according to the validation errors. Return ONLY valid JSON."
        )

        prompt = (
            f"SCHEMA REQUIREMENT:\n{schema_json}\n\n"
            f"ORIGINAL DOCUMENT:\n{raw_text}\n\n"
            f"PREVIOUS FAILING GENERATION:\n{ev.invalid_response}\n\n"
            f"VALIDATION ERRORS DETECTED:\n{ev.error_context}\n\n"
            "Generate the corrected JSON:"
        )

        messages = [
            ChatMessage(role=MessageRole.SYSTEM, content=system_prompt),
            ChatMessage(role=MessageRole.USER, content=prompt)
        ]

        response = await self.llm.achat(messages)
        content = response.message.content.strip()

        if content.startswith("```json"):
            content = content[7:-3].strip()
        elif content.startswith("```"):
            content = content[3:-3].strip()

        try:
            parsed = self.target_schema.model_validate_json(content)
            return StopEvent(result={"status": "success", "data": parsed.model_dump(), "attempts": ev.attempt})
        except (ValidationError, json.JSONDecodeError) as e:
            return ValidationFailedEvent(
                original_output=content,
                target_schema_name=self.target_schema.__name__,
                validation_errors=[str(e)],
                attempt_count=ev.attempt
            )
```

---

## 3. Production Workflow 2: High-Throughput Branching Map-Reduce RAG

When processing large document payloads, sending all context in a single query window degrades reasoning accuracy (the "Lost in the Middle" problem) and exceeds throughput limits. This workflow dynamically maps sub-documents into parallel chunk-analysis steps, aggregates them into a reduction barrier, and produces a finalized synthesis.

```python
"""
file: map_reduce_rag_workflow.py
Parallel Map-Reduce Workflow with Barrier Synchronization.
"""

from typing import List, Dict, Any
from llama_index.core.workflow import (
    Workflow,
    step,
    Context,
    StartEvent,
    StopEvent,
    Event
)
from llama_index.core.llms import LLM, ChatMessage, MessageRole


class ChunkAnalysisEvent(Event):
    """Payload dispatched for parallel analysis."""
    chunk_id: int
    text_segment: str
    query: str


class ChunkSummaryEvent(Event):
    """Intermediate reduction result for a single chunk."""
    chunk_id: int
    insights: List[str]


class MapReduceWorkflow(Workflow):
    """
    Splits document segments into distributed execution events, collects them
    via contextual barrier synchronization, and emits a final cross-cutting synthesis.
    """

    def __init__(self, llm: LLM, timeout: float = 120.0):
        super().__init__(timeout=timeout)
        self.llm = llm

    @step
    async def distribute_chunks(self, ctx: Context, ev: StartEvent) -> ChunkAnalysisEvent:
        """Map step: Reads chunks and fans out multiple ChunkAnalysisEvents."""
        documents: List[str] = ev.get("documents", [])
        query: str = ev.get("query", "Summarize core findings.")

        if not documents:
            raise ValueError("StartEvent requires a non-empty 'documents' list.")

        # Set up barrier tracking
        await ctx.set("total_chunks", len(documents))
        await ctx.set("query", query)

        for idx, doc in enumerate(documents):
            # Dispatch parallel events for each segment
            ctx.send_event(ChunkAnalysisEvent(chunk_id=idx, text_segment=doc, query=query))

    @step
    async def analyze_chunk(self, ev: ChunkAnalysisEvent) -> ChunkSummaryEvent:
        """Worker step: Analyzes an individual chunk independently."""
        messages = [
            ChatMessage(
                role=MessageRole.SYSTEM,
                content="Extract explicit factual bullet points answering the query. Be concise."
            ),
            ChatMessage(
                role=MessageRole.USER,
                content=f"Query: {ev.query}\n\nDocument Segment:\n{ev.text_segment}"
            )
        ]

        response = await self.llm.achat(messages)
        raw_insights = [
            line.strip().lstrip("-").strip() 
            for line in response.message.content.split("\n") 
            if line.strip().startswith("-") or (len(line.strip()) > 5 and not line.startswith("#"))
        ]

        return ChunkSummaryEvent(chunk_id=ev.chunk_id, insights=raw_insights)

    @step
    async def reduce_results(self, ctx: Context, ev: ChunkSummaryEvent) -> StopEvent | None:
        """Reduce step: Synchronizes parallel returns and generates synthesized final output."""
        total_chunks = await ctx.get("total_chunks")
        
        # Pull or initialize results list
        collected_summaries = await ctx.get("collected_summaries", default=[])
        collected_summaries.append(ev)
        await ctx.set("collected_summaries", collected_summaries)

        # Check if the barrier has completed
        if len(collected_summaries) < total_chunks:
            return None  # Wait for remaining events to arrive at the barrier

        # Sort by original chunk ID to maintain causal sequence
        collected_summaries.sort(key=lambda x: x.chunk_id)
        
        all_insights: List[str] = []
        for summary in collected_summaries:
            all_insights.extend(summary.insights)

        query = await ctx.get("query")
        
        # Final synthesis call
        synthesis_prompt = (
            f"You are a principal analyst. Synthesize the following intermediate insights into "
            f"a cohesive, non-redundant briefing that answers the query.\n\n"
            f"Query: {query}\n\n"
            f"Extracted Insights:\n" + "\n".join(f"* {point}" for point in all_insights)
        )

        messages = [
            ChatMessage(role=MessageRole.SYSTEM, content="You synthesize fragmented notes into unified strategic memos."),
            ChatMessage(role=MessageRole.USER, content=synthesis_prompt)
        ]

        final_response = await self.llm.achat(messages)

        return StopEvent(
            result={
                "status": "completed",
                "total_chunks_processed": total_chunks,
                "raw_extracted_count": len(all_insights),
                "synthesis": final_response.message.content
            }
        )
```

---

## 4. Dynamic Tool Factory & Safe Execution Harness

Exposing raw external functions to LLMs without runtime validation, error boundary enforcement, and circuit breakers causes catastrophic workflow halts. The implementation below wraps standard Python functions into validated `FunctionTool` objects with strict error insulation and JSON serialization guards.

```python
"""
file: tool_factory.py
Dynamic Tool Factory with Runtime Circuit Breaking and Error Trapping.
"""

import inspect
import traceback
from typing import Callable, Any, Dict
from llama_index.core.tools import FunctionTool
from pydantic import ValidationError


class ToolExecutionException(Exception):
    """Custom exception raised when an internal tool execution fails."""
    pass


def create_safe_tool(
    fn: Callable[..., Any],
    name: Optional[str] = None,
    description: Optional[str] = None
) -> FunctionTool:
    """
    Factory function wrapping standard Callables into enterprise-safe FunctionTools.
    Catches all internal runtime exceptions and returns a structured error string,
    preventing the parent workflow context from failing ungracefully.
    """
    tool_name = name or fn.__name__
    tool_doc = description or fn.__doc__
    
    if not tool_doc:
        raise ValueError(f"Cannot register tool '{tool_name}' without a descriptive docstring.")

    async def safe_async_wrapper(**kwargs: Any) -> str:
        try:
            if inspect.iscoroutinefunction(fn):
                result = await fn(**kwargs)
            else:
                result = fn(**kwargs)
            return json.dumps({"status": "success", "result": result}, default=str)
        except ValidationError as ve:
            return json.dumps({
                "status": "validation_error",
                "tool": tool_name,
                "error": "Parameter validation failed.",
                "details": ve.errors()
            })
        except Exception as e:
            return json.dumps({
                "status": "execution_error",
                "tool": tool_name,
                "error": str(e),
                "traceback_tail": traceback.format_exc().splitlines()[-2:]
            })

    def safe_sync_wrapper(**kwargs: Any) -> str:
        try:
            if inspect.iscoroutinefunction(fn):
                raise ToolExecutionException("Cannot run async function synchronously inside sync tool context.")
            result = fn(**kwargs)
            return json.dumps({"status": "success", "result": result}, default=str)
        except ValidationError as ve:
            return json.dumps({
                "status": "validation_error",
                "tool": tool_name,
                "error": "Parameter validation failed.",
                "details": ve.errors()
            })
        except Exception as e:
            return json.dumps({
                "status": "execution_error",
                "tool": tool_name,
                "error": str(e),
                "traceback_tail": traceback.format_exc().splitlines()[-2:]
            })

    return FunctionTool.from_defaults(
        fn=safe_sync_wrapper if not inspect.iscoroutinefunction(fn) else None,
        async_fn=safe_async_wrapper if inspect.iscoroutinefunction(fn) else None,
        name=tool_name,
        description=tool_doc
    )


# --- Concrete Production Tool Implementations ---

def query_sql_database(query_string: str) -> Dict[str, Any]:
    """
    Executes a read-only SQL query against the enterprise customer schema.
    Args:
        query_string: Standard SQL SELECT statement.
    """
    forbidden_clauses = ["DROP", "DELETE", "UPDATE", "INSERT", "ALTER", "TRUNCATE"]
    if any(clause in query_string.upper() for clause in forbidden_clauses):
        raise ValueError("Mutating operations are not allowed on read-only queries.")
    
    # Mock database return for illustration
    return {
        "columns": ["customer_id", "status", "arr"],
        "rows": [
            [101, "ACTIVE", 45000.0],
            [102, "CHURN_RISK", 12500.0]
        ]
    }


async def fetch_realtime_metrics(metric_name: str, window_minutes: int = 60) -> Dict[str, Any]:
    """
    Fetches operational metrics from the enterprise telemetry backend.
    Args:
        metric_name: Target metric identifier (e.g., 'p99_latency', 'error_rate').
        window_minutes: Window size to aggregate in minutes. Minimum is 1, maximum is 1440.
    """
    if window_minutes < 1 or window_minutes > 1440:
        raise ValueError("window_minutes must be between 1 and 1440.")
    
    return {
        "metric": metric_name,
        "window": f"{window_minutes}m",
        "value": 0.042 if metric_name == "error_rate" else 142.5,
        "unit": "ratio" if metric_name == "error_rate" else "ms"
    }


# Standardized tool registry ready for workflow consumption
PRODUCTION_TOOLS = [
    create_safe_tool(query_sql_database),
    create_safe_tool(fetch_realtime_metrics)
]
```

---

## 5. Multi-Provider LLM Engine Initializer

Enterprise systems require model-agnostic backends. A production deployment must be able to switch between Anthropic (Claude 3.5 Sonnet), OpenAI (GPT-4o), and Local Endpoints (vLLM / Ollama via OpenAI-compatible interfaces) via configuration alone without modifying workflow classes.

```python
"""
file: provider_factory.py
Model-Agnostic LLM Provider Factory.
"""

import os
from enum import Enum
from typing import Optional
from llama_index.core.llms import LLM
from llama_index.llms.openai import OpenAI
from llama_index.llms.anthropic import Anthropic
from llama_index.llms.openai_like import OpenAILike


class LLMProvider(str, Enum):
    OPENAI = "openai"
    ANTHROPIC = "anthropic"
    VLLM_LOCAL = "vllm_local"
    OLLAMA = "ollama"


class ModelTier(str, Enum):
    SMART = "smart"
    FAST = "fast"


def get_production_llm(
    provider: LLMProvider,
    tier: ModelTier = ModelTier.SMART,
    temperature: float = 0.0,
    max_tokens: int = 4096,
    base_url: Optional[str] = None,
    api_key: Optional[str] = None
) -> LLM:
    """
    Constructs calibrated LLM client instances with deterministic defaults.
    """
    if provider == LLMProvider.OPENAI:
        model_name = "gpt-4o" if tier == ModelTier.SMART else "gpt-4o-mini"
        return OpenAI(
            model=model_name,
            temperature=temperature,
            max_tokens=max_tokens,
            api_key=api_key or os.getenv("OPENAI_API_KEY"),
            reuse_client=False
        )

    elif provider == LLMProvider.ANTHROPIC:
        model_name = "claude-3-5-sonnet-20241022" if tier == ModelTier.SMART else "claude-3-5-haiku-20241022"
        return Anthropic(
            model=model_name,
            temperature=temperature,
            max_tokens=max_tokens,
            api_key=api_key or os.getenv("ANTHROPIC_API_KEY")
        )

    elif provider == LLMProvider.VLLM_LOCAL:
        # Standard vLLM instances running OpenAI-compatible completions server
        model_name = "meta-llama/Llama-3.3-70B-Instruct" if tier == ModelTier.SMART else "meta-llama/Llama-3.1-8B-Instruct"
        endpoint = base_url or os.getenv("VLLM_ENDPOINT", "http://localhost:8000/v1")
        return OpenAILike(
            model=model_name,
            api_base=endpoint,
            api_key=api_key or "EMPTY",
            temperature=temperature,
            max_tokens=max_tokens,
            is_chat_model=True
        )

    elif provider == LLMProvider.OLLAMA:
        model_name = "llama3.3:latest" if tier == ModelTier.SMART else "llama3.1:8b"
        endpoint = base_url or os.getenv("OLLAMA_ENDPOINT", "http://localhost:11434/v1")
        return OpenAILike(
            model=model_name,
            api_base=endpoint,
            api_key="ollama",
            temperature=temperature,
            max_tokens=max_tokens,
            is_chat_model=True
        )

    else:
        raise ValueError(f"Unsupported provider specified: {provider}")
```

---

## 6. System Prompts & Guardrail Contracts

Use these hardened system prompts within your workflow steps. They eliminate conversational preamble, force raw valid formats, and maintain execution contracts.

### 6.1. Deterministic Intent Routing Prompt
Used in the initial workflow step to route inputs to the appropriate subsystem.

```markdown
You are the Deterministic Routing Core for an enterprise data orchestrator.
Analyze the inbound user request and assign it to exactly one operational domain.

Operational Domains:
1. "rag" - Questions requiring semantic search across internal technical documentation, customer policy, and internal runbooks.
2. "sql" - Analytical inquiries requiring aggregations, metrics, counts, lookups on structured databases, or user revenue figures.
3. "direct_llm" - General coding transformations, syntax fixes, summaries of provided context, or text editing.
4. "human_escalation" - High-impact execution requests, system-level deletion/mutation, security violations, or compliance queries.

Routing Rules:
- Return ONLY a raw JSON object matching the schema below.
- Do NOT include markdown codeblocks (no ```json, no ```).
- Calculate confidence based on semantic clarity (0.0 to 1.0).

Output Schema:
{
  "target_engine": "rag" | "sql" | "direct_llm" | "human_escalation",
  "confidence_score": float,
  "reasoning": "string (single concise sentence)",
  "extracted_parameters": {
    "key": "value"
  }
}
```

### 6.2. Schema Healing & Self-Correction Prompt
Used inside the validation recovery loop (`SelfCorrectionRequestEvent`).

```markdown
You are a Deterministic Schema Repair Agent. Your previous output failed to validate against the strict structural contract.

Input Received:
1. Target JSON Schema
2. Original Source Context
3. Prior Erroneous Output
4. Pydantic/Structural Validation Traceback

Instructions:
1. Cross-reference the validation errors with the target schema.
2. Fix all type mismatches, missing required keys, negative bounds, or JSON syntax errors.
3. Extract missing fields strictly from the source context. If missing entirely from context, apply correct schema fallback values (e.g., null, empty array, or default).
4. Emit ONLY valid, parseable JSON matching the exact schema definition.
5. NO prose, NO apologies, NO explanation.
```

---

## 7. Master Configuration Matrix

| Parameter | Recommended (OpenAI) | Recommended (Anthropic) | Recommended (vLLM Local) | Production Failure Mode / Impact |
| :--- | :--- | :--- | :--- | :--- |
| `temperature` | `0.0` | `0.0` | `0.01` (avoids div/zero) | Non-zero values cause schema non-determinism and validation loops. |
| `max_retries` | `3` | `3` | `5` | Setting too low causes pipeline failure; too high causes token exhaustion. |
| `timeout` | `60.0s` | `90.0s` | `120.0s` | Premature context drops during concurrent batch processing. |
| `max_tokens` | `4096` | `4096` | `4096` | Truncation corrupts closing JSON brackets, causing decode failures. |
| `concurrency_limit`| `50` | `40` | `GPU Memory Dependent` | Breaches upstream rate limits (HTTP 429) without circuit breakers. |

---

## 8. End-to-End Execution Recipe

Here is how to wire these components into a single, fully functioning run loop:

```python
"""
file: run_production_pipeline.py
Main Execution Harness.
"""

import asyncio
from provider_factory import get_production_llm, LLMProvider, ModelTier
from self_correcting_workflow import SelfCorrectingExtractionWorkflow, InvoiceExtractionSchema


async def main():
    # 1. Initialize production LLM backend
    llm = get_production_llm(
        provider=LLMProvider.OPENAI,
        tier=ModelTier.SMART,
        temperature=0.0
    )

    # 2. Instantiate Workflow with strict validation contracts
    workflow = SelfCorrectingExtractionWorkflow(
        llm=llm,
        target_schema=InvoiceExtractionSchema,
        max_retries=3,
        timeout=30.0
    )

    # 3. Simulate malformed/unstructured real-world document input
    unstructured_invoice_payload = """
    RECEIPT / INVOICE RECORD
    Vendor: Acme Global Logistics LLC
    Doc Ref: INV-2024-9981
    Timestamp: 2024-11-14
    
    Itemized Billing:
    1. Server rack integration and migration services - $12,450.00
    2. Redundant fiber interconnect configuration - $1,550.00
    
    Sales Tax Computed: $1,120.00
    Gross Sum Payable: Fourteen Thousand Dollars and Zero Cents ($15,120.00)
    Total Elements: 2
    """

    print("[*] Dispatching Workflow...")
    result = await workflow.run(raw_text=unstructured_invoice_payload)
    print("[*] Execution Finished!")
    print(f"Status: {result.get('status')}")
    print(f"Attempts Required: {result.get('attempts')}")
    print(f"Validated Payload:\n{result.get('data')}")


if __name__ == "__main__":
    asyncio.run(main())
```

---

## 9. Production Verification & Testing Checklist

Before deploying workflows to production environments, verify your implementation against this operational checklist:

- [ ] **Context Variable Sanitation**: Every step that reads from `ctx.get(var_name)` includes an explicit default or handles missing keys gracefully.
- [ ] **Barrier Synchronization**: All map-reduce workflows maintain a deterministic chunk counter via `await ctx.get("total_chunks")` to eliminate deadlocks.
- [ ] **Circuit Breakers on Tools**: All tools registered via `FunctionTool` are wrapped with error-trapping decorators (`create_safe_tool`), preventing raw exceptions from dropping the event bus.
- [ ] **Timeout Enforcement**: The base `Workflow(timeout=X.X)` parameter is explicitly tuned to accommodate maximum LLM

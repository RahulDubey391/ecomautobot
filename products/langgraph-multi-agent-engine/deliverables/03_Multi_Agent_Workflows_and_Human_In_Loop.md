# Module 3: Human-in-the-Loop Approvals, Time Travel & Real-World Blueprints

Human-in-the-Loop (HITL) architecture in LangGraph is not an afterthought implemented via UI blocking calls or polling databases; it is a native primitive of the state machine. When an agentic system modifies infrastructure, writes code to repositories, executes financial transactions, or contacts clients, non-deterministic language model behavior demands deterministic human oversight.

This module provides the complete architectural blueprint and production-grade code for building stateful, resumable, and auditable HITL multi-agent systems. You will implement active approval gates using LangGraph interrupts, manage long-term state persistence with PostgreSQL, and perform arbitrary historical rollbacks ("time travel") using state forks.

---

## 1. Architectural Foundations of HITL State Machines

### Interrupt Semantics: Dynamic vs. Static Interrupts

LangGraph provides two distinct mechanisms to halt graph execution for human intervention:

1. **Static Interrupts (`interrupt_before` and `interrupt_after`)**: Configured at graph compilation time. The graph halts deterministically before or after a designated node runs.
2. **Dynamic Interrupts (`langgraph.types.interrupt`)**: Invoked programmatically inside a node's execution logic based on runtime criteria (e.g., risk scoring, validation failure, API call costs exceeding thresholds).

```
[Agent Execution Node]
         │
         ▼
[Check Risk / Policy] ──── (Risk < Threshold) ────► [Automatic Execution]
         │
  (Risk >= Threshold)
         │
         ▼
 ╔═══════════════════════════════════════════╗
 ║ Dynamic interrupt({"payload": diff})     ║ <--- Execution Suspends
 ╚═══════════════════════════════════════════╝
         │
         │ (State Persisted to Postgres Checkpointer)
         │
  [Human Reviews Via Dashboard / CLI / Webhook]
         │
         ├─── Approved (with optional state modifications)
         └─── Rejected (with feedback routing)
         │
         ▼
 ╔═══════════════════════════════════════════╗
 ║ graph.invoke(Command(resume=payload))     ║ <--- Execution Resumes
 ╚═══════════════════════════════════════════╝
         │
         ▼
[Execute Tool / Commit Changes]
```

### The State Lifecycle Under Interruption

When an interrupt fires:
1. The node execution pauses immediately at the line of invocation.
2. The current state snapshot, channel values, next node pointers, and the value passed to `interrupt()` are serialized to the checkpointer under the current `thread_id`.
3. The execution engine exits cleanly, yielding control back to the caller (API route, CLI runner, or background worker).
4. No background threads, long-lived sockets, or in-memory worker states are kept alive. The process can safely terminate or reboot.
5. Resumption occurs by invoking the graph with a `Command(resume=...)` payload or updating the state via `graph.update_state()`.

---

## 2. Production Blueprint: The Research-to-Code Synthesis Team

The following end-to-end blueprint implements a multi-agent software engineering team composed of:
- **Lead Architect**: Translates requirements into an architectural specification.
- **Software Engineer**: Generates the implementation code and test suite.
- **Human Review Gate**: An interactive interrupt point where an engineer inspects the proposed implementation, modifies code directly, approves, or rejects with corrective guidance.
- **Deployment Runner**: Commits the approved artifacts.

### State Schema & System Prompts

```python
"""
State schema and system prompts for the Research-to-Code Synthesis Team.
Filename: state_and_prompts.py
"""

from typing import Annotated, List, Dict, Any, Optional, Literal
from typing_extensions import TypedDict
from pydantic import BaseModel, Field
import operator

# ============================================================================
# STATE DEFINITION
# ============================================================================

def merge_artifacts(current: Dict[str, str], update: Dict[str, str]) -> Dict[str, str]:
    """Merges newly created or modified file artifacts into the global workspace."""
    merged = current.copy()
    merged.update(update)
    return merged

def append_audit_log(current: List[str], update: List[str]) -> List[str]:
    """Maintains an immutable append-only audit trail."""
    return current + update

class SynthesisState(TypedDict):
    # Core tracking
    task_id: str
    feature_request: str
    iteration: int
    max_iterations: int
    
    # Generated Artifacts
    architecture_spec: str
    source_code: Annotated[Dict[str, str], merge_artifacts]
    test_suite: Annotated[Dict[str, str], merge_artifacts]
    
    # HITL Approvals and Feedback
    human_approved: bool
    human_feedback: Optional[str]
    audit_log: Annotated[List[str], append_audit_log]


# ============================================================================
# PRODUCTION PROMPTS
# ============================================================================

ARCHITECT_SYSTEM_PROMPT = """You are the Lead Systems Architect.
Your objective is to consume a high-level feature request and generate a bulletproof,
production-ready technical specification.

You must define:
1. System boundary and component responsibilities.
2. Data contracts, schemas, and error-handling requirements.
3. Edge cases, concurrency constraints, and performance bottlenecks.
4. Concrete file layout for the implementation.

Do NOT write full implementation code. Write concrete technical architecture specs."""

ENGINEER_SYSTEM_PROMPT = """You are the Principal Software Engineer.
Your objective is to implement production-grade Python code based strictly on the
provided Architectural Specification and prior feedback.

Strict Requirements:
1. Fully type-annotated code (Python 3.11+).
2. Comprehensive unit test coverage using pytest.
3. Defensive programming: explicit exception handling and zero implicit any-types.
4. Format your output strictly as a structured JSON object containing files.

Never write pseudo-code or use comments like '# Implementation goes here'.
Every function must be fully written, documented, and operational."""

ROUTER_SYSTEM_PROMPT = """You evaluate human feedback and determine whether the revision
requires an architectural update or direct code-level fixes."""
```

### Complete Multi-Agent Workflow Implementation

The implementation below demonstrates dynamic interrupt points, database checkpoint persistence via PostgreSQL, and cycle handling.

```python
"""
End-to-end Multi-Agent HITL pipeline with PostgreSQL Checkpointing.
Filename: hitl_pipeline.py
"""

import json
import os
from typing import Literal
from langchain_openai import ChatOpenAI
from langchain_core.messages import SystemMessage, HumanMessage
from langgraph.graph import StateGraph, START, END
from langgraph.types import interrupt, Command
from langgraph.checkpoint.postgres import PostgresSaver
from psycopg_pool import ConnectionPool

from state_and_prompts import (
    SynthesisState,
    ARCHITECT_SYSTEM_PROMPT,
    ENGINEER_SYSTEM_PROMPT,
)

# Initialize LLM models
llm = ChatOpenAI(
    model="gpt-4o",
    temperature=0.0,
    streaming=False
)

# ============================================================================
# NODE DEFINITIONS
# ============================================================================

def architect_node(state: SynthesisState) -> Command[Literal["software_engineer"]]:
    """Generates the architecture design specification."""
    current_iter = state.get("iteration", 0) + 1
    
    prompt = [
        SystemMessage(content=ARCHITECT_SYSTEM_PROMPT),
        HumanMessage(content=(
            f"Feature Request: {state['feature_request']}\n\n"
            f"Historical Feedback: {state.get('human_feedback', 'None')}"
        ))
    ]
    
    response = llm.invoke(prompt)
    spec = response.content
    
    return Command(
        update={
            "architecture_spec": spec,
            "iteration": current_iter,
            "audit_log": [f"Iteration {current_iter}: Architecture specification generated."]
        },
        goto="software_engineer"
    )


def engineer_node(state: SynthesisState) -> Command[Literal["human_review_gate"]]:
    """Generates source code and unit tests based on the architectural spec."""
    prompt = [
        SystemMessage(content=ENGINEER_SYSTEM_PROMPT),
        HumanMessage(content=(
            f"Specification:\n{state['architecture_spec']}\n\n"
            f"Human Feedback to Address:\n{state.get('human_feedback', 'None')}\n\n"
            f"Generate JSON with keys 'source_code' (dict of filename -> code) "
            f"and 'test_suite' (dict of filename -> code)."
        ))
    ]
    
    # Request structured output
    structured_llm = llm.bind(response_format={"type": "json_object"})
    response = structured_llm.invoke(prompt)
    
    parsed = json.loads(response.content)
    source_files = parsed.get("source_code", {})
    test_files = parsed.get("test_suite", {})
    
    return Command(
        update={
            "source_code": source_files,
            "test_suite": test_files,
            "audit_log": [
                f"Generated {len(source_files)} source files and {len(test_files)} test files."
            ]
        },
        goto="human_review_gate"
    )


def human_review_gate_node(state: SynthesisState) -> Command[Literal["deployment_node", "architect_node", "software_engineer"]]:
    """
    Suspends execution and exposes artifacts to human operator.
    Resumes based on human approval, manual edits, or actionable feedback.
    """
    # Payload surfaced to the human reviewer through the interrupt call
    review_request = {
        "task_id": state["task_id"],
        "iteration": state["iteration"],
        "source_code": state["source_code"],
        "test_suite": state["test_suite"],
        "message": "Verify implementation matches security and architecture criteria."
    }
    
    # Execution halts here. The response payload passed to Command(resume=...) is returned.
    human_response = interrupt(review_request)
    
    # Expected human_response schema:
    # {
    #     "action": "approve" | "reject" | "override",
    #     "feedback": str (optional),
    #     "code_overrides": dict (optional, maps filename -> edited_content)
    # }
    action = human_response.get("action")
    feedback = human_response.get("feedback", "")
    code_overrides = human_response.get("code_overrides", {})
    
    if action == "approve":
        return Command(
            update={
                "human_approved": True,
                "human_feedback": None,
                "audit_log": ["Human Reviewer: Approved for deployment."]
            },
            goto="deployment_node"
        )
        
    elif action == "override":
        # Human manually edited code artifacts directly in the UI/CLI
        return Command(
            update={
                "human_approved": True,
                "source_code": code_overrides,
                "audit_log": ["Human Reviewer: Injected manual overrides and approved."]
            },
            goto="deployment_node"
        )
        
    else: # action == "reject"
        if state["iteration"] >= state["max_iterations"]:
            return Command(
                update={
                    "human_approved": False,
                    "human_feedback": f"Aborted: Maximum iterations reached. Last feedback: {feedback}",
                    "audit_log": ["Pipeline terminated: Max iteration threshold hit during rejection."]
                },
                goto=END
            )
            
        # Determine routing based on feedback scope
        routing_target = "software_engineer"
        if "architecture" in feedback.lower() or "redesign" in feedback.lower():
            routing_target = "architect_node"
            
        return Command(
            update={
                "human_approved": False,
                "human_feedback": feedback,
                "audit_log": [f"Human Reviewer Rejected: '{feedback}'. Re-routing to {routing_target}."]
            },
            goto=routing_target
        )


def deployment_node(state: SynthesisState) -> Command[Literal["__end__"]]:
    """Simulates production deployment of generated code."""
    # Write files to target deployment directory
    output_dir = f"./deployments/{state['task_id']}"
    os.makedirs(output_dir, exist_ok=True)
    
    for filename, content in {**state["source_code"], **state["test_suite"]}.items():
        filepath = os.path.join(output_dir, filename)
        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        with open(filepath, "w", encoding="utf-8") as f:
            f.write(content)
            
    return Command(
        update={
            "audit_log": [f"Deployment successfully completed to directory: {output_dir}"]
        },
        goto=END
    )


# ============================================================================
# GRAPH COMPILATION WITH POSTGRES PERSISTENCE
# ============================================================================

def build_synthesis_graph(checkpointer: PostgresSaver):
    builder = StateGraph(SynthesisState)
    
    builder.add_node("architect_node", architect_node)
    builder.add_node("software_engineer", engineer_node)
    builder.add_node("human_review_gate", human_review_gate_node)
    builder.add_node("deployment_node", deployment_node)
    
    builder.add_edge(START, "architect_node")
    
    # Graph is compiled with persistent checkpointer to allow pausing & resuming
    return builder.compile(checkpointer=checkpointer)
```

---

## 3. End-to-End Execution, Interruption, and Resumption

Below is a complete execution script demonstrating how an external application orchestrates the graph: triggering the run, catching the interrupt, inspecting the output, and submitting human approval with runtime modifications.

```python
"""
Execution harness for running, pausing, and resuming the HITL pipeline.
Filename: run_pipeline.py
"""

import os
from psycopg_pool import ConnectionPool
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.types import Command
from hitl_pipeline import build_synthesis_graph

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/langgraph_db")

def main():
    # Setup PostgreSQL connection pool
    with ConnectionPool(conninfo=DATABASE_URL, max_size=10, kwargs={"autocommit": True}) as pool:
        checkpointer = PostgresSaver(pool)
        
        # Ensure checkpoint tables are created
        checkpointer.setup()
        
        graph = build_synthesis_graph(checkpointer)
        
        # Unique identifier representing this pipeline execution run
        thread_id = "feature-ticket-8924"
        config = {"configurable": {"thread_id": thread_id}}
        
        initial_input = {
            "task_id": "AUTH-01",
            "feature_request": "Implement an HMAC-SHA256 API signature verification middleware with replay protection.",
            "iteration": 0,
            "max_iterations": 3,
            "architecture_spec": "",
            "source_code": {},
            "test_suite": {},
            "human_approved": False,
            "human_feedback": None,
            "audit_log": ["Pipeline initialized."]
        }
        
        print("\n--- PHASE 1: STARTING EXECUTION UNTIL INTERRUPT ---")
        # The graph will run architect -> software_engineer -> human_review_gate
        # At human_review_gate, the dynamic interrupt() will pause execution.
        for event in graph.stream(initial_input, config, stream_mode="updates"):
            for node, payload in event.items():
                print(f"[Finished Step]: {node}")
        
        # Verify current state and check that the graph is indeed interrupted
        state_snapshot = graph.get_state(config)
        print(f"\nExecution Paused. Next scheduled nodes: {state_snapshot.next}")
        
        # Access the interrupt information exposed to the human
        pending_interrupts = state_snapshot.tasks[0].interrupts
        if pending_interrupts:
            interrupt_payload = pending_interrupts[0].value
            print("\n--- INTERRUPT PAYLOAD RECEIVED ---")
            print(f"Task ID: {interrupt_payload['task_id']}")
            print(f"Message: {interrupt_payload['message']}")
            print("Generated Source Files:")
            for fname in interrupt_payload["source_code"].keys():
                print(f"  - {fname}")
        
        print("\n--- PHASE 2: HUMAN REVIEWER INTERVENES ---")
        # Scenario: The reviewer notices an edge case missing in tests and rejects the first pass
        human_rejection = {
            "action": "reject",
            "feedback": "Add timestamp-based replay protection with a 5-minute sliding window.",
            "code_overrides": {}
        }
        
        print("Submitting rejection and feedback back into graph...")
        # Resume execution by passing Command(resume=...)
        for event in graph.stream(Command(resume=human_rejection), config, stream_mode="updates"):
            for node, payload in event.items():
                print(f"[Finished Step]: {node}")
                
        # The graph routed back to engineer_node, updated the code, and hit human_review_gate AGAIN.
        state_snapshot = graph.get_state(config)
        print(f"\nExecution Paused Again. Next node: {state_snapshot.next}")
        
        print("\n--- PHASE 3: FINAL HUMAN APPROVAL ---")
        # Reviewer checks the updated code and approves
        human_approval = {
            "action": "approve",
            "feedback": None,
            "code_overrides": {}
        }
        
        for event in graph.stream(Command(resume=human_approval), config, stream_mode="updates"):
            for node, payload in event.items():
                print(f"[Finished Step]: {node}")
                
        final_state = graph.get_state(config)
        print("\nPipeline Complete!")
        print(f"Approved: {final_state.values['human_approved']}")
        print(f"Audit Log History:")
        for log in final_state.values["audit_log"]:
            print(f"  > {log}")

if __name__ == "__main__":
    main()
```

---

## 4. State Forking and Time Travel (The Rollback Engine)

Time Travel in LangGraph is the ability to inspect the complete historical tree of state checkpoints, check out an arbitrary point in the past, update the state channels, and resume execution along an alternate branch.

### Understanding Checkpoint Identifiers

Every state update writes a new checkpoint record identified by a UUID-style `checkpoint_id`. 
The checkpointer maintains:
- `checkpoint_id`: Unique snapshot hash.
- `parent_checkpoint_id`: The direct ancestor snapshot hash.
- `thread_id`: The logical conversation/task stream.
- `channel_values`: The exact serialized state attributes.

### Time Travel Execution Pattern

```
Checkpoint 1 (Architect) ──► Checkpoint 2 (Engineer v1) ──► Checkpoint 3 (Gate - Rejected)
                                       │
                                       │ [FORK / ROLLBACK]
                                       ▼
                             Checkpoint 4 (Manual State Edit)
                                       │
                                       ▼
                             Checkpoint 5 (Deployment - Success)
```

The following script inspects historical checkpoints, selects a past checkpoint, edits the payload to fix a security flaw directly, and creates a fork that bypasses unnecessary LLM cycles.

```python
"""
Inspection, Rollback, and State Forking Harness.
Filename: time_travel_rollback.py
"""

import os
from psycopg_pool import ConnectionPool
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.types import Command
from hitl_pipeline import build_synthesis_graph

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/langgraph_db")

def time_travel_demo():
    with ConnectionPool(conninfo=DATABASE_URL, max_size=5, kwargs={"autocommit": True}) as pool:
        checkpointer = PostgresSaver(pool)
        graph = build_synthesis_graph(checkpointer)
        
        thread_id = "feature-ticket-8924"
        base_config = {"configurable": {"thread_id": thread_id}}
        
        print("\n=== HISTORICAL CHECKPOINT AUDIT ===")
        # Fetch the entire history in reverse chronological order
        history = list(graph.get_state_history(base_config))
        
        for idx, snapshot in enumerate(history):
            print(f"\nIndex: {idx}")
            print(f"  Checkpoint ID: {snapshot.config['configurable']['checkpoint_id']}")
            print(f"  Next Executable Node: {snapshot.next}")
            print(f"  Created At: {snapshot.created_at}")
            print(f"  Audit Entries: {len(snapshot.values.get('audit_log', []))}")
            if "source_code" in snapshot.values and snapshot.values["source_code"]:
                print(f"  Files present: {list(snapshot.values['source_code'].keys())}")

        # Target a specific checkpoint where the engineer finished work
        # Find the snapshot right before the human gate ran
        target_snapshot = None
        for snapshot in history:
            if snapshot.next == ("human_review_gate",):
                target_snapshot = snapshot
                break
                
        if not target_snapshot:
            raise RuntimeError("Target checkpoint for rollback not found.")

        target_checkpoint_id = target_snapshot.config["configurable"]["checkpoint_id"]
        print(f"\nTargeting Checkpoint for Fork: {target_checkpoint_id}")
        
        # Fork Configuration
        fork_config = {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_id": target_checkpoint_id
            }
        }
        
        # Extract existing code and apply a manual security patch
        current_source = target_snapshot.values["source_code"].copy()
        
        # Inject our security hotfix directly into the source file
        patch_file = "auth_middleware.py"
        if patch_file in current_source:
            current_source[patch_file] += "\n# SECURITY PATCH: Constant time comparison enforced.\n"
        else:
            current_source[patch_file] = "# SECURITY PATCH: Base HMAC file.\n"
            
        print("\nApplying state modification (Forking state tree)...")
        # update_state commits a new checkpoint rooted at 'target_checkpoint_id'
        forked_config = graph.update_state(
            fork_config,
            values={
                "source_code": current_source,
                "audit_log": [f"Rollback to {target_checkpoint_id}. Manually applied patch to {patch_file}."]
            },
            as_node="software_engineer" # Simulate that the patch came from the software_engineer
        )
        
        print(f"Fork created successfully!")
        print(f"New Fork Checkpoint ID: {forked_config['configurable']['checkpoint_id']}")
        
        # Verify the state at the new fork
        forked_state = graph.get_state(forked_config)
        print(f"Next node to run in this fork: {forked_state.next}")
        
        # Resume execution from the fork through the human review gate
        print("\nResuming execution along the new fork...")
        approval_command = Command(resume={
            "action": "approve",
            "feedback": "Manual security patch applied and validated.",
            "code_overrides": {}
        })
        
        for event in graph.stream(approval_command, forked_config, stream_mode="updates"):
            for node, payload in event.items():
                print(f"[Finished Step on Fork]: {node}")

        print("\nFork branch executed to completion.")

if __name__ == "__main__":
    time_travel_demo()
```

---

## 5. Enterprise Webhook & External System Integration

In real-world setups, human approval does not occur in an active terminal session. LangGraph workflows run asynchronously in background workers, and approvals originate from Slack buttons, Jira state changes, or internal admin dashboards.

### Production Interrupt Notification Pattern

```
[Agent Node: Human Review Gate] 
         │
         ▼
   (Fires interrupt)
         │
         ▼
[Postgres Checkpoint Saved]
         │
         ▼
[Event Bridge / Outbox Worker] ──► Dispatches Webhook to Slack / PagerDuty / Web UI
                                            │
                                            ▼
                               [Human Clicks "Approve" in UI]
                                            │
                                            ▼
                               [FastAPI Ingestion Endpoint]
                                            │
                                            ▼
                         [graph.invoke(Command(resume=...))]
```

### FastAPI Ingestion & Webhook Bridge Implementation

```python
"""
Production FastAPI Webhook endpoint to safely resume LangGraph workflows.
Filename: api_bridge.py
"""

from fastapi import FastAPI, HTTPException, BackgroundTasks, Depends
from pydantic import BaseModel
from typing import Dict, Any, Optional, Literal
from psycopg_pool import ConnectionPool
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.types import Command
import os

from hitl_pipeline import build_synthesis_graph

app = FastAPI(title="LangGraph HITL Approval Engine")

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/langgraph_db")
pool = ConnectionPool(conninfo=DATABASE_URL, max_size=20, kwargs={"autocommit": True})

def get_graph():
    checkpointer = PostgresSaver(pool)
    return build_synthesis_graph(checkpointer)

class ReviewSubmission(BaseModel):
    thread_id: str
    action: Literal["approve", "reject", "override"]
    feedback: Optional[str] = None
    code_overrides: Optional[Dict[str, str]] = None

@app.get("/tasks/{thread_id}/pending-review")
async def get_pending_review(thread_id: str, graph=Depends(get_graph)):
    """Surfaces the pending interrupt payload for UI or Slack integration."""
    config = {"configurable": {"thread_id": thread_id}}
    state = graph.get_state(config)
    
    if not state.next:
        return {"status": "completed", "message": "Graph execution has concluded."}
        
    tasks = state.tasks
    if not tasks or not tasks[0].interrupts:
        return {"status": "running", "message": "No active interrupts waiting for input."}
        
    interrupt_payload = tasks[0].interrupts[0].value
    return {
        "status": "waiting_human_action",
        "thread_id": thread_id,
        "current_node": state.next[0],
        "checkpoint_id": state.config["configurable"]["checkpoint_id"],
        "payload": interrupt_payload
    }

@app.post("/tasks/submit-review")
async def submit_review(submission: ReviewSubmission, background_tasks: BackgroundTasks, graph=Depends(get_graph)):
    """Receives human decision from Slack/UI and resumes graph execution."""
    config = {"configurable": {"thread_id": submission.thread_id}}
    state = graph.get_state(config)
    
    if not state.next:
        raise HTTPException(status_code=400, detail="Cannot resume an unpaused or finished workflow.")
        
    resume_payload = {
        "action": submission.action,
        "feedback": submission.feedback,
        "code_overrides": submission.code_overrides or {}
    }
    
    # Define worker to process the resumed workflow asynchronously
    def process_resumption():
        try:
            for event in graph.stream(Command(resume=resume_payload), config, stream_mode="updates"):
                print(f"[Worker] Thread {submission.thread_id} step completed: {list(event.keys())}")
        except Exception as e:
            print(f"[Worker Error] Thread {submission.thread_id} failed: {str(e)}")

    # Dispatch to background task to immediately free the HTTP response
    background_tasks.add_task(process_resumption)
    
    return {
        "status": "resumed",
        "thread_id": submission.thread_id,
        "action_taken": submission.action
    }
```

---

## 6. Enterprise Data Schema Reference

For regulatory audits, SOC2 compliance, and operational observability, store graph checkpoints in dedicated Postgres tables. LangGraph's `PostgresSaver` uses the following layout:

| Table Name | Column Name | Type | Description |
| :--- | :--- | :--- | :--- |
| `checkpoints` | `thread_id` | `VARCHAR` | Unique identifier of the process or workflow run. |
| `checkpoints` | `checkpoint_ns` | `VARCHAR` | Subgraph namespace; empty for top-level graph. |
| `checkpoints` | `checkpoint_id` | `VARCHAR` | Monotonically increasing or UUID-based snapshot key. |
| `checkpoints` | `parent_checkpoint_id` | `VARCHAR` | Self-referencing key pointing to preceding state snapshot. |
| `checkpoints` | `type` | `VARCHAR` | State serializer type identifier (e.g., `json`, `msgpack`). |
| `checkpoints` | `checkpoint` | `BYTEA` / `JSONB` | Serialized channel values and interrupt state. |
| `checkpoints` | `metadata` | `JSONB` | Node identifiers, execution metrics, and trigger origins. |
| `checkpoint_blobs` | `thread_id` | `VARCHAR` | Namespace key for out-of-band large object payloads. |
| `checkpoint_blobs` | `checkpoint_id` | `VARCHAR` | Links blob versions to specific state snapshots. |
| `checkpoint_blobs` | `channel` | `VARCHAR` | State channel name associated with stored blob. |
| `checkpoint_blobs` | `type` | `VARCHAR` | Serialization format of blob payload. |
| `checkpoint_blobs` | `blob

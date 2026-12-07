# Module 2: Production StateGraph Code Templates & Storage Adapters

This module provides hardened, copy-paste-ready implementations of the foundational infrastructure required to run LangGraph in production: persistent storage checkpointers, typed state-machine communication buses, dynamic tool schemas, and high-throughput async token streaming engines.

---

## 1. Enterprise Postgres Checkpointing Engine

LangGraph’s ephemeral in-memory checkpoints do not survive process restarts, pod evictions, or horizontal scaling events. In production, you must use `AsyncPostgresSaver` backed by an asynchronous connection pool (`psycopg_pool.AsyncConnectionPool`) configured with explicit keep-alives, connection validation, and schema isolation.

### 1.1 Connection Pooling and Checkpointer Lifecycle Manager

The following implementation provides a resilient connection lifecycle manager that automatically provisions checkpoint tables, handles connection degradation, and exposes an async context manager for FastAPI or background worker loops.

```python
# checkpointer.py
import os
import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator
from psycopg_pool import AsyncConnectionPool
from psycopg.rows import dict_row
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

logger = logging.getLogger("langgraph.checkpoint")

class PostgresCheckpointerManager:
    """
    Manages the lifecycle of the AsyncPostgresSaver checkpointer with 
    robust connection pooling and automatic schema initialization.
    """
    def __init__(
        self,
        dsn: str,
        min_size: int = 5,
        max_size: int = 20,
        timeout: float = 30.0,
        max_idle: float = 300.0
    ):
        self.dsn = dsn
        self.min_size = min_size
        self.max_size = max_size
        self.timeout = timeout
        self.max_idle = max_idle
        self._pool: AsyncConnectionPool | None = None
        self._checkpointer: AsyncPostgresSaver | None = None

    async def initialize(self) -> None:
        """Initializes the connection pool and creates checkpointer tables if missing."""
        logger.info("Initializing Postgres connection pool for StateGraph checkpointer...")
        self._pool = AsyncConnectionPool(
            conninfo=self.dsn,
            min_size=self.min_size,
            max_size=self.max_size,
            timeout=self.timeout,
            max_idle=self.max_idle,
            open=False,
            kwargs={
                "autocommit": True,
                "row_factory": dict_row,
                "keepalives": 1,
                "keepalives_idle": 30,
                "keepalives_interval": 10,
                "keepalives_count": 5
            }
        )
        await self._pool.open()
        
        # Instantiate the AsyncPostgresSaver using the pool
        self._checkpointer = AsyncPostgresSaver(self._pool)
        
        # Setup tables: checkpoints, checkpoint_blobs, checkpoint_writes
        await self._checkpointer.setup()
        logger.info("Postgres checkpointer migration tables successfully provisioned.")

    async def close(self) -> None:
        """Gracefully closes all connections in the pool."""
        if self._pool:
            logger.info("Closing Postgres checkpointer connection pool...")
            await self._pool.close()
            self._pool = None
            self._checkpointer = None

    def get_checkpointer(self) -> AsyncPostgresSaver:
        """Returns the active AsyncPostgresSaver instance."""
        if not self._checkpointer:
            raise RuntimeError("PostgresCheckpointerManager must be initialized before accessing checkpointer.")
        return self._checkpointer

# Singleton instance pattern for application-wide reuse
DB_URI = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/agent_runtime")
checkpointer_manager = PostgresCheckpointerManager(dsn=DB_URI)

@asynccontextmanager
async def lifespan_checkpointer() -> AsyncGenerator[AsyncPostgresSaver, None]:
    """FastAPI or async application lifespan context manager."""
    await checkpointer_manager.initialize()
    try:
        yield checkpointer_manager.get_checkpointer()
    finally:
        await checkpointer_manager.close()
```

### 1.2 Database Migration Reference Schema

When running in restricted environments where application roles cannot run `CREATE TABLE`, provide this DDL directly to your database administrators:

```sql
-- Production DDL for LangGraph Checkpoint Storage Engine
CREATE TABLE IF NOT EXISTS checkpoints (
    thread_id TEXT NOT NULL,
    checkpoint_ns TEXT NOT NULL DEFAULT '',
    checkpoint_id TEXT NOT NULL,
    parent_checkpoint_id TEXT,
    type TEXT,
    checkpoint JSONB NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id)
);

CREATE TABLE IF NOT EXISTS checkpoint_blobs (
    thread_id TEXT NOT NULL,
    checkpoint_ns TEXT NOT NULL DEFAULT '',
    channel TEXT NOT NULL,
    version TEXT NOT NULL,
    type TEXT NOT NULL,
    blob BYTEA,
    PRIMARY KEY (thread_id, checkpoint_ns, channel, version)
);

CREATE TABLE IF NOT EXISTS checkpoint_writes (
    thread_id TEXT NOT NULL,
    checkpoint_ns TEXT NOT NULL DEFAULT '',
    checkpoint_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    idx INTEGER NOT NULL,
    channel TEXT NOT NULL,
    type TEXT,
    blob BYTEA NOT NULL,
    PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
);

CREATE INDEX IF NOT EXISTS idx_checkpoints_parent 
ON checkpoints(thread_id, checkpoint_ns, parent_checkpoint_id);

CREATE INDEX IF NOT EXISTS idx_checkpoint_metadata_run_id 
ON checkpoints USING gin ((metadata -> 'run_id'));
```

---

## 2. Multi-Agent Shared State Machine & Communication Bus

Complex multi-agent topologies fail when agents overwrite each other’s context or when conversation histories become nondeterministic. The architecture below defines a typed **Agent Communication Bus** featuring explicit event routing, write conflicts resolution via custom reducers, and structured context channels.

```
       [ Client Request / Task Context ]
                       │
                       ▼
       ┌───────────────────────────────┐
       │   Agent Communication Bus     │
       │   (Dynamic Typed Reducers)    │
       └───────┬───────────────┬───────┘
               │               │
       ┌───────▼───────┐       │
       │ Routing Layer │       │
       └───────┬───────┘       │
               │               │
    ┌──────────┴──────────┐    │
    ▼                     ▼    ▼
┌───────┐             ┌───────┐
│ Node  │  Message    │ Node  │
│ Alpha │  Envelope   │ Beta  │
└───────┘             └───────┘
```

### 2.1 State Schema, Reducers, and Inter-Node Envelopes

```python
# state_bus.py
from __future__ import annotations
import operator
from typing import Annotated, Any, Dict, List, Literal, Optional
from pydantic import BaseModel, Field
from langchain_core.messages import BaseMessage
from langgraph.graph.message import add_messages

class AgentMessageEnvelope(BaseModel):
    """Structured transmission envelope sent between agents on the message bus."""
    sender: str = Field(description="Name of the source agent node generating the envelope.")
    recipient: Literal["planner", "researcher", "coder", "evaluator", "router", "end"] = Field(
        description="Target node intended to process this envelope."
    )
    intent: Literal["request", "response", "handoff", "terminate", "escalate"] = Field(
        description="Behavioral directive associated with the envelope payload."
    )
    payload: Dict[str, Any] = Field(default_factory=dict, description="Arbitrary task context or results.")
    requires_ack: bool = Field(default=False, description="Whether the receiving node must return confirmation.")

def merge_dict_reducer(
    current: Dict[str, Any], 
    update: Dict[str, Any] | None
) -> Dict[str, Any]:
    """Custom reducer performing shallow merging with explicit key deletions on None value."""
    if update is None:
        return current
    new_state = current.copy()
    for key, value in update.items():
        if value is None:
            new_state.pop(key, None)
        else:
            new_state[key] = value
    return new_state

def agent_envelope_reducer(
    current: List[AgentMessageEnvelope], 
    update: List[AgentMessageEnvelope] | AgentMessageEnvelope | None
) -> List[AgentMessageEnvelope]:
    """Appends envelopes while preserving strict message bus order."""
    if update is None:
        return current
    if isinstance(update, AgentMessageEnvelope):
        return current + [update]
    return current + list(update)

class MultiAgentRuntimeState(BaseModel):
    """
    Core state object for the multi-agent execution runtime.
    Uses operator.add and custom reducers to control graph update mechanics.
    """
    # LangGraph standard message channel with built-in message deduplication/appending
    messages: Annotated[List[BaseMessage], add_messages] = Field(default_factory=list)
    
    # Internal agent-to-agent signaling bus
    bus: Annotated[List[AgentMessageEnvelope], agent_envelope_reducer] = Field(default_factory=list)
    
    # Global shared variables (dynamic context, tokens, flags)
    context: Annotated[Dict[str, Any], merge_dict_reducer] = Field(default_factory=dict)
    
    # Routing control field
    next_node: str = Field(default="router", description="Explicit node execution target for conditional edges.")
    
    # Iteration safety bounds
    loop_step: Annotated[int, operator.add] = Field(default=0, description="Execution cycle guard counter.")

    class Config:
        arbitrary_types_allowed = True
```

### 2.2 Complete Graph Assembly with Node Handshake Contracts

```python
# graph_assembly.py
from langgraph.graph import StateGraph, START, END
from langchain_core.messages import SystemMessage, HumanMessage, AIMessage
from langchain_core.runnables import RunnableConfig

async def router_node(state: MultiAgentRuntimeState, config: RunnableConfig) -> Dict[str, Any]:
    """Evaluates the bus and routes control to the appropriate worker node."""
    if state.loop_step > 25:
        # Emergency brake: prevent execution runaway
        return {
            "bus": [AgentMessageEnvelope(
                sender="router", recipient="end", intent="terminate", 
                payload={"error": "Max loop execution depth reached"}
            )],
            "next_node": END
        }
    
    # Read the last envelope if available
    if state.bus:
        latest_envelope = state.bus[-1]
        if latest_envelope.recipient != "router" and latest_envelope.recipient != "end":
            return {"next_node": latest_envelope.recipient, "loop_step": 1}

    # Default entry routing
    return {"next_node": "planner", "loop_step": 1}

async def planner_node(state: MultiAgentRuntimeState, config: RunnableConfig) -> Dict[str, Any]:
    """Breaks down incoming objectives into actionable dispatch items."""
    plan = {"objective": "Analyze and build system", "phases": ["research", "code"]}
    
    envelope = AgentMessageEnvelope(
        sender="planner",
        recipient="researcher",
        intent="handoff",
        payload={"task": "Find modern patterns", "plan_ref": plan}
    )
    
    return {
        "messages": [AIMessage(content="Plan generated. Routing execution to Researcher.", name="Planner")],
        "bus": [envelope],
        "context": {"current_phase": "research", "plan": plan},
        "next_node": "router"
    }

async def researcher_node(state: MultiAgentRuntimeState, config: RunnableConfig) -> Dict[str, Any]:
    """Simulates research execution and transitions to the coding agent."""
    findings = {"libraries": ["langgraph", "psycopg-pool", "pydantic"]}
    
    envelope = AgentMessageEnvelope(
        sender="researcher",
        recipient="coder",
        intent="handoff",
        payload={"research_data": findings}
    )
    
    return {
        "messages": [AIMessage(content="Research complete. Handing off to Coder.", name="Researcher")],
        "bus": [envelope],
        "context": {"findings": findings},
        "next_node": "router"
    }

async def coder_node(state: MultiAgentRuntimeState, config: RunnableConfig) -> Dict[str, Any]:
    """Generates implementation output and signals completion."""
    envelope = AgentMessageEnvelope(
        sender="coder",
        recipient="end",
        intent="terminate",
        payload={"status": "SUCCESS", "artifacts": ["checkpointer.py", "state_bus.py"]}
    )
    
    return {
        "messages": [AIMessage(content="Implementation generated cleanly.", name="Coder")],
        "bus": [envelope],
        "context": {"execution_state": "COMPLETE"},
        "next_node": END
    }

def route_next_hop(state: MultiAgentRuntimeState) -> str:
    """Dynamic routing router that matches the next_node state directive."""
    return state.next_node

def construct_production_graph() -> StateGraph:
    """Builds and compiles the production state machine."""
    workflow = StateGraph(MultiAgentRuntimeState)

    # Register Nodes
    workflow.add_node("router", router_node)
    workflow.add_node("planner", planner_node)
    workflow.add_node("researcher", researcher_node)
    workflow.add_node("coder", coder_node)

    # Connect Edges
    workflow.add_edge(START, "router")
    
    workflow.add_conditional_edges(
        "router",
        route_next_hop,
        {
            "planner": "planner",
            "researcher": "researcher",
            "coder": "coder",
            END: END
        }
    )
    
    workflow.add_edge("planner", "router")
    workflow.add_edge("researcher", "router")
    workflow.add_edge("coder", "router")

    return workflow
```

---

## 3. Dynamic Tool Schemas & Runtime Tool Binding

In multitenant environments, agents must not have static access to all tools. Available tools must be bound dynamically based on authenticated tenant permissions, access roles, or runtime parameters.

The pattern below illustrates generating Pydantic-backed schemas at runtime and applying them to model calls using OpenAI/Anthropic tool interfaces.

```python
# dynamic_tooling.py
import json
from typing import Any, Callable, Dict, List, Type
from pydantic import BaseModel, create_model, Field
from langchain_core.tools import BaseTool, StructuredTool
from langchain_openai import ChatOpenAI
from langchain_core.runnables import RunnableConfig

class TenantToolRegistry:
    """Manages role-specific and dynamic tool generation at runtime."""
    
    @staticmethod
    def create_dynamic_database_query_tool(allowed_tables: List[str]) -> BaseTool:
        """
        Dynamically constructs a Pydantic-validated tool that enforces
        table whitelist constraints directly within the schema definition.
        """
        # 1. Dynamically generate schema fields based on parameters
        fields = {
            "table_name": (
                str, 
                Field(..., description=f"The database table to query. Permitted: {', '.join(allowed_tables)}")
            ),
            "limit": (
                int, 
                Field(10, description="Max rows to retrieve, maximum 100.", le=100, ge=1)
            ),
            "filter_column": (
                str | None, 
                Field(None, description="Column name for target filtering.")
            ),
            "filter_value": (
                str | None, 
                Field(None, description="Exact value to filter on.")
            )
        }
        
        DynamicInputSchema = create_model("DynamicDatabaseQueryInput", **fields)

        # 2. Define actual execution closure
        async def execute_query(
            table_name: str, 
            limit: int = 10, 
            filter_column: str | None = None, 
            filter_value: str | None = None
        ) -> str:
            if table_name not in allowed_tables:
                return f"Access Denied: You do not have permissions to read from '{table_name}'."
            
            # Simulated execution
            return json.dumps({
                "status": "success",
                "table": table_name,
                "rows_returned": limit,
                "data": [{"id": i, "content": f"Row {i} from {table_name}"} for i in range(limit)]
            })

        # 3. Return structured tool configured with dynamic schema
        return StructuredTool(
            name="tenant_db_query",
            description="Query the internal relational store for business records.",
            args_schema=DynamicInputSchema,
            coroutine=execute_query
        )

    @staticmethod
    def get_tools_for_tenant(tenant_tier: str) -> List[BaseTool]:
        """Resolves available tools according to service contracts."""
        if tenant_tier == "enterprise":
            tables = ["users", "transactions", "audit_logs", "billing"]
        elif tenant_tier == "standard":
            tables = ["users", "transactions"]
        else:
            tables = ["users"]
            
        return [TenantToolRegistry.create_dynamic_database_query_tool(allowed_tables=tables)]

# Node implementation demonstrating runtime model binding
async def dynamic_tool_executor_node(state: MultiAgentRuntimeState, config: RunnableConfig) -> Dict[str, Any]:
    """
    Retrieves runtime tenant configuration, compiles scoped dynamic tools,
    binds them to the model, and performs dynamic generation.
    """
    configurable = config.get("configurable", {})
    tenant_tier = configurable.get("tenant_tier", "basic")
    
    # 1. Dynamically provision scoped tools
    active_tools = TenantToolRegistry.get_tools_for_tenant(tenant_tier)
    
    # 2. Instantiate and bind dynamically to LLM
    llm = ChatOpenAI(model="gpt-4o", temperature=0)
    llm_with_tools = llm.bind_tools(active_tools)
    
    # 3. Execute model with state history
    response = await llm_with_tools.ainvoke(state.messages, config)
    
    return {
        "messages": [response],
        "next_node": "router"
    }
```

---

## 4. High-Throughput Async Token Streaming Engine

Streaming multi-agent architectures to frontend clients demands high performance. You cannot wait for entire nodes to finish executing; you must emit Server-Sent Events (SSE) representing raw text generation, tool invocations, and state handoffs in real-time.

The engine below leverages LangGraph's `astream_events` (v2 spec) via FastAPI, parsing tokens dynamically while stripping model internals from client exposure.

```python
# streaming_engine.py
import json
import asyncio
from typing import AsyncGenerator
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from langchain_core.messages import HumanMessage
from checkpointer import checkpointer_manager
from graph_assembly import construct_production_graph

app = FastAPI(title="LangGraph Streaming Runtime")

class SSEFormatter:
    """Formats internal graph events into standard Server-Sent Events (SSE)."""
    @staticmethod
    def format(event_type: str, data: dict) -> str:
        payload = json.dumps({"event": event_type, "data": data}, separators=(",", ":"))
        return f"event: {event_type}\ndata: {payload}\n\n"

async def event_generator(
    graph_runnable, 
    initial_input: dict, 
    thread_id: str,
    tenant_id: str
) -> AsyncGenerator[str, None]:
    """
    Consumes graph.astream_events and normalizes output into a strictly typed SSE format.
    Filters out background agent noise and exposes clean generation tokens.
    """
    config = {
        "configurable": {
            "thread_id": thread_id,
            "tenant_tier": tenant_id
        },
        "version": "v2"
    }

    try:
        # Stream all internal events
        async for event in graph_runnable.astream_events(initial_input, config=config, version="v2"):
            kind = event.get("event")
            node_origin = event.get("metadata", {}).get("langgraph_node", "system")

            # 1. Stream token deltas directly from LLM calls inside any node
            if kind == "on_chat_model_stream":
                chunk = event["data"].get("chunk")
                if chunk and hasattr(chunk, "content") and chunk.content:
                    yield SSEFormatter.format(
                        "token_stream",
                        {"node": node_origin, "delta": chunk.content}
                    )

            # 2. Emit node transitions
            elif kind == "on_chain_start" and node_origin != "system":
                yield SSEFormatter.format(
                    "node_start",
                    {"node": node_origin, "input": event["data"].get("input", {})}
                )

            elif kind == "on_chain_end" and node_origin != "system":
                yield SSEFormatter.format(
                    "node_complete",
                    {"node": node_origin, "output": event["data"].get("output", {})}
                )

            # 3. Stream explicit tool calls initiated by models
            elif kind == "on_tool_start":
                yield SSEFormatter.format(
                    "tool_invocation",
                    {
                        "tool": event.get("name"),
                        "input": event["data"].get("input"),
                        "node": node_origin
                    }
                )

            elif kind == "on_tool_end":
                yield SSEFormatter.format(
                    "tool_result",
                    {
                        "tool": event.get("name"),
                        "output": event["data"].get("output"),
                        "node": node_origin
                    }
                )

        # Final signal indicating normal termination
        yield SSEFormatter.format("done", {"thread_id": thread_id, "status": "COMPLETED"})

    except asyncio.CancelledError:
        yield SSEFormatter.format("error", {"message": "Client disconnected; pipeline aborted."})
    except Exception as e:
        yield SSEFormatter.format("error", {"message": str(e), "type": type(e).__name__})

@app.post("/api/v1/agent/stream")
async def stream_agent_execution(request: Request):
    """
    HTTP POST endpoint accepting execution payloads and returning live event streams.
    """
    body = await request.json()
    prompt = body.get("prompt", "")
    thread_id = body.get("thread_id", "default_thread")
    tenant_tier = body.get("tenant_tier", "standard")

    # 1. Retrieve the initialized checkpointer
    checkpointer = checkpointer_manager.get_checkpointer()
    
    # 2. Compile graph runtime with active storage checkpointer
    graph = construct_production_graph().compile(checkpointer=checkpointer)

    # 3. Construct input payload
    initial_input = {
        "messages": [HumanMessage(content=prompt)],
        "context": {"user_id": body.get("user_id", "anonymous")}
    }

    # 4. Return Server-Sent Events HTTP response
    return StreamingResponse(
        event_generator(graph, initial_input, thread_id=thread_id, tenant_id=tenant_tier),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "Content-Type": "text/event-stream",
            "X-Accel-Buffering": "no" # Prevents Nginx response buffering
        }
    )

@app.on_event("startup")
async def startup_event():
    await checkpointer_manager.initialize()

@app.on_event("shutdown")
async def shutdown_event():
    await checkpointer_manager.close()
```

---

## 5. Storage Schema Comparison Matrix

When architecting a production LangGraph platform, selecting the correct persistent adapter directly dictates infrastructure scalability, migration velocity, and disaster recovery.

| Vector | `AsyncPostgresSaver` | `MemorySaver` | Custom Redis Adapter |
| :--- | :--- | :--- | :--- |
| **Persistence Boundary** | Relational ACID, survives process termination | Ephemeral process RAM | In-memory key-value with RDB/AOF |
| **Max Safe State Size** | Up to 10MB per checkpoint state JSON/Blob | Limited by heap allocation | Typically < 512KB for performance |
| **Horizontal Scale Safety** | Fully thread-safe, lock contention handled | **Unsafe** (State pinned to single pod) | Safe with distributed redlocks |
| **Human-In-The-Loop** | Seamless (Days/Weeks between execution steps)| **Unusable** (Memory evicts on restart) | Robust (with TTL configuration) |
| **Time Travel Inspections** | Instant (via SQL indexing over checkpoints) | Slow/Limited to process memory buffer | High complexity (Custom scanning) |
| **Query Complexity** | Rich querying via JSONB metadata operators | Non-queryable outside Python runtime | Fast lookup by key, no JSON querying |
| **Connection Overhead** | Requires connection pooling (`psycopg_pool`) | Zero external dependencies | Persistent socket overhead |

---

## 6. Production Implementation Verification Checklist

Ensure your LangGraph infrastructure passes this operational checklist prior to deploying to staging or production Kubernetes clusters:

```
[ ] 1. Connection Pool Sizing Validation
       Formula applied: max_pool_size = ((core_instances * 2) + disk_spindle_count) / pod_count.
       Verified connection timeouts are set to <= 30.0 seconds to prevent worker hangs.

[ ] 2. Autocommit Enforced
       Explicitly verified that "autocommit": True is passed to psycopg connections.
       LangGraph checkpointer writes handle transactions internally; missing autocommit
       causes idle transactions in Postgres and blocks checkpointer progress.

[ ] 3. Channel Conflict Mitigation
       State definitions explicitly isolate mutating agent branches using custom reducers 
       (e.g., merge_dict_reducer, agent_envelope_reducer) instead of raw dict replacements.

[ ] 4. Reverse Proxy Streaming Configuration
       Verified edge routers (e.g., NGINX, Cloudflare, Traefik) have response buffering
       disabled (e.g., 'X-Accel-Buffering: no') to preserve Server-Sent Event latency.

[ ] 5. State Serialization Resilience
       Validated that no non-serializable objects (custom client sessions, raw sockets,
       lambda functions) are stored in MultiAgentRuntimeState channels. Everything must 
       parse cleanly through Pydantic v2 serializers.
```

---

## 7. Migration Runbook: Upgrading Schema to Checkpointer v2

If transitioning from early LangGraph prototypes (0.0.x / 0.1.x) to modern LangGraph checkpointer storage, follow this zero-downtime cutover procedure:

1. **Verify Database Indexes**: Run `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_checkpoint_writes_lookup ON checkpoint_writes(thread_id, checkpoint_ns, checkpoint_id);` to eliminate full table scans during intermediate state restoration.
2. **Execute Table Rename for Blue/Green Cutover**:
   ```sql
   BEGIN;
   ALTER TABLE IF EXISTS checkpoints RENAME TO checkpoints_v1_archive;
   ALTER TABLE IF EXISTS checkpoint_blobs RENAME TO checkpoint_blobs_v1_archive;
   ALTER TABLE IF EXISTS checkpoint_writes RENAME TO checkpoint_writes_v1_archive;
   COMMIT;
   ```
3. **Execute DDL from Section 1.2**: Creates fresh tables with standard composite primary keys.
4. **Deploy Application Nodes**: Start instances using the `PostgresCheckpointerManager` initialized in Section 1.1.
5. **Backfill Execution History**: Asynchronously read threads from the archive tables, pass the states through `JsonEncoder`, and pipe into `checkpoints` using the modern `AsyncPostgresSaver.put()` protocol.

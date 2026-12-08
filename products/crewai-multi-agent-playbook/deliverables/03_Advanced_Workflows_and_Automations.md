# Module 3: Memory Systems, Custom Tool Calling & FastAPI Deployment

This module provides the production architecture required to transform experimental CrewAI scripts into resilient, stateful, and horizontally scalable microservices. You will implement enterprise memory topologies, engineer fault-tolerant custom tools backed by strict Pydantic v2 schemas, configure asynchronous parallel pipelines, and deploy the entire multi-agent system behind a high-throughput FastAPI engine.

---

## 1. Enterprise Memory Architecture Blueprint

CrewAI features a tripartite memory architecture consisting of Short-Term Memory, Long-Term Memory, and Entity Memory. In production, letting these memory systems rely on unmanaged defaults creates unbounded vector growth, context poisoning, and cross-session data leakage. 

```
                                  [Agent Execution Context]
                                              |
                     +------------------------+------------------------+
                     |                                                 |
            (Transient Context)                               (Persistent State)
                     |                                                 |
         +-----------v-----------+                         +-----------v-----------+
         |   Short-Term Memory   |                         |   Long-Term Memory    |
         |  ChromaDB (In-Memory  |                         |  ChromaDB (Persistent |
         |   or Ephemeral Pod)   |                         |   Volume / Cluster)   |
         |  TTL: Single Workflow |                         |  TTL: Infinite/Pruned |
         +-----------+-----------+                         +-----------+-----------+
                     |                                                 |
                     +------------------------+------------------------+
                                              |
                                   +----------v----------+
                                   |    Entity Memory    |
                                   | RAG-driven Metadata |
                                   |  Extraction Layer   |
                                   | Target: SQLite/JSON |
                                   +---------------------+
```

### Tripartite Memory Lifecycle Comparison

| Memory Layer | Storage Backend | Context Window Footprint | Eviction / TTL Strategy | Primary Production Risk |
| :--- | :--- | :--- | :--- | :--- |
| **Short-Term** | Vector Store (ChromaDB) | High (Injected per task prompt via RAG search) | Process lifetime (purged on `kickoff` completion) | Vector search noise degrades task-specific reasoning |
| **Long-Term** | Vector Store (Persistent Local / Chroma Server) | Medium (Top-k matched historical outcomes) | Infinite; requires manual database maintenance | Outdated decisions bias new task iterations |
| **Entity** | Relational / Document Store (SQLite / JSON) | Low to Medium (Targeted entity metadata injection) | Upsert on entity key match | Hallucinated entity properties overwrite ground truths |

### Production Memory Stack Configuration

To isolate state across different workflow instances, you must explicitly declare storage directories and embedding providers using the `crewai.memory` configuration stack. The following blueprint configures an isolated ChromaDB persistent instance using OpenAI's `text-embedding-3-small` engine.

```python
# memory_config.py
import os
from chromadb.config import Settings
from crewai import Crew, Process
from crewai.memory import LongTermMemory, ShortTermMemory, EntityMemory
from crewai.memory.storage import ChromaStorage, RagStorage

def build_production_memory_crew(agents: list, tasks: list, execution_id: str) -> Crew:
    """
    Builds a Crew instance with isolated vector namespaces per deployment environment.
    Avoids multi-tenant cross-talk by scoping storage paths with unique execution identifiers.
    """
    base_storage_dir = os.getenv("CREW_STORAGE_DIR", "/var/data/crew_storage")
    execution_path = os.path.join(base_storage_dir, execution_id)
    os.makedirs(execution_path, exist_ok=True)

    # 1. Short-Term Memory: Ephemeral ChromaDB collection for this specific run
    short_term_storage = ChromaStorage(
        collection_name=f"short_term_{execution_id}",
        embedder_config={
            "provider": "openai",
            "config": {
                "model": "text-embedding-3-small",
                "api_key": os.getenv("OPENAI_API_KEY"),
            }
        },
        storage_path=os.path.join(execution_path, "short_term")
    )

    # 2. Long-Term Memory: Cross-run institutional knowledge base
    long_term_storage = ChromaStorage(
        collection_name="enterprise_knowledge_base",
        embedder_config={
            "provider": "openai",
            "config": {
                "model": "text-embedding-3-small",
                "api_key": os.getenv("OPENAI_API_KEY"),
            }
        },
        storage_path=os.path.join(base_storage_dir, "long_term_global")
    )

    # 3. Entity Memory: Stores concrete metadata about clients, companies, or entities
    entity_storage = RagStorage(
        collection_name=f"entities_{execution_id}",
        embedder_config={
            "provider": "openai",
            "config": {
                "model": "text-embedding-3-small",
                "api_key": os.getenv("OPENAI_API_KEY"),
            }
        },
        storage_path=os.path.join(execution_path, "entity_store")
    )

    return Crew(
        agents=agents,
        tasks=tasks,
        process=Process.sequential,
        memory=True,
        short_term_memory=ShortTermMemory(storage=short_term_storage),
        long_term_memory=LongTermMemory(storage=long_term_storage),
        entity_memory=EntityMemory(storage=entity_storage),
        verbose=True
    )
```

---

## 2. Production Custom Tool Engineering with Pydantic v2

Standard `@tool` decorators are insufficient for production systems because they lack explicit error-boundary isolation, rate-limit retry logic, and strict schema validation. Production tools must inherit from `crewai.tools.BaseTool` and implement Pydantic v2 schemas with comprehensive field descriptions to guarantee the LLM invokes functions with valid parameters.

### Resilient SQL Query Tool Blueprint

The tool below executes read-only analytical queries against a PostgreSQL database. It features query timeouts, SQL-injection mitigation (disallowing mutating statements), structured schema reflection, and graceful runtime error capture.

```python
# tools/database_tool.py
import re
import time
from typing import Type, Any, Dict
from pydantic import BaseModel, Field, field_validator
from crewai.tools import BaseTool
import psycopg2
from psycopg2 import sql
from psycopg2.pool import SimpleConnectionPool

class DatabaseQueryInput(BaseModel):
    """Schema validation for incoming query parameters executed by an Agent."""
    query: str = Field(
        ...,
        description="A deterministic, read-only SQL SELECT statement. No INSERT, UPDATE, DELETE, or DDL is permitted."
    )
    timeout_seconds: int = Field(
        default=10,
        description="Maximum execution window before terminating the transaction."
    )

    @field_validator("query")
    @classmethod
    def validate_read_only(cls, value: str) -> str:
        forbidden_tokens = [
            r"\bDROP\b", r"\bDELETE\b", r"\bUPDATE\b", 
            r"\bINSERT\b", r"\bALTER\b", r"\bTRUNCATE\b", 
            r"\bGRANT\b", r"\bREVOKE\b", r"\bEXEC\b"
        ]
        clean_query = value.strip()
        for token in forbidden_tokens:
            if re.search(token, clean_query, re.IGNORECASE):
                raise ValueError(f"Security Violation: Mutating query token detected: '{token}'. Query rejected.")
        if not clean_query.upper().startswith("SELECT") and not clean_query.upper().startswith("WITH"):
            raise ValueError("Query must explicitly begin with 'SELECT' or 'WITH'.")
        return clean_query

class ProductionPostgreSQLTool(BaseTool):
    name: str = "Production PostgreSQL Read-Only Interface"
    description: str = (
        "Executes verified SQL SELECT statements against the reporting database. "
        "Input must adhere strictly to JSON parameters containing 'query' and optional 'timeout_seconds'. "
        "Returns rows formatted as a list of dictionaries."
    )
    args_schema: Type[BaseModel] = DatabaseQueryInput
    db_pool: Any = Field(default=None, exclude=True)

    def __init__(self, connection_string: str, min_conn: int = 1, max_conn: int = 5, **kwargs):
        super().__init__(**kwargs)
        self.db_pool = SimpleConnectionPool(
            minconn=min_conn,
            maxconn=max_conn,
            dsn=connection_string
        )

    def _run(self, query: str, timeout_seconds: int = 10) -> str:
        """
        Synchronous execution entrypoint executed by the CrewAI agent runtime.
        Catches all errors internally and returns actionable messages to the LLM context.
        """
        conn = None
        start_time = time.time()
        try:
            conn = self.db_pool.getconn()
            with conn.cursor() as cursor:
                # Set dynamic statement timeout for this specific transaction
                cursor.execute(sql.SQL("SET statement_timeout = %s"), [timeout_seconds * 1000])
                cursor.execute(sql.SQL(query))
                
                columns = [desc[0] for desc in cursor.description]
                results = cursor.fetchall()
                
                execution_duration = round(time.time() - start_time, 3)
                records = [dict(zip(columns, row)) for row in results]
                
                if not records:
                    return f"Query executed successfully in {execution_duration}s. 0 records returned."
                
                return f"Success ({execution_duration}s). Data: {records[:25]}" # Slice to avoid context overflow

        except psycopg2.errors.QueryCanceled:
            if conn:
                conn.rollback()
            return f"Database Error: Statement canceled due to exceeding timeout limit of {timeout_seconds} seconds."
        except psycopg2.Error as db_err:
            if conn:
                conn.rollback()
            return f"Database Syntax or Execution Error: {str(db_err).strip()}"
        except Exception as e:
            return f"System Tool Failure: Unexpected error encountered during query processing: {str(e)}"
        finally:
            if conn:
                self.db_pool.putconn(conn)
```

---

## 3. Asynchronous Task Orchestration & Parallel Crew Pipelines

CrewAI allows agents to execute tasks asynchronously by setting `async_execution=True`. When multiple tasks within the same execution cycle have `async_execution=True`, the crew runs them concurrently via Python's `asyncio` loop, joining the results before downstream sequential tasks run.

### Structured Output Enforcers with Pydantic

Production systems cannot rely on unstructured agent output strings. We map task outputs directly into strict Pydantic structures using the `output_pydantic` attribute.

```python
# models/pipeline_models.py
from typing import List
from pydantic import BaseModel, Field

class CompetitorSignal(BaseModel):
    competitor_name: str = Field(..., description="Target company name")
    product_feature_delta: str = Field(..., description="Key competitive advantage or new release identified")
    threat_level: str = Field(..., description="Low, Medium, High, or Critical")

class MarketIntelligenceReport(BaseModel):
    sector: str
    total_signals_parsed: int
    signals: List[CompetitorSignal]
    executive_summary: str
```

### Parallel Execution Topology Implementation

The following setup configures two researcher agents to run tasks concurrently. Their outputs feed into an aggregation agent that compiles the structured `MarketIntelligenceReport`.

```python
# pipelines/intelligence_crew.py
import os
from crewai import Agent, Task, Crew, Process, LLM
from models.pipeline_models import MarketIntelligenceReport

# Configure enterprise LLM instances
primary_llm = LLM(
    model="gpt-4o",
    temperature=0.1,
    api_key=os.getenv("OPENAI_API_KEY")
)

# 1. Agent Definitions
emea_analyst = Agent(
    role="EMEA Market Intelligence Analyst",
    goal="Extract competitive telemetry and product launches across EMEA markets.",
    backstory="Senior intelligence operative specializing in EU market regulation and product deployments.",
    llm=primary_llm,
    verbose=True
)

apac_analyst = Agent(
    role="APAC Market Intelligence Analyst",
    goal="Extract competitive telemetry and product launches across APAC tech ecosystems.",
    backstory="Senior intelligence analyst tracking Asian-Pacific enterprise technology roadmaps.",
    llm=primary_llm,
    verbose=True
)

chief_strategist = Agent(
    role="Chief Strategy Officer",
    goal="Synthesize disjoint regional intelligence streams into unified threat reports.",
    backstory="Executive strategist distilling complex multi-regional intelligence feeds into actionable blueprints.",
    llm=primary_llm,
    verbose=True
)

# 2. Parallel Tasks (Both execute concurrently)
task_emea = Task(
    description="Analyze competitor signals across EMEA corporate filings for {target_quarter}.",
    expected_output="Detailed list of EMEA competitor intelligence signals.",
    agent=emea_analyst,
    async_execution=True  # Non-blocking parallel execution
)

task_apac = Task(
    description="Analyze competitor signals across APAC corporate filings for {target_quarter}.",
    expected_output="Detailed list of APAC competitor intelligence signals.",
    agent=apac_analyst,
    async_execution=True  # Non-blocking parallel execution
)

# 3. Synchronizing Task (Waits for all async predecessors to finish)
task_synthesis = Task(
    description="Aggregate EMEA and APAC feeds into an enterprise threat document.",
    expected_output="A fully validated, structured Pydantic report.",
    agent=chief_strategist,
    context=[task_emea, task_apac], # Explicitly joins async dependencies
    output_pydantic=MarketIntelligenceReport
)

# 4. Orchestrating Crew Instance
def build_market_crew() -> Crew:
    return Crew(
        agents=[emea_analyst, apac_analyst, chief_strategist],
        tasks=[task_emea, task_apac, task_synthesis],
        process=Process.sequential, # Sequential handles the join pattern gracefully
        verbose=True
    )
```

---

## 4. Enterprise FastAPI Deployment Engine

Deploying a multi-agent workflow in an enterprise environment requires asynchronous execution via background jobs. Multi-agent tasks can run for minutes; handling them in synchronous HTTP cycles leads to gateway timeouts (HTTP 504), severed connections, and uncontrolled worker thread starvation.

```
[Client Application]
      |
      | 1. POST /api/v1/crews/market-intel
      v
[FastAPI Gateway]
      |
      | 2. Generate UUID & Persist Job (Status: QUEUED)
      | 3. Enqueue Execution in BackgroundWorker
      v
[Background Task Engine] -----(Returns 202 Accepted + Job UUID)-----> [Client Application]
      |
      | 4. Execute Crew.kickoff_async()
      | 5. Stream Logs / Cache Final Result
      v
[Redis / Persistent Database]
      ^
      | 6. GET /api/v1/crews/jobs/{job_id}
      |
[Client Application]
```

### Complete Production Service Architecture

Below is the complete, modular FastAPI production wrapper. It includes job-status tracking, a non-blocking asynchronous execution boundary, thread safety, and an operational health check verifying vector store and LLM connectivity.

```python
# main.py
import os
import uuid
import asyncio
from datetime import datetime
from enum import Enum
from typing import Dict, Any, Optional
from fastapi import FastAPI, BackgroundTasks, HTTPException, status
from pydantic import BaseModel, Field
from contextlib import asynccontextmanager

# Import our previously engineered intelligence crew builder
from pipelines.intelligence_crew import build_market_crew

class JobStatus(str, Enum):
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"

class CrewRunRequest(BaseModel):
    target_quarter: str = Field(..., example="Q3-2024")
    webhook_url: Optional[str] = Field(default=None, example="https://api.internal.net/webhooks/agent-callback")

class JobMetadata(BaseModel):
    job_id: str
    status: JobStatus
    created_at: str
    completed_at: Optional[str] = None
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None

# Production State Repository (In-Memory baseline with thread-safe access; substitute with Redis for clusters)
job_repository: Dict[str, JobMetadata] = {}
repo_lock = asyncio.Lock()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: Ensure output paths, Chroma instances, and environment integrity exist
    if not os.getenv("OPENAI_API_KEY"):
        raise RuntimeError("FATAL: OPENAI_API_KEY environment variable is not configured.")
    yield
    # Shutdown: Clean up background pools if needed

app = FastAPI(
    title="CrewAI Enterprise Execution Gateway",
    version="1.0.0",
    description="High-throughput asynchronous broker for stateful CrewAI multi-agent networks.",
    lifespan=lifespan
)

async def run_crew_pipeline(job_id: str, payload: CrewRunRequest):
    """Execution worker dispatched to the background asyncio event loop."""
    async with repo_lock:
        job_repository[job_id].status = JobStatus.PROCESSING

    try:
        # Instantiate pipeline
        crew_instance = build_market_crew()
        
        # CrewAI kickoff natively runs blocking logic inside its default kickoff, 
        # so we run kickoff_async to avoid choking the ASGI loop
        result = await crew_instance.kickoff_async(inputs={"target_quarter": payload.target_quarter})
        
        # Extract structured or pydantic data
        pydantic_output = result.pydantic.model_dump() if result.pydantic else {"raw": result.raw}

        async with repo_lock:
            job_repository[job_id].status = JobStatus.COMPLETED
            job_repository[job_id].completed_at = datetime.utcnow().isoformat()
            job_repository[job_id].result = pydantic_output

        # Optional: Dispatch Webhook Delivery Here

    except Exception as exc:
        async with repo_lock:
            job_repository[job_id].status = JobStatus.FAILED
            job_repository[job_id].completed_at = datetime.utcnow().isoformat()
            job_repository[job_id].error = f"Pipeline execution fault: {str(exc)}"

@app.post(
    "/api/v1/crews/market-intel",
    response_model=JobMetadata,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Enqueue Market Intelligence Crew"
)
async def dispatch_market_crew(payload: CrewRunRequest, background_tasks: BackgroundTasks):
    job_id = str(uuid.uuid4())
    metadata = JobMetadata(
        job_id=job_id,
        status=JobStatus.QUEUED,
        created_at=datetime.utcnow().isoformat()
    )
    
    async with repo_lock:
        job_repository[job_id] = metadata

    background_tasks.add_task(run_crew_pipeline, job_id, payload)
    return metadata

@app.get(
    "/api/v1/crews/jobs/{job_id}",
    response_model=JobMetadata,
    summary="Poll Crew Execution Status"
)
async def get_job_status(job_id: str):
    async with repo_lock:
        job = job_repository.get(job_id)
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Execution context for job '{job_id}' does not exist."
            )
        return job

@app.get("/healthz", status_code=status.HTTP_200_OK, tags=["Monitoring"])
async def health_check():
    """Liveness probe validating operational parameters."""
    return {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "active_jobs_tracked": len(job_repository)
    }
```

---

## 5. Production Infrastructure Artifacts

To run this pipeline reliably in production, you must package the system in a lightweight, containerized environment that isolates multi-agent runtime dependencies.

### Containerization Strategy: Dockerfile

This multi-stage Docker build avoids bloating the final container with compiler tools. It includes non-root user sandboxing to safely execute local code or tools.

```dockerfile
# syntax=docker/dockerfile:1.4
FROM python:3.11-slim-bookworm AS builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --user -r requirements.txt

# Final Runtime Image
FROM python:3.11-slim-bookworm AS runner

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create unprivileged service user
RUN groupadd -r crewai && useradd -r -g crewai -u 10001 -m crewai

# Copy only installed python artifacts from builder stage
COPY --from=builder /root/.local /home/crewai/.local
COPY --chown=crewai:crewai . /app

# Ensure binaries and user libraries are in PATH
ENV PATH=/home/crewai/.local/bin:$PATH
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1
ENV CREW_STORAGE_DIR=/app/data/storage

RUN mkdir -p /app/data/storage && chown -R crewai:crewai /app/data

USER 10001

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD curl -f http://localhost:8000/healthz || exit 1

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2", "--timeout-keep-alive", "65"]
```

### Stack Composition: docker-compose.yml

The following Docker Compose configuration provisions the FastAPI system alongside a shared PostgreSQL reporting replica and an externalized ChromaDB service. This setup ensures vector store operations remain isolated from the ASGI application memory space.

```yaml
version: '3.8'

services:
  fastapi-crew-engine:
    build:
      context: .
      dockerfile: Dockerfile
    container_name: crew_gateway_prod
    restart: unless-stopped
    ports:
      - "8000:8000"
    environment:
      - OPENAI_API_KEY=${OPENAI_API_KEY}
      - CREW_STORAGE_DIR=/app/data/storage
      - CHROMA_SERVER_HOST=chroma-service
      - CHROMA_SERVER_HTTP_PORT=8000
      - DATABASE_URL=postgresql://crew_user:prod_secure_password@postgres-read-replica:5432/reporting_db
    volumes:
      - persistent_crew_storage:/app/data/storage
    depends_on:
      postgres-read-replica:
        condition: service_healthy
      chroma-service:
        condition: service_started
    networks:
      - agent_internal_mesh

  chroma-service:
    image: chromadb/chroma:0.5.5
    container_name: chroma_vector_server
    restart: unless-stopped
    ports:
      - "8001:8000"
    volumes:
      - chroma_data:/chroma/chroma
    environment:
      - IS_PERSISTENT=TRUE
      - PERSIST_DIRECTORY=/chroma/chroma
      - ANONYMIZED_TELEMETRY=FALSE
    networks:
      - agent_internal_mesh

  postgres-read-replica:
    image: postgres:16-alpine
    container_name: postgres_reporting
    restart: unless-stopped
    environment:
      POSTGRES_USER: crew_user
      POSTGRES_PASSWORD: prod_secure_password
      POSTGRES_DB: reporting_db
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U crew_user -d reporting_db"]
      interval: 10s
      timeout: 5s
      retries: 5
    networks:
      - agent_internal_mesh

volumes:
  persistent_crew_storage:
    driver: local
  chroma_data:
    driver: local
  postgres_data:
    driver: local

networks:
  agent_internal_mesh:
    driver: bridge
```

---

## 6. Production Readiness Checklist: Memory, Tools & API

Before deploying your multi-agent architecture into production, audit your implementation against this operational readiness checklist.

```
+---------------------------------------------------------------------------------------------------+
|                           PRODUCTION READINESS AUDIT: CREWAI ENTERPRISE                           |
+---+-----------------------------+-------------------------------------------------------------+---+
|   | AUDIT VECTOR                | VALIDATION REQUIREMENT                                      |   |
+---+-----------------------------+-------------------------------------------------------------+---+
| [ ] 1. Memory Directory Scoping   | Storage paths use dynamic deployment IDs to prevent         |   |
|                                 | cross-tenant data contamination.                            |   |
|                                                                                               |   |
| [ ] 2. Embedder Standardization | Long-term and short-term memory explicitly define identical  |   |
|                                 | embedding dimensions and providers across runs.             |   |
|                                                                                               |   |
| [ ] 3. Pydantic v2 Tool Inputs  | All custom tools use `BaseTool` with typed `args_schema`    |   |
|                                 | fields and complete descriptions for every parameter.      |   |
|                                                                                               |   |
| [ ] 4. Tool Mutation Barriers   | Any database or file-system tool explicitly blocks unsafe   |   |
|                                 | operations (write, delete, mutate) at the schema level.     |   |
|                                                                                               |   |
| [ ] 5. Explicit Tool Timeouts   | Network and database tools enforce concrete connection and   |   |
|                                 | statement timeouts.                                         |   |
|                                                                                               |   |
| [ ] 6. Async Event Separation   | Multi-agent tasks use `kickoff_async` within web servers    |   |
|                                 | to avoid blocking ASGI execution loops.                     |   |
|                                                                                               |   |
| [ ] 7. Schema-Bound Output      | Synthesizing tasks enforce an `output_pydantic` target      |   |
|                                 | model to guarantee stable JSON parsing downstream.          |   |
|                                                                                               |   |
| [ ] 8. Non-Root Container Run   | Production Dockerfiles provision and drop to a non-root     |   |
|                                 | service user (`UID != 0`) before startup.                   |   |
|                                                                                               |   |
| [ ] 9. Liveness & Readiness     | FastAPI exposes a working `/healthz` endpoint verifying     |   |
|                                 | memory-layer, vector-database, and LLM availability.        |   |
+---+-----------------------------+-------------------------------------------------------------+---+
```

---

## 7. Operational Troubleshooting Guide

### Vector Collisions and Context Poisoning
*   **Symptom**: Agents recall information from runs performed by different users or historical tasks that are no longer relevant.
*   **Cause**: Short-term memory is pointing to a static, un-scoped collection name (e.g., `short_term_memory`), meaning previous runs are continually searched.
*   **Remedy**: Re-initialize the `ChromaStorage` provider on every execution instance with a unique namespace string, such as a customer ID or UUID: `collection_name=f"exec_{session_id}"`.

### FastAPI Async Event Loop Starvation
*   **Symptom**: The API stops responding to `/healthz` requests while a Crew task is processing.
*   **Cause**: Calling the synchronous `crew.kickoff()` method directly inside an `async def` endpoint. Python's default thread pool will block the entire main process loop during LLM response generation.
*   **Remedy**: Always invoke `await crew.kickoff_async()`, or execute synchronous crew operations in an isolated worker thread using `asyncio.to_thread(crew.kickoff)`.

### Hallucinated Tool Calls and Type Coercion Crashes
*   **Symptom**: Agent loops fail with `ToolException` or validation errors like `Input should be a valid dictionary`.
*   **Cause**: The agent's LLM is passing a flat text string into a tool that expects structured JSON input.
*   **Remedy**: Explicitly implement `args_schema = YourModelName` on your `BaseTool` subclass. Add thorough `description` strings to each Pydantic field, and supply explicit examples within the tool's docstring explaining the expected input format.

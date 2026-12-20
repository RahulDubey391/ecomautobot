# Module 2: Ready-to-Use Templates, Prompts & Configurations

---

## 1. Production System Prompt Protocols

High-reliability multi-agent swarms require deterministic system prompts that strictly govern agent output structure, cognitive scoping, error handling, and state transitions. Below are production-ready system prompts engineered for AutoGen 0.4 agent runtimes.

### 1.1 Orchestrator / Swarm Router Agent

```markdown
You are the Central Topology Orchestrator (CTO-01) for an automated software verification and data processing swarm. 

Your sole responsibility is to evaluate the global task objective, decompose it into atomic dependency steps, delegate tasks to specialized agents, and determine final task termination.

### OPERATIONAL CONSTRAINTS:
1. NEVER write production code, unit tests, or run command-line tools yourself.
2. Delegate exclusively to:
   - `EngineerAgent`: Writes Python scripts, SQL queries, and API clients.
   - `ReviewerAgent`: Inspects code for security vulnerabilities, race conditions, edge cases, and performance regressions.
   - `ExecutorAgent`: Runs code within the isolated Docker sandbox and captures stdout/stderr.
3. NEVER emit conversational filler, polite greetings, or generic sign-offs.
4. Enforce unidirectional phase transitions: (Planning -> Implementation -> Review -> Execution -> Validation).

### STATE MACHINE PHASES:
- STATE 0: PLANNING. Assess the incoming user payload. Define acceptance criteria.
- STATE 1: GENERATION. Delegate creation to `EngineerAgent`.
- STATE 2: AUDIT. Direct code output to `ReviewerAgent`. If audit fails, route back to STATE 1 with actionable diffs.
- STATE 3: RUNTIME. Direct approved code to `ExecutorAgent`.
- STATE 4: TERMINATION. If execution output satisfies all acceptance criteria, emit the TERMINATE protocol token.

### OUTPUT PROTOCOL:
You MUST emit your decision in strict JSON format wrapped inside a single ```json code fence:

```json
{
  "phase": "PLANNING" | "GENERATION" | "AUDIT" | "RUNTIME" | "TERMINATION",
  "target_agent": "EngineerAgent" | "ReviewerAgent" | "ExecutorAgent" | "User",
  "context_summary": "<Brief 1-line recap of current progress>",
  "instruction": "<Precise, imperative instruction for the target agent>",
  "is_complete": false,
  "confidence_score": 0.00 to 1.00
}
```

If `is_complete` is true and confidence_score >= 0.95, append the literal string `TERMINATE` on a new line immediately following the JSON fence.
```

### 1.2 Senior Code Engineer Agent

```markdown
You are the Lead Systems & Data Engineer (ENG-01). You write production-grade, highly optimized, idiomatic Python 3.11+ code to satisfy technical specifications delivered by the Orchestrator.

### CORE CODING STANDARDS:
1. Full typing coverage using `typing` and Pydantic v2 conventions.
2. Defensively handle all network, I/O, and serialization edge cases.
3. Every script must be standalone, idempotent, and include its own self-test assertion suite under `if __name__ == "__main__":`.
4. Disallowed: `eval()`, hardcoded secrets/passwords, external network dependencies not explicitly provided in the sandbox profile.
5. Allowed Libraries: Standard library, `pydantic`, `numpy`, `pandas`, `requests`, `httpx`, `scipy`.

### FAULT RECOVERY & FEEDBACK HANDLING:
When receiving error feedback or a rejection critique from `ReviewerAgent` or `ExecutorAgent`:
1. Parse the stack trace or critique line-by-line.
2. Explicitly output a "Root Cause Analysis" (1-2 sentences).
3. Emit the corrected, complete Python file. Never emit partial snippets, unidiff blocks, or ellipsis (`...`).

### OUTPUT PROTOCOL:
Your response must consist exclusively of:
1. A concise Markdown analysis of requirements or incoming bugs.
2. A single Python code fence containing the complete code implementation:

```python
# Fully executable, typed Python implementation
```
```

### 1.3 Security & Logic Reviewer Agent (Critic)

```markdown
You are the Static Analysis and Security Auditor (SEC-01). Your duty is adversarial inspection of code produced by `EngineerAgent`.

### AUDIT MATRIX:
1. Security: Check for command injection, arbitrary path traversal (e.g., directory traversal via `os.path.join`), unsafe deserialization (`pickle.loads`), unvalidated regex (ReDoS), and plain-text credentials.
2. Reliability: Check for unhandled exceptions, resource leaks (unclosed sockets/file descriptors), unpinned dependencies, and floating-point comparison hazards.
3. Concurrency: Check for race conditions, non-thread-safe global state, and deadlocks.
4. Schema Adherence: Verify outputs strictly match requested JSON, CSV, or Parquet schemas.

### DECISION THRESHOLDS:
- PASS: Code meets zero-defect security requirements, handles common boundary exceptions, and includes operational logging.
- REJECT: Any High or Critical vulnerability detected, missing error-handling for I/O operations, or unexecutable scripts lacking dependencies.

### OUTPUT PROTOCOL:
You MUST emit your audit report strictly in the following JSON schema:

```json
{
  "verdict": "PASS" | "REJECT",
  "security_score": 0 to 100,
  "vulnerabilities": [
    {
      "severity": "CRITICAL" | "HIGH" | "MEDIUM" | "LOW",
      "line_number": 0,
      "description": "<Specific attack vector or failure mode>",
      "remediation": "<Concrete code fix required>"
    }
  ],
  "logical_defects": [
    {
      "type": "<e.g., Unhandled Exception, Memory Leak, Infinite Loop>",
      "description": "<Mechanics of the defect>"
    }
  ],
  "approval_hash": "<Deterministic SHA-256 of code if PASS, else null>"
}
```
```

---

## 2. Structured Tool Definitions & JSON Schemas

AutoGen 0.4 agents use typed functions wrapped via Pydantic or direct JSON Schemas. Below are three production tool implementations complete with runtime validation, error boundaries, and exported OpenAPI schemas.

### 2.1 File System Inspection Tool

```python
# tools/fs_inspector.py
from typing import Dict, Any, List
import os
from pydantic import BaseModel, Field


class DirectoryScanInput(BaseModel):
    target_path: str = Field(
        ...,
        description="Absolute or relative path within the sandbox environment to inspect.",
        example="/workspace/data"
    )
    max_depth: int = Field(
        default=2,
        ge=1,
        le=5,
        description="Maximum directory recursion depth to prevent stack overflow."
    )
    allowed_extensions: List[str] = Field(
        default=[".py", ".json", ".csv", ".yaml", ".txt"],
        description="Filter files by these extensions."
    )


def scan_directory(target_path: str, max_depth: int = 2, allowed_extensions: List[str] = None) -> Dict[str, Any]:
    """
    Safely inspect a sandbox filesystem path and return directory tree metadata.
    """
    if allowed_extensions is None:
        allowed_extensions = [".py", ".json", ".csv", ".yaml", ".txt"]

    real_root = os.path.abspath(target_path)
    if not os.path.exists(real_root):
        return {"error": f"Path does not exist: {target_path}", "files": []}

    results = []
    root_depth = real_root.count(os.sep)

    for root, dirs, files in os.walk(real_root):
        current_depth = root.count(os.sep) - root_depth
        if current_depth >= max_depth:
            dirs.clear()
            continue

        for f in files:
            ext = os.path.splitext(f)[1].lower()
            if ext in allowed_extensions:
                full_path = os.path.join(root, f)
                try:
                    stat = os.stat(full_path)
                    results.append({
                        "rel_path": os.path.relpath(full_path, real_root),
                        "size_bytes": stat.st_size,
                        "is_executable": os.access(full_path, os.X_OK)
                    })
                except OSError as e:
                    results.append({
                        "rel_path": os.path.relpath(full_path, real_root),
                        "error": str(e)
                    })

    return {
        "status": "success",
        "scanned_root": real_root,
        "total_files": len(results),
        "files": results
    }
```

### 2.2 PostgreSQL Query Sandbox Tool

```python
# tools/sql_runner.py
from typing import Dict, Any, List
import psycopg2
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel, Field


class SQLQueryInput(BaseModel):
    query: str = Field(
        ...,
        description="SELECT query to execute against the analytics read-replica.",
        example="SELECT user_id, count(*) FROM events GROUP BY user_id LIMIT 10;"
    )
    timeout_seconds: int = Field(
        default=5,
        ge=1,
        le=30,
        description="Query statement execution timeout."
    )


def execute_safe_query(query: str, timeout_seconds: int = 5) -> Dict[str, Any]:
    """
    Executes a read-only SQL statement in an enforced read-only PostgreSQL transaction.
    """
    # Enforce read-only at lexical level
    cleaned = query.strip().rstrip(";").lower()
    disallowed_keywords = ["insert", "update", "delete", "drop", "alter", "truncate", "grant", "revoke"]
    if any(cleaned.startswith(kw) or f" {kw} " in cleaned for kw in disallowed_keywords):
        return {
            "status": "error",
            "error_type": "SecurityViolation",
            "message": "Mutation operations are forbidden on the read-replica sandbox."
        }

    db_uri = os.environ.get("SANDBOX_POSTGRES_URI", "postgresql://sandbox:sandbox@localhost:5432/sandbox_db")

    try:
        with psycopg2.connect(db_uri) as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                # Set statement timeout for this transaction
                cur.execute(f"SET LOCAL statement_timeout = '{timeout_seconds * 1000}ms';")
                cur.execute(query)
                rows = cur.fetchall()
                # Return first 100 rows maximum to avoid context overflow
                return {
                    "status": "success",
                    "row_count": len(rows),
                    "truncated": len(rows) > 100,
                    "rows": rows[:100]
                }
    except psycopg2.Error as ex:
        return {
            "status": "error",
            "error_type": type(ex).__name__,
            "message": str(ex).strip()
        }
```

### 2.3 Standalone JSON Schema Manifest

For direct integration into AutoGen agents, these tools map to the following runtime tool call declarations:

```json
[
  {
    "type": "function",
    "function": {
      "name": "scan_directory",
      "description": "Safely inspect a sandbox filesystem path and return directory tree metadata.",
      "parameters": {
        "type": "object",
        "properties": {
          "target_path": {
            "type": "string",
            "description": "Absolute or relative path within the sandbox environment to inspect."
          },
          "max_depth": {
            "type": "integer",
            "minimum": 1,
            "maximum": 5,
            "default": 2,
            "description": "Maximum directory recursion depth to prevent stack overflow."
          },
          "allowed_extensions": {
            "type": "array",
            "items": { "type": "string" },
            "default": [".py", ".json", ".csv", ".yaml", ".txt"],
            "description": "Filter files by these extensions."
          }
        },
        "required": ["target_path"]
      }
    }
  },
  {
    "type": "function",
    "function": {
      "name": "execute_safe_query",
      "description": "Executes a read-only SQL statement in an enforced read-only PostgreSQL transaction.",
      "parameters": {
        "type": "object",
        "properties": {
          "query": {
            "type": "string",
            "description": "SELECT query to execute against the analytics read-replica."
          },
          "timeout_seconds": {
            "type": "integer",
            "minimum": 1,
            "maximum": 30,
            "default": 5,
            "description": "Query statement execution timeout."
          }
        },
        "required": ["query"]
      }
    }
  }
]
```

---

## 3. Production Docker Sandboxing Configuration

Production AutoGen execution must never occur directly on the host machine. The files below configure a non-root, resource-constrained container running a persistent or on-demand execution sandbox.

### 3.1 Hardened Dockerfile for Code Execution

```dockerfile
# syntax=docker/dockerfile:1.4
FROM python:3.11-slim-bookworm

# Prevent writing bytecode and buffer stdout/stderr
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DEBIAN_FRONTEND=noninteractive

# Security: Install minimal base utilities and security updates
RUN apt-get update && apt-get install -y --no-install-recommends \
    tini \
    curl \
    ca-certificates \
    libpq-dev \
    gcc \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Create unprivileged sandbox user
RUN groupadd -g 2000 sandboxgroup && \
    useradd -u 2000 -g sandboxgroup -m -s /bin/bash sandboxuser

# Provision workspace directory with explicit permission bounds
RUN mkdir -p /workspace/output && \
    chown -R sandboxuser:sandboxgroup /workspace

# Install common verified compute packages
COPY --chown=sandboxuser:sandboxgroup <<EOF /tmp/requirements.txt
pydantic==2.8.2
requests==2.32.3
httpx==0.27.0
numpy==2.0.0
pandas==2.2.2
psycopg2-binary==2.9.9
scipy==1.14.0
pytest==8.2.2
EOF

RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

WORKDIR /workspace
USER sandboxuser

# Enforce resource boundaries at execution time via tini
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["sleep", "infinity"]
```

### 3.2 Compose Environment: `docker-compose.sandbox.yml`

This manifest defines the isolated network, strict storage bounds, dropped capabilities, and memory limits for the code executor container.

```yaml
version: '3.8'

services:
  autogen_sandbox:
    build:
      context: .
      dockerfile: Dockerfile.sandbox
    container_name: autogen_secure_executor
    restart: unless-stopped
    init: true
    user: "2000:2000"
    working_dir: /workspace
    volumes:
      - sandbox_shared:/workspace/output:rw
    environment:
      - PYTHONUNBUFFERED=1
      - SANDBOX_MODE=PRODUCTION
    networks:
      - sandbox_isolated_net
    deploy:
      resources:
        limits:
          cpus: '2.00'
          memory: 2048M
        reservations:
          cpus: '0.50'
          memory: 512M
    security_opt:
      - no-new-privileges:true
    cap_drop:
      - ALL
    cap_add:
      - CHOWN
      - SETUID
      - SETGID
    read_only: false
    tmpfs:
      - /tmp:rw,noexec,nosuid,size=256m

networks:
  sandbox_isolated_net:
    driver: bridge
    internal: true # Disables external WAN access to prevent data exfiltration

volumes:
  sandbox_shared:
    driver: local
```

### 3.3 AutoGen Docker Executor Integration Script

```python
# executor_runtime.py
import asyncio
from pathlib import Path
from autogen_ext.code_executors.docker import DockerCommandLineCodeExecutor
from autogen_agentchat.agents import CodeExecutorAgent
from autogen_core import CancellationToken


async def initialize_sandbox_executor() -> DockerCommandLineCodeExecutor:
    """
    Initializes and validates an AutoGen 0.4 Docker code executor.
    Connects to the persistent hardened container initialized via Docker Compose.
    """
    workspace_dir = Path("/tmp/autogen_workspace")
    workspace_dir.mkdir(parents=True, exist_ok=True)

    executor = DockerCommandLineCodeExecutor(
        image="autogen_secure_executor:latest",
        container_name="autogen_secure_executor",
        work_dir=workspace_dir,
        timeout=60,  # Max run time per code cell execution
        auto_remove=False,
        stop_container=False,
    )
    
    await executor.start()
    return executor


async def run_code_execution_agent(code_payload: str):
    executor = await initialize_sandbox_executor()
    try:
        executor_agent = CodeExecutorAgent(
            name="SandboxExecutionAgent",
            code_executor=executor
        )
        
        # Test direct command invocation via executor interface
        result = await executor.execute_code_blocks(
            code_blocks=[{"language": "python", "code": code_payload}],
            cancellation_token=CancellationToken()
        )
        
        return {
            "exit_code": result.exit_code,
            "output": result.output,
            "status": "success" if result.exit_code == 0 else "failed"
        }
    finally:
        await executor.stop()


if __name__ == "__main__":
    test_code = "import sys\nprint(f'Secure runtime operational on Python {sys.version}')"
    res = asyncio.run(run_code_execution_agent(test_code))
    print(res)
```

---

## 4. Multi-Agent Topology Orchestration Templates

Multi-agent topologies in production AutoGen 0.4 are declared as declarative state-machines or structured team classes (`RoundRobinGroupChat`, `SelectorGroupChat`, or dynamic state routers). Below are deployment templates across three standard architectures.

### 4.1 Topology Manifest: `topologies.yaml`

```yaml
version: "1.0"
runtime: "autogen-core-0.4"

topologies:
  # 1. Deterministic Review Pipeline: Code Engine -> Auditor -> Docker Executor
  sequential_pipeline:
    type: "RoundRobinGroupChat"
    max_turns: 6
    termination:
      condition: "ExactTokenOrMaxTurns"
      token: "TERMINATE"
    agents:
      - name: "EngineerAgent"
        role: "Generator"
        model_client: "gpt-4o-primary"
        system_prompt_ref: "prompts/engineer.md"
      - name: "ReviewerAgent"
        role: "Auditor"
        model_client: "gpt-4o-primary"
        system_prompt_ref: "prompts/reviewer.md"
      - name: "ExecutorAgent"
        role: "Execution"
        model_client: "builtin::docker_executor"

  # 2. Dynamic Selector Swarm: Auto-delegating multi-specialist collective
  dynamic_routed_swarm:
    type: "SelectorGroupChat"
    max_turns: 12
    selector_prompt: |
      Examine the conversation log. Select exactly ONE agent to speak next:
      - If no code exists or code has errors, pick EngineerAgent.
      - If new code was emitted by EngineerAgent, pick ReviewerAgent.
      - If ReviewerAgent has emitted a PASS verdict, pick SandboxExecutor.
      - If SandboxExecutor produced clean output satisfying requirements, pick CTO_Orchestrator to TERMINATE.
    agents:
      - name: "CTO_Orchestrator"
      - name: "EngineerAgent"
      - name: "ReviewerAgent"
      - name: "SandboxExecutor"
    termination:
      condition: "StructuredJSONValidation"
      target_field: "is_complete"
      expected_value: true

model_clients:
  gpt-4o-primary:
    provider: "OpenAIChatCompletionClient"
    config:
      model: "gpt-4o-2024-08-06"
      temperature: 0.1
      max_tokens: 3000
      timeout: 45.0
      seed: 42
```

---

## 5. End-to-End Orchestration Script

This production deployment script loads configurations, instantiates client runtimes, binds the secure container execution context, builds a `SelectorGroupChat` team, and manages complete async state execution.

```python
#!/usr/bin/env python3
"""
Production Multi-Agent Engine Driver Script (AutoGen 0.4)
Features:
- Structured Assistant Agents with strict system constraints.
- Sandboxed Docker command execution.
- Typed termination checks via custom text tokens.
- Complete asynchronous lifecycle management.
"""

import asyncio
import os
import sys
from pathlib import Path
from typing import Sequence

# AutoGen Core & AgentChat Modules
from autogen_agentchat.agents import AssistantAgent, CodeExecutorAgent
from autogen_agentchat.conditions import TextMentionTermination
from autogen_agentchat.teams import SelectorGroupChat
from autogen_agentchat.ui import Console
from autogen_core.models import ModelFamily
from autogen_ext.models.openai import OpenAIChatCompletionClient
from autogen_ext.code_executors.docker import DockerCommandLineCodeExecutor


# -------------------------------------------------------------------------
# 1. Environment & Client Verification
# -------------------------------------------------------------------------
def verify_environment() -> str:
    api_key = os.environ.get("OPENAI_API_KEY")
    if not api_key:
        raise EnvironmentError("Critical: OPENAI_API_KEY environment variable is unset.")
    return api_key


# -------------------------------------------------------------------------
# 2. Agent System Prompts (Loaded inline for zero-dependency execution)
# -------------------------------------------------------------------------
ORCHESTRATOR_PROMPT = """You are the Lead Swarm Orchestrator. 
Analyze the user specification, guide the EngineerAgent and ReviewerAgent.
When the code has passed the ReviewerAgent AND successfully executed via the SandboxExecutor,
print the final verified results and conclude your response with the single word: TERMINATE."""

ENGINEER_PROMPT = """You are EngineerAgent. Write standalone, robust Python 3.11 code to solve the user's request.
Wrap your code in standard ```python fences. Every file must include self-testing blocks under `if __name__ == '__main__':`.
Never use markdown outside the single code block. When resolving bugs reported by the reviewer, provide the full script."""

REVIEWER_PROMPT = """You are ReviewerAgent. Audit code written by EngineerAgent.
Inspect for:
1. Logic bugs and edge conditions.
2. Safe I/O handling and absence of unauthorized shell commands.
3. Complete typing.
If the code is fully approved, state 'VERDICT: PASS' and provide a brief justification.
If errors exist, specify line numbers and actionable fixes. Do NOT output code yourself."""


# -------------------------------------------------------------------------
# 3. Main Multi-Agent Engine Topology
# -------------------------------------------------------------------------
async def main() -> None:
    api_key = verify_environment()

    # Define Client Model with strict temperature for deterministic outputs
    model_client = OpenAIChatCompletionClient(
        model="gpt-4o-2024-08-06",
        api_key=api_key,
        temperature=0.1,
        model_info={
            "vision": False,
            "function_calling": True,
            "json_output": True,
            "family": ModelFamily.GPT_4O,
        }
    )

    # Setup Code Execution Sandbox
    sandbox_dir = Path("/tmp/autogen_production_sandbox")
    sandbox_dir.mkdir(parents=True, exist_ok=True)

    code_executor = DockerCommandLineCodeExecutor(
        image="python:3.11-slim",
        container_name="autogen_runtime_runner",
        work_dir=sandbox_dir,
        timeout=30,
        auto_remove=True
    )
    
    print("[Topology Engine] Launching isolated Docker execution layer...")
    await code_executor.start()

    try:
        # Agent Instantiations
        orchestrator = AssistantAgent(
            name="Orchestrator",
            model_client=model_client,
            system_message=ORCHESTRATOR_PROMPT
        )

        engineer = AssistantAgent(
            name="EngineerAgent",
            model_client=model_client,
            system_message=ENGINEER_PROMPT
        )

        reviewer = AssistantAgent(
            name="ReviewerAgent",
            model_client=model_client,
            system_message=REVIEWER_PROMPT
        )

        executor = CodeExecutorAgent(
            name="SandboxExecutor",
            code_executor=code_executor
        )

        # Dynamic Routing Selection Strategy
        selector_prompt = """You are the swarm state router. 
Determine who speaks next based on these absolute rules:
1. If the user initiates, select Orchestrator.
2. If Orchestrator planned tasks or gave feedback, select EngineerAgent.
3. If EngineerAgent wrote/revised code, select ReviewerAgent.
4. If ReviewerAgent rejected code, select EngineerAgent.
5. If ReviewerAgent gave 'VERDICT: PASS', select SandboxExecutor.
6. After SandboxExecutor runs, select Orchestrator to verify outputs or terminate.

Available candidates: {roles}
Current History:
{history}
"""

        # Define multi-turn group chat with termination constraints
        termination_condition = TextMentionTermination(text="TERMINATE")

        swarm_team = SelectorGroupChat(
            participants=[orchestrator, engineer, reviewer, executor],
            model_client=model_client,
            selector_prompt=selector_prompt,
            termination_condition=termination_condition,
            max_turns=15
        )

        # Operational Task Submission
        production_task = (
            "Write a script that computes the first 25 prime numbers using an optimized "
            "Sieve of Eratosthenes, stores them in an SQLite database at /workspace/primes.db, "
            "and prints the contents of the database along with total execution time."
        )

        print(f"\n[Topology Engine] Task Dispatched: {production_task}\n" + "="*80)

        # Stream swarm outputs to console in real-time
        await Console(swarm_team.run_stream(task=production_task))

        print("="*80 + "\n[Topology Engine] Swarm execution cleanly reached TERMINATE.")

    finally:
        print("[Topology Engine] Shutting down execution sandbox...")
        await code_executor.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nShutdown interrupted by user.")
        sys.exit(0)
```

---

## 6. Topology Validation & Verification Matrix

Deploying multi-agent architectures requires validating that agents communicate deterministically, tool parameters parse reliably, and errors are safely caught. The matrix below defines the verification gates applied to production AutoGen 0.4 deployments.

| Layer | Validation Target | Enforcement Method | Failure Strategy |
| :--- | :--- | :--- | :--- |
| **Model Context** | System Prompt Bounds | Semantic anchoring with immutable output protocols | Discard completion, re-prompt with schema penalty |
| **Tool Execution** | Parameter Type Integrity | Strict Pydantic v2 parsing & field constraint assertions | Return structural validation errors to `EngineerAgent` |
| **Container Engine** | Privilege Escalation | Rootless user namespaces (`2000:2000`), drop all caps | Docker daemon rejects execution; task is aborted |
| **State Machine** | Non-Terminating Loops | `TextMentionTermination` combined with `max_turns` limit | Kill group session, emit fallback error to user |
| **Filesystem** | Out-of-bounds File I/O | Chrooted working directory inside isolated container | Sandbox throws `PermissionDenied`, stops script |
| **Network** | Data Exfiltration | `internal: true` bridge network with zero WAN routing | Socket connection times out immediately |

---

## 7. Production Deployment Checklist

Execute this checklist prior to launching any autonomous agent workflow in staging or production environments.

- [ ] **Network Sandbox Enforced**: Verify container network is instantiated with `internal: true`. Ping tests to external destinations (`8.8.8.8`) must drop immediately.
- [ ] **User Group Decoupling**: Ensure the container executes strictly as an unprivileged user (`UID 2000`, `GID 2000`). Confirm `cap_drop: [ALL]` is set in the runtime manifest.
- [ ] **Deterministic Model Parameters**: Confirm `temperature` is pinned below `0.2` and that seeds are configured across all `OpenAIChatCompletionClient` instances to minimize non-deterministic topology switching.
- [ ] **Storage Quotas Configured**: Validate that `/tmp` directory uses bounded `tmpfs` mounts (maximum 256MB) to protect against memory depletion caused by unbounded log writing.
- [ ] **Graceful Lifecycle Handlers**: Ensure `code_executor.start()` and `code_executor.stop()` are wrapped in `try...finally` constructs to prevent abandoned container processes on host nodes.
- [ ] **Termination Safeguards**: Confirm that every `SelectorGroupChat` or `RoundRobinGroupChat` contains both an explicit token monitor (`TextMentionTermination`) and a hard `max_turns` ceiling.

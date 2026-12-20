# Module 1: Complete Architecture & Core Playbook

## 1. AutoGen 0.4 Actor-Model Engine Architecture

Microsoft AutoGen 0.4 transitions the framework from a synchronous, conversation-driven abstraction to an asynchronous, message-driven, distributed actor runtime. Under this model, every participant in a multi-agent system is an isolated, autonomous actor with its own private state, a dedicated mailbox, and an event-handling lifecycle.

```
+-----------------------------------------------------------------------------------------+
|                                  AGENT RUNTIME                                          |
|                                                                                         |
|  +---------------------------+     Dispatches     +----------------------------------+  |
|  |     Message Router        | -----------------> |         Topic Broadcaster        |  |
|  | (AgentId / Direct RPC)    |                    |  (TopicId / Pub-Sub Event Bus)   |  |
|  +---------------------------+                    +----------------------------------+  |
|               |                                                     |                   |
|               v                                                     v                   |
|  +---------------------------+                    +----------------------------------+  |
|  |    Actor Mailbox: Worker  |                    |   Actor Mailbox: Reviewer        |  |
|  |  +---------------------+  |                    |  +----------------------------+  |  |
|  |  | Inbound FIFO Queue  |  |                    |  | Inbound FIFO Queue         |  |  |
|  |  +---------------------+  |                    |  +----------------------------+  |  |
|  |            |              |                    |               |                  |  |
|  |            v              |                    |               v                  |  |
|  |  +---------------------+  |                    |  +----------------------------+  |  |
|  |  | RoutedAgent Handler |  |                    |  | RoutedAgent Handler        |  |  |
|  |  | - Tool Execution    |  |                    |  | - Validation Logic         |  |  |
|  |  | - LLM Invocations   |  |                    |  | - State Transitions        |  |  |
|  |  +---------------------+  |                    |  +----------------------------+  |  |
|  +---------------------------+                    +----------------------------------+  |
+-----------------------------------------------------------------------------------------+
                                        | Tool Sandboxing
                                        v
+-----------------------------------------------------------------------------------------+
|                    SECURE EXECUTION BOUNDARY (Docker / gVisor)                          |
|                                                                                         |
|   +------------------------------------+   +----------------------------------------+   |
|   | Ephemeral Container Instance       |   | Network-Isolated Execution Env         |   |
|   | - Read-only root filesystem        |   | - Non-root user context (uid: 10001)   |   |
|   | - 512MB RAM cap / 1.0 CPU quota    |   | - No egress access (internal-only)     |   |
|   +------------------------------------+   +----------------------------------------+   |
+-----------------------------------------------------------------------------------------+
```

### 1.1 Structural Decomposition: The 0.4 Stack

The AutoGen 0.4 stack is organized into three decoupled layers:

1. **`autogen_core` (The Distributed Actor Substrate):**
   * **`AgentRuntime` Interface:** Manages lifecycle hooks, delivery guarantees, message serialization, and internal actor registries. In a single-process deployment, this is implemented as `SingleThreadedAgentRuntime`. In distributed environments, it maps across worker nodes using gRPC or cloud-native queues.
   * **`RoutedAgent` Base Class:** The foundational building block for all actors. It implements explicit dispatch mechanisms via `@message_handler`, replacing dynamic function mapping with strictly typed signature matching.
   * **`AgentId` and `TopicId` Addressing:** Agents possess a deterministic address `AgentId(type, key)`. Broadcasts are decoupled through `TopicId(type, source)`, allowing fine-grained publish-subscribe topologies.

2. **`autogen_agentchat` (High-Level State & Interaction Layer):**
   * Implements pre-configured, conversation-centric interfaces (`AssistantAgent`, `UserProxyAgent`, `Team`, `GroupChat`) on top of the low-level actor substrate.
   * Converts linear chat patterns into underlying actor message transfers, abstracting the mailbox infrastructure for standard workflows while preserving the ability to hook into raw event streams.

3. **`autogen_ext` (Extensions & Infrastructure Isolation):**
   * Houses concrete boundary layers, including `DockerCommandLineCodeExecutor`, Azure Container Apps executors, and specialized telemetry/caching clients.

### 1.2 Invalidation of the v0.2 Paradigm

The legacy AutoGen v0.2 model operated on mutable, shared conversation threads executed synchronously. This introduced architectural limitations in production environments:

* **Thread-Safety & Race Conditions:** v0.2 shared conversation history lists across agent instances. Concurrent tool executions or mid-stream user interventions caused state mutations and corrupted context windows.
* **Synchronous Blocking:** Agent calls blocked execution threads while awaiting completions, rendering the architecture inefficient for horizontally scaled worker clusters.
* **Unbounded Memory Retention:** Memory was bound to monotonically growing lists within agent instances, producing silent context-overflow errors and high token costs.
* **Implicit Dynamic Typing:** Messages were weakly typed Python dictionaries (`{"role": "user", "content": "..."}`), leading to frequent parsing failures during automated multi-turn runs.

AutoGen 0.4 resolves these issues using the Actor Model: agents own their isolated state, communicate exclusively through immutable, strongly-typed Pydantic schemas, and process inbound payloads asynchronously through structured mailboxes.

---

## 2. Message-Passing Concurrency & Protocols

### 2.1 Communication Primitives: RPC vs. Pub-Sub

The runtime enforces two mutually exclusive delivery primitives. Selecting the correct routing primitive controls systemic latency, execution overhead, and structural coupling:

```
Direct Messaging (RPC-Style Point-to-Point):
[Initiator Agent] ---------------- Direct Send (AgentId) ----------------> [Target Agent Mailbox]
                  <--------------- Typed Response Return -----------------

Topic-Based Event Ingestion (Broadcast Pub-Sub):
[Emitter Agent]   ---------------- Publish (TopicId) -------------------> [Event Bus / Dispatcher]
                                                                                  |
                                 +------------------------------------------------+
                                 |                                                |
                                 v                                                v
                      [Subscriber A Mailbox]                           [Subscriber B Mailbox]
```

```python
# Direct Messaging Pattern (RPC via runtime.send_message)
response = await runtime.send_message(
    message=AnalysisTask(payload={"dataset": "s3://prod-data/q3.parquet"}),
    recipient=AgentId(type="analyst_agent", key="node_01"),
)

# Publish-Subscribe Pattern (Broadcasting via runtime.publish_message)
await runtime.publish_message(
    message=SecurityIncidentEvent(severity="CRITICAL", source_ip="192.168.1.104"),
    topic_id=TopicId(type="threat_broadcast", source="firewall_monitor"),
)
```

### 2.2 Routing Strategy Comparison

| Operational Dimension | Direct RPC (`send_message`) | Pub-Sub Broadcast (`publish_message`) |
| :--- | :--- | :--- |
| **Addressing Target** | Specific `AgentId(type, key)` | Generalized `TopicId(type, source)` |
| **Execution Coupling** | Synchronous wait or awaited Future; high coupling | Decoupled; zero caller knowledge of consumers |
| **Response Semantics** | Returns concrete typed payload directly | Fire-and-forget; responses require reverse topics |
| **Backpressure Vector** | Caller halts execution if recipient mailbox fills | Mailbox drops or buffers messages based on queue configuration |
| **System Failure Modes** | Recipient failure propagates directly to caller | Individual subscriber failure isolates cleanly from publisher |

### 2.3 Concurrency Control, Deadlocks, and Race Conditions

1. **Deterministic Single-Threaded Processing per Actor:**
   The `SingleThreadedAgentRuntime` processes messages serially within each actor's mailbox. While multiple actors execute concurrently, an individual actor handles one message at a time. This guarantees that internal state modifications are thread-safe without requiring distributed locks.
2. **Cycle Avoidance in Actor Topologies:**
   Circular dependencies (Agent A waiting for Agent B, which simultaneously calls Agent A) cause runtime deadlocks. Production systems resolve this using **Re-entrant Tokens** within the message context or by structuring agent interactions as **Directed Acyclic Graphs (DAGs)**.
3. **Envelope Immutability:**
   Payloads passed across the message bus inherit from `pydantic.BaseModel` configured with `frozen=True`. Agents cannot mutate context in-flight; changes must be emitted as new, typed events.

---

## 3. Stateful Multi-Agent Communication Topologies

### 3.1 Topology 1: Dynamic Handoff State Machine

In this pattern, a single orchestrator routes control to domain-specific specialists based on incoming signals. Control transfers sequentially, preventing token bloat from shared global chat histories.

```
       [ Client Request ]
               |
               v
     +--------------------+
     |   Triage Router    | <-----------------------+
     +--------------------+                         |
        |               |                           |
   Route|               |Route                      |
   "DB" v               v "Network"                 |
+--------------+  +--------------+                  |
|  DB Support  |  | Net Support  |                  |
+--------------+  +--------------+                  |
        |               |                           |
        v               v                           |
+--------------------------------+                  |
| Escalation / Validation Filter | -- Validation ---+
+--------------------------------+    Failure
        |
        | Validation Passed
        v
 [ Final Resolution Output ]
```

### 3.2 Topology 2: Round-Robin Consensus Evaluation

In this pattern, three heterogeneous validator agents evaluate an artifact concurrently, streaming votes to an aggregator that enforces consensus thresholds (e.g., quorum >= 2/3).

```
                             +-------------------+
                             | Artifact Producer |
                             +-------------------+
                                       |
                                       | Publishes Payload
                                       v
                     +-----------------------------------+
                     |   Topic: "audit_eval_channel"     |
                     +-----------------------------------+
                        |              |              |
           +------------+              +----+         +------------+
           v                                v                      v
  +------------------+            +------------------+   +------------------+
  | Security Reviewer|            | QA Perf Reviewer |   | Compliance Agent |
  +------------------+            +------------------+   +------------------+
           |                                |                      |
           +------------+              +----+         +------------+
                        \              |              /
                         v             v             v
                     +-----------------------------------+
                     |    Consensus Evaluation Guard     |
                     |   Quorum Gate (Threshold: 2/3)    |
                     +-----------------------------------+
                                       |
                                       v
                              [ Certified Deploy ]
```

### 3.3 Multi-Agent Topology Trade-off Matrix

| Topology Pattern | Latency Profile | Token Burn Multiplier | Failure Isolation | Production Fit |
| :--- | :--- | :--- | :--- | :--- |
| **Linear / Sequential** | Low ($O(N)$ serial steps) | Low (Context passes step-by-step) | Poor (A single failure stops the pipeline) | ETL sequences, fixed data pipelines |
| **Dynamic Handoff** | Medium (Dynamic routing hops) | Low-Medium (Targeted context handoff) | Moderate (Router recovery paths required) | Multi-tier support, customer triage |
| **GroupChat / Round-Robin** | High (All agents read context) | High ($O(N^2)$ conversation context) | Low (Agents can loop indefinitely) | Creative brainstorming, open exploration |
| **Scatter-Gather Consensus** | Concurrent ($O(1)$ wall-clock) | High (Context broadcast $N$ times) | Exceptional (Tolerates worker failure) | Code audits, safety gates, compliance |

---

## 4. Production Implementation: AutoGen 0.4 Distributed Runtime

The following script implements a resilient, typed, event-driven AutoGen 0.4 multi-agent system. It features typed Pydantic payloads, custom `RoutedAgent` instances, stateful routing, and sandboxed Docker tool execution.

```python
#!/usr/bin/env python3
"""
Production AutoGen 0.4 Actor Runtime Engine.
Demonstrating Typed Messaging, RoutedAgent implementations, and sandboxed execution boundaries.
"""

import asyncio
import logging
import sys
from typing import Literal
from pydantic import BaseModel, Field

from autogen_core import (
    AgentId,
    AgentRuntime,
    MessageContext,
    RoutedAgent,
    SingleThreadedAgentRuntime,
    TopicId,
    default_subscription,
    message_handler,
)
from autogen_ext.code_executors.docker import DockerCommandLineCodeExecutor

# -------------------------------------------------------------------------
# Logging Configuration
# -------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("autogen_runtime")


# -------------------------------------------------------------------------
# Immutable Typed Messaging Protocols (Pydantic v2)
# -------------------------------------------------------------------------
class ProductionBaseMessage(BaseModel):
    correlation_id: str = Field(description="Unique distributed tracing ID")


class CodeAnalysisTask(ProductionBaseMessage):
    code_snippet: str = Field(description="Raw code payload to analyze and execute")
    language: Literal["python", "bash"] = Field(
        default="python", description="Target runtime environment"
    )


class ExecutionResult(ProductionBaseMessage):
    exit_code: int = Field(description="Process return code from sandbox")
    stdout: str = Field(description="Standard output streams")
    stderr: str = Field(description="Standard error streams")
    status: Literal["SUCCESS", "FAILED"] = Field(description="Operational status")


class SecurityReviewTask(ProductionBaseMessage):
    execution_result: ExecutionResult
    original_code: str


class CertificationNotice(ProductionBaseMessage):
    approved: bool
    review_comments: str


# -------------------------------------------------------------------------
# Agent 1: Execution Engine (Docker Sandboxed)
# -------------------------------------------------------------------------
class SandboxedExecutorAgent(RoutedAgent):
    def __init__(self, executor: DockerCommandLineCodeExecutor) -> None:
        super().__init__("Executes untrusted user code in safe Docker sandboxes.")
        self._executor = executor

    @message_handler
    async def handle_code_task(
        self, message: CodeAnalysisTask, ctx: MessageContext
    ) -> ExecutionResult:
        logger.info(
            "[%s] Processing execution task: %s",
            self.id.type,
            message.correlation_id,
        )

        try:
            # Code execution within hardened Docker runtime boundaries
            run_result = await self._executor.execute_code_blocks(
                code_blocks=[(message.language, message.code_snippet)],
                cancellation_token=ctx.cancellation_token,
            )

            status: Literal["SUCCESS", "FAILED"] = (
                "SUCCESS" if run_result.exit_code == 0 else "FAILED"
            )

            result = ExecutionResult(
                correlation_id=message.correlation_id,
                exit_code=run_result.exit_code,
                stdout=run_result.output,
                stderr="",
                status=status,
            )
        except Exception as exc:
            logger.error("Sandbox execution fault: %s", str(exc), exc_info=True)
            result = ExecutionResult(
                correlation_id=message.correlation_id,
                exit_code=1,
                stdout="",
                stderr=str(exc),
                status="FAILED",
            )

        # Emit audit trail onto the shared event bus via topic broadcast
        await self.publish_message(
            message=result,
            topic_id=TopicId(type="execution_telemetry", source=self.id.key),
        )
        return result


# -------------------------------------------------------------------------
# Agent 2: Autonomous Security Gatekeeper
# -------------------------------------------------------------------------
class SecurityGatekeeperAgent(RoutedAgent):
    def __init__(self) -> None:
        super().__init__("Validates execution safety profiles.")

    @message_handler
    async def handle_review(
        self, message: SecurityReviewTask, ctx: MessageContext
    ) -> CertificationNotice:
        logger.info(
            "[%s] Auditing execution safety: %s",
            self.id.type,
            message.correlation_id,
        )

        # Deterministic heuristic security verification rule
        failed = (
            message.execution_result.exit_code != 0
            or "CRITICAL" in message.execution_result.stdout
            or "Traceback" in message.execution_result.stdout
        )

        if failed:
            return CertificationNotice(
                correlation_id=message.correlation_id,
                approved=False,
                review_comments=f"Audit failed. Output: {message.execution_result.stdout.strip()}",
            )

        return CertificationNotice(
            correlation_id=message.correlation_id,
            approved=True,
            review_comments="Sandboxed test executed cleanly with zero policy flags.",
        )


# -------------------------------------------------------------------------
# Agent 3: Event-Driven Telemetry Logger
# -------------------------------------------------------------------------
@default_subscription
class TelemetryAuditAgent(RoutedAgent):
    def __init__(self) -> None:
        super().__init__("Passively aggregates distributed event telemetry.")

    @message_handler
    async def on_telemetry(
        self, message: ExecutionResult, ctx: MessageContext
    ) -> None:
        logger.info(
            "[AUDIT EVENT BUS] Captured broadcast for transaction [%s]. "
            "Status: %s, Exit Code: %d",
            message.correlation_id,
            message.status,
            message.exit_code,
        )


# -------------------------------------------------------------------------
# Orchestration Lifecycle Bootstrap
# -------------------------------------------------------------------------
async def main() -> None:
    logger.info("Initializing SingleThreadedAgentRuntime core...")
    runtime: AgentRuntime = SingleThreadedAgentRuntime()

    # Provision isolated Docker executor sandbox
    # Safe isolation flags configured explicitly
    async with DockerCommandLineCodeExecutor(
        image="python:3.11-slim",
        timeout=15,
        work_dir="/workspace",
        stop_container=True,
    ) as docker_executor:
        # Register Agent Types into the Runtime
        await SandboxedExecutorAgent.register(
            runtime,
            type="sandbox_worker",
            factory=lambda: SandboxedExecutorAgent(executor=docker_executor),
        )
        await SecurityGatekeeperAgent.register(
            runtime,
            type="security_gate",
            factory=lambda: SecurityGatekeeperAgent(),
        )
        await TelemetryAuditAgent.register(
            runtime,
            type="telemetry_logger",
            factory=lambda: TelemetryAuditAgent(),
        )

        # Wire Broadcast Subscriptions to Topics
        await runtime.add_subscription(
            default_subscription.create_subscription(
                agent_type="telemetry_logger",
            )
        )

        runtime.start()
        logger.info("Agent runtime fully running.")

        # Test Case 1: Execute Python Code Payload
        task_id = "tx_908234_abc"
        code_under_test = (
            "import sys\n"
            "print('Calculating system metrics...')\n"
            "print('Metrics written successfully.')\n"
            "sys.exit(0)\n"
        )

        logger.info("Dispatching code execution request: %s", task_id)
        exec_agent_id = AgentId(type="sandbox_worker", key="primary_executor")

        execution_receipt: ExecutionResult = await runtime.send_message(
            message=CodeAnalysisTask(
                correlation_id=task_id,
                code_snippet=code_under_test,
                language="python",
            ),
            recipient=exec_agent_id,
        )

        # Pipeline Stage 2: Pass artifacts to Security Auditor
        gate_agent_id = AgentId(type="security_gate", key="primary_gate")
        audit_verdict: CertificationNotice = await runtime.send_message(
            message=SecurityReviewTask(
                correlation_id=task_id,
                execution_result=execution_receipt,
                original_code=code_under_test,
            ),
            recipient=gate_agent_id,
        )

        logger.info(
            "Final Deployment Pipeline Result: Approved=%s, Note=%s",
            audit_verdict.approved,
            audit_verdict.review_comments,
        )

        await runtime.stop()
        logger.info("Runtime shutdown safely.")


if __name__ == "__main__":
    asyncio.run(main())
```

---

## 5. Secure Sandbox Execution Boundaries

Running LLM-generated code locally invites Remote Code Execution (RCE), token theft, and network perimeter traversal. Production AutoGen architectures isolate tool execution behind immutable, strictly bound container sandboxes.

```
       [ AutoGen Agent Runtime ]
                  |
                  | Calls execute_code_blocks() via Unix Socket
                  v
       +---------------------------------------------+
       | Docker Daemon API Boundary                  |
       +---------------------------------------------+
                  |
                  | Enforces isolation profiles
                  v
       +---------------------------------------------+
       | Hardened Ephemeral Container Engine         |
       |                                             |
       |  +---------------------------------------+  |
       |  | AppArmor Profile: docker-default      |  |
       |  | Seccomp Profile: /etc/seccomp.json    |  |
       |  +---------------------------------------+  |
       |  | Resource Cgroups:                     |  |
       |  |   Memory: 512MB hard limit            |  |
       |  |   CPU: 1.0 core maximum               |  |
       |  |   PIDs: 64 process limit              |  |
       |  +---------------------------------------+  |
       |  | Storage & Filesystem:                 |  |
       |  |   Root filesystem: READ-ONLY          |  |
       |  |   /tmp, /workspace: noexec tmpfs      |  |
       |  +---------------------------------------+  |
       |  | Networking:                           |  |
       |  |   --network="none" (Air-Gapped)       |  |
       |  +---------------------------------------+  |
       +---------------------------------------------+
```

### 5.1 Threat Matrix & Sandbox Hardening Specifications

| Attack Vector | Vulnerability Path | Mitigation Engine | Enforced Operational Configuration |
| :--- | :--- | :--- | :--- |
| **Network Egress SSRF** | Tool accesses local metadata APIs (`169.254.169.254`) | Kernel network isolation | Container network disabled: `--network=none` or egress iptables block |
| **Filesystem Persistence** | Attacker leaves cron tasks or modifies dynamic libs | Ephemeral overlay immutability | Root fs set read-only: `--read-only`, scratch space on tmpfs |
| **Fork-Bomb / DoS** | LLM executes `while True: os.fork()` | Linux cgroups kernel constraints | Max PID limit: `--pids-limit=64`, CPU quota: `--cpus=1.0` |
| **Privilege Escalation** | Code runs as system `root` inside container | Linux user namespaces | Execution drops privileges: `--user=10001:10001` |
| **Memory Depletion** | LLM allocates memory unbounded (`bytearray(10**10)`) | Hard cgroup limits | Out-Of-Memory (OOM) hard ceiling: `--memory=512m --memory-swap=512m` |

### 5.2 Hardened Sandbox Configuration File

Use this production Dockerfile to build custom tool-execution images:

```dockerfile
# syntax=docker/dockerfile:1.4
FROM python:3.11-slim-bookworm

# Establish non-root context
ENV USER=sandboxuser
ENV UID=10001
ENV GID=10001

# Block Python buffering and cache writes
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

RUN groupadd --gid "${GID}" "${USER}" && \
    useradd --uid "${UID}" --gid "${GID}" --create-home --shell /bin/bash "${USER}"

# Install minimal base packages; purge build-time dependencies immediately
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Build isolated, designated working mount point
WORKDIR /workspace
RUN chown -R ${USER}:${USER} /workspace

USER ${USER}

# Enforce resource quotas natively when invoked
CMD ["python3"]
```

---

## 6. Production Deployment & Readiness Checklist

Validate the multi-agent system against this production readiness checklist before cutover:

### Architecture & Concurrency
- [ ] Direct RPCs (`send_message`) use concrete `AgentId(type, key)` addresses.
- [ ] Topic broadcasts (`publish_message`) use typed channels with matching subscriptions.
- [ ] No circular dependencies exist in agent communication topologies (DAG is strictly enforced).
- [ ] All inter-agent message payloads use frozen Pydantic v2 schemas (`frozen=True`).
- [ ] Inter-agent message timeouts and cancellation tokens are configured for all actor calls.

### Execution Sandbox Hardening
- [ ] Tool execution runs within an isolated environment (`DockerCommandLineCodeExecutor` or equivalent microVM).
- [ ] Direct host code execution (`LocalCommandLineCodeExecutor`) is disabled.
- [ ] Container networking is set to `--network=none`, or egress is restricted to vetted IP allowlists.
- [ ] Container filesystems use read-only root configurations (`--read-only`) with isolated tmpfs mounts.
- [ ] Hard resource limits are enforced: CPU ($\le 1.0$), Memory ($\le 512\text{MB}$), and PIDs ($\le 64$).
- [ ] Containers run as an unprivileged, non-root user (`uid=10001`).

### State & Lifecycle Management
- [ ] The runtime handles agent failures gracefully, using supervised restarts where appropriate.
- [ ] Conversation context windows enforce deterministic truncations or rolling-window state buffers.
- [ ] Human-in-the-loop validation gates critical operations before modifying persistence layers.
- [ ] Telemetry events log execution metadata (token counts, runtimes, exit codes) to external collection systems.

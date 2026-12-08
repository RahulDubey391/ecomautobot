# Module 4: Token Optimization, Guardrails & Production Audit Rubrics

Deploying multi-agent architectures into production environments introduces failure modes unseen in single-prompt completions: recursive tool loops, manager delegation ping-pong, rapid token compounding, and cascading hallucinations. 

This guide covers operational checklists, defensive code implementations, fallback mechanics, and cost models to make your CrewAI deployments production-ready.

---

## 1. Pre-Flight Production Launch Checklist

Every crew deployed to an internet-facing API, event queue, or automated cron trigger must satisfy 100% of the following audit gates.

| Gate ID | Domain | Audit Checkpoint | Verification Method | Hard Fail Criteria |
| :--- | :--- | :--- | :--- | :--- |
| **CFG-01** | Architecture | Explicit Process Control | Inspect `Crew(process=...)` instantiation. | `Process.hierarchical` configured without a designated `manager_llm`. |
| **CFG-02** | Execution | Iteration Hard Caps | Inspect `Agent(max_iter=...)` and `max_execution_time`. | Any agent running with `max_iter > 15` or `max_execution_time=None`. |
| **CFG-03** | Tooling | Tool Return Sanitization | Validate tool output schemas and truncation logic. | Raw JSON payloads $> 8,000$ characters injected into context. |
| **CFG-04** | Tooling | Error Handling Blocks | Inspect `@tool` definitions for `try/except` captures. | Unhandled exceptions bubble up and terminate the entire crew runtime. |
| **MEM-01** | Persistence | Memory Eviction Strategy | Inspect short-term/long-term storage adapters. | SQLite used in multi-pod/containerized concurrent runtimes. |
| **SEC-01** | Secrets | Zero Raw Keys in Agent Context | Run regex scan across prompts, task descriptions, and tools. | Plaintext credentials, JWTs, or database URIs present in system text. |
| **RES-01** | Reliability | Multi-Provider Failover | Inspect LLM initialization and provider fallbacks. | Single model endpoint without a cross-provider fallback route. |
| **MON-01** | Observability | Distributed Step Tracing | Check OpenTelemetry/Langfuse/AgentOps instrumentation. | Execution completes without granular span IDs for sub-agent tool calls. |

---

## 2. Infinite-Loop Mitigation & Execution Circuit Breakers

In hierarchical or multi-agent configurations, agents often enter cyclical traps: Agent A returns incomplete data, Agent B asks Agent A to clarify, and the cycle repeats until context exhaust or rate limits hit.

### Root Causes
1. **Tool Output Indecision:** The tool returns an ambiguous error string (e.g., `"Record not found"`), leading the agent to retry with the same parameters.
2. **Ping-Pong Delegation:** A Manager agent repeatedly delegates sub-tasks back and forth between two agents without synthesizing partial returns.
3. **Refusal to Terminate:** The agent's `Thought` block determines the criteria are unsatisfied, repeating the action step indefinitely.

### Production Implementation: The Circuit-Breaker Callback Pattern

This production wrapper monitors execution loops in real-time using CrewAI's `step_callback`. If an agent invokes the same tool with identical inputs 3 times, or reaches an anomalous step count, it forces task termination.

```python
import hashlib
import json
import logging
from typing import Any, Dict
from crewai.agents.parser import AgentAction, AgentFinish

logger = logging.getLogger("crewai.guardrails")

class CrewExecutionCircuitBreaker:
    def __init__(self, max_identical_calls: int = 3, max_total_steps: int = 12):
        self.max_identical_calls = max_identical_calls
        self.max_total_steps = max_total_steps
        self.tool_call_history: Dict[str, list] = {}
        self.agent_step_counts: Dict[str, int] = {}

    def _generate_call_signature(self, tool_name: str, tool_input: Any) -> str:
        """Serializes tool calls to create deterministic state hashes."""
        try:
            if isinstance(tool_input, dict):
                normalized = json.dumps(tool_input, sort_keys=True)
            else:
                normalized = str(tool_input).strip()
        except Exception:
            normalized = str(tool_input)
        
        return hashlib.sha256(f"{tool_name}:{normalized}".encode()).hexdigest()

    def step_callback(self, step_output: Any) -> None:
        """
        Intercepts step outputs from agents before next LLM cycle.
        Compatible with CrewAI step_callback signatures.
        """
        if isinstance(step_output, AgentFinish):
            return

        if not isinstance(step_output, AgentAction):
            return

        tool_name = step_output.tool
        tool_input = step_output.tool_input
        # CrewAI injects agent identity in tracing context
        agent_name = getattr(step_output, "agent", "default_agent")

        # Step count tracking
        self.agent_step_counts[agent_name] = self.agent_step_counts.get(agent_name, 0) + 1
        if self.agent_step_counts[agent_name] > self.max_total_steps:
            logger.error(
                f"[CIRCUIT_BREAKER] Agent '{agent_name}' breached step threshold: "
                f"{self.agent_step_counts[agent_name]}/{self.max_total_steps} steps."
            )
            raise SystemExit(f"Execution terminated: Hard step limit hit by agent '{agent_name}'.")

        # Loop detection logic
        sig = self._generate_call_signature(tool_name, tool_input)
        history = self.tool_call_history.setdefault(agent_name, [])
        history.append(sig)

        # Count consecutive identical calls
        consecutive_matches = 0
        for entry in reversed(history):
            if entry == sig:
                consecutive_matches += 1
            else:
                break

        if consecutive_matches >= self.max_identical_calls:
            logger.critical(
                f"[CIRCUIT_BREAKER] Infinite Loop Detected! Agent '{agent_name}' triggered "
                f"tool '{tool_name}' {consecutive_matches} times with identical inputs."
            )
            raise RuntimeError(
                f"Halting Agent '{agent_name}': Repeated execution of {tool_name} with args: {tool_input}"
            )
```

### Crew Configuration with Guardrails

```python
import os
from crewai import Agent, Crew, Process, Task
from langchain_openai import ChatOpenAI

circuit_breaker = CrewExecutionCircuitBreaker(max_identical_calls=3, max_total_steps=10)

researcher = Agent(
    role="Systems Telemetry Analyst",
    goal="Extract and normalize performance metrics from cluster logs.",
    backstory="You parse dense infrastructure logs with zero tolerance for repetition.",
    max_iter=8,  # Hard ceiling on agent iterations
    max_execution_time=120,  # 2-minute hard wall-clock timeout
    verbose=True,
    step_callback=circuit_breaker.step_callback,
    llm=ChatOpenAI(model="gpt-4o", temperature=0.0)
)

telemetry_task = Task(
    description="Analyze the provided cluster logs for memory leak anomalies. Do not guess.",
    expected_output="A structured list of nodes exceeding 85% memory utilization.",
    agent=researcher
)

production_crew = Crew(
    agents=[researcher],
    tasks=[telemetry_task],
    process=Process.sequential,
    max_rpm=30  # Strict rate-limiting at the crew level
)
```

---

## 3. Hallucination Detection & Output Validation Rubrics

Unstructured outputs cause unrecoverable errors in downstream ingestion pipelines. Production agents must use schema validation backed by a secondary verification rubric.

```
+-------------------+       +--------------------+       +----------------------+
|  Specialist Agent | ----> |  Pydantic Schema   | ----> |  Secondary Critic    |
|  (Initial Output) |       |  (Type & Range)    |       |  (Fact Verification) |
+-------------------+       +--------------------+       +----------------------+
                                     |                              |
                                (Validation                    (Assertion
                                  Failure)                      Failure)
                                     v                              v
                            +-----------------+            +------------------+
                            | Self-Correction |            | Escalate / Flag  |
                            | Execution Loop  |            |   to Telemetry   |
                            +-----------------+            +------------------+
```

### Deterministic Output Structure via Pydantic

```python
from typing import List, Literal
from pydantic import BaseModel, Field, field_validator

class SecurityIncidentReport(BaseModel):
    incident_id: str = Field(..., regex=r"^SEC-\d{4}-[A-Z]{3}$")
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    affected_hosts: List[str] = Field(..., min_items=1)
    confidence_score: float = Field(..., ge=0.0, le=1.0)
    root_cause_summary: str = Field(..., min_length=20, max_length=500)
    remediation_applied: bool

    @field_validator("root_cause_summary")
    def reject_generic_explanations(cls, value: str) -> str:
        prohibited_phrases = ["unknown", "could not determine", "as an ai", "various issues"]
        if any(phrase in value.lower() for phrase in prohibited_phrases):
            raise ValueError(f"Non-deterministic or uninformative summary detected: '{value}'")
        return value
```

### The Double-Check Verification Critic System Prompt

To catch hallucinations that conform to schema syntax but contain factually fabricated data, route the output through a dedicated verifier task.

```markdown
You are the Lead Verification Auditor. Your role is adversarial validation.

TASK:
Examine the PRIMARY_AGENT_OUTPUT against the RAW_CONTEXT_DATA provided. 
Identify any claims, variables, metrics, or hostnames that cannot be proven directly from the context.

EVALUATION RUBRIC:
1. Grounding Assertion: Every metric quoted must match the exact numerical value in RAW_CONTEXT_DATA.
2. Null State Integrity: If RAW_CONTEXT_DATA omits information, confirm the primary agent didn't infer it.
3. Logical Consistency: Ensure remediation actions align directly with the diagnosed failure mode.

INPUT DATA:
RAW_CONTEXT_DATA:
{raw_context}

PRIMARY_AGENT_OUTPUT:
{primary_output}

OUTPUT REQUIREMENT:
Emit a valid JSON object matching this specification:
{
  "is_grounded": true/false,
  "discrepancies": ["list of hallucinations or unsupported assumptions"],
  "corrected_output": "Fully corrected payload or null if perfectly grounded"
}
```

### Production Implementation with Output Validation

```python
from crewai import Agent, Crew, Process, Task
from langchain_openai import ChatOpenAI

auditor_agent = Agent(
    role="Quality Assurance Auditor",
    goal="Verify data fidelity with absolute strictness.",
    backstory="You are a meticulous auditor who rejects any ungrounded claim.",
    llm=ChatOpenAI(model="gpt-4o", temperature=0.0)
)

extraction_task = Task(
    description="Extract the system incident telemetry from the logs.",
    expected_output="Validated security incident model.",
    output_pydantic=SecurityIncidentReport,
    agent=researcher
)

audit_task = Task(
    description="Audit the extraction output for factual hallucinations using the context data.",
    expected_output="Audit confirmation JSON indicating factual grounding.",
    agent=auditor_agent,
    context=[extraction_task]  # Ingests previous task output directly
)
```

---

## 4. Resilient Fallbacks, Rate Limiting & Multi-Provider Routing

Agent workflows generate bursts of concurrent requests. Standard API quotas can easily be exhausted during a multi-turn planning run.

### Complete Fallback Configuration

Use LangChain’s `.with_fallbacks()` directly with CrewAI agents to ensure that when your primary LLM throws a 429 (Rate Limit) or 503 (Overloaded), execution fails over cleanly to a secondary cloud provider.

```python
import os
from langchain_anthropic import ChatAnthropic
from langchain_groq import ChatGroq
from langchain_openai import ChatOpenAI

# Primary Model: High Capability (OpenAI)
primary_llm = ChatOpenAI(
    model="gpt-4o",
    temperature=0.0,
    api_key=os.getenv("OPENAI_API_KEY"),
    max_retries=1  # Fast-fail over to the backup
)

# Secondary Model: High Capability Alternative (Anthropic)
fallback_llm_anthropic = ChatAnthropic(
    model="claude-3-5-sonnet-20241022",
    temperature=0.0,
    api_key=os.getenv("ANTHROPIC_API_KEY"),
    max_retries=2
)

# Tertiary Model: Ultra-Low Latency / High RPM Backup (Groq Llama-3.3-70B)
fallback_llm_groq = ChatGroq(
    model="llama-3.3-70b-versatile",
    temperature=0.0,
    api_key=os.getenv("GROQ_API_KEY")
)

# Bind the dynamic failover chain
resilient_llm = primary_llm.with_fallbacks([fallback_llm_anthropic, fallback_llm_groq])
```

### Resilient Production Tool Decorator (Exponential Backoff + Jitter)

Wrap all network-bound, disk-bound, or database tools in a defensive retry wrapper before passing them to CrewAI agents.

```python
import random
import time
from functools import wraps
from crewai.tools import tool

def resilient_tool(max_retries: int = 3, base_delay: float = 1.0, max_delay: float = 10.0):
    """Decorator ensuring tools survive transient network flakes and remote rate limits."""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            retries = 0
            while retries < max_retries:
                try:
                    return func(*args, **kwargs)
                except Exception as exc:
                    retries += 1
                    if retries >= max_retries:
                        # Log error and return clean string so the agent can adapt
                        return f"Tool Execution Permanent Failure: {str(exc)}. Do not retry with the same input."
                    
                    # Full jitter backoff formula
                    delay = min(max_delay, base_delay * (2 ** (retries - 1)))
                    jitter = random.uniform(0, delay * 0.1)
                    total_sleep = delay + jitter
                    
                    time.sleep(total_sleep)
            return "Unexpected end of retry loop."
        return wrapper
    return decorator

@tool("Query ElasticSearch Logs")
@resilient_tool(max_retries=3, base_delay=1.5)
def query_elasticsearch(query: str) -> str:
    """Executes a search query against the operational telemetry database."""
    # Simulation of network call
    if "network_error" in query:
        raise ConnectionResetError("Remote ES host closed connection unexpectedly.")
    return f"Logs matching '{query}': [2026-03-31T12:00:00Z] Status=200 OK."
```

---

## 5. Multi-Agent Cost & Token Optimization Formulas

Multi-agent token consumption scales non-linearly. The context accumulates with every round trip, task delegation, and tool observation.

```
Token Compounding Trajectory:

Tokens
  ^                                                     / [Hierarchical + Tools]
  |                                                    /
  |                                            . - - *
  |                                      . - '      /
  |                                . - '           /
  |                          . - '                /  <-- Memory Injection Window
  |                    . - '                     /
  |              . - '                          /   
  |        . - '                               /    
  |  . - '                                    /     
  +------------------------------------------+------------------------------->
  Step 1       Step 2       Step 3         Step 4       Step 5         Steps
```

### The Multi-Agent Cost Formula

For an execution with $N$ agents executing $T$ total tasks, cost calculations must account for the accumulation of previous tool returns within the active context window:

$$\text{Total Cost} = \sum_{k=1}^{S} \left[ C_{in} \cdot \left( I_{base} + \sum_{j=1}^{k-1} (O_{tool, j} + O_{agent, j}) \right) + C_{out} \cdot O_{k} \right]$$

Where:
* $S$: Total execution steps across all agents (typically $S \approx T \times 2.5$).
* $I_{base}$: Static prompt context (System Prompt, Agent Backstory, Roles, Schema definitions).
* $O_{tool, j}$: Token volume returned by a tool at step $j$.
* $O_{agent, j}$: Token volume output by the LLM reasoning process at step $j$.
* $C_{in}, C_{out}$: Cost per input/output token for the target model.

### Worked Production Example

* **Agent Backstories & Task Prompts ($I_{base}$):** $1,200 \text{ tokens}$
* **Average Tool Return ($O_{tool}$):** $800 \text{ tokens}$
* **Average Agent Output per Step ($O_{agent}$):** $250 \text{ tokens}$
* **Steps ($S$):** 6 steps (2 agents, 3 actions each)
* **Pricing (GPT-4o standard):** $\$2.50 / 1\text{M input}$, $\$10.00 / 1\text{M output}$

$$\begin{aligned}
\text{Step 1 Input} &= 1200 \\
\text{Step 2 Input} &= 1200 + (800 + 250) = 2250 \\
\text{Step 3 Input} &= 2250 + 1050 = 3300 \\
\text{Step 4 Input} &= 3300 + 1050 = 4350 \\
\text{Step 5 Input} &= 4350 + 1050 = 5400 \\
\text{Step 6 Input} &= 5400 + 1050 = 6450 \\
\mathbf{\text{Total Input Tokens}} &= \mathbf{22,950 \text{ tokens}} \quad (\$0.0573) \\
\mathbf{\text{Total Output Tokens}} &= 6 \times 250 = \mathbf{1,500 \text{ tokens}} \quad (\$0.0150) \\
\mathbf{\text{Single Execution Cost}} &= \mathbf{\$0.0723}
\end{aligned}$$

*At $10,000 \text{ executions/month}$, baseline execution runs at **$723.00/month**.*

### Token Reduction Levers

To scale efficiently, apply these reduction tactics:

1. **Context Slicing (Immediate 40% Input Token Drop):** Never return unparsed JSON from tools. Use a parser to extract only target fields before returning data to the agent.
2. **Short-Term Memory Scoping:** Set `memory=False` on task-specific workers that do not require multi-turn context, re-enabling it only at the manager synthesis level.
3. **Structured Truncation:** Enforce a hard ceiling on tool return strings via an environment-wide interceptor:

```python
def sanitize_tool_response(raw_output: str, max_chars: int = 1500) -> str:
    """Clamps tool output to protect input context limits."""
    if len(raw_output) <= max_chars:
        return raw_output
    
    truncated = raw_output[:max_chars]
    return f"{truncated}\n...[WARNING: Output truncated: {len(raw_output) - max_chars} characters omitted.]"
```

---

## 6. The Production Swipe File

### Swipe Template 1: The Deterministic Specialist

Use this pattern for individual contributor agents performing parsing, extraction, or code generation without dynamic delegation.

```python
from crewai import Agent

deterministic_specialist = Agent(
    role="Structured Telemetry Extractor",
    goal="Extract target server metrics precisely matching the schema without commentary.",
    backstory=(
        "You are an automated extraction processor. You parse data directly. "
        "You do not engage in conversation, summarize context, or supply advice. "
        "You output only the data required by the task schema."
    ),
    memory=False,  # Eliminates previous conversational baggage
    max_iter=3,    # Zero room for infinite exploration
    max_execution_time=30,
    allow_delegation=False,  # Stops agents from wasting context delegating sideways
    verbose=False
)
```

### Swipe Template 2: The Hierarchical Manager Controller

Use this configuration to prevent manager agents from continuously spinning off unnecessary delegation branches.

```python
from crewai import Agent

manager_controller = Agent(
    role="Incident Response Coordinator",
    goal="Synthesize reports from sub-agents to resolve the primary incident.",
    backstory=(
        "You manage a team of technical specialists. You only delegate tasks "
        "that require distinct tool access not available to you. "
        "Once every specialist completes their assigned task, you must aggregate "
        "their outputs and terminate the run immediately by providing the final answer. "
        "Never re-delegate a completed task."
    ),
    memory=True,
    max_iter=5,
    allow_delegation=True
)
```

---

## 7. Complete Reference Architecture: `resilient_crew_runner.py`

This self-contained, production-grade script wires together circuit breakers, fallbacks, structured Pydantic outputs, and token controls.

```python
import os
import sys
import json
import logging
from typing import List
from pydantic import BaseModel, Field
from crewai import Agent, Crew, Process, Task
from crewai.tools import tool
from langchain_openai import ChatOpenAI
from langchain_anthropic import ChatAnthropic

# 1. Setup Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("production_runner")

# 2. Schema Definitions
class ComponentHealth(BaseModel):
    name: str = Field(..., description="Service or database identifier")
    status: str = Field(..., description="UP, DEGRADED, or DOWN")
    latency_ms: float = Field(..., ge=0.0, description="Observed round-trip latency")

class ProductionStatusReport(BaseModel):
    overall_status: str = Field(..., description="HEALTHY, WARNING, CRITICAL")
    components: List[ComponentHealth] = Field(..., min_items=1)
    action_required: bool = Field(..., description="Whether manual intervention is necessary")

# 3. Defensive Custom Tools
@tool("Fetch Cluster Infrastructure Health")
def fetch_cluster_health(cluster_id: str) -> str:
    """Queries cluster orchestrator API for active node state."""
    logger.info(f"Executing cluster health lookup for: {cluster_id}")
    # Deterministic simulation of payload
    metrics = [
        {"name": "auth-service", "status": "UP", "latency_ms": 42.1},
        {"name": "payment-gateway", "status": "DEGRADED", "latency_ms": 845.3},
        {"name": "primary-postgres", "status": "UP", "latency_ms": 1.2}
    ]
    return json.dumps(metrics)

# 4. Resilient LLM Setup with Direct Fallbacks
primary_llm = ChatOpenAI(
    model="gpt-4o",
    temperature=0.0,
    api_key=os.getenv("OPENAI_API_KEY", "mock-key-for-validation"),
    max_retries=1
)

fallback_llm = ChatAnthropic(
    model="claude-3-5-sonnet-20241022",
    temperature=0.0,
    api_key=os.getenv("ANTHROPIC_API_KEY", "mock-key-for-validation"),
    max_retries=2
)

fault_tolerant_llm = primary_llm.with_fallbacks([fallback_llm])

# 5. Production Agent Definitions
sre_agent = Agent(
    role="Site Reliability Engineer",
    goal="Extract, analyze, and format cluster availability telemetry.",
    backstory=(
        "You parse telemetry from enterprise infrastructure clusters. "
        "You output strictly grounded analyses without assumptions."
    ),
    tools=[fetch_cluster_health],
    llm=fault_tolerant_llm,
    max_iter=4,
    max_execution_time=60,
    allow_delegation=False,
    memory=False,
    verbose=True
)

# 6. Task Definition with Pydantic Enforcement
telemetry_assessment_task = Task(
    description=(
        "Query the cluster infrastructure health for cluster ID: 'us-east-prod-01'. "
        "Parse the latency and status flags into the target schema. "
        "Flag action_required as true if any service has latency > 500ms or status != 'UP'."
    ),
    expected_output="A correctly formatted ProductionStatusReport Pydantic object.",
    output_pydantic=ProductionStatusReport,
    agent=sre_agent
)

# 7. Execution Orchestrator
def run_resilient_pipeline() -> ProductionStatusReport:
    crew = Crew(
        agents=[sre_agent],
        tasks=[telemetry_assessment_task],
        process=Process.sequential,
        max_rpm=20,
        verbose=True
    )
    
    logger.info("Initializing resilient crew execution loop...")
    result = crew.kickoff()
    logger.info("Crew execution finalized successfully.")
    
    return result

if __name__ == "__main__":
    # Test execution check
    if os.getenv("OPENAI_API_KEY"):
        output = run_resilient_pipeline()
        print(f"\nFinal Schema Output:\n{output.pydantic.model_dump_json(indent=2)}")
    else:
        print("API keys not set. Export OPENAI_API_KEY to execute runner directly.")
```

---

## 8. Post-Mortem Debugging Runbook

When an agent fails in production, follow this protocol to isolate the issue:

```
                  +---------------------------+
                  | Agent Failure Detected    |
                  +---------------------------+
                                |
                 Is there a Tool Call Loop?
                                |
               +----------------+----------------+
               | YES                             | NO
               v                                 v
   [Loop Breaker Triggered]          Did it fail JSON Validation?
   - Check tool error output         - Check raw output vs Pydantic
   - Lower Agent max_iter            - Add Field descriptions
   - Enforce regex parameter         - Check context truncation
     validation                      
                                                 |
                                 +---------------+---------------+
                                 | YES                           | NO
                                 v                               v
                     [Schema Validation Error]     [HTTP 429/500 Provider Outage]
                     - Add regex constraints       - Verify with_fallbacks chain
                     - Enable Double-Check Critic  - Check exponential backoff
                     - Lower LLM temperature to 0   - Verify tool network wrapper
```

### Production Troubleshooting Steps
1. **Tool Cycling:** If the agent triggers `RuntimeError: Halting Agent...`, verify whether the target tool returned an unparsed error string. Ensure the tool returns actionable diagnostics (e.g., `"Error: Missing user_id. Required format: UUID4"`), rather than generic messages like `"Failed"`.
2. **Context Window Breaches:** If the execution fails with context length errors, insert a string-truncation hook (`sanitize_tool_response`) on external tool returns, and set `memory=False` on stateless pipeline workers.
3. **Invalid JSON / Structural Rejection:** If `output_pydantic` raises an unhandled `ValidationError`, add field descriptions directly to your Pydantic model (`Field(..., description="...")`). These descriptions are automatically parsed by CrewAI to construct the agent's schema generation prompt.

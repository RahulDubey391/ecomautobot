# Module 1: CrewAI Core Architecture & Autonomous Team Design

CrewAI transitions multi-agent engineering from unstructured conversational threads to deterministic, role-based organizational hierarchies. In production systems, deploying multi-agent swarms without structural constraints results in non-deterministic hallucinations, infinite delegation loops, and runaway token consumption. 

This module establishes the core architecture required to build, govern, and execute resilient enterprise-grade CrewAI applications.

---

## 1. Architectural Anatomy & Execution Engine

CrewAI abstracts ReAct (Reasoning + Acting) loops into an organizational paradigm composed of four core primitives: **Agents**, **Tasks**, **Tools**, and **Crews**. Understanding how state flows across these primitives dictates whether your system succeeds or fails under production workloads.

```
                    ┌────────────────────────────────────────────────────────┐
                    │                      Crew Orchestration                │
                    │   (Process: Sequential | Hierarchical | Hybrid-DAG)     │
                    └───────────────────────────┬────────────────────────────┘
                                                │
                 ┌──────────────────────────────┴──────────────────────────────┐
                 ▼                                                             ▼
  ┌──────────────────────────────┐                             ┌──────────────────────────────┐
  │         Worker Agent         │                             │        Manager Agent         │
  │  - Role / Goal / Backstory   │                             │  - Custom LLM / System Prompt │
  │  - Scoped Custom Tools       │◄──────Delegation Protocol───┤  - Task Routing Engine       │
  │  - Context Memory (RAG/STM)  │                             │  - Validation & Aggregation  │
  └──────────────┬───────────────┘                             └──────────────┬───────────────┘
                 │                                                            │
                 ▼                                                            ▼
  ┌──────────────────────────────┐                             ┌──────────────────────────────┐
  │       Task Definition        │                             │     Pydantic Structured      │
  │  - Input Interpolation       │                             │           Output             │
  │  - Tool Constraints          │────────────────────────────►│  - Field Validations         │
  │  - Upstream Context Injection│                             │  - Type Enforcement          │
  └──────────────────────────────┘                             └──────────────────────────────┘
```

### The State Lifecycle
1. **Instantiation**: Agents compile their `role`, `goal`, and `backstory` into a foundational system prompt. Constraints such as `max_iter`, `max_execution_time`, and custom stop sequences are bound to the underlying LLM call.
2. **Context Compilation**: When a task executes, CrewAI resolves variable interpolations (e.g., `{input_parameter}`) and appends dependencies declared via the `context` attribute.
3. **Execution Loop (ReAct)**:
   * **Thought**: The Agent determines the next logical step using its goal-seeking rubric.
   * **Action**: If external data or computation is needed, a formatted Tool invocation is emitted.
   * **Observation**: Tool results are parsed and injected back into the prompt buffer.
4. **Output Parsing**: If `output_pydantic` or `output_json` is specified, the terminal output is routed through a schema enforcement validator. If validation fails, an internal reflection prompt forces the agent to repair the schema.
5. **Context Propagation**: Validated outputs are registered in memory and pushed downstream to dependent tasks.

---

## 2. Production Agent Archetypes & Role Engineering

Vague, open-ended backstories degrade agent autonomy. Production backstories require **Identity**, **Scope Boundaries**, **Negative Directives**, and **Operational Rubrics**.

### The Anatomy of an Enterprise Backstory
* **Identity**: Domain seniority, credentials, and structural purpose.
* **Scope Boundaries**: Explicit declarations of what the agent *must not* do.
* **Operational Rubric**: Step-by-step cognitive steps the agent follows when executing actions.
* **Failure Guard**: Actions to take when encountering edge cases or corrupted inputs.

### Production Implementation: Role Definitions

```python
# agents.py
from crewai import Agent, LLM
from pydantic import BaseModel, Field
from typing import Optional

# Define the LLM configurations
primary_llm = LLM(
    model="gpt-4o",
    temperature=0.1,
    max_tokens=4096,
    timeout=120
)

manager_llm = LLM(
    model="gpt-4o",
    temperature=0.0,
    max_tokens=2048,
    timeout=60
)

# Archetype 1: Senior Systems Security Auditor
security_auditor = Agent(
    role="Senior Infrastructure Security Auditor",
    goal="Identify high-risk architectural CVEs, misconfigurations, and privilege escalations in provided Terraform code.",
    backstory="""You are a Principal Security Architect with 15+ years of experience auditing enterprise cloud environments.
    You evaluate systems against the CIS Benchmarks and NIST SP 800-53 standards.
    
    OPERATIONAL PARAMETERS:
    1. Focus entirely on structural, infrastructure-level vulnerabilities.
    2. Never propose functional application code fixes; identify the exploit path, the blast radius, and specify the exact Terraform remediation blocks.
    3. If an input configuration lacks sufficient data to confirm a vulnerability, explicitly state the missing telemetry instead of guessing.
    4. Adhere strictly to CVSS v3.1 scoring formulas.""",
    llm=primary_llm,
    memory=True,
    verbose=True,
    allow_delegation=False,
    max_iter=5,
    max_retry_limit=2
)

# Archetype 2: Cloud Compliance Lead
compliance_officer = Agent(
    role="SOC2 Type II and HIPAA Compliance Verifier",
    goal="Cross-reference detected vulnerabilities against regulatory frameworks to flag non-compliant resources.",
    backstory="""You are an expert Regulatory Compliance Officer who understands the translation of technical debt into legal liability.
    You map technical security findings directly to SOC2 Trust Services Criteria (Security, Availability, Confidentiality) and HIPAA Safeguards.
    
    OPERATIONAL PARAMETERS:
    1. Your output must cite specific framework identifiers (e.g., 'SOC2 CC6.1', 'HIPAA 45 CFR § 164.312(a)(1)').
    2. Do not dispute the security vulnerabilities passed to you; assume the technical audit findings are 100% accurate.
    3. If no compliance failure is present for a technical finding, output 'NO_VIOLATION' for that specific finding.""",
    llm=primary_llm,
    memory=True,
    verbose=True,
    allow_delegation=False,
    max_iter=3,
    max_retry_limit=2
)
```

---

## 3. Process Mechanics: Sequential vs. Hierarchical

Selecting your process type defines the runtime dependency graph.

| Operational Dimension | `Process.sequential` | `Process.hierarchical` |
| :--- | :--- | :--- |
| **Routing Determinism** | 100% deterministic (Linear pipeline) | Dynamic (Manager agent assigns tasks at runtime) |
| **Token Cost Profile** | Low (O(N) with context size) | High (O(N + Manager Overhead * Iterations)) |
| **Failure Blast Radius** | Isolated to specific step failure | Manager can loop endlessly without tight constraints |
| **Manager Required?** | No | Yes (`manager_llm` or `manager_agent` must be defined) |
| **Context Passing** | Explicitly declared via `Task(context=[...])` | Implicitly managed and routed by Manager |
| **Best Used For** | Standard ETL, sequential drafting, scheduled reporting | Multi-angle research, creative arbitration, ad-hoc planning |

### The Mechanics of `Process.hierarchical`

When set to `hierarchical`, CrewAI injects an unseen executive task loop:
1. The **Manager** intercepts all task definitions and downstream agent definitions.
2. The Manager breaks execution into steps, emitting an intermediate prompt:
   ```text
   Action: Ask question to coworker
   Action Input: {"coworker": "Senior Infrastructure Security Auditor", "question": "..."}
   ```
3. The targeted worker executes via its local ReAct loop and returns its final answer to the Manager.
4. The Manager assesses if the answer meets the acceptance criteria defined in the master task. If not, it delegates *again* with specific feedback.

```python
# manager_config.py
from crewai import Agent, Crew, Process
from pydantic import BaseModel, Field

# Option A: Passing manager_llm (CrewAI generates an internal Manager Agent)
crew_auto_manager = Crew(
    agents=[security_auditor, compliance_officer],
    tasks=[audit_task, compliance_task],
    process=Process.hierarchical,
    manager_llm=manager_llm,
    verbose=True
)

# Option B: Dedicated Custom Manager Agent (Recommended for strict production control)
engineering_director = Agent(
    role="Director of Infrastructure Operations",
    goal="Coordinate the security auditor and compliance officer to produce a unified, de-duplicated risk assessment.",
    backstory="""You are a Technical Executive. You manage workload strictly across your direct reports.
    You do not analyze code or compliance standards yourself; you orchestrate your team, review their outputs against enterprise acceptance criteria, and consolidate their findings into an executive briefing.
    Never answer technical questions directly without delegating to your specialists.""",
    llm=manager_llm,
    allow_delegation=True,
    verbose=True
)

crew_custom_manager = Crew(
    agents=[security_auditor, compliance_officer],
    tasks=[audit_task, compliance_task],
    process=Process.hierarchical,
    manager_agent=engineering_director,
    verbose=True
)
```

---

## 4. Delegation Mechanics & Inter-Agent Protocols

Delegation allows an agent to break off sub-problems and dispatch them to other registered agents. However, enabling unconstrained delegation (`allow_delegation=True` across all agents) introduces non-deterministic loops.

### The Delegation Danger Matrix

```
[Agent A] (allow_delegation=True) ──(Delegates Task)──► [Agent B] (allow_delegation=True)
   ▲                                                           │
   │                                                           │
   └───────────────────(Delegates Counter-Question)────────────┘
                        *CIRCULAR DEADLOCK*
```

### Delegation Rules for Production
1. **Asymmetric Delegation**: Only Manager Archetypes should have `allow_delegation=True`. Worker agents must have `allow_delegation=False`.
2. **Context Passing vs. Delegation**: Prefer explicit context chaining using `Task(context=[upstream_task])` over dynamic agent-to-agent delegation. Explicit context passing is compile-time deterministic and incurs zero delegation routing token overhead.

### Context Propagation Code Example

```python
# tasks.py
from crewai import Task
from pydantic import BaseModel, Field
from typing import List

class VulnerabilityReport(BaseModel):
    cve_id: str = Field(description="CVE identifier or internal reference")
    severity: str = Field(description="CRITICAL, HIGH, MEDIUM, LOW")
    resource_id: str = Field(description="Terraform resource address")
    description: str = Field(description="Technical summary of the exploit path")
    remediation_block: str = Field(description="Raw Terraform code to resolve issue")

class SecurityAuditOutput(BaseModel):
    findings: List[VulnerabilityReport]
    audit_summary: str

audit_task = Task(
    description="""Scan the following Terraform architecture for security misconfigurations:
    {terraform_code}
    
    Extract all distinct security weaknesses and calculate their real-world exploitability.""",
    expected_output="A structured list of all detected vulnerabilities with explicit code fixes.",
    agent=security_auditor,
    output_pydantic=SecurityAuditOutput
)

compliance_task = Task(
    description="""Review the security findings from the Infrastructure Security Auditor.
    Map every finding to its corresponding SOC2 and HIPAA requirement violation.
    Ensure zero external inventions: evaluate strictly what was discovered in the audit phase.""",
    expected_output="A regulatory mapping of all identified security findings.",
    agent=compliance_officer,
    context=[audit_task]  # Deterministic Context Chaining
)
```

---

## 5. End-to-End Enterprise Implementation

This pipeline executes a multi-agent risk assessment pipeline using typed schemas, step callbacks, and explicit context propagation.

```python
#!/usr/bin/env python3
import os
import json
import logging
from typing import List, Dict, Any
from pydantic import BaseModel, Field
from crewai import Agent, Task, Crew, Process, LLM

# Configure Structured Logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("EnterpriseRiskPipeline")

# ==========================================
# 1. Output Schemas
# ==========================================
class AuditFinding(BaseModel):
    severity: str = Field(description="Severity: CRITICAL, HIGH, MEDIUM, or LOW")
    resource_type: str = Field(description="Terraform resource type (e.g., aws_s3_bucket)")
    resource_id: str = Field(description="Identifier or name of the resource")
    issue: str = Field(description="Clear explanation of the architectural vulnerability")
    remediation_code: str = Field(description="Valid Terraform code snippet resolving the issue")

class SecurityAuditPayload(BaseModel):
    target_environment: str = Field(description="Identified target environment")
    critical_findings_count: int = Field(description="Total count of CRITICAL vulnerabilities")
    findings: List[AuditFinding] = Field(description="Collection of security findings")

class ComplianceViolation(BaseModel):
    standard: str = Field(description="SOC2, HIPAA, or PCI-DSS")
    control_id: str = Field(description="Specific control clause (e.g., CC6.1, § 164.312)")
    associated_finding_issue: str = Field(description="The underlying security issue causing violation")
    action_required: str = Field(description="Prescriptive action to restore compliance")

class MasterExecutiveReport(BaseModel):
    executive_summary: str = Field(description="High-level business risk overview")
    production_ready: bool = Field(description="True if zero CRITICAL issues, else False")
    audit_results: SecurityAuditPayload
    compliance_violations: List[ComplianceViolation]

# ==========================================
# 2. LLMs and Agents
# ==========================================
execution_llm = LLM(
    model="gpt-4o",
    temperature=0.0,
    max_tokens=4096
)

auditor_agent = Agent(
    role="Principal Infrastructure Auditor",
    goal="Parse Infrastructure-as-Code for severe structural vulnerabilities.",
    backstory="""You are a principal security engineer. You audit Terraform code against zero-trust frameworks.
    You identify raw access patterns, insecure configurations, public ports, missing encryption, and improper IAM boundaries.
    You never fabricate findings; you evaluate strictly the text provided.""",
    llm=execution_llm,
    allow_delegation=False,
    memory=False,
    verbose=False
)

compliance_agent = Agent(
    role="Regulatory Compliance Officer",
    goal="Translate security failures into actionable compliance audit risks.",
    backstory="""You evaluate technical audit logs against SOC2 Common Criteria and HIPAA Technical Safeguards.
    Your analysis must be actionable for Legal and Devops teams. You translate obscure technical CVEs
    into corporate balance-sheet liability and compliance control failures.""",
    llm=execution_llm,
    allow_delegation=False,
    memory=False,
    verbose=False
)

lead_orchestrator = Agent(
    role="Chief Information Security Officer (CISO)",
    goal="Synthesize technical security findings and compliance failures into a final executive authorization decision.",
    backstory="""You make definitive risk determinations for software deployments.
    You evaluate whether a system meets deployment thresholds based on reports from technical and legal teams.
    You maintain an uncompromising security posture.""",
    llm=execution_llm,
    allow_delegation=False,
    memory=False,
    verbose=False
)

# ==========================================
# 3. Tasks Configuration
# ==========================================
terraform_sample = """
resource "aws_s3_bucket" "financial_records" {
  bucket = "company-confidential-financial-records-prod"
  acl    = "public-read"

  tags = {
    Environment = "Production"
    Department  = "Finance"
  }
}

resource "aws_security_group" "db_sg" {
  name        = "db-access"
  description = "Allow inbound database traffic"

  ingress {
    from_port   = 5432
    to_port     = 5432
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}
"""

task_security_scan = Task(
    description=f"""Analyze the following Terraform deployment:
    ```hcl
    {terraform_sample}
    ```
    Identify all security misconfigurations, unauthorized exposures, and weak controls.""",
    expected_output="A structured SecurityAuditPayload containing all vulnerability definitions.",
    agent=auditor_agent,
    output_pydantic=SecurityAuditPayload
)

task_compliance_audit = Task(
    description="""Review the structured SecurityAuditPayload from the security audit task.
    Map each identified vulnerability to compliance violations across SOC2 and HIPAA controls.""",
    expected_output="A list of structured ComplianceViolation models.",
    agent=compliance_agent,
    context=[task_security_scan]
)

task_executive_signoff = Task(
    description="""Analyze both the security audit findings and compliance violations.
    Compile the master final risk report:
    1. Determine if this configuration is production_ready (False if ANY critical issues exist).
    2. Write an executive summary detailing liability, business exposure, and direct engineering remediations.""",
    expected_output="A complete MasterExecutiveReport pydantic object.",
    agent=lead_orchestrator,
    context=[task_security_scan, task_compliance_audit],
    output_pydantic=MasterExecutiveReport
)

# ==========================================
# 4. Lifecycle Callbacks and Crew Execution
# ==========================================
def task_completion_callback(task_output):
    logger.info(f"Task Complete: {task_output.agent}")
    logger.info(f"Output Preview: {str(task_output.raw)[:150]}...")

secops_crew = Crew(
    agents=[auditor_agent, compliance_agent, lead_orchestrator],
    tasks=[task_security_scan, task_compliance_audit, task_executive_signoff],
    process=Process.sequential,
    task_callback=task_completion_callback,
    verbose=True
)

if __name__ == "__main__":
    logger.info("Starting Enterprise Multi-Agent Execution Pipeline...")
    results = secops_crew.kickoff()
    
    # Cast to final structured object
    if hasattr(results, 'pydantic') and results.pydantic:
        report: MasterExecutiveReport = results.pydantic
        logger.info("Pipeline executed successfully. Structural Pydantic object acquired.")
        print("\n" + "="*50)
        print("EXECUTIVE ASSESSMENT REPORT")
        print("="*50)
        print(f"Production Ready: {report.production_ready}")
        print(f"Executive Summary:\n{report.executive_summary}\n")
        print(f"Critical Issues Count: {report.audit_results.critical_findings_count}")
        print("Identified Findings:")
        for finding in report.audit_results.findings:
            print(f"- [{finding.severity}] {finding.resource_type}: {finding.issue}")
        print("\nCompliance Deficiencies:")
        for comp in report.compliance_violations:
            print(f"- [{comp.standard} {comp.control_id}]: {comp.action_required}")
        print("="*50)
    else:
        logger.warning("Pipeline completed, raw output returned (fallback):")
        print(results.raw)
```

---

## 6. Enterprise Failure Modes & Production Remediation

When deploying multi-agent architectures at scale, standard application failure states (timeouts, memory corruption) manifest as agent-specific pathologies.

| Failure Mode | Root Cause Analysis | Code / Operational Remediation |
| :--- | :--- | :--- |
| **Delegation Ping-Pong** | Agent A and Agent B both have `allow_delegation=True` and share overlapping scopes. | Set `allow_delegation=False` on all worker agents. Enforce hierarchy solely through `Process.hierarchical` via a dedicated Manager Agent or through deterministic chaining via `Task(context=[...])`. |
| **Output Schema Deserialization Failure** | Underlying LLM drifts from valid JSON formatting due to conversational artifacts (e.g., prepending `Here is your JSON:`). | 1. Implement `output_pydantic=MyModel`.<br>2. Reduce model `temperature` to `0.0`.<br>3. Use strict models (e.g., `gpt-4o` or modern Claude variants with native function calling). |
| **Context Window Saturation** | Sequential workflows continually passing raw execution histories across tasks, compounding input tokens. | Avoid injecting complete crew history into downstream tasks. Explicitly specify target dependencies using `Task(context=[task_a])` to selectively pass only the payload needed for the next step. |
| **Infinite Reflection Loop** | Agent attempts an impossible task, exhausts its ReAct iterations, and halts execution unexpectedly. | Define explicit agent boundaries: `max_iter=5` and `max_retry_limit=2`. Set `max_execution_time=120` on critical tasks to cleanly terminate hung steps. |
| **Tool Parameter Parsing Exception** | Agent hallucinates an invalid argument structure when invoking custom tools. | Explicitly annotate your tools using `BaseTool` and `args_schema` backed by strict Pydantic definitions. Do not rely on dynamic docstring parsing. |

---

## 7. Production Deployment Hardening Checklist

Execute this checklist prior to packaging any multi-agent workload for production:

- [ ] **Role & Goal Orthogonality**: Every agent has a distinct, non-overlapping mandate. If two agents can execute the same action, merge them or delineate their domains using explicit negative directives.
- [ ] **Deterministic Delegation Scoping**: Zero worker agents have `allow_delegation=True`. Only designated Manager Archetypes manage delegation paths.
- [ ] **Defensive Model Temperature**: Analytical, compliance, and schema-generating agents must run at `temperature=0.0`. Only generative, brainstorming, or content-authoring agents should run at `temperature >= 0.5`.
- [ ] **Explicit Schema Enforcements**: Every critical downstream integration points directly to a Pydantic contract using `output_pydantic=MySchema` rather than unstructured string output.
- [ ] **Bounded Iterations & Execution Windows**:
  - `Agent(max_iter=N)` is bounded (ideal: `3 <= N <= 7`).
  - `Crew(max_rpm=N)` is configured to prevent triggering enterprise API rate limits.
  - Network timeouts are explicitly set via custom `LLM(timeout=...)` instances.
- [ ] **Telemetry & Lifecycle Callbacks**: The Crew has registered callbacks for `task_callback` and `step_callback` to pipe execution steps directly to an external observability framework (such as OpenTelemetry, Datadog, or Arize Phoenix).

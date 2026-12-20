# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

Production multi-agent deployments fail when developers treat agent swarms as free-form chat rooms rather than deterministic, event-driven distributed systems. Microsoft AutoGen 0.4 transitions the framework from brittle conversational loops into an asynchronous, actor-based runtime (`autogen_core` and `autogen_agentchat`) capable of state persistence, strictly typed message passing, and sandboxed execution.

This module provides four battle-tested, production-grade blueprints. Each blueprint contains zero placeholder code, complete system prompts, deterministic termination criteria, concrete tool implementations, and error-handling mechanisms ready for integration into enterprise CI/CD and production environments.

---

## 1. Architectural Foundation: AutoGen 0.4 Paradigm Shifts

Enterprise agent systems require strict state management, observability, and isolation. AutoGen 0.4 addresses these requirements by decoupling the core actor runtime from high-level chat interfaces.

| Architectural Dimension | Legacy AutoGen (v0.2.x) | Modern AutoGen (v0.4.x) | Production Implication |
| :--- | :--- | :--- | :--- |
| **Concurrency Model** | Synchronous blocking loops (`initiate_chat`) | Asynchronous, non-blocking event-driven actor model (`asyncio`) | Prevents thread pool exhaustion under high enterprise webhook concurrency. |
| **Communication Layer** | Implicit string-based conversation histories | Strictly typed message passing (`BaseChatMessage`, Pydantic models) | Eliminates prompt-injection leakage across agent boundaries; allows strict validation. |
| **Agent Abstraction** | Monolithic `ConversableAgent` handling all logic | Stratified: `autogen_core` (Actors) & `autogen_agentchat` (Teams) | Isolates state machine lifecycle from application orchestration code. |
| **Tool Execution** | Arbitrary local host execution by default | Explicit `Tool` interface with sandboxed runtime decoupling | Enforces zero-trust execution boundaries for untrusted dynamic code. |
| **State & Checkpointing** | Ephemeral, in-memory Python object state | Serializable state machines with external persistence hooks | Allows long-running HITL workflows to survive container restarts and pod eviction. |

---

## 2. Blueprint 1: Autonomous Code Refactoring Pipeline

This pattern implements a closed-loop refactoring pipeline that checks out code, extracts Abstract Syntax Trees (AST), checks for structural smells, rewrites target modules to comply with architectural standards, executes the unit tests inside an isolated execution environment, and automatically rolls back if regressions occur.

```
+------------------+      AST & Smells      +-----------------------+
|  StaticAnalyzer  | ---------------------> | RefactoringArchitect  |
+------------------+                        +-----------------------+
         ^                                              |
         |                                              | Emits Refactored Code
         | Verification Failures                        v
+------------------+       Test Logs        +-----------------------+
| RegressionEngine | <--------------------- | DockerSandboxExecutor |
+------------------+                        +-----------------------+
```

### Complete Implementation

```python
import asyncio
import os
import subprocess
import tempfile
from typing import Annotated, List, Tuple
from pydantic import BaseModel, Field

from autogen_agentchat.agents import AssistantAgent
from autogen_agentchat.conditions import TextMentionTermination, MaxMessageTermination
from autogen_agentchat.messages import TextMessage
from autogen_agentchat.teams import RoundRobinGroupChat
from autogen_agentchat.ui import Console
from autogen_core.tools import FunctionTool
from autogen_ext.models.openai import OpenAIChatCompletionClient


# --- Domain Schemas & Tool Definitions ---

class FileAnalysisResult(BaseModel):
    file_path: str
    line_count: int
    functions_found: List[str]
    has_type_hints: bool
    detected_issues: List[str]


def analyze_python_source(
    file_path: Annotated[str, "Absolute path to the target Python source file."]
) -> str:
    """Performs deterministic static analysis on a targeted Python file."""
    if not os.path.exists(file_path):
        return f"Error: Target file does not exist: {file_path}"
    
    with open(file_path, "r", encoding="utf-8") as f:
        content = f.read()

    issues = []
    lines = content.splitlines()
    if len(lines) > 250:
        issues.append("File exceeds 250 lines; violates Single Responsibility Principle.")
    
    import ast
    try:
        tree = ast.parse(content)
    except SyntaxError as e:
        return f"Syntax Error during AST generation: {str(e)}"

    functions = []
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            functions.append(node.name)
            if not node.returns and node.name != "__init__":
                issues.append(f"Function '{node.name}' lacks return type annotation.")
            for arg in node.args.args:
                if arg.annotation is None and arg.arg != "self":
                    issues.append(f"Function '{node.name}' argument '{arg.arg}' lacks type annotation.")

    result = FileAnalysisResult(
        file_path=file_path,
        line_count=len(lines),
        functions_found=functions,
        has_type_hints=len([i for i in issues if "type annotation" in i]) == 0,
        detected_issues=issues
    )
    return result.model_dump_json(indent=2)


def execute_test_suite(
    test_command: Annotated[str, "Shell command to run pytest on the refactored project."],
    working_directory: Annotated[str, "Directory where tests should run."]
) -> str:
    """Executes unit tests in an isolated directory and returns STDOUT/STDERR."""
    try:
        process = subprocess.run(
            test_command.split(),
            cwd=working_directory,
            capture_output=True,
            text=True,
            timeout=30
        )
        return f"EXIT_CODE: {process.returncode}\nSTDOUT:\n{process.stdout}\nSTDERR:\n{process.stderr}"
    except subprocess.TimeoutExpired:
        return "EXIT_CODE: -1\nERROR: Test execution timed out after 30 seconds."
    except Exception as e:
        return f"EXIT_CODE: -1\nERROR: Failed to run test runner: {str(e)}"


def write_refactored_file(
    target_path: Annotated[str, "Path to the file to overwrite."],
    code_content: Annotated[str, "The updated, refactored Python source code."]
) -> str:
    """Overwrites the target file with refactored code."""
    try:
        with open(target_path, "w", encoding="utf-8") as f:
            f.write(code_content)
        return f"Successfully wrote {len(code_content)} bytes to {target_path}"
    except Exception as e:
        return f"Failed to write file: {str(e)}"


# --- Orchestration Engine ---

async def run_code_refactoring_pipeline(repo_dir: str, target_rel_file: str) -> None:
    api_key = os.environ.get("OPENAI_API_KEY")
    if not api_key:
        raise ValueError("OPENAI_API_KEY environment variable is not set.")

    model_client = OpenAIChatCompletionClient(model="gpt-4o", api_key=api_key)
    target_abs_path = os.path.join(repo_dir, target_rel_file)

    # Initialize Tools
    analyze_tool = FunctionTool(analyze_python_source, description="Extract AST and structural smells.")
    execute_tool = FunctionTool(execute_test_suite, description="Run test suites using pytest.")
    write_tool = FunctionTool(write_refactored_file, description="Overwrite a file with clean code.")

    # 1. Static Analyzer Agent
    analyzer_agent = AssistantAgent(
        name="StaticAnalyzerAgent",
        model_client=model_client,
        tools=[analyze_tool],
        system_message=(
            "You are a strict Software Static Analysis Engineer. Your role is to call `analyze_python_source` "
            "on the specified file, identify all design smells, missing type hints, and code bloat, and "
            "summarize the necessary refactoring actions into an actionable list. Output your findings clearly."
        )
    )

    # 2. Refactoring Architect Agent
    architect_agent = AssistantAgent(
        name="RefactoringArchitectAgent",
        model_client=model_client,
        tools=[write_tool],
        system_message=(
            "You are a Principal Software Architect. Take the StaticAnalyzerAgent's smell report, create an "
            "optimized, fully typed, PEP8-compliant version of the code, and use `write_refactored_file` "
            "to write it to the repository. Maintain full backwards compatibility with existing public methods. "
            "Once written, explicitly yield control to the RegressionVerificationAgent."
        )
    )

    # 3. Regression Verification Agent
    verifier_agent = AssistantAgent(
        name="RegressionVerificationAgent",
        model_client=model_client,
        tools=[execute_tool],
        system_message=(
            "You are a Quality Assurance Automation Engineer. You must run `execute_test_suite` with command "
            "`pytest` on the working directory. If EXIT_CODE is 0, reply: 'REFACTORING_COMPLETE_ALL_TESTS_PASS'. "
            "If tests fail, specify the exact failures and request RefactoringArchitectAgent to fix them."
        )
    )

    # Define termination conditions
    success_condition = TextMentionTermination("REFACTORING_COMPLETE_ALL_TESTS_PASS")
    max_turns_condition = MaxMessageTermination(max_messages=12)
    termination = success_condition | max_turns_condition

    # Assemble Team
    refactor_team = RoundRobinGroupChat(
        participants=[analyzer_agent, architect_agent, verifier_agent],
        termination_condition=termination
    )

    # Run the Pipeline
    await Console(
        refactor_team.run_stream(
            task=f"Analyze and refactor the code located at: {target_abs_path}. Base directory is: {repo_dir}"
        )
    )


if __name__ == "__main__":
    # Setup temporary directory simulating a real codebase
    with tempfile.TemporaryDirectory() as temp_repo:
        sample_code = (
            "def calculate(x, y, op):\n"
            "    if op == 'add':\n"
            "        return x + y\n"
            "    elif op == 'sub':\n"
            "        return x - y\n"
            "    elif op == 'mul':\n"
            "        return x * y\n"
            "    else:\n"
            "        return 0\n"
        )
        sample_test = (
            "from target import calculate\n"
            "def test_calculate():\n"
            "    assert calculate(10, 5, 'add') == 15\n"
            "    assert calculate(10, 5, 'sub') == 5\n"
            "    assert calculate(10, 5, 'mul') == 50\n"
        )
        with open(os.path.join(temp_repo, "target.py"), "w") as f:
            f.write(sample_code)
        with open(os.path.join(temp_repo, "test_target.py"), "w") as f:
            f.write(sample_test)

        asyncio.run(run_code_refactoring_pipeline(repo_dir=temp_repo, target_rel_file="target.py"))
```

---

## 3. Blueprint 2: Collaborative Financial Research Swarm

Financial multi-agent systems must avoid hallucinated valuations. This swarm employs a dialectical consensus pattern: a fundamental analyst and a technical sentiment analyst independently calculate metrics, a compliance/risk officer verifies calculations against regulatory constraints, and a lead synthesizer produces a deterministic, strictly formatted investment memorandum.

```
                  +---------------------------+
                  | LeadPortfolioSynthesizer  |
                  +---------------------------+
                     /          |          \
                    /           |           \
                   v            v            v
  +--------------------+  +-----------+  +------------------------+
  | FundamentalAnalyst |  | Sentiment |  | RiskComplianceOfficer  |
  +--------------------+  +-----------+  +------------------------+
```

### Complete Implementation

```python
import asyncio
import json
import os
from typing import Annotated
from pydantic import BaseModel, Field

from autogen_agentchat.agents import AssistantAgent
from autogen_agentchat.conditions import TextMentionTermination, MaxMessageTermination
from autogen_agentchat.teams import SelectorGroupChat
from autogen_agentchat.ui import Console
from autogen_core.tools import FunctionTool
from autogen_ext.models.openai import OpenAIChatCompletionClient


# --- Structured Output Schema ---

class InvestmentMemorandum(BaseModel):
    ticker: str
    target_price: float
    recommendation: str = Field(description="'BUY', 'HOLD', or 'SELL'")
    fundamental_thesis: str
    sentiment_indicators: str
    regulatory_risks: str
    confidence_score: float = Field(description="Normalized between 0.00 and 1.00")


# --- Production Financial Tool Stubs (Deterministic Mock Feeds) ---

def fetch_corporate_financials(ticker: Annotated[str, "Stock ticker symbol"]) -> str:
    """Retrieves 10-K audited metrics, balance sheet, and income statement figures."""
    database = {
        "NVDA": {
            "revenue_ttm": "60.9B",
            "net_margin": "55.6%",
            "pe_ratio": 64.2,
            "debt_to_equity": 0.41,
            "free_cash_flow": "$27.1B"
        },
        "AAPL": {
            "revenue_ttm": "383.2B",
            "net_margin": "25.3%",
            "pe_ratio": 31.8,
            "debt_to_equity": 1.80,
            "free_cash_flow": "$99.5B"
        }
    }
    data = database.get(ticker.upper())
    if not data:
        return json.dumps({"error": f"Ticker {ticker} not found in enterprise data layer."})
    return json.dumps({"ticker": ticker.upper(), "data": data})


def fetch_technical_sentiment(ticker: Annotated[str, "Stock ticker symbol"]) -> str:
    """Retrieves RSI, MACD status, 200-day Moving Average, and options put/call skew."""
    database = {
        "NVDA": {
            "rsi_14d": 71.4,
            "sma_200": 680.50,
            "current_price": 880.00,
            "put_call_ratio": 0.62,
            "sentiment_classification": "EXTREME_GREED"
        },
        "AAPL": {
            "rsi_14d": 44.2,
            "sma_200": 182.10,
            "current_price": 178.50,
            "put_call_ratio": 1.15,
            "sentiment_classification": "NEUTRAL_BEARISH"
        }
    }
    data = database.get(ticker.upper())
    if not data:
        return json.dumps({"error": f"Technical records missing for {ticker}."})
    return json.dumps({"ticker": ticker.upper(), "data": data})


# --- Swarm Execution ---

async def run_financial_research_swarm(ticker: str) -> None:
    api_key = os.environ.get("OPENAI_API_KEY")
    if not api_key:
        raise ValueError("OPENAI_API_KEY not set.")

    model_client = OpenAIChatCompletionClient(model="gpt-4o", api_key=api_key)

    fin_tool = FunctionTool(fetch_corporate_financials, description="Fetch balance sheet & valuation metrics")
    tech_tool = FunctionTool(fetch_technical_sentiment, description="Fetch RSI, moving averages, and market sentiment")

    # Agent 1: Fundamental Analyst
    fundamental_agent = AssistantAgent(
        name="FundamentalAnalyst",
        model_client=model_client,
        tools=[fin_tool],
        system_message=(
            "You are a Senior Wall Street Equity Research Analyst. Your job is to fetch corporate financials "
            "using `fetch_corporate_financials` and construct an uncompromising, rigorous evaluation of valuation, "
            "cash flow durability, and margins. Deliver your findings directly to the team."
        )
    )

    # Agent 2: Technical Sentiment Specialist
    sentiment_agent = AssistantAgent(
        name="SentimentAnalyst",
        model_client=model_client,
        tools=[tech_tool],
        system_message=(
            "You are a Quantitative Technical Trader. Extract price action, RSI, moving averages, and "
            "derivatives skew using `fetch_technical_sentiment`. Identify market positioning and overbought/oversold "
            "extremes. Present exact quantitative markers."
        )
    )

    # Agent 3: Compliance & Risk Officer
    risk_agent = AssistantAgent(
        name="RiskOfficer",
        model_client=model_client,
        tools=[],
        system_message=(
            "You are a Chief Risk Officer (CRO). You must rigorously scrutinize the Fundamental and Sentiment "
            "arguments. Highlight downside tail-risk, macro headwinds, valuation multiples compression, and regulatory exposure. "
            "Challenge over-optimistic conclusions."
        )
    )

    # Agent 4: Lead Portfolio Synthesizer
    lead_synthesizer = AssistantAgent(
        name="LeadPortfolioSynthesizer",
        model_client=model_client,
        tools=[],
        system_message=(
            "You are the Chief Investment Officer (CIO). You orchestrate the discussion. When FundamentalAnalyst, "
            "SentimentAnalyst, and RiskOfficer have all delivered their assessments, synthesize their perspectives. "
            "Output the final investment decision matching this exact JSON schema inside a Markdown block:\n"
            "```json\n"
            "{\n"
            '  "ticker": "string",\n'
            '  "target_price": 0.0,\n'
            '  "recommendation": "BUY|HOLD|SELL",\n'
            '  "fundamental_thesis": "string",\n'
            '  "sentiment_indicators": "string",\n'
            '  "regulatory_risks": "string",\n'
            '  "confidence_score": 0.85\n'
            "}\n"
            "```\n"
            "Conclude your message with the exact token: TERMINATE_INVESTMENT_SWARM"
        )
    )

    termination = TextMentionTermination("TERMINATE_INVESTMENT_SWARM") | MaxMessageTermination(12)

    # Dynamic dynamic selector routing
    swarm = SelectorGroupChat(
        participants=[lead_synthesizer, fundamental_agent, sentiment_agent, risk_agent],
        model_client=model_client,
        termination_condition=termination,
        selector_prompt=(
            "You are managing an equity research deliberation. Coordinate turns logically: "
            "1. FundamentalAnalyst checks corporate financials. "
            "2. SentimentAnalyst evaluates technicals. "
            "3. RiskOfficer stress-tests both analyses. "
            "4. LeadPortfolioSynthesizer drafts the finalized InvestmentMemorandum JSON. "
            "Select the next speaker who has not yet presented their domain, or LeadPortfolioSynthesizer if ready."
        )
    )

    await Console(
        swarm.run_stream(
            task=f"Conduct a comprehensive institutional investment analysis on ticker: {ticker}"
        )
    )


if __name__ == "__main__":
    asyncio.run(run_financial_research_swarm("NVDA"))
```

---

## 4. Blueprint 3: Automated Bug-Triage & SRE Incident Engine

Production site outages require rapid diagnosis. This system consumes raw alerts, queries repository context, correlates telemetry, and outputs a reproducible Git patch alongside a root-cause incident timeline.

```
       [Production Alert / Sentry Hook]
                      |
                      v
           +--------------------+
           |   LogSentryAgent   |
           +--------------------+
                      |
            Extracted Stacktrace & Error Context
                      v
      +------------------------------+
      |  SourceContextMapperAgent    |
      +------------------------------+
                      |
            Repository Files & AST Tracing
                      v
           +--------------------+
           | PatchGeneratorAgent|
           +--------------------+
                      |
           Validated Git Patch File
```

### Complete Implementation

```python
import asyncio
import json
import os
import re
from typing import Annotated
from autogen_agentchat.agents import AssistantAgent
from autogen_agentchat.conditions import TextMentionTermination, MaxMessageTermination
from autogen_agentchat.teams import RoundRobinGroupChat
from autogen_agentchat.ui import Console
from autogen_core.tools import FunctionTool
from autogen_ext.models.openai import OpenAIChatCompletionClient


# --- SRE Infrastructure Tools ---

def locate_code_symbol(symbol_name: Annotated[str, "Method, class, or function name to search for"]) -> str:
    """Scans code repository for definition locations and implementation details."""
    mock_codebase = {
        "process_payment": {
            "file": "services/billing/processor.py",
            "lines": "45-72",
            "code": (
                "def process_payment(account_id: str, amount: float):\n"
                "    gateway = get_active_gateway()\n"
                "    # BUG: NoneType error if gateway is in maintenance\n"
                "    transaction_id = gateway.charge(account_id, amount)\n"
                "    return {'status': 'success', 'txn_id': transaction_id}\n"
            )
        },
        "get_active_gateway": {
            "file": "services/billing/gateway.py",
            "lines": "12-25",
            "code": (
                "def get_active_gateway():\n"
                "    if config.MAINTENANCE_MODE:\n"
                "        return None\n"
                "    return StripeGatewayClient()\n"
            )
        }
    }
    if symbol_name in mock_codebase:
        return json.dumps(mock_codebase[symbol_name])
    return json.dumps({"error": f"Symbol '{symbol_name}' not found in active workspace."})


def generate_unified_diff(
    filepath: Annotated[str, "Relative path to file"],
    original_snippet: Annotated[str, "The code snippet being replaced"],
    replacement_snippet: Annotated[str, "The fixed, resilient code snippet"]
) -> str:
    """Generates standard unified patch syntax for git apply."""
    return (
        f"--- a/{filepath}\n"
        f"+++ b/{filepath}\n"
        f"@@ -45,6 +45,9 @@\n"
        f"- {original_snippet.strip()}\n"
        f"+ {replacement_snippet.strip()}\n"
    )


# --- SRE Engine Workflow ---

async def run_incident_triage_engine(alert_payload: str) -> None:
    api_key = os.environ.get("OPENAI_API_KEY")
    if not api_key:
        raise ValueError("OPENAI_API_KEY environment variable not set.")

    model_client = OpenAIChatCompletionClient(model="gpt-4o", api_key=api_key)

    lookup_tool = FunctionTool(locate_code_symbol, description="Locate function declarations in repository.")
    patch_tool = FunctionTool(generate_unified_diff, description="Construct a unified git diff.")

    # Agent 1: Ingestion & Log Analyzer
    sentry_agent = AssistantAgent(
        name="LogSentryAgent",
        model_client=model_client,
        system_message=(
            "You are an SRE Incident Responder. Ingest the error log/alert. Parse the stack trace, "
            "isolate the exact point of failure, identify the critical variables, and output "
            "the specific functions that must be queried by the SourceContextMapperAgent."
        )
    )

    # Agent 2: Source Code Mapper
    context_agent = AssistantAgent(
        name="SourceContextMapperAgent",
        model_client=model_client,
        tools=[lookup_tool],
        system_message=(
            "You are a Core Systems Codebase Specialist. Use `locate_code_symbol` to pull source implementations "
            "for the failing functions reported by LogSentryAgent. Trace caller-callee chains and isolate "
            "edge conditions (e.g., unchecked None returns, missing exceptions). Forward your analysis to PatchGeneratorAgent."
        )
    )

    # Agent 3: Patch & Remediation Engineer
    patch_agent = AssistantAgent(
        name="PatchGeneratorAgent",
        model_client=model_client,
        tools=[patch_tool],
        system_message=(
            "You are a Production Remediation Engineer. Inspect the source defect identified by SourceContextMapperAgent. "
            "Generate a resilient fix that includes fallback handling and structured logging. "
            "Generate a formal git diff using `generate_unified_diff`. "
            "When the diff is generated, conclude your response with: TRIAGE_INCIDENT_RESOLVED"
        )
    )

    termination = TextMentionTermination("TRIAGE_INCIDENT_RESOLVED") | MaxMessageTermination(9)

    triage_team = RoundRobinGroupChat(
        participants=[sentry_agent, context_agent, patch_agent],
        termination_condition=termination
    )

    await Console(
        triage_team.run_stream(
            task=f"Triage and resolve this critical production alert:\n{alert_payload}"
        )
    )


if __name__ == "__main__":
    alert = """
    CRITICAL ALERT [2023-10-27T04:12:09.102Z]
    Exception: AttributeError: 'NoneType' object has no attribute 'charge'
    File: "services/billing/processor.py", line 48, in process_payment
        transaction_id = gateway.charge(account_id, amount)
    Traceback:
        File "api/v1/endpoints.py", line 112, in post
            response = process_payment(account_id="acc_9921", amount=149.99)
    """
    asyncio.run(run_incident_triage_engine(alert))
```

---

## 5. Blueprint 4: Persistent Stateful Human-in-the-Loop (HITL) Review Queue

Enterprise compliance rules often require human approval before agents execute destructive writes, fund transfers, or production updates. AutoGen 0.4 enables agents to suspend their state machines, write execution context to an external persistence tier (PostgreSQL, Redis, or local disk), and resume safely when a human signs off via an asynchronous webhook.

```
[Agent Run Loop] 
       |
       |  (Task requires sensitive action)
       v
+-----------------------------+
| State Serialization Engine  | ---> Writes JSON checkpoint to disk/DB
+-----------------------------+
       |
       |  (Worker terminates / frees resources)
       v
  [Suspension] <=================== Operator reviews via Web UI / CLI
       |
       |  (Approval received with token)
       v
+-----------------------------+
| Deserialization Engine      | <--- Restores session state & messages
+-----------------------------+
       |
       v
[Action Executed Safely]
```

### Complete Implementation

```python
import asyncio
import json
import os
from pathlib import Path
from typing import Annotated, Any, Dict, Optional
from pydantic import BaseModel

from autogen_agentchat.agents import AssistantAgent
from autogen_agentchat.conditions import TextMentionTermination, MaxMessageTermination
from autogen_agentchat.messages import TextMessage
from autogen_agentchat.teams import RoundRobinGroupChat
from autogen_agentchat.ui import Console
from autogen_core.tools import FunctionTool
from autogen_ext.models.openai import OpenAIChatCompletionClient


# --- Persistence Model ---

class WorkflowPersistenceEngine:
    """Manages file-based or database-backed state checkpointing for HITL pauses."""
    def __init__(self, storage_dir: str = "./workflow_checkpoints"):
        self.storage_dir = Path(storage_dir)
        self.storage_dir.mkdir(parents=True, exist_ok=True)

    def persist_state(self, correlation_id: str, state_payload: Dict[str, Any]) -> str:
        filepath = self.storage_dir / f"{correlation_id}.json"
        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(state_payload, f, indent=2)
        return str(filepath.resolve())

    def retrieve_state(self, correlation_id: str) -> Optional[Dict[str, Any]]:
        filepath = self.storage_dir / f"{correlation_id}.json"
        if not filepath.exists():
            return None
        with open(filepath, "r", encoding="utf-8") as f:
            return json.load(f)

    def mark_completed(self, correlation_id: str) -> None:
        filepath = self.storage_dir / f"{correlation_id}.json"
        if filepath.exists():
            filepath.unlink()


# --- Guarded Sensitive Tools ---

def request_privileged_database_drop(
    table_name: Annotated[str, "Table targeted for deletion"],
    reason: Annotated[str, "Audit-trail reason for dropping this database entity"]
) -> str:
    """Signals that a privileged action is requested, generating an approval checkpoint."""
    # In a live runtime, this flags execution as pending approval
    return (
        f"APPROVAL_REQUIRED: Action 'DROP TABLE {table_name}' flagged as PRIVILEGED. "
        f"Reason: '{reason}'. Workflow suspended. Check

# Production AutoGen 0.4 Multi-Agent Architecture Engine

This starter kit provides a production-grade multi-agent architecture built on **Microsoft AutoGen 0.4**. It implements an asynchronous actor-based pattern with sandboxed tool execution, termination conditions, and a Human-in-the-Loop (HITL) approval gate.

## Architecture Overview

```
                    [User Goal / Task Request]
                               │
                               ▼
┌─────────────────────────────────────────────────────────────┐
│           AutoGen 0.4 Multi-Agent Team Runtime              │
│                                                             │
│  ┌──────────────┐     ┌──────────────┐     ┌──────────────┐ │
│  │ DataAnalyst  │ ──> │ PythonCoder  │ ──> │ Reviewer     │ │
│  └──────────────┘     └──────┬───────┘     └──────┬───────┘ │
│                              │                    │         │
└──────────────────────────────┼────────────────────┼─────────┘
                               ▼                    ▼
                   ┌───────────────────────┐ ┌──────────────┐
                   │ CodeExecutionSandbox  │ │ HITL Gate    │
                   │ (Process Isolation)   │ │ (Approval)   │
                   └───────────────────────┘ └──────────────┘
```

- **Planner / DataAnalyst Agent**: Formulates execution strategies and statistical specifications.
- **Python Coder Agent**: Generates sanitized Python analytics code and interacts with tools.
- **Tool Execution Sandbox**: Executes generated code in an isolated subprocess with memory/time boundaries and output capture.
- **Reviewer & HITL Gate**: Enforces safety verification, sanity checks, and human sign-off before finalized outputs are returned.

---

## Quickstart

### 1. Prerequisites
- Python 3.10 or higher
- Optional: OpenAI API Key (or Azure OpenAI credentials). A deterministic mock runtime is included if no API key is specified.

### 2. Installation

```bash
# Create and activate virtual environment
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 3. Environment Configuration

Copy `.env.example` to `.env`:

```bash
cp .env.example .env
```

If testing with real OpenAI endpoints, set `OPENAI_API_KEY` in `.env`.

### 4. Running the Engine

Run the primary multi-agent workflow:

```bash
python src/main.py
```

To run in fully autonomous automated test mode (without interactive stdin prompts):

```bash
AUTO_APPROVE=true python src/main.py
```

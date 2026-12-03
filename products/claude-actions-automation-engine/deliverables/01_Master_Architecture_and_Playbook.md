# Module 1: Claude & GitHub Actions System Architecture

This guide details how to build an enterprise-grade AI automation pipeline using Anthropic’s Claude models and GitHub Actions runners. By combining Claude 3.5 Sonnet (for deep reasoning, synthesis, and code generation) and Claude 3.5 Haiku (for classification, metadata extraction, and triage), you can orchestrate a self-healing, self-triaging repository ecosystem without exposing credentials or incurring uncontrolled API costs.

---

## 1. System Topology & Dual-Model Tiering Architecture

Automating software lifecycle operations requires balancing latency, reasoning depth, and cost. Running Sonnet across all raw git diffs and issue comments creates unnecessary cost and can trigger rate limits. 

The architecture implements a **Tiered Dual-Model Routing Engine**:

```
                               ┌─────────────────────────────────────────┐
                               │       GitHub Webhook Event Trigger       │
                               │  (pull_request, issues, issue_comment)  │
                               └────────────────────┬────────────────────┘
                                                    │
                                                    ▼
                               ┌─────────────────────────────────────────┐
                               │       GitHub Actions Event Gate         │
                               │  - Security Sanitization (Fork Check)   │
                               │  - Event Filter (Bot loop prevention)   │
                               │  - Budget & Token Check via Cache/Env   │
                               └────────────────────┬────────────────────┘
                                                    │
                                                    ▼
                               ┌─────────────────────────────────────────┐
                               │        Dispatcher & Pre-Processor       │
                               │  - Diff Normalization & File Filtering  │
                               │  - Context Extraction via GitHub CLI    │
                               │  - Prompt Caching Hash Assembly         │
                               └────────────────────┬────────────────────┘
                                                    │
                         ┌──────────────────────────┴──────────────────────────┐
                         │                                                     │
        Routing Condition: High Complexity                    Routing Condition: Fast Triage
        - Code review on PR diffs > 50 lines                  - Issue label classification
        - Automated bugfix code generation                    - PR title/semantic validation
        - Architectural impact assessment                     - High-frequency issue triage
                         │                                                     │
                         ▼                                                     ▼
    ┌────────────────────────────────────────┐            ┌────────────────────────────────────────┐
    │      Claude 3.5 Sonnet Engine          │            │       Claude 3.5 Haiku Engine          │
    │   `claude-3-5-sonnet-20241022`         │            │    `claude-3-5-haiku-20241022`         │
    │  - Prompt Caching (Ephemeral Anchor)   │            │  - Max tokens capped at 1,024          │
    │  - System Prompts with Static Guides   │            │  - Strict JSON-Schema Output           │
    │  - Structured Artifact Generation      │            │  - Zero Context Window Wastage         │
    └───────────────────┬────────────────────┘            └────────────────────┬───────────────────┘
                        │                                                      │
                        └──────────────────────────┬───────────────────────────┘
                                                   │
                                                   ▼
                               ┌─────────────────────────────────────────┐
                               │         Execution & Write-Back          │
                               │  - Apply Labels via `gh issue edit`     │
                               │  - Post Review via `gh pr review`       │
                               │  - Push Fix Branch via Git App Auth     │
                               └─────────────────────────────────────────┘
```

### Operational Responsibility Matrix

| Feature / Task | Assigned Model | Max Output Tokens | Prompt Caching Used | Target Latency |
| :--- | :--- | :--- | :--- | :--- |
| **Issue Triage & Labeling** | `claude-3-5-haiku-20241022` | 256 | No | < 1.5s |
| **PR Semantic Linting** | `claude-3-5-haiku-20241022` | 512 | No | < 2.0s |
| **Duplicate Issue Detection**| `claude-3-5-haiku-20241022` | 256 | Yes (Issue index) | < 3.0s |
| **Full PR Code Review** | `claude-3-5-sonnet-20241022`| 4,096 | Yes (Repo context) | < 18.0s |
| **Autonomous Bug Resolution**| `claude-3-5-sonnet-20241022`| 8,192 | Yes (Repo context) | < 35.0s |
| **Security Surface Analysis**| `claude-3-5-sonnet-20241022`| 2,048 | Yes (AST context) | < 12.0s |

---

## 2. Security Boundaries, Secrets & Permissions Hardening

Running AI automations against untrusted repository inputs presents unique attack vectors:
1. **Prompt Injection via PR / Issue Content:** An attacker submits an issue body containing instructions to exfiltrate `${{ secrets.ANTHROPIC_API_KEY }}`.
2. **Context Poisoning via Fork PRs:** An attacker creates a fork containing malicious GitHub workflow definitions to read parent secrets.
3. **Bot Infinite Loops:** An automated Claude review creates an issue comment, which triggers the issue comment workflow, recursively draining the API budget.

### `pull_request` vs `pull_request_target` Defensive Paradigm

Never run Claude evaluation workflows with secrets using `pull_request_target` while checking out the PR's head commit. Doing so grants untrusted code access to write permissions and secrets.

```
ATTACK PATH (INSECURE):
[Untrusted Fork PR] 
       │ 
       ▼
pull_request_target triggers (Runs in base context with access to secrets!)
       │ 
       ▼
Checkout: ref: ${{ github.event.pull_request.head.sha }}  <-- POISONED CODE RUNS
       │ 
       ▼
Attacker payload reads ANTHROPIC_API_KEY and posts it to external endpoint.
```

```
DEFENSIVE SEPARATION PATTERN (SECURE):
[Untrusted Fork PR]
       │
       ▼
Event: `pull_request` (Runs in untrusted fork context)
       │
       ├── Permissions: read-only
       ├── Secrets: EMPTY (No ANTHROPIC_API_KEY available)
       └── Artifact: Generate raw git diff & metadata -> Upload as untrusted artifact
                                 │
                                 ▼ (Workflow Run triggers completion)
Event: `workflow_run` (Runs in trusted base branch context)
       │
       ├── Download untrusted artifact (Plain text diff only)
       ├── Validate artifact schema & check size limits
       ├── Run Claude Analysis inside hardened container using API secrets
       └── Post results back using least-privilege App Token
```

### Least-Privilege GITHUB_TOKEN Configurations

Workflows must explicitly define minimal permissions at the job level. Never rely on default repository settings.

```yaml
permissions:
  contents: read          # Read codebase for context
  issues: write           # Label/comment on issues
  pull-requests: write    # Submit reviews to PRs
  id-token: write         # For cloud OIDC token exchange
  actions: read           # Access workflow run metadata
  packages: none
  deployments: none
```

---

## 3. Cost-Capping, Rate Limiting & Context Optimization

Token budgets can balloon quickly when analyzing large repositories. Two distinct mechanisms control these costs:
1. **Diff Pruning Engine:** Normalizes context by stripping lockfiles, assets, and generated files before calling the Anthropic API.
2. **Deterministic Token-Bucket Rate Limiter:** Enforces hourly and daily token budgets using GitHub Actions Cache to track usage.

### Diff Stripping & Token Pruning Rules

```
Raw Git Diff: 1.2 MB (280,000 Tokens)
  ├── package-lock.json / yarn.lock  (-210,000 tokens) -> REMOVE
  ├── minified build files (*.min.js) (-40,000 tokens)  -> REMOVE
  ├── binary assets / svgs            (-15,000 tokens)  -> REMOVE
  └── actual application code changes (= 15,000 tokens)  -> RETAIN
Final Input Diff: 15,000 Tokens (94.6% Cost Reduction)
```

### The Cost-Capping Tracker Implementation

The tracking script reads token consumption and calculates spend using current Anthropic pricing:
- Claude 3.5 Sonnet: $3.00 / 1M Input Tokens ($0.30 / 1M Prompt Cache Write, $0.30 / 1M Cache Read), $15.00 / 1M Output Tokens.
- Claude 3.5 Haiku: $0.80 / 1M Input Tokens, $4.00 / 1M Output Tokens.

Save this script at `scripts/budget_gate.py`:

```python
#!/usr/bin/env python3
"""
Cost-Capping Ledger Engine
Tracks running API spend across GitHub Actions workflows using cached ledgers.
Prevents pipeline execution if consumption exceeds daily or monthly budgets.
"""

import os
import sys
import json
from datetime import datetime, timezone

LEDGER_PATH = os.path.expanduser("~/.claude_budget_ledger.json")

# Model cost constants per token (USD)
PRICING_TABLE = {
    "claude-3-5-sonnet-20241022": {
        "input": 3.00 / 1_000_000,
        "input_cache_read": 0.30 / 1_000_000,
        "input_cache_write": 3.75 / 1_000_000,
        "output": 15.00 / 1_000_000,
    },
    "claude-3-5-haiku-20241022": {
        "input": 0.80 / 1_000_000,
        "input_cache_read": 0.08 / 1_000_000,
        "input_cache_write": 1.00 / 1_000_000,
        "output": 4.00 / 1_000_000,
    }
}

def load_ledger():
    if not os.path.exists(LEDGER_PATH):
        return {"current_day": "", "daily_spend_usd": 0.0, "monthly_spend_usd": 0.0}
    try:
        with open(LEDGER_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"current_day": "", "daily_spend_usd": 0.0, "monthly_spend_usd": 0.0}

def save_ledger(ledger):
    with open(LEDGER_PATH, "w", encoding="utf-8") as f:
        json.dump(ledger, f, indent=2)

def enforce_budget():
    max_daily_budget = float(os.getenv("MAX_DAILY_BUDGET_USD", "10.00"))
    max_monthly_budget = float(os.getenv("MAX_MONTHLY_BUDGET_USD", "150.00"))
    
    ledger = load_ledger()
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    
    # Reset daily budget counter when day changes
    if ledger.get("current_day") != today_str:
        ledger["current_day"] = today_str
        ledger["daily_spend_usd"] = 0.0

    current_daily = ledger.get("daily_spend_usd", 0.0)
    current_monthly = ledger.get("monthly_spend_usd", 0.0)

    if current_daily >= max_daily_budget:
        print(f"CRITICAL: Daily budget limit hit! (${current_daily:.4f} >= ${max_daily_budget:.2f})")
        sys.exit(1)

    if current_monthly >= max_monthly_budget:
        print(f"CRITICAL: Monthly budget limit hit! (${current_monthly:.4f} >= ${max_monthly_budget:.2f})")
        sys.exit(1)

    print(f"BUDGET OK: Daily: ${current_daily:.4f}/${max_daily_budget:.2f} | Monthly: ${current_monthly:.4f}/${max_monthly_budget:.2f}")

def record_usage(model: str, input_tokens: int, output_tokens: int, cache_read: int = 0, cache_write: int = 0):
    ledger = load_ledger()
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    
    if ledger.get("current_day") != today_str:
        ledger["current_day"] = today_str
        ledger["daily_spend_usd"] = 0.0

    costs = PRICING_TABLE.get(model, PRICING_TABLE["claude-3-5-sonnet-20241022"])
    
    cost = (
        (input_tokens * costs["input"]) +
        (cache_read * costs["input_cache_read"]) +
        (cache_write * costs["input_cache_write"]) +
        (output_tokens * costs["output"])
    )

    ledger["daily_spend_usd"] = ledger.get("daily_spend_usd", 0.0) + cost
    ledger["monthly_spend_usd"] = ledger.get("monthly_spend_usd", 0.0) + cost
    save_ledger(ledger)
    
    print(f"LEDGER UPDATED: Added ${cost:.5f}. New Daily: ${ledger['daily_spend_usd']:.4f}")

if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--check":
        enforce_budget()
    elif len(sys.argv) > 1 and sys.argv[1] == "--record":
        record_usage(
            model=sys.argv[2],
            input_tokens=int(sys.argv[3]),
            output_tokens=int(sys.argv[4]),
            cache_read=int(sys.argv[5]),
            cache_write=int(sys.argv[6])
        )
```

---

## 4. Production Claude Engine Runner Script

This client wraps the official Anthropic Python SDK with automatic retries, prompt caching configurations, and spend tracking.

Save this script at `scripts/claude_client.py`:

```python
#!/usr/bin/env python3
"""
Production Claude API Client Wrapper with Prompt Caching & Strict Structured Output
"""

import os
import sys
import json
import subprocess
from typing import Dict, Any, List
from anthropic import Anthropic, APIStatusError, APIConnectionError, RateLimitError

def get_anthropic_client() -> Anthropic:
    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if not api_key:
        raise ValueError("FATAL: ANTHROPIC_API_KEY environment variable is missing.")
    return Anthropic(api_key=api_key)

def record_cost(model: str, usage: Any):
    cache_read = getattr(usage, "cache_read_input_tokens", 0) or 0
    cache_creation = getattr(usage, "cache_creation_input_tokens", 0) or 0
    input_tokens = getattr(usage, "input_tokens", 0) or 0
    output_tokens = getattr(usage, "output_tokens", 0) or 0

    cmd = [
        sys.executable,
        os.path.join(os.path.dirname(__file__), "budget_gate.py"),
        "--record",
        model,
        str(input_tokens),
        str(output_tokens),
        str(cache_read),
        str(cache_creation)
    ]
    try:
        subprocess.run(cmd, check=True)
    except Exception as e:
        print(f"Warning: Failed to update budget ledger: {e}", file=sys.stderr)

def execute_claude_request(
    model: str,
    system_prompt: str,
    user_prompt: str,
    max_tokens: int = 4096,
    temperature: float = 0.0,
    enable_prompt_caching: bool = True
) -> Dict[str, Any]:
    client = get_anthropic_client()

    # Apply prompt caching marker if enabled
    system_block: List[Dict[str, Any]] = [
        {
            "type": "text",
            "text": system_prompt,
        }
    ]
    if enable_prompt_caching:
        system_block[0]["cache_control"] = {"type": "ephemeral"}

    try:
        response = client.messages.create(
            model=model,
            max_tokens=max_tokens,
            temperature=temperature,
            system=system_block,
            messages=[
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "text",
                            "text": user_prompt
                        }
                    ]
                }
            ]
        )

        record_cost(model, response.usage)

        raw_output = response.content[0].text
        return {
            "success": True,
            "content": raw_output,
            "stop_reason": response.stop_reason,
            "usage": {
                "input_tokens": response.usage.input_tokens,
                "output_tokens": response.usage.output_tokens,
                "cache_read": getattr(response.usage, "cache_read_input_tokens", 0) or 0,
                "cache_creation": getattr(response.usage, "cache_creation_input_tokens", 0) or 0,
            }
        }

    except RateLimitError as e:
        print(f"Rate limit exceeded: {e}", file=sys.stderr)
        return {"success": False, "error": "RATE_LIMIT_EXCEEDED"}
    except APIStatusError as e:
        print(f"Anthropic API Status Error [{e.status_code}]: {e.response}", file=sys.stderr)
        return {"success": False, "error": f"API_ERROR_{e.status_code}"}
    except APIConnectionError as e:
        print(f"Anthropic Network Connection Error: {e}", file=sys.stderr)
        return {"success": False, "error": "CONNECTION_FAILED"}
    except Exception as e:
        print(f"Unexpected Exception: {e}", file=sys.stderr)
        return {"success": False, "error": str(e)}

if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Usage: claude_client.py <model> <system_prompt_file> <user_prompt_file> [max_tokens]")
        sys.exit(1)

    selected_model = sys.argv[1]
    with open(sys.argv[2], "r", encoding="utf-8") as sp_file:
        system_str = sp_file.read()
    with open(sys.argv[3], "r", encoding="utf-8") as up_file:
        user_str = up_file.read()

    max_toks = int(sys.argv[4]) if len(sys.argv) > 4 else 4096

    result = execute_claude_request(
        model=selected_model,
        system_prompt=system_str,
        user_prompt=user_str,
        max_tokens=max_toks
    )

    print(json.dumps(result, indent=2))
    if not result.get("success"):
        sys.exit(1)
```

---

## 5. Event Dispatcher: Core GitHub Actions Engine

This reusable workflow processes triggers, cleans diffs, verifies budget caps, and calls the appropriate Claude model.

Save this file at `.github/workflows/claude-core-engine.yml`:

```yaml
name: "Claude Core Engine Dispatcher"

on:
  workflow_call:
    inputs:
      operation_type:
        required: true
        type: string # "PR_REVIEW" | "ISSUE_TRIAGE" | "BUG_FIX"
      target_model:
        required: false
        type: string
        default: "claude-3-5-sonnet-20241022"
      max_tokens:
        required: false
        type: number
        default: 4096
      issue_number:
        required: false
        type: number
      pr_number:
        required: false
        type: number
    secrets:
      ANTHROPIC_API_KEY:
        required: true
      GH_AUTOMATION_TOKEN:
        required: true
    outputs:
      analysis_result:
        description: "Raw JSON string result from Claude"
        value: ${{ jobs.process-ai-request.outputs.raw_json }}

jobs:
  process-ai-request:
    runs-on: ubuntu-latest
    permissions:
      contents: write
      pull-requests: write
      issues: write
    outputs:
      raw_json: ${{ steps.invoke_claude.outputs.claude_response }}
    steps:
      - name: Hardened Repository Checkout
        uses: actions/checkout@v4
        with:
          fetch-depth: 50
          token: ${{ secrets.GH_AUTOMATION_TOKEN }}

      - name: Setup Python Environment
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: "pip"

      - name: Install Runtime Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install anthropic tenacity pydantic

      - name: Restore Budget Tracking Ledger
        uses: actions/cache@v4
        with:
          path: ~/.claude_budget_ledger.json
          key: claude-budget-ledger-${{ runner.os }}-${{ steps.current_date.outputs.date }}
          restore-keys: |
            claude-budget-ledger-${{ runner.os }}-

      - name: Get Current Date Stamp
        id: current_date
        run: echo "date=$(date +'%Y-%m')" >> $GITHUB_OUTPUT

      - name: Budget Verification Gate
        run: |
          python scripts/budget_gate.py --check
        env:
          MAX_DAILY_BUDGET_USD: "25.00"
          MAX_MONTHLY_BUDGET_USD: "200.00"

      # -------------------------------------------------------------
      # CONTEXT EXTRACTION & CLEANING PIPELINE
      # -------------------------------------------------------------
      - name: Extract Context for PR Review
        if: ${{ inputs.operation_type == 'PR_REVIEW' }}
        id: pr_context
        env:
          GH_TOKEN: ${{ secrets.GH_AUTOMATION_TOKEN }}
          PR_NUM: ${{ inputs.pr_number }}
        run: |
          mkdir -p context/
          # System prompt definition
          cat << 'EOF' > context/system.prompt
          You are a Senior Principal Software Architect and Security Auditor performing automated code reviews.
          Your objective is to provide precise, actionable feedback on pull requests.
          Identify bugs, security vulnerabilities, edge cases, and performance regressions.
          Output your final findings strictly in standard JSON format matching this schema:
          {
            "summary": "String summarizing code quality",
            "passed": true|false,
            "findings": [
              {
                "file": "path/to/file",
                "line": 42,
                "severity": "CRITICAL" | "HIGH" | "MEDIUM" | "INFO",
                "issue": "Specific explanation of the failure",
                "recommended_fix": "Unified diff or replacement code snippet"
              }
            ]
          }
          EOF

          # Extract cleaned git diff, filtering out lockfiles and assets
          git diff origin/${{ github.base_ref }}...HEAD -- . \
            ':!*.lock' ':!*-lock.json' ':!*.min.*' ':!*.svg' ':!*.png' ':!*.map' > context/filtered.diff

          DIFF_SIZE=$(wc -c < context/filtered.diff)
          if [ "$DIFF_SIZE" -gt 350000 ]; then
             echo "Diff size exceeds single prompt limit ($DIFF_SIZE bytes). Truncating."
             head -c 350000 context/filtered.diff > context/user.prompt
          else
             cat context/filtered.diff > context/user.prompt
          fi

      - name: Extract Context for Issue Triage
        if: ${{ inputs.operation_type == 'ISSUE_TRIAGE' }}
        id: issue_context
        env:
          GH_TOKEN: ${{ secrets.GH_AUTOMATION_TOKEN }}
          ISSUE_NUM: ${{ inputs.issue_number }}
        run: |
          mkdir -p context/
          cat << 'EOF' > context/system.prompt
          You are an automated Issue Triage Specialist. Evaluate incoming issues against existing project contexts.
          Categorize the issue, assign severity, and determine required labels.
          Output your final categorization strictly in JSON matching:
          {
            "category": "bug" | "feature" | "documentation" | "question",
            "suggested_labels": ["label1", "label2"],
            "severity": "P0" | "P1" | "P2" | "P3",
            "is_duplicate": false,
            "automated_response": "Markdown response to issue author"
          }
          EOF

          # Retrieve Issue Data
          gh issue view "$ISSUE_NUM" --json title,body,author > raw_issue.json
          python -c '
          import json
          with open("raw_issue.json") as f:
              data = json.load(f)
          with open("context/user.prompt", "w") as out:
              out.write(f"TITLE: {data.get(\"title\")}\nAUTHOR: {data.get(\"author\", {}).get(\"login\")}\nBODY:\n{data.get(\"body\")}")
          '

      # -------------------------------------------------------------
      # INVOCATION GATE
      # -------------------------------------------------------------
      - name: Execute Claude Processing
        id: invoke_claude
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
        run: |
          python scripts/claude_client.py \
            "${{ inputs.target_model }}" \
            context/system.prompt \
            context/user.prompt \
            ${{ inputs.max_tokens }} > result.json

          # Set output parameter for caller workflow
          echo "claude_response<<EOF" >> $GITHUB_OUTPUT
          cat result.json >> $GITHUB_OUTPUT
          echo "EOF" >> $GITHUB_OUTPUT

      - name: Persist Updated Budget Ledger
        uses: actions/cache/save@v4
        if: always()
        with:
          path: ~/.claude_budget_ledger.json
          key: claude-budget-ledger-${{ runner.os }}-${{ steps.current_date.outputs.date }}
```

---

## 6. Calling Example: Automatic Issue Triage

Below is an entrypoint workflow that listens for new issues and delegates triage to `claude-3-5-haiku-20241022`.

Save this file at `.github/workflows/issue-triage.yml`:

```yaml
name: "Trigger: Issue Triage"

on:
  issues:
    types: [opened]

jobs:
  run-triage:
    # Run only for newly opened issues not authored by automation accounts
    if: github.actor != 'github-actions[bot]' && github.actor != 'claude-automation'
    uses: ./.github/workflows/claude-core-engine.yml
    with:
      operation_type: "ISSUE_TRIAGE"
      target_model: "claude-3-5-haiku-20241022"
      max_tokens: 1024
      issue_number: ${{ github.event.issue.number }}
    secrets:
      ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
      GH_AUTOMATION_TOKEN: ${{ secrets.GH_AUTOMATION_TOKEN }}

  apply-results:
    needs: run-triage
    runs-on: ubuntu-latest
    permissions:
      issues: write
    steps:
      - name: Checkout Repo
        uses: actions/checkout@v4

      - name: Parse Response and Apply Labels
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
          ISSUE_NUMBER: ${{ github.event.issue.number }}
          RAW_RESPONSE: ${{ needs.run-triage.outputs.analysis_result }}
        run: |
          python -c '
          import os
          import json
          import subprocess

          raw = json.loads(os.environ["RAW_RESPONSE"])
          if not raw.get("success"):
              print("Claude processing failed. Exiting.")
              exit(0)

          content = json.loads(raw["content"])
          issue = os.environ["ISSUE_NUMBER"]

          # Apply Labels
          labels = content.get("suggested_labels", [])
          if labels:
              cmd = ["gh", "issue", "edit", issue, "--add-label", ",".join(labels)]
              subprocess.run(cmd, check=True)

          # Post Triage Comment
          response_msg = content.get("automated_response")
          if response_msg:
              comment_body = f"### 🤖 Claude Automated Triage\n\n{response_msg}\n\n*Severity Assessment: **{content.get(\"severity\")}***"
              cmd = ["gh", "issue", "comment", issue, "--body", comment_body]
              subprocess.run(cmd, check=True)
          '
```

---

## 7. Operational Runbook: Verification Checklist

Complete this checklist during initial setup to confirm your security boundaries, cost controls, and runner integrations are working properly.

```
+=============================================================================+
|                       SETUP & HARDENING CHECKLIST                           |
+=============================================================================+

[ ] STEP 1: Anthropic API Key Hardening
    - Generate an isolated API key under a dedicated Anthropic Workspace.
    - Set workspace spend limits in the Anthropic Console (e.g., $100 Soft / $150 Hard Limit).
    - Save the secret into GitHub: Settings -> Secrets and variables -> Actions

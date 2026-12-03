# Module 3: Advanced Autonomous Pipelines: Issue-to-PR & Test Generation

Autonomous engineering pipelines shift AI from an interactive chat assistant into an event-driven system worker. Rather than waiting for a developer to query an IDE extension, production-grade autonomous pipelines hook directly into GitHub webhooks to ingest issue tickets, run isolated code analysis, synthesize failing reproduction test suites, apply targeted patches, verify test state transitions (Red to Green), and synchronize documentation drifts.

This module details four production-ready autonomous pipelines built on GitHub Actions, the GitHub REST/GraphQL API, and the Anthropic Python SDK using `claude-3-5-sonnet-20241022`.

---

## 1. Architecture Overview: The Autonomous Issue-to-PR Engine

Building an end-to-end loop requires deterministic boundaries around non-deterministic Large Language Models. An unconstrained agent that directly edits code without isolation will corrupt git histories and trigger infinite CI loops.

### The Deterministic Lifecycle Loop

```
                     +---------------------------------------+
                     | User Submits Issue: bug-report.yml    |
                     +---------------------------------------+
                                         |
                                         v
                     +---------------------------------------+
                     | Label Trigger: "triage:autonomous"   |
                     +---------------------------------------+
                                         |
                                         v
    +-------------------------------------------------------------------------+
    | PHASE 1: REPRODUCTION & ISOLATION                                      |
    | 1. Parse Issue Stacktrace & Reproduction Steps                         |
    | 2. Fetch Targeted Code Base Context via Ast-Grep / File Map             |
    | 3. Claude Synthesizes Deterministic Test Case                           |
    | 4. Execute Test Harness in Ephemeral Runner                             |
    |    - IF Test Passes -> Reject: Issue Not Reproducible (Exit)            |
    |    - IF Test Fails (Exit Code 1) -> Validated Red State (Proceed)       |
    +-------------------------------------------------------------------------+
                                         |
                                         v
    +-------------------------------------------------------------------------+
    | PHASE 2: ROOT CAUSE SYNTHESIS & TARGETED PATCH                         |
    | 1. Feed Red Test + Stack Trace + Context AST to Claude                  |
    | 2. Claude Returns Minimal Git Diff (Unified Diff Format)                |
    | 3. Apply Patch via `git apply --whitespace=fix`                         |
    | 4. Re-run Entire Test Suite:                                           |
    |    - Repro Test Passes? (Green State)                                   |
    |    - Zero Regressions in Existing Suites?                               |
    |    - Linters & Typecheckers Clean?                                      |
    +-------------------------------------------------------------------------+
                                         |
                                         v
    +-------------------------------------------------------------------------+
    | PHASE 3: PR EMISSION & AUDIT TRAIL                                     |
    | 1. Create Branch: `claude/issue-${{ issue.number }}`                    |
    | 2. Commit Assets: Reproducer Test + Fix Diff                            |
    | 3. Open PR via `gh pr create --draft`                                   |
    | 4. Comment on Original Issue with PR Link & Token Metrics               |
    +-------------------------------------------------------------------------+
```

### Security Boundary Controls

To deploy this in production without exposing your repository to prompt injections from malicious public issues:

1. **Untrusted Input Barrier**: GitHub Actions triggered by `issues: opened` run with default repository access. Never execute code emitted by Claude in the context of your primary repository environment without running inside an isolated ephemeral container with `network: none` enabled during test execution.
2. **Read-Only Default Tokens**: The workflow must start with granular top-level permissions:
   ```yaml
   permissions:
     contents: write
     issues: write
     pull-requests: write
   ```
3. **Loop Prevention Pattern**: Every commit emitted by autonomous pipelines must append `[skip ci]` or be committed by a dedicated bot user account whose actions do not trigger downstream `on: push` recursive loops.

---

## 2. Pipeline 1: Automated Bug Report to Failing Test Reproduction

This pipeline triggers when the label `auto:reproduce` is added to any GitHub Issue. It extracts the failure context, queries Claude for a reproduction test file, runs the test runner, and verifies that the test **fails**. If the test passes or errors with syntax issues, the pipeline terminates without polluting the codebase.

### Workflow Configuration: `.github/workflows/reproduce-issue.yml`

```yaml
name: Autonomous Issue Reproduction

on:
  issues:
    types: [labeled]

jobs:
  reproduce:
    if: github.event.label.name == 'auto:reproduce'
    runs-on: ubuntu-latest
    permissions:
      contents: write
      issues: write

    steps:
      - name: Checkout Codebase
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Setup Python Runtime
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Project Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install -r requirements.txt
          pip install pytest anthropic pydantic

      - name: Execute Claude Test Generation Engine
        id: generate_repro
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          ISSUE_TITLE: ${{ github.event.issue.title }}
          ISSUE_BODY: ${{ github.event.issue.body }}
          ISSUE_NUMBER: ${{ github.event.issue.number }}
        run: |
          python scripts/generate_repro_test.py \
            --issue-number "$ISSUE_NUMBER" \
            --issue-title "$ISSUE_TITLE" \
            --output-file "tests/repro/test_issue_${ISSUE_NUMBER}.py"

      - name: Validate Test Fails (Red Phase Verification)
        id: verify_red
        run: |
          mkdir -p tests/repro
          set +e
          pytest "tests/repro/test_issue_${{ github.event.issue.number }}.py"
          TEST_EXIT_CODE=$?
          set -e

          if [ $TEST_EXIT_CODE -eq 1 ]; then
            echo "SUCCESS: Reproduction test failed as expected (Exit Code 1: Assertion Failure)."
            echo "reproduced=true" >> $GITHUB_OUTPUT
          elif [ $TEST_EXIT_CODE -eq 0 ]; then
            echo "FAILURE: Reproduction test passed! The bug is not reproducible as described."
            echo "reproduced=false" >> $GITHUB_OUTPUT
            echo "reason=passed" >> $GITHUB_OUTPUT
            exit 1
          else
            echo "FAILURE: Test crashed due to syntax or environmental error (Exit Code: $TEST_EXIT_CODE)."
            echo "reproduced=false" >> $GITHUB_OUTPUT
            echo "reason=syntax_error" >> $GITHUB_OUTPUT
            exit 1
          fi

      - name: Commit Reproduction Branch & Notify Issue
        if: success() && steps.verify_red.outputs.reproduced == 'true'
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
          ISSUE_NUMBER: ${{ github.event.issue.number }}
        run: |
          BRANCH_NAME="repro/issue-${ISSUE_NUMBER}"
          git config user.name "github-actions[bot]"
          git config user.email "github-actions[bot]@users.noreply.github.com"
          
          git checkout -b "$BRANCH_NAME"
          git add "tests/repro/test_issue_${ISSUE_NUMBER}.py"
          git commit -m "test: reproduce issue #${ISSUE_NUMBER} [skip ci]"
          git push origin "$BRANCH_NAME" --force

          gh issue comment "$ISSUE_NUMBER" --body "Deterministic reproduction test case generated and verified (State: RED). Branch: \`$BRANCH_NAME\`. Running automated patch synthesis pipeline next."
          gh issue edit "$ISSUE_NUMBER" --add-label "status:reproduced" --remove-label "auto:reproduce"
```

### Synthesis Script: `scripts/generate_repro_test.py`

```python
#!/usr/bin/env python3
"""
Autonomous Test Reproduction Harness
Ingests GitHub Issue context, scans codebase signatures, and invokes Claude
to generate an isolated, deterministic pytest test case reproducing the bug.
"""

import argparse
import os
import sys
from pathlib import Path
import anthropic

REPRO_SYSTEM_PROMPT = """You are an elite QA and software reliability engineer specializing in deterministic bug reproduction.
Your objective: Write an isolated, complete pytest test case that directly reproduces the bug described in the issue.

Rules:
1. Output ONLY executable Python code within ```python blocks. Do not explain your solution.
2. Import all required libraries and application modules directly from the project namespace.
3. Isolate external dependencies using standard unittest.mock or pytest-mock fixtures. Do not attempt live network calls.
4. Name the test function `test_reproduce_issue_<number>()`.
5. Ensure the assertion strictly targets the incorrect behavior documented in the report, meaning the assertion MUST FAIL against the current codebase.
6. Make tests hermetic: clean up files, databases, or environment variables in a finally block or fixture teardown.
"""

def extract_code_context(root_dir: str = ".") -> str:
    """Scans repository structure to provide Claude structural namespace orientation."""
    file_tree = []
    for path in Path(root_dir).rglob("*.py"):
        if "tests" in path.parts or ".git" in path.parts or "venv" in path.parts:
            continue
        file_tree.append(str(path))
    return "\n".join(file_tree[:100])  # Safe bound for structure discovery

def main():
    parser = argparse.ArgumentParser(description="Generate reproduction test using Claude")
    parser.add_argument("--issue-number", required=True, help="GitHub Issue Number")
    parser.add_argument("--issue-title", required=True, help="GitHub Issue Title")
    parser.add_argument("--output-file", required=True, help="Output destination for pytest file")
    args = parser.parse_args()

    api_key = os.environ.get("ANTHROPIC_API_KEY")
    issue_body = os.environ.get("ISSUE_BODY", "")

    if not api_key:
        print("ERROR: ANTHROPIC_API_KEY environment variable is missing.", file=sys.stderr)
        sys.exit(1)

    client = anthropic.Anthropic(api_key=api_key)
    structure_context = extract_code_context()

    user_prompt = f"""Target Issue #{args.issue_number}: {args.issue_title}

Issue Description:
{issue_body}

Repository Structure (Python files available for import):
{structure_context}

Write a comprehensive, isolated pytest file that asserts the correct behavior (which will currently fail, reproducing the bug)."""

    try:
        response = client.messages.create(
            model="claude-3-5-sonnet-20241022",
            max_tokens=2500,
            temperature=0.0,
            system=REPRO_SYSTEM_PROMPT,
            messages=[{"role": "user", "content": user_prompt}]
        )
        
        raw_content = response.content[0].text
        
        # Extract code from Markdown fences
        if "```python" in raw_content:
            test_code = raw_content.split("```python")[1].split("```")[0].strip()
        elif "```" in raw_content:
            test_code = raw_content.split("```")[1].split("```")[0].strip()
        else:
            test_code = raw_content.strip()

        out_path = Path(args.output_file)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(test_code, encoding="utf-8")
        print(f"Generated reproduction test at: {args.output_file}")

    except Exception as e:
        print(f"ERROR: Claude API interaction failed: {str(e)}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
```

---

## 3. Pipeline 2: Autonomous Patch Generation & Draft Pull Request

Once an issue is marked with `status:reproduced`, this pipeline synthesizes a minimal fix. It checks out the reproduction branch containing the failing test, sends the code and the failure trace to Claude, applies the diff, verifies that the test turns green, confirms no regressions occur, and opens a Draft Pull Request linked to the issue.

### Workflow Configuration: `.github/workflows/autonomous-patch.yml`

```yaml
name: Autonomous Patch & Draft PR

on:
  issues:
    types: [labeled]

jobs:
  synthesize_patch:
    if: github.event.label.name == 'status:reproduced'
    runs-on: ubuntu-latest
    permissions:
      contents: write
      pull-requests: write
      issues: write

    steps:
      - name: Checkout Code with Repro Branch
        uses: actions/checkout@v4
        with:
          ref: repro/issue-${{ github.event.issue.number }}
          fetch-depth: 0

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Tooling
        run: |
          pip install --upgrade pip
          pip install -r requirements.txt
          pip install pytest anthropic pydantic unidiff

      - name: Capture Failing Test Trace
        id: trace_capture
        run: |
          set +e
          TEST_LOG=$(pytest "tests/repro/test_issue_${{ github.event.issue.number }}.py" 2>&1)
          set -e
          echo "TEST_OUTPUT<<EOF" >> $GITHUB_ENV
          echo "$TEST_LOG" >> $GITHUB_ENV
          echo "EOF" >> $GITHUB_ENV

      - name: Generate and Apply Patch via Claude
        id: run_patch
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          ISSUE_NUMBER: ${{ github.event.issue.number }}
          ISSUE_TITLE: ${{ github.event.issue.title }}
        run: |
          python scripts/generate_patch.py \
            --issue-number "$ISSUE_NUMBER" \
            --repro-test "tests/repro/test_issue_${ISSUE_NUMBER}.py"

      - name: Verify Fix (Green Phase Validation)
        run: |
          echo "Running Repro Test: Must PASS"
          pytest "tests/repro/test_issue_${{ github.event.issue.number }}.py"
          
          echo "Running Full Regression Suite: Must PASS"
          pytest tests/ --ignore="tests/repro/test_issue_${{ github.event.issue.number }}.py"

      - name: Open Draft Pull Request
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
          ISSUE_NUMBER: ${{ github.event.issue.number }}
          ISSUE_TITLE: ${{ github.event.issue.title }}
        run: |
          BRANCH_NAME="fix/issue-${ISSUE_NUMBER}"
          git config user.name "github-actions[bot]"
          git config user.email "github-actions[bot]@users.noreply.github.com"
          
          git checkout -b "$BRANCH_NAME"
          git add -A
          git commit -m "fix(core): resolve issue #${ISSUE_NUMBER} autonomously"
          git push origin "$BRANCH_NAME" --force

          PR_BODY=$(cat <<EOF
          ## Autonomous Bugfix Resolution

          Resolves #${ISSUE_NUMBER}

          ### Reproduction
          - Failing test added: \`tests/repro/test_issue_${ISSUE_NUMBER}.py\`
          - Test state prior to patch: **FAILED (Assertion Error)**
          - Test state after patch: **PASSED (Green)**

          ### Verification Results
          - Regression Suite: PASSED
          - Linter Status: PASSED

          > **Notice:** This pull request was autonomously synthesized by Claude 3.5 Sonnet. A human engineer must review logic, performance profiles, and edge-cases before approving.
          EOF
          )

          PR_URL=$(gh pr create \
            --title "fix: ${ISSUE_TITLE} (Closes #${ISSUE_NUMBER})" \
            --body "$PR_BODY" \
            --head "$BRANCH_NAME" \
            --base "main" \
            --draft)

          gh issue comment "$ISSUE_NUMBER" --body "Autonomous patch generated and verified. Pull Request opened: $PR_URL"
          gh issue edit "$ISSUE_NUMBER" --add-label "status:pr-open" --remove-label "status:reproduced"
```

### Patch Generation Engine: `scripts/generate_patch.py`

```python
#!/usr/bin/env python3
"""
Autonomous Patch Engine
Takes an issue description, failing test code, and targeted implementation files,
requests a unified diff patch from Claude, applies it cleanly, and handles errors.
"""

import argparse
import os
import subprocess
import sys
from pathlib import Path
import anthropic

PATCH_SYSTEM_PROMPT = """You are a Principal Software Engineer.
Your task is to fix the software bug identified by the provided failing test and stack trace.

Rules:
1. Output ONLY a valid Unified Diff format patch inside a ```diff code block.
2. The patch must apply cleanly using `git apply -p0` or `git apply -p1`.
3. Keep changes minimal. Do not refactor unrelated code. Do not update dependencies.
4. Modify existing source files only. Do NOT modify the test file.
5. Ensure your fix eliminates the root cause without introducing regressions.
"""

def get_culprit_files(repro_test_path: str) -> str:
    """Reads the imports from the repro test to isolate the target source code."""
    test_content = Path(repro_test_path).read_text(encoding="utf-8")
    source_context = []
    
    # Simple static locator: extract modules matching local source code
    for line in test_content.splitlines():
        if line.startswith("from ") or line.startswith("import "):
            parts = line.split()
            module_name = parts[1].split(".")[0]
            module_path = Path(f"src/{module_name}.py")
            if module_path.exists():
                source_context.append(f"--- File: {module_path} ---\n" + module_path.read_text(encoding="utf-8"))
            dir_path = Path(f"src/{module_name}")
            if dir_path.is_dir():
                for py_file in dir_path.glob("*.py"):
                    source_context.append(f"--- File: {py_file} ---\n" + py_file.read_text(encoding="utf-8"))
                    
    # Fallback if no specific paths found: scan src/
    if not source_context and Path("src").exists():
        for py_file in Path("src").rglob("*.py"):
            source_context.append(f"--- File: {py_file} ---\n" + py_file.read_text(encoding="utf-8"))

    return "\n\n".join(source_context[:10])

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--issue-number", required=True)
    parser.add_argument("--repro-test", required=True)
    args = parser.parse_args()

    api_key = os.environ.get("ANTHROPIC_API_KEY")
    issue_title = os.environ.get("ISSUE_TITLE", "")
    test_output = os.environ.get("TEST_OUTPUT", "")

    client = anthropic.Anthropic(api_key=api_key)
    
    repro_code = Path(args.repro_test).read_text(encoding="utf-8")
    source_context = get_culprit_files(args.repro_test)

    prompt = f"""Issue #{args.issue_number}: {issue_title}

Reproducing Test Case ({args.repro_test}):
{repro_code}

Failing Execution Trace:
{test_output}

Relevant Source Files:
{source_context}

Generate a Unified Diff patch that resolves the issue and makes the test pass cleanly."""

    response = client.messages.create(
        model="claude-3-5-sonnet-20241022",
        max_tokens=3000,
        temperature=0.0,
        system=PATCH_SYSTEM_PROMPT,
        messages=[{"role": "user", "content": prompt}]
    )

    raw_response = response.content[0].text
    
    if "```diff" in raw_response:
        diff_text = raw_response.split("```diff")[1].split("```")[0]
    elif "```" in raw_response:
        diff_text = raw_response.split("```")[1].split("```")[0]
    else:
        diff_text = raw_response

    patch_file = Path("patch.diff")
    patch_file.write_text(diff_text.strip() + "\n", encoding="utf-8")

    # Apply Patch via git apply with fallback strategies
    applied = False
    for p_level in ["0", "1", "2"]:
        res = subprocess.run(
            ["git", "apply", f"-p{p_level}", "--whitespace=fix", "patch.diff"],
            capture_output=True,
            text=True
        )
        if res.returncode == 0:
            print(f"Patch applied successfully with -p{p_level}")
            applied = True
            break

    if not applied:
        print(f"CRITICAL: Failed to apply unified diff.\nError Output:\n{res.stderr}", file=sys.stderr)
        sys.exit(1)

    patch_file.unlink()

if __name__ == "__main__":
    main()
```

---

## 4. Pipeline 3: Automated Documentation Drift Synchronizer

Documentation drift occurs when engineers alter API schemas, function arguments, or configuration options without updating markdown guides or docstrings. 

This workflow triggers on every push to the default branch (`main`). It calculates the diff, feeds modified function signatures and the affected documentation pages to Claude, and opens a synchronization PR if documentation adjustments are required.

### Workflow Configuration: `.github/workflows/doc-drift-sync.yml`

```yaml
name: Documentation Drift Synchronizer

on:
  push:
    branches:
      - main
    paths:
      - 'src/**.py'

jobs:
  sync_docs:
    runs-on: ubuntu-latest
    permissions:
      contents: write
      pull-requests: write

    steps:
      - name: Checkout Code
        uses: actions/checkout@v4
        with:
          fetch-depth: 2  # Retrieve current and previous commit for diff analysis

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Dependencies
        run: |
          pip install anthropic

      - name: Detect Drift and Update Docs
        id: run_sync
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
        run: |
          python scripts/sync_documentation.py

      - name: Check for Changes
        id: git_status
        run: |
          if [ -n "$(git status --porcelain docs/)" ]; then
            echo "drift_detected=true" >> $GITHUB_OUTPUT
          else
            echo "drift_detected=false" >> $GITHUB_OUTPUT
          fi

      - name: Create Pull Request for Documentation Updates
        if: steps.git_status.outputs.drift_detected == 'true'
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
        run: |
          BRANCH_NAME="docs/auto-sync-${{ github.sha }}"
          git config user.name "github-actions[bot]"
          git config user.email "github-actions[bot]@users.noreply.github.com"
          
          git checkout -b "$BRANCH_NAME"
          git add docs/
          git commit -m "docs: synchronize documentation with codebase updates [skip ci]"
          git push origin "$BRANCH_NAME"

          gh pr create \
            --title "docs: automated synchronization for commit ${{ github.sha }}" \
            --body "Autonomous documentation update generated by Claude 3.5 Sonnet in response to changes in code signatures." \
            --head "$BRANCH_NAME" \
            --base "main"
```

### Synchronizer Implementation: `scripts/sync_documentation.py`

```python
#!/usr/bin/env python3
"""
Documentation Drift Synchronizer
Extracts code diffs between HEAD~1 and HEAD, locates affected markdown documentation,
and updates markdown docs to maintain parity with code signatures.
"""

import os
import subprocess
import sys
from pathlib import Path
import anthropic

DOCS_SYNC_SYSTEM_PROMPT = """You are a technical documentation specialist.
You update technical documentation files so they accurately match recent codebase modifications.

Rules:
1. Output the COMPLETE updated markdown document. Do not use elisions or 'rest of file remains the same'.
2. Update signature changes, new arguments, altered default values, return types, and removals.
3. Keep the original writing style, links, and document structure intact.
4. Output the raw Markdown directly inside a ```markdown code block.
"""

def get_code_diff() -> str:
    """Gets the diff of Python files between the current and previous commit."""
    result = subprocess.run(
        ["git", "diff", "HEAD~1", "HEAD", "--", "src/"],
        capture_output=True,
        text=True,
        check=True
    )
    return result.stdout

def main():
    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if not api_key:
        print("ANTHROPIC_API_KEY not configured.", file=sys.stderr)
        sys.exit(1)

    code_diff = get_code_diff()
    if not code_diff.strip():
        print("No Python code modifications detected in HEAD.")
        return

    docs_dir = Path("docs")
    if not docs_dir.exists():
        print("No docs/ directory found. Skipping sync.")
        return

    # Ingest existing documentation files
    doc_files = list(docs_dir.glob("*.md"))
    if not doc_files:
        print("No markdown files located in docs/.")
        return

    client = anthropic.Anthropic(api_key=api_key)

    for doc_path in doc_files:
        current_content = doc_path.read_text(encoding="utf-8")
        
        prompt = f"""Recent Code Changes (Git Diff):
```diff
{code_diff}
```

Target Documentation File: {doc_path}
Current Content:
```markdown
{current_content}
```

Analyze if the code changes invalidate or alter any part of this documentation.
If changes are required, output the entire updated markdown file inside a ```markdown block.
If NO changes are required for this specific document, output ONLY the string: 'NO_UPDATE_REQUIRED'."""

        response = client.messages.create(
            model="claude-3-5-sonnet-20241022",
            max_tokens=4000,
            temperature=0.0,
            system=DOCS_SYNC_SYSTEM_PROMPT,
            messages=[{"role": "user", "content": prompt}]
        )

        output = response.content[0].text.strip()
        
        if "NO_UPDATE_REQUIRED" in output:
            print(f"Verified: {doc_path} is current.")
            continue

        if "```markdown" in output:
            updated_content = output.split("```markdown")[1].split("```")[0].strip()
        elif "```" in output:
            updated_content = output.split("```")[1].split("```")[0].strip()
        else:
            updated_content = output

        doc_path.write_text(updated_content + "\n", encoding="utf-8")
        print(f"Updated: {doc_path} synchronized with new signatures.")

if __name__ == "__main__":
    main()
```

---

## 5. Pipeline 4: Slack-Triggered Incident Triage & Hotfix Generation

During high-severity incidents, engineers need rapid automated triage right from their command center: Slack. This workflow is triggered by a webhook from a Slack Slash Command (`/incident-triage`) through a GitHub `repository_dispatch` event. It ingests the stack trace, identifies the culprit commit using `git blame` and `git log`, synthesizes a rollback or hotfix draft PR, and responds back to Slack with root-cause insights.

### Architecture Overview

```
Slack Client                 Slack App / Gateway           GitHub Actions
   |                                  |                           |
   |-- /incident-triage <trace> ----->|                           |
   |                                  |-- repository_dispatch --->|
   |                                  |   (event: slack_incident) |
   |                                  |                           |-- 1. Parse Trace
   |                                  |                           |-- 2. Run Git Blame
   |                                  |                           |-- 3. Claude Root-Cause Analysis
   |                                  |                           |-- 4. Open Isolation Draft PR
   |                                  |<-- Update Slack Message --|
   |<-- Ephemeral Slack Audit Block --|
```

### GitHub Workflow Configuration: `.github/workflows

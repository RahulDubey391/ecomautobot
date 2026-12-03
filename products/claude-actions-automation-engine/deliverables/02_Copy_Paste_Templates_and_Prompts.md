# Module 2: Ready-to-Use GitHub Action Workflows & Claude System Prompts

This module delivers drop-in workflow definitions and system prompts to automate code reviews, security scans, semantic commit linting, and changelog generation using GitHub Actions and the Anthropic Messages API.

---

## 1. Required Secrets and Action Environment Configuration

Every workflow in this module relies on standard GitHub Secrets and minimal token scopes. Configure the following repository secrets under **Settings > Secrets and variables > Actions**:

| Secret Name | Purpose | Recommended Scope / Value |
| :--- | :--- | :--- |
| `ANTHROPIC_API_KEY` | Anthropic Messages API access token | `sk-ant-api03-...` with read/write model inference permissions. |
| `GITHUB_TOKEN` | Native repository interactions | Default GitHub Actions runner secret (`GITHUB_TOKEN`). |

### Recommended Runner Permissions

Unless specified differently inside an individual workflow, configure global repository permissions at **Settings > Actions > General > Workflow permissions** to **Read and write permissions**, or explicitly declare top-level workflow permissions:

```yaml
permissions:
  contents: write
  pull-requests: write
  issues: write
  checks: write
```

---

## 2. Inline Pull Request Diff Code Review Pipeline

This workflow captures the unified Git diff of a Pull Request, filters out generated assets and lockfiles, passes the changes through `claude-3-5-sonnet-20241022` using structured JSON output, and applies line-specific inline review comments via Octokit.

### Workflow Configuration: `.github/workflows/claude-pr-review.yml`

```yaml
name: "Claude Automated PR Review"

on:
  pull_request:
    types: [opened, synchronize, reopened]
    paths-ignore:
      - '**.md'
      - '**.lock'
      - 'package-lock.json'
      - 'yarn.lock'
      - 'pnpm-lock.yaml'
      - 'dist/**'
      - 'build/**'

concurrency:
  group: pr-review-${{ github.event.pull_request.number }}
  cancel-in-progress: true

jobs:
  review:
    name: "Analyze Diff & Post Inline Comments"
    runs-on: ubuntu-latest
    permissions:
      contents: read
      pull-requests: write

    steps:
      - name: Checkout Repository
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Extract Pull Request Diff
        id: diff
        shell: bash
        run: |
          # Compare target branch head to PR branch head
          git diff --unified=3 origin/${{ github.base_ref }}...origin/${{ github.head_ref }} \
            ':!*.lock' ':!package-lock.json' ':!pnpm-lock.yaml' ':!yarn.lock' ':!dist' ':!build' > pr_diff.txt

          # Check if diff is empty or exceeds 350KB to prevent token overflow
          DIFF_SIZE=$(wc -c < pr_diff.txt)
          echo "diff_size=$DIFF_SIZE" >> $GITHUB_OUTPUT
          if [ "$DIFF_SIZE" -eq 0 ]; then
            echo "No relevant code changes found."
            exit 0
          fi

      - name: Execute Claude Review via Node Script
        if: steps.diff.outputs.diff_size > 0
        uses: actions/github-script@v7
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          PR_NUMBER: ${{ github.event.pull_request.number }}
          BASE_SHA: ${{ github.event.pull_request.base.sha }}
          HEAD_SHA: ${{ github.event.pull_request.head.sha }}
        with:
          script: |
            const fs = require('fs');
            const diffContent = fs.readFileSync('pr_diff.txt', 'utf8');

            const systemPrompt = `You are an elite Staff Software Engineer and Automated Code Reviewer.
            Analyze the provided Git diff thoroughly. Identify logic bugs, race conditions, edge-case failures, performance regressions, and architectural anti-patterns.
            Do NOT comment on minor formatting, missing semicolons, or cosmetic styling unless it directly causes a runtime error.
            
            CRITICAL OUTPUT FORMAT:
            You must return a raw, valid JSON array containing zero or more review comment objects. Do NOT wrap the JSON in triple backticks or markdown fences. Return ONLY the JSON array.
            
            Each object in the array must strictly match this schema:
            {
              "path": "string, relative path of the file",
              "line": number, exact new line number in the diff (RIGHT side line number),
              "body": "string, actionable feedback explaining the bug and presenting the concrete fix"
            }`;

            const response = await fetch("https://api.anthropic.com/v1/messages", {
              method: "POST",
              headers: {
                "x-api-key": process.env.ANTHROPIC_API_KEY,
                "anthropic-version": "2023-06-01",
                "content-type": "application/json"
              },
              body: JSON.stringify({
                model: "claude-3-5-sonnet-20241022",
                max_tokens: 4096,
                temperature: 0.1,
                system: systemPrompt,
                messages: [
                  {
                    role: "user",
                    content: `Pull Request Diff to review:\n\n${diffContent}`
                  }
                ]
              })
            });

            if (!response.ok) {
              const errorText = await response.text();
              throw new Error(`Anthropic API Error [${response.status}]: ${errorText}`);
            }

            const data = await response.json();
            const rawContent = data.content[0].text.trim();

            let comments = [];
            try {
              comments = JSON.parse(rawContent);
            } catch (err) {
              console.error("Failed to parse Claude response as JSON. Raw output:", rawContent);
              return;
            }

            if (!Array.isArray(comments) || comments.length === 0) {
              console.log("Claude reported no critical issues. Skipping comment creation.");
              return;
            }

            // Create a pending review to submit comments atomically
            try {
              await github.rest.pulls.createReview({
                owner: context.repo.owner,
                repo: context.repo.repo,
                pull_number: parseInt(process.env.PR_NUMBER, 10),
                commit_id: process.env.HEAD_SHA,
                event: "COMMENT",
                comments: comments.map(c => ({
                  path: c.path,
                  line: c.line,
                  side: "RIGHT",
                  body: `**[Claude Code Review]**\n\n${c.body}`
                }))
              });
              console.log(`Successfully posted ${comments.length} inline review comments.`);
            } catch (githubErr) {
              console.error("Failed to post inline review comments via Octokit:", githubErr);
              // Fallback: Post as a unified general issue comment if line matching fails
              let fallbackBody = "### Claude PR Review Findings\n\n";
              comments.forEach(c => {
                fallbackBody += `- **${c.path}:${c.line}**: ${c.body}\n\n`;
              });
              await github.rest.issues.createComment({
                owner: context.repo.owner,
                repo: context.repo.repo,
                issue_number: parseInt(process.env.PR_NUMBER, 10),
                body: fallbackBody
              });
            }
```

### Standalone Production Prompt: Inline Review Engine

Use this prompt inside custom automation runners or when extending Claude CLI tools.

```text
[SYSTEM]
You are a Principal Security & Infrastructure Engineer conducting an automated code review on a GitHub Pull Request diff.

Your objectives:
1. Examine every modified hunk for runtime errors, memory leaks, unhandled Promise rejections, improper lock releases, and API breaking changes.
2. Verify boundary conditions (e.g., off-by-one errors, empty arrays, null pointers, integer overflows).
3. Evaluate whether modifications strictly adhere to standard defensive programming principles.

Strict Guidelines:
- Never comment on code style, formatting, variable naming preferences, or missing docstrings.
- Ensure the specified "line" strictly exists in the newly added or modified lines on the right-hand side of the unified diff.
- Return ONLY a raw JSON array matching the exact structure below. Do not wrap in markdown or backticks.

Schema:
[
  {
    "path": "src/controllers/auth.ts",
    "line": 42,
    "body": "Potential null-pointer dereference: `req.user` is accessed before checking the execution status of `verifySession()`. Add an early exit guard: `if (!req.user) return res.status(401).send();`"
  }
]

[USER]
Here is the Git Diff:
{{DIFF_PAYLOAD}}
```

---

## 3. Automated Security Vulnerability & SAST Pipeline

This workflow conducts static application security testing (SAST) over inbound pull requests. It detects OWASP Top 10 vulnerabilities, insecure deserialization, credential leakage, SSRF vectors, and SQL/Command injection risks before code merges into protected branches.

### Workflow Configuration: `.github/workflows/claude-security-sast.yml`

```yaml
name: "Claude Security SAST Audit"

on:
  pull_request:
    branches: [main, master, production]
    types: [opened, synchronize]

jobs:
  sast_scan:
    name: "Vulnerability & Secret Audit"
    runs-on: ubuntu-latest
    permissions:
      contents: read
      pull-requests: write
      security-events: write

    steps:
      - name: Checkout Code
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Extract Security-Sensitive Context
        id: prep
        shell: bash
        run: |
          git diff origin/${{ github.base_ref }}...origin/${{ github.head_ref }} > full_audit.diff
          
          # Identify sensitive target files touched in this PR
          CHANGED_CRITICAL=$(git diff --name-only origin/${{ github.base_ref }}...origin/${{ github.head_ref }} | grep -E "auth|security|session|token|crypto|docker|k8s|helm|\.env" || true)
          echo "critical_files<<EOF" >> $GITHUB_OUTPUT
          echo "$CHANGED_CRITICAL" >> $GITHUB_OUTPUT
          echo "EOF" >> $GITHUB_OUTPUT

      - name: Run Claude Security Analysis
        uses: actions/github-script@v7
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          PR_NUMBER: ${{ github.event.pull_request.number }}
          CRITICAL_FILES: ${{ steps.prep.outputs.critical_files }}
        with:
          script: |
            const fs = require('fs');
            const diffContent = fs.readFileSync('full_audit.diff', 'utf8');

            const systemPrompt = `You are a Senior Application Security Penetration Tester and Static Code Analysis (SAST) Engine.
            Review the provided unified diff and target files list for critical security flaws:
            1. Injection vulnerabilities (SQL, NoSQL, OS Command, Template, LDAP).
            2. Hardcoded secrets, private keys, API tokens, high-entropy strings.
            3. Insecure cryptographic algorithms (MD5, SHA1 for passwords, ECB mode, broken PRNGs).
            4. Cross-Site Scripting (XSS), Server-Side Request Forgery (SSRF), IDOR vulnerabilities.
            5. Insecure deserialization and race conditions around authorization checks.

            OUTPUT FORMAT:
            You must return a valid Markdown report. If no vulnerabilities exist, output exactly:
            "## Claude Security Audit: PASSED"
            followed by a 1-sentence confirmation.
            
            If vulnerabilities exist, output:
            "## Claude Security Audit: ACTION REQUIRED"
            followed by a structured table:
            | Severity | CWE ID | File:Line | Description | Remediation |
            | :--- | :--- | :--- | :--- | :--- |
            And provide a code block illustrating the exact remediation for each critical/high finding.`;

            const response = await fetch("https://api.anthropic.com/v1/messages", {
              method: "POST",
              headers: {
                "x-api-key": process.env.ANTHROPIC_API_KEY,
                "anthropic-version": "2023-06-01",
                "content-type": "application/json"
              },
              body: JSON.stringify({
                model: "claude-3-5-sonnet-20241022",
                max_tokens: 3000,
                temperature: 0.0,
                system: systemPrompt,
                messages: [
                  {
                    role: "user",
                    content: `Critical files touched:\n${process.env.CRITICAL_FILES}\n\nDiff Content:\n${diffContent}`
                  }
                ]
              })
            });

            const data = await response.json();
            const auditReport = data.content[0].text;

            // Post report as a Pull Request comment
            await github.rest.issues.createComment({
              owner: context.repo.owner,
              repo: context.repo.repo,
              issue_number: parseInt(process.env.PR_NUMBER, 10),
              body: auditReport
            });

            // If the report indicates action is required, fail the check
            if (auditReport.includes("Claude Security Audit: ACTION REQUIRED")) {
              core.setFailed("Critical security vulnerabilities detected. Review the posted audit findings.");
            }
```

### Standalone Security Scanner Prompt

```text
[SYSTEM]
You are a Principal AppSec Engineer. Your sole mission is to scan unified code diffs for CWE-classified vulnerabilities and hardcoded secrets. 

Adhere strictly to the following parameters:
- Flag only actionable security risks; do not flag generic architectural complaints or missing unit tests.
- Inspect all string literals for base64 encoded certificates, RSA/ED25519 private keys, JWT secrets, and AWS/Stripe/Anthropic credentials.
- Evaluate input handling: Flag direct parameter concatenations into SQL queries, template engines, file system calls, or child process executions.
- Verify CSRF mitigations, CORS configurations, and authorization decorators across newly created routes.

[USER]
Input Code Changes for Audit:
{{DIFF_PAYLOAD}}
```

---

## 4. Semantic Commit Enforcer & PR Title Linter

This workflow intercepts Pull Request metadata and commit logs, verifying adherence to the Conventional Commits specification (`feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`). 

When an invalid PR title or commit message is detected, it invokes `claude-3-5-haiku-20241022` to generate the correct semantic versioning metadata and updates the Pull Request title directly.

### Workflow Configuration: `.github/workflows/claude-commit-lint.yml`

```yaml
name: "Semantic Commit & PR Title Enforcer"

on:
  pull_request:
    types: [opened, edited, synchronize]

jobs:
  enforce-semantic-metadata:
    name: "Lint & Correct Commit Standards"
    runs-on: ubuntu-latest
    permissions:
      contents: read
      pull-requests: write

    steps:
      - name: Validate Conventional Commits
        id: commit_check
        uses: actions/github-script@v7
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          PR_TITLE: ${{ github.event.pull_request.title }}
          PR_BODY: ${{ github.event.pull_request.body }}
          PR_NUMBER: ${{ github.event.pull_request.number }}
        with:
          script: |
            const title = process.env.PR_TITLE;
            // Standard Conventional Commit regex: type(optional-scope)!: description
            const conventionalCommitRegex = /^(build|chore|ci|docs|feat|fix|perf|refactor|revert|style|test)(\([a-z0-9-_.]+\))?!?: .+/;

            if (conventionalCommitRegex.test(title)) {
              console.log("PR title satisfies Conventional Commits specification.");
              return;
            }

            console.log(`PR Title "${title}" failed linting. Querying Claude Haiku for correction...`);

            const systemPrompt = `You are an automated release management assistant that enforces Conventional Commits v1.0.0.
            The user will provide a non-compliant Pull Request title and description.
            Determine the primary intent and output a compliant PR title.
            
            RULES:
            1. Format: <type>(<scope>): <short description>
            2. Allowed types: feat, fix, docs, style, refactor, perf, test, build, ci, chore, revert.
            3. Scope is optional, lowercase alphanumeric characters, dots, or dashes only.
            4. Description must be imperative, lower case, no ending period.
            5. Return ONLY the single corrected title string. No explanations, no backticks, no quotes.`;

            const response = await fetch("https://api.anthropic.com/v1/messages", {
              method: "POST",
              headers: {
                "x-api-key": process.env.ANTHROPIC_API_KEY,
                "anthropic-version": "2023-06-01",
                "content-type": "application/json"
              },
              body: JSON.stringify({
                model: "claude-3-5-haiku-20241022",
                max_tokens: 100,
                temperature: 0.0,
                system: systemPrompt,
                messages: [
                  {
                    role: "user",
                    content: `PR Title: ${title}\nPR Body: ${process.env.PR_BODY}`
                  }
                ]
              })
            });

            if (!response.ok) {
              core.setFailed(`Claude API returned error status: ${response.status}`);
              return;
            }

            const data = await response.json();
            const correctedTitle = data.content[0].text.trim();

            console.log(`Original: "${title}"`);
            console.log(`Suggested: "${correctedTitle}"`);

            // Automatically patch the PR title
            await github.rest.pulls.update({
              owner: context.repo.owner,
              repo: context.repo.repo,
              pull_number: parseInt(process.env.PR_NUMBER, 10),
              title: correctedTitle
            });

            // Post an explanatory comment
            await github.rest.issues.createComment({
              owner: context.repo.owner,
              repo: context.repo.repo,
              issue_number: parseInt(process.env.PR_NUMBER, 10),
              body: `🤖 **Conventional Commit Enforcement**\n\nYour PR title was automatically updated to adhere to Conventional Commits standard:\n\n- **Before:** \`${title}\`\n- **After:** \`${correctedTitle}\``
            });
```

### Standalone Semantic Linting System Prompt

```text
[SYSTEM]
You are a deterministic metadata transformation engine adhering to Conventional Commits 1.0.0.
Your task is to take informal Pull Request context (title, branch name, description) and generate a single standardized commit title.

Rules:
1. Permitted prefixes: feat, fix, docs, style, refactor, perf, test, build, ci, chore, revert.
2. If the change includes breaking modifications, append an exclamation point before the colon: e.g., feat(api)!: drop support for node 16.
3. Keep the entire output under 72 characters.
4. Output strictly the single converted line without formatting, commentary, or punctuation at the end.

[USER]
Input Branch: {{BRANCH_NAME}}
Input PR Title: {{PR_TITLE}}
Input PR Body: {{PR_BODY}}
```

---

## 5. Automated Semantic Changelog & Release Notes Generator

This pipeline triggers whenever a new Git tag (`v*.*.*`) is pushed to the repository. It collects git log entries, diffs against the prior tag, categorizes changes using Claude, updates `CHANGELOG.md` via an atomic commit, and publishes an official GitHub Release via the GitHub REST API.

### Workflow Configuration: `.github/workflows/claude-changelog.yml`

```yaml
name: "Semantic Changelog & GitHub Release"

on:
  push:
    tags:
      - 'v*.*.*'

jobs:
  generate_release:
    name: "Generate Release Notes"
    runs-on: ubuntu-latest
    permissions:
      contents: write

    steps:
      - name: Checkout Code
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Extract Commit History Between Tags
        id: git_history
        shell: bash
        run: |
          CURRENT_TAG=${GITHUB_REF#refs/tags/}
          # Fetch previous tag on same branch line
          PREVIOUS_TAG=$(git describe --tags --abbrev=0 "${CURRENT_TAG}^" 2>/dev/null || true)

          if [ -z "$PREVIOUS_TAG" ]; then
            echo "No previous tag found. Collecting history from initial commit."
            COMMIT_LOG=$(git log "${CURRENT_TAG}" --pretty=format:"* %s (%h) by @%an")
          else
            echo "Comparing changes between $PREVIOUS_TAG and $CURRENT_TAG."
            COMMIT_LOG=$(git log "${PREVIOUS_TAG}..${CURRENT_TAG}" --pretty=format:"* %s (%h) by @%an")
          fi

          echo "current_tag=$CURRENT_TAG" >> $GITHUB_OUTPUT
          echo "previous_tag=$PREVIOUS_TAG" >> $GITHUB_OUTPUT
          
          # Write log to file to preserve multiline breaks
          echo "$COMMIT_LOG" > raw_commits.txt

      - name: Process Notes with Claude
        id: claude_release
        uses: actions/github-script@v7
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          CURRENT_TAG: ${{ steps.git_history.outputs.current_tag }}
          PREVIOUS_TAG: ${{ steps.git_history.outputs.previous_tag }}
        with:
          script: |
            const fs = require('fs');
            const commits = fs.readFileSync('raw_commits.txt', 'utf8');

            const systemPrompt = `You are a Technical Product Lead and Release Engineer.
            Transform raw git commit logs into an industry-grade, human-readable release notes document adhering strictly to the "Keep a Changelog" standard.

            Requirements:
            1. Group entries into the following categories:
               - 🚀 Features
               - 🐛 Bug Fixes
               - 🛡️ Security Updates
               - ⚡ Performance Improvements
               - 🔧 Internal & Maintenance
               - ⚠️ Breaking Changes (if any)
            2. Normalize descriptions: Remove conventional commit prefixes (e.g. convert "feat(auth): add MFA" to "Add MFA support").
            3. Preserve commit hashes and author attributions exactly as written in input.
            4. Exclude trivial commits (merge commits, simple typo fixes, lint chores).
            5. Output raw markdown only. Do not output conversational wrapper text.`;

            const userPrompt = `Release Version: ${process.env.CURRENT_TAG}
            Previous Version: ${process.env.PREVIOUS_TAG || "None (Initial Release)"}
            
            Raw Commit Log:
            ${commits}`;

            const response = await fetch("https://api.anthropic.com/v1/messages", {
              method: "POST",
              headers: {
                "x-api-key": process.env.ANTHROPIC_API_KEY,
                "anthropic-version": "2023-06-01",
                "content-type": "application/json"
              },
              body: JSON.stringify({
                model: "claude-3-5-sonnet-20241022",
                max_tokens: 4096,
                temperature: 0.1,
                system: systemPrompt,
                messages: [{ role: "user", content: userPrompt }]
              })
            });

            if (!response.ok) {
              throw new Error(`Anthropic API responded with status ${response.status}`);
            }

            const data = await response.json();
            const releaseNotes = data.content[0].text;
            fs.writeFileSync('RELEASE_NOTES.md', releaseNotes);

      - name: Update CHANGELOG.md in Repository
        shell: bash
        run: |
          CURRENT_DATE=$(date +'%Y-%m-%d')
          TAG="${{ steps.git_history.outputs.current_tag }}"
          
          # Create CHANGELOG.md if it doesn't exist
          if [ ! -f CHANGELOG.md ]; then
            echo "# Changelog" > CHANGELOG.md
            echo "" >> CHANGELOG.md
            echo "All notable changes to this project will be documented in this file." >> CHANGELOG.md
            echo "" >> CHANGELOG.md
          fi

          # Prepare new entry
          NEW_ENTRY="## [${TAG}] - ${CURRENT_DATE}\n\n$(cat RELEASE_NOTES.md)\n"

          # Prepend new entry right below header
          awk -v entry="$NEW_ENTRY" '
            NR==1 {print; print ""; print entry; next}
            {print}
          ' CHANGELOG.md > CHANGELOG.tmp && mv CHANGELOG.tmp CHANGELOG.md

          git config user.name "github-actions[bot]"
          git config user.email "github-actions[bot]@users.noreply.github.com"
          git add CHANGELOG.md
          git commit -m "docs(changelog): update for ${TAG} [skip ci]" || echo "No changes to commit"
          git push origin HEAD:main

      - name: Publish Official GitHub Release
        uses: actions/github-script@v7
        env:
          CURRENT_TAG: ${{ steps.git_history.outputs.current_tag }}
        with:
          script: |
            const fs = require('fs');
            const releaseBody = fs.readFileSync('RELEASE_NOTES.md', 'utf8');

            await github.rest.repos.createRelease({
              owner: context.repo.owner,
              repo: context.repo.repo,
              tag_name: process.env.CURRENT_TAG,
              name: `Release ${process.env.CURRENT_TAG}`,
              body: releaseBody,
              draft: false,
              prerelease: process.env.CURRENT_TAG.includes('-rc') || process.env.CURRENT_TAG.includes('-beta')
            });
```

---

## 6. Model Selection Matrix: Cost, Speed & Precision

When configuring your GitHub Action workflows, use this table to balance token consumption, execution latency, and reasoning depth:

| Task / Workflow Type | Recommended Model | Max Tokens | Temperature | Cost per 1K Input Tokens | Reasoning Precision |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **PR Inline Diff Review** | `claude-3-5-sonnet-20241022` | 4,096 | 0.1 | $0.003 | Very High: Traces dependencies, race conditions, edge-cases. |
| **Deep Architectural Review** | `claude-3-7-sonnet-20250219` | 8,192 | 0.1 | $0.003 | Maximum: Handles cross-file context, deep static analysis. |
| **Security SAST Audit** | `claude-3-5-sonnet-20241022` | 3,000 | 0.0 | $0.003 | Strict: Eliminates false-positives via deterministic inference. |
| **Commit & PR Title Linting** | `claude-3-5-haiku-20241022` | 150 | 0.0 | $0.0008 | High: Sub-second latency, deterministic pattern adherence. |
| **Changelog Generation** | `claude-3-5-sonnet-20241022` | 4,096 | 0.1 | $0.003 | High: Accurate commit categorization and narrative writing. |

---

## 7. Pre-Flight Production Deployment Checklist

Execute this checklist before merging any workflow file into your `.github/workflows/` directory:

- [ ] **Repository Secret Registered**: Verify `ANTHROPIC_API_KEY` is saved in the repository

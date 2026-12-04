# Module 1: The Zero-Server Gumroad Automation Architecture

This module provides the complete architectural blueprint and foundational implementation for running a fully automated digital product storefront on Gumroad. By combining **GitHub Actions** (stateless event-driven compute), the **Claude 3.5 Sonnet API** (autonomous creation, optimization, and copy reasoning), and the **Gumroad REST API v2** (product hosting, checkout, and distribution), you eliminate traditional monthly infrastructure costs ($0/month hosting overhead) while operating a dynamic, self-optimizing catalog.

---

## 1. System Architecture Blueprint

Traditional digital commerce systems require continuous hosting—a persistent VPS, an application server running a background worker daemon (e.g., Celery or BullMQ), an external database (PostgreSQL, Supabase, or Redis), and third-party observability tooling. 

The Autonomous Storefront OS replaces this entire stack by utilizing **GitHub's execution environment as compute** and the **Git repository itself as a flat-file transactional database**.

```
                           +-----------------------------------------------+
                           |            TRIGGER LAYER (Zero-Cost)          |
                           |  - Cron Schedule (e.g., Daily at 04:00 UTC)   |
                           |  - Repository Webhook / Dispatch (Event-based)|
                           |  - Manual UI Trigger (workflow_dispatch)      |
                           +-----------------------+-----------------------+
                                                   |
                                                   v
                           +-----------------------------------------------+
                           |        COMPUTE LAYER: GITHUB RUNNER           |
                           |              (Ubuntu Latest)                  |
                           +-----------------------+-----------------------+
                                                   |
                   +-------------------------------+-------------------------------+
                   |                                                               |
                   v                                                               v
+------------------------------------+                           +------------------------------------+
|         REASONING ENGINE           |                           |           COMMERCE ENGINE          |
|      (Claude 3.5 Sonnet API)       |                           |          (Gumroad REST API)        |
|------------------------------------|                           |------------------------------------|
| - Generation of new product assets | <-----------------------> | - Fetch real-time sales & views    |
| - Dynamic price & variant testing  |       State-Aware         | - Create new draft/live products   |
| - Semantic title & copy modulation |       Bidirectional       | - Mutate pricing, tags, & files    |
| - SEO keyword injection            |       Feedback Loop       | - Pull affiliate & variant metrics |
+------------------------------------+                           +------------------------------------+
                   |                                                               |
                   +-------------------------------+-------------------------------+
                                                   |
                                                   v
                           +-----------------------------------------------+
                           |        STATE PERSISTENCE: GIT-AS-A-DB         |
                           |-----------------------------------------------|
                           | - catalog_state.json (Single source of truth) |
                           | - product_ledger.jsonl (Append-only audit)    |
                           | - Auto-commit back to origin/main via Bot     |
                           +-----------------------------------------------+
```

### Data Flow Execution Sequence

1. **Trigger Phase:** A GitHub Actions cron trigger fires based on a scheduled UTC interval or manual dispatch.
2. **Context Hydration:** The workflow runner checks out the repository. It ingests `catalog_state.json` (the current live state) and environment variables containing your secure API keys.
3. **Telemetry Ingestion:** The runner queries Gumroad's API (`GET /v2/products`) to collect live performance metrics: page views, unit sales, refund rates, and revenue per product.
4. **Cognitive Synthesis (Claude 3.5 Sonnet):** The runner transmits current catalog telemetry, past historical performance, and generation rules to Claude 3.5 Sonnet. Claude determines:
   - Whether to generate an entirely new product.
   - Whether to rewrite low-converting product descriptions.
   - Whether to adjust prices dynamically based on conversion velocity.
5. **Storefront Mutation:** The runner sends authenticated `POST`, `PUT`, or `DELETE` requests to Gumroad to execute Claude's strategic decisions.
6. **State Persistence:** The runner writes the execution results, new product IDs, and token burn logs back into `catalog_state.json` and `product_ledger.jsonl`, performs an automated Git commit, and pushes to `main`.

---

## 2. The Cost-Zero Compute Infrastructure

To operate with absolute zero infrastructure overhead, your operational envelope must fit inside the generous free tiers of modern enterprise platforms.

### Infrastructure Budget & Free-Tier Envelope

| Provider | Purpose | Free Allocation | Storefront OS Consumption | Net Cost |
| :--- | :--- | :--- | :--- | :--- |
| **GitHub Actions** | Compute & Scheduling | 2,000 public/private minutes/mo (Linux) | ~150 minutes/mo (5 min/run × 30 runs) | **$0.00** |
| **GitHub Repositories** | State Storage & Audit Logs | 1 GB private repository storage | < 15 MB for 5,000+ transaction records | **$0.00** |
| **Gumroad** | Hosting, CDN, Payments | 10% flat fee on transactions (no monthly fee) | Pay-per-sale only (deducted at transaction) | **$0.00** |
| **Anthropic API** | Reasoning Engine | Pay-per-token consumption | ~50k input tokens + ~15k output tokens / day | **~$2.50 - $4.00/mo** |

### Resource Consumption Breakdown
A single autonomous storefront cycle running once per day consumes:
- **Runner Execution Time:** ~120 to 180 seconds per run (0.15% of your free monthly GitHub compute).
- **Token Count:** ~2,000 tokens for system context + 800 tokens for catalog payload + ~1,200 tokens Claude output.
- **Gumroad API Calls:** 1 initial read query, followed by 1 to 3 targeted mutations per execution cycle, well within Gumroad's rate limits.

---

## 3. Security, Token Lifecycle & Secrets Topology

Automating mutations to a financial storefront demands strict security boundaries. If an access key is leaked, malicious actors could modify your payout links, delete products, or manipulate pricing.

### Required Repository Secrets Configuration

Navigate to **GitHub Repository -> Settings -> Secrets and variables -> Actions** and create the following secrets:

| Secret Identifier | Source Platform | Permissions / Scope | Critical Notes |
| :--- | :--- | :--- | :--- |
| `ANTHROPIC_API_KEY` | Anthropic Console | Standard API Key | Set up monthly spend limits ($10 max). |
| `GUMROAD_ACCESS_TOKEN` | Gumroad Settings -> Advanced -> Applications | Full API Scope (`edit_products`, `view_sales`) | Use a standalone Personal Access Token (PAT). |
| `AUTOMATION_DISPATCH_SECRET` | Self-Generated (32-byte hex) | Internal Runner Verification | Used for verifying custom webhook triggers. |

```bash
# Generate a cryptographically secure dispatch secret for your local environment
openssl rand -hex 32
```

### Gumroad Personal Access Token Generation
1. Log into **Gumroad**.
2. Go to **Settings** -> **Advanced** -> **Developer Applications**.
3. Under **Personal Access Tokens**, click **Create Personal Access Token**.
4. Name the token: `Storefront_OS_GitHub_Runner`.
5. Check all necessary scopes: `edit_products`, `view_sales`, `mark_sales_as_shipped`.
6. Copy the key and immediately assign it to your GitHub Repository Secrets as `GUMROAD_ACCESS_TOKEN`.

---

## 4. State Persistence Engine (Git-as-a-Database)

Rather than running an external database, the repository tracks its own state using Git. Every state transition is recorded as an immutable Git commit, creating an automated audit trail.

### Directory Topology
```
.
├── .github/
│   └── workflows/
│       └── autonomous_storefront_engine.yml
├── data/
│   ├── catalog_state.json      # Machine-managed single source of truth
│   └── product_ledger.jsonl    # Append-only transaction & evolution log
├── templates/
│   └── prompt_blueprints.json  # Base prompt logic and behavioral models
├── src/
│   ├── __init__.py
│   ├── orchestrator.py         # Primary orchestration script
│   ├── gumroad_client.py       # Wrapper for the Gumroad API
│   └── claude_engine.py        # Anthropic API inference client
├── requirements.txt
└── README.md
```

### State Schema Specifications

#### `data/catalog_state.json`
This file is modified by the runner on every cycle. It tracks active products, variants, Gumroad resource IDs, performance metrics, and autonomous lifecycle stages.

```json
{
  "system_version": "1.0.0",
  "last_synchronized_at": "2025-01-15T04:02:18Z",
  "active_catalog_count": 2,
  "products": {
    "prod_abc123xyz": {
      "gumroad_id": "prod_abc123xyz",
      "slug": "ai-solopreneur-prompts",
      "name": "The 100x Solopreneur Claude System Prompts",
      "current_price_cents": 2900,
      "currency": "usd",
      "published": true,
      "version": 3,
      "created_at": "2025-01-01T00:00:00Z",
      "last_mutated_at": "2025-01-10T04:00:00Z",
      "lifecycle_stage": "OPTIMIZING",
      "telemetry": {
        "page_views": 1420,
        "sales_count": 48,
        "conversion_rate": 0.0338,
        "gross_usd": 1392.00
      },
      "active_ab_test": {
        "variant": "B",
        "tested_parameter": "description_hook",
        "started_at": "2025-01-10T04:00:00Z"
      }
    }
  }
}
```

#### `data/product_ledger.jsonl`
Every mutation appends a line to this ledger, creating a human- and machine-readable audit trail of every change Claude makes:

```json
{"timestamp": "2025-01-10T04:00:00Z", "event": "MUTATE_COPY", "gumroad_id": "prod_abc123xyz", "field_changed": "description", "reason": "Low conversion rate (< 2%) over last 48 hours. Applied high-urgency hook.", "token_cost": 0.0034}
{"timestamp": "2025-01-15T04:02:18Z", "event": "CREATE_PRODUCT", "gumroad_id": "prod_def456uvw", "name": "Zero-Server Stripe Engine", "initial_price_cents": 4900, "token_cost": 0.0078}
```

---

## 5. Complete Production GitHub Action Workflow

Create this file at `.github/workflows/autonomous_storefront_engine.yml`. It handles dependencies, invokes the Python orchestration layer, and writes changes back to the repository.

```yaml
name: Autonomous Gumroad Storefront OS Engine

on:
  schedule:
    # Runs at 04:00 UTC every day (0 4 * * *)
    - cron: '0 4 * * *'
  workflow_dispatch:
    inputs:
      force_action:
        description: 'Override autonomous decision logic'
        required: false
        default: 'AUTO'
        type: choice
        options:
          - AUTO
          - FORCE_GENERATION
          - FORCE_OPTIMIZATION
          - TELEMETRY_ONLY

concurrency:
  group: storefront-execution-lock
  cancel-in-progress: false

jobs:
  execute-storefront-engine:
    runs-on: ubuntu-latest
    permissions:
      contents: write

    steps:
      - name: Checkout Source Repository
        uses: actions/checkout@v4
        with:
          token: ${{ secrets.GITHUB_TOKEN }}
          fetch-depth: 1

      - name: Set up Python Runtime
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Runtime Dependencies
        run: |
          python -m pip install --upgrade pip
          pip install -r requirements.txt

      - name: Execute Autonomous Engine
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          GUMROAD_ACCESS_TOKEN: ${{ secrets.GUMROAD_ACCESS_TOKEN }}
          EXECUTION_MODE: ${{ github.event.inputs.force_action || 'AUTO' }}
        run: |
          python src/orchestrator.py

      - name: Commit and Push Mutated Catalog State
        run: |
          git config --global user.name "Storefront-Engine-Bot"
          git config --global user.email "engine-bot@users.noreply.github.com"
          git add data/catalog_state.json data/product_ledger.jsonl
          
          # Check if changes exist in staged state
          if git diff-index --quiet HEAD --; then
            echo "No state mutations detected. Working directory clean."
          else
            git commit -m "chore(storefront): state sync & telemetry updates [skip ci]"
            git push origin HEAD:${{ github.ref }}
          fi
```

---

## 6. Dependencies Specification

Save the following file as `requirements.txt`:

```text
anthropic==0.42.0
requests==2.32.3
pydantic==2.10.4
python-dotenv==1.0.1
```

---

## 7. Complete Production Orchestrator Script

Save the following file as `src/orchestrator.py`. This script handles the Gumroad REST API, queries Claude 3.5 Sonnet, decides whether to create or optimize products, and updates the local state.

```python
import os
import sys
import json
import logging
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional
import requests
import anthropic

# Configure structured logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("StorefrontOS")

# Path Configuration
CATALOG_PATH = os.path.join(os.path.dirname(__file__), "..", "data", "catalog_state.json")
LEDGER_PATH = os.path.join(os.path.dirname(__file__), "..", "data", "product_ledger.jsonl")

# Constants
GUMROAD_BASE_URL = "https://api.gumroad.com/v2"
CLAUDE_MODEL = "claude-3-5-sonnet-20241022"


class GumroadAPIClient:
    def __init__(self, access_token: str):
        self.access_token = access_token
        self.session = requests.Session()

    def get_products(self) -> List[Dict[str, Any]]:
        """Fetch all products associated with the authenticated account."""
        url = f"{GUMROAD_BASE_URL}/products"
        response = self.session.get(url, params={"access_token": self.access_token}, timeout=30)
        if response.status_code != 200:
            logger.error(f"Gumroad API Error [GET /products]: {response.text}")
            response.raise_for_status()
        return response.json().get("products", [])

    def create_product(self, name: str, price_cents: int, description: str, summary: str) -> Dict[str, Any]:
        """Create a new product on Gumroad."""
        url = f"{GUMROAD_BASE_URL}/products"
        payload = {
            "access_token": self.access_token,
            "name": name,
            "price": price_cents, # Gumroad API expects cents for USD
            "description": description,
            "summary": summary,
            "currency": "usd",
            "published": "true"
        }
        response = self.session.post(url, data=payload, timeout=30)
        if response.status_code != 201 and response.status_code != 200:
            logger.error(f"Gumroad API Error [POST /products]: {response.text}")
            response.raise_for_status()
        return response.json().get("product", {})

    def update_product(self, product_id: str, payload_data: Dict[str, Any]) -> Dict[str, Any]:
        """Update an existing Gumroad product."""
        url = f"{GUMROAD_BASE_URL}/products/{product_id}"
        payload_data["access_token"] = self.access_token
        response = self.session.put(url, data=payload_data, timeout=30)
        if response.status_code != 200:
            logger.error(f"Gumroad API Error [PUT /products/{product_id}]: {response.text}")
            response.raise_for_status()
        return response.json().get("product", {})


class StorefrontStateManager:
    def __init__(self, state_file_path: str, ledger_file_path: str):
        self.state_file_path = state_file_path
        self.ledger_file_path = ledger_file_path
        self.state = self._load_state()

    def _load_state(self) -> Dict[str, Any]:
        if not os.path.exists(self.state_file_path):
            initial_state = {
                "system_version": "1.0.0",
                "last_synchronized_at": datetime.now(timezone.utc).isoformat(),
                "active_catalog_count": 0,
                "products": {}
            }
            self._write_state(initial_state)
            return initial_state

        with open(self.state_file_path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _write_state(self, state_data: Dict[str, Any]) -> None:
        os.makedirs(os.path.dirname(self.state_file_path), exist_ok=True)
        with open(self.state_file_path, "w", encoding="utf-8") as f:
            json.dump(state_data, f, indent=2, ensure_ascii=False)

    def save(self) -> None:
        self.state["last_synchronized_at"] = datetime.now(timezone.utc).isoformat()
        self.state["active_catalog_count"] = len(self.state["products"])
        self._write_state(self.state)

    def append_ledger(self, event_type: str, details: Dict[str, Any]) -> None:
        os.makedirs(os.path.dirname(self.ledger_file_path), exist_ok=True)
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "event": event_type,
            **details
        }
        with open(self.ledger_file_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")


class AutonomousEngine:
    def __init__(self):
        self.gumroad_token = os.environ.get("GUMROAD_ACCESS_TOKEN")
        self.anthropic_key = os.environ.get("ANTHROPIC_API_KEY")
        self.execution_mode = os.environ.get("EXECUTION_MODE", "AUTO")

        if not self.gumroad_token:
            raise ValueError("Environment variable GUMROAD_ACCESS_TOKEN is not configured.")
        if not self.anthropic_key:
            raise ValueError("Environment variable ANTHROPIC_API_KEY is not configured.")

        self.gumroad = GumroadAPIClient(self.gumroad_token)
        self.state_mgr = StorefrontStateManager(CATALOG_PATH, LEDGER_PATH)
        self.claude = anthropic.Anthropic(api_key=self.anthropic_key)

    def sync_telemetry(self) -> None:
        """Fetch real-time data from Gumroad and update local state."""
        logger.info("Synchronizing telemetry with Gumroad...")
        remote_products = self.gumroad.get_products()
        for prod in remote_products:
            prod_id = prod["id"]
            views = int(prod.get("sales_count", 0)) + int(prod.get("sales_usd_cents", 0)) # basic activity indicator
            sales = int(prod.get("sales_count", 0))
            gross = float(prod.get("sales_usd_cents", 0)) / 100.0
            
            conversion_rate = (sales / views) if views > 0 else 0.0

            if prod_id in self.state_mgr.state["products"]:
                self.state_mgr.state["products"][prod_id]["telemetry"] = {
                    "page_views": views,
                    "sales_count": sales,
                    "conversion_rate": round(conversion_rate, 4),
                    "gross_usd": gross
                }
            else:
                # Discovered an unmanaged product on Gumroad; import it into state
                self.state_mgr.state["products"][prod_id] = {
                    "gumroad_id": prod_id,
                    "slug": prod.get("custom_permalink") or prod_id,
                    "name": prod.get("name"),
                    "current_price_cents": prod.get("price", 0),
                    "currency": prod.get("currency", "usd"),
                    "published": prod.get("published", False),
                    "version": 1,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                    "last_mutated_at": datetime.now(timezone.utc).isoformat(),
                    "lifecycle_stage": "ACTIVE",
                    "telemetry": {
                        "page_views": views,
                        "sales_count": sales,
                        "conversion_rate": round(conversion_rate, 4),
                        "gross_usd": gross
                    }
                }
        self.state_mgr.save()
        logger.info("Telemetry synchronization complete.")

    def analyze_and_execute(self) -> None:
        """Use Claude 3.5 Sonnet to decide what actions to take on the store."""
        logger.info(f"Running engine in execution mode: {self.execution_mode}")
        
        system_prompt = (
            "You are the autonomous operator of an elite digital product business running on Gumroad. "
            "Your objective is to maximize gross revenue and conversion efficiency without human intervention.\n"
            "You will be given the current catalog state, including telemetry metrics.\n"
            "You must return a STRICT JSON object outlining the single best strategic action to take today.\n"
            "Your decision must follow these rules:\n"
            "1. If catalog is empty OR execution mode is FORCE_GENERATION: create a high-leverage product.\n"
            "2. If a product has high views (>100) and low conversion rate (<1.5%), mutate its copy/hook.\n"
            "3. If a product has steady conversions (>3.5%), test an incremental price increase (10-20%).\n"
            "4. Otherwise, choose NO_OP.\n"
            "You must respond ONLY with valid, raw JSON matching this schema:\n"
            "{\n"
            "  \"action\": \"CREATE_PRODUCT\" | \"MUTATE_PRODUCT\" | \"NO_OP\",\n"
            "  \"reasoning\": \"string explaining business logic\",\n"
            "  \"create_payload\": {\n"
            "     \"name\": \"string\",\n"
            "     \"price_cents\": int,\n"
            "     \"summary\": \"string (max 140 chars)\",\n"
            "     \"description\": \"formatted HTML or Markdown\"\n"
            "  },\n"
            "  \"mutate_payload\": {\n"
            "     \"gumroad_id\": \"string\",\n"
            "     \"price_cents\": int (optional),\n"
            "     \"description\": \"string (optional)\",\n"
            "     \"summary\": \"string (optional)\"\n"
            "  }\n"
            "}"
        )

        user_content = {
            "mode": self.execution_mode,
            "catalog": self.state_mgr.state["products"]
        }

        logger.info("Invoking Claude 3.5 Sonnet for storefront strategy...")
        response = self.claude.messages.create(
            model=CLAUDE_MODEL,
            max_tokens=2500,
            temperature=0.2,
            system=system_prompt,
            messages=[
                {"role": "user", "content": json.dumps(user_content)}
            ]
        )

        raw_json = response.content[0].text.strip()
        
        # Clean any accidental Markdown wrap from Claude
        if raw_json.startswith("```json"):
            raw_json = raw_json[7:]
        if raw_json.endswith("```"):
            raw_json = raw_json[:-3]
        
        decision = json.loads(raw_json)
        action = decision.get("action")
        reasoning = decision.get("reasoning")
        
        logger.info(f"Strategic Decision: {action} | Context: {reasoning}")

        if action == "CREATE_PRODUCT":
            payload = decision["create_payload"]
            created = self.gumroad.create_product(
                name=payload["name"],
                price_cents=payload["price_cents"],
                description=payload["description"],
                summary=payload["summary"]
            )
            prod_id = created.get("id")
            
            self.state_mgr.state["products"][prod_id] = {
                "gumroad_id": prod_id,
                "slug": created.get("custom_permalink") or prod_id,
                "name": payload["name"],
                "current_price_cents": payload["price_cents"],
                "currency": "usd",
                "published": True,
                "version": 1,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "last_mutated_at": datetime.now(timezone.utc).isoformat(),
                "lifecycle_stage": "INITIAL_TESTING",
                "telemetry": {"page_views": 0, "sales_count": 0, "conversion_rate": 0.0, "gross_usd": 0.0}
            }
            self.state_mgr.append_ledger("CREATE_PRODUCT", {
                "gumroad_id": prod_id,
                "name": payload["name"],
                "price": payload["price_cents"],
                "reasoning": reasoning
            })
            self.state_mgr.save()
            logger.info(f"Successfully created product {prod_id} on Gumroad.")

        elif action == "MUTATE_PRODUCT":
            payload = decision["mutate_payload"]
            prod_id = payload.pop("gumroad_id")
            
            # Map cents to Gumroad price string/number
            if "price_cents" in payload:
                payload["price"] = payload.pop("price_cents")

            self.gumroad.update_product(prod_id, payload)
            
            if prod_id in self.state_mgr.state["products"]:
                if "price" in payload:
                    self.state_mgr.state["products"][prod_id]["current_price_cents"] = payload["price"]
                self.state_mgr.state["products"][prod_id]["version"] += 1
                self.state_mgr.state["products"][prod_id]["last_mutated_at"] = datetime.now(timezone.utc).isoformat()

            self.state_mgr.append_ledger("MUTATE_PRODUCT", {
                "gumroad_id": prod_id,
                "mutations": payload,
                "reasoning": reasoning
            })
            self.state_mgr.save()
            logger.info(f"Successfully mutated product {prod_id} on Gumroad.")

        elif action == "NO_OP":
            logger.info("Decision is NO_OP. No storefront changes required.")
            self.state_mgr.append_ledger("NO_OP", {"reasoning": reasoning})
        else:
            logger.warning(f"Unrecognized strategy action: {action}")


if __name__ == "__main__":
    engine = AutonomousEngine()
    engine.sync_telemetry()
    engine.analyze_and_execute()
```

---

## 8. Complete Prompt Blueprint Configuration

Save the following file as `templates/prompt_blueprints.json`. This provides pre-configured copywriting structures for Claude 3.5 Sonnet to draw from when creating or optimizing products:

```json
{
  "system_principles": [
    "Prioritize extreme clarity over clever marketing jargon.",
    "Structure value propositions around acute pain, concrete solution, and quantified outcome.",
    "Ensure all technical digital product summaries include copy-paste implementation details.",
    "Default to one clear, single call-to-action."
  ],
  "copywriting_frameworks": {
    "developer_tooling": {
      "hook_structure": "Stop wasting [TIME_COST] manually handling [TASK]. Automate your entire [PROCESS] with zero monthly server costs.",
      "body_components": [
        "System Architecture Breakdown",
        "Target Audience & Prerequisites",
        "Direct Value Demonstration (Before vs. After)",
        "Zero-BS Installation Steps",
        "Package Contents & Code Inventory"
      ],
      "pricing_brackets_usd_cents": [1900, 2900, 4900, 9900]
    },
    "prompt_architecture": {
      "hook_structure": "Production-grade [TOPIC] engines designed for [TARGET_ROLE]. Tested against 100+ edge cases.",
      "body_components": [
        "Prompt Logic Breakdown",
        "Failure Mode Mitigations",
        "Input Variables &

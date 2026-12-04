# Module 3: Webhook Event Routing, AI Support & Analytics Pipelines

This module details the production infrastructure required to bridge Gumroad's transactional layer directly into a Git-backed operational ecosystem. By implementing this architecture, your storefront operates headlessly: every sale, refund, dispute, and support query triggers deterministic workflows that update your sales ledger, triage customer inquiries via Claude, and generate executive revenue dashboards without human intervention.

---

## 1. Webhook Ingestion & Event Routing Architecture

Gumroad utilizes legacy `application/x-www-form-urlencoded` HTTP POST requests for its "Ping" (webhook) system. GitHub’s native repository dispatch endpoint expects `application/json` accompanied by a GitHub Personal Access Token (PAT). 

To bridge this securely and with zero cold-start latency, we deploy an intermediate Cloudflare Worker edge function. The worker validates the incoming Gumroad Ping, normalizes the URL-encoded payload into a clean JSON structure, and triggers a GitHub Actions `repository_dispatch` event.

```
┌─────────────────┐       POST (form-urlencoded)       ┌───────────────────────────┐
│  Gumroad Ping   │ ─────────────────────────────────> │ Cloudflare Worker (Edge)  │
└─────────────────┘                                    └─────────────┬─────────────┘
                                                                     │
                                                   POST JSON         │ (repository_dispatch)
                                                   Bearer Token      ▼
                                                       ┌───────────────────────────┐
                                                       │   GitHub Actions Engine   │
                                                       └─────────────┬─────────────┘
                                                                     │
                         ┌───────────────────────────────────────────┴───────────────────────────────────────────┐
                         ▼                                                                                       ▼
           ┌───────────────────────────┐                                                           ┌───────────────────────────┐
           │   Workflow 1: Sales Sync  │                                                           │ Workflow 2: AI Triage     │
           │  - Appends to JSONL ledger│                                                           │ - Evaluates support email │
           │  - Rebuilds DASHBOARD.md  │                                                           │ - Calls Claude 3.5 Sonnet │
           │  - Commits directly to git│                                                           │ - Executes refund / reply │
           └───────────────────────────┘                                                           └───────────────────────────┘
```

---

## 2. Cloudflare Worker Webhook Adapter

Deploy this worker using the Cloudflare Workers CLI (`wrangler`) or directly paste it into the Cloudflare Dashboard Workers editor.

### Worker Script (`worker.js`)

```javascript
export default {
  async fetch(request, env, ctx) {
    // Only accept POST requests
    if (request.method !== "POST") {
      return new Response("Method Not Allowed", { status: 405 });
    }

    try {
      // Gumroad sends payload as application/x-www-form-urlencoded
      const formData = await request.formData();
      const payload = {};
      
      for (const [key, value] of formData.entries()) {
        payload[key] = value;
      }

      // Security Verification: Ensure the product_id or permalink matches our expected inventory
      const incomingSellerId = payload.seller_id;
      if (env.GUMROAD_SELLER_ID && incomingSellerId !== env.GUMROAD_SELLER_ID) {
        return new Response("Unauthorized Seller ID", { status: 403 });
      }

      // Determine Event Type
      let eventType = "gumroad_sale";
      if (payload.refunded === "true" || payload.refunded === true) {
        eventType = "gumroad_refund";
      } else if (payload.disputed === "true" || payload.disputed === true) {
        eventType = "gumroad_dispute";
      }

      // Map payload to clean GitHub Actions repository_dispatch structure
      const dispatchPayload = {
        event_type: eventType,
        client_payload: {
          sale_id: payload.sale_id,
          order_number: payload.order_number,
          product_id: payload.product_id,
          product_name: payload.product_name,
          permalink: payload.product_permalink,
          email: payload.email,
          price: parseInt(payload.price || "0", 10),
          currency: payload.currency || "usd",
          gumroad_fee: parseInt(payload.gumroad_fee || "0", 10),
          purchaser_id: payload.purchaser_id,
          created_at: payload.created_at,
          refunded: payload.refunded === "true" || payload.refunded === true,
          disputed: payload.disputed === "true" || payload.disputed === true,
          variants: payload.variants_and_quantity || "",
          custom_fields: payload.custom_fields || {}
        }
      };

      // Dispatch directly to GitHub REST API
      const githubResponse = await fetch(
        `https://api.github.com/repos/${env.GITHUB_OWNER}/${env.GITHUB_REPO}/dispatches`,
        {
          method: "POST",
          headers: {
            "Accept": "application/vnd.github.v3+json",
            "Authorization": `Bearer ${env.GITHUB_PAT}`,
            "User-Agent": "Autonomous-Gumroad-Engine-Worker"
          },
          body: JSON.stringify(dispatchPayload)
        }
      );

      if (!githubResponse.ok) {
        const errorText = await githubResponse.text();
        return new Response(`GitHub Dispatch Failed: ${errorText}`, { status: 502 });
      }

      return new Response("Event Routed Successfully", { status: 200 });

    } catch (error) {
      return new Response(`Internal Error: ${error.message}`, { status: 500 });
    }
  }
};
```

### Worker Configuration (`wrangler.toml`)

```toml
name = "gumroad-webhook-router"
main = "worker.js"
compatibility_date = "2024-01-01"

[vars]
GITHUB_OWNER = "your-github-username"
GITHUB_REPO = "autonomous-gumroad-storefront"

# Secrets to be configured via `wrangler secret put`:
# - GITHUB_PAT: Fine-grained token with "Contents: Read & Write" and "Metadata: Read-Only"
# - GUMROAD_SELLER_ID: Your unique Gumroad merchant string (found in Gumroad account settings)
```

---

## 3. Real-Time GitHub Actions Event Router

This workflow intercepts the `repository_dispatch` event, records the transaction in an append-only Git-backed ledger, and immediately invokes Claude if customer triage is required.

### `.github/workflows/gumroad-event-router.yml`

```yaml
name: Gumroad Event Router

on:
  repository_dispatch:
    types: [gumroad_sale, gumroad_refund, gumroad_dispute]

permissions:
  contents: write
  issues: write

concurrency:
  group: sales-ledger-writer
  cancel-in-progress: false

jobs:
  sync-transaction:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Repository
        uses: actions/checkout@v4
        with:
          fetch-depth: 0
          token: ${{ secrets.GITHUB_TOKEN }}

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Append Transaction to Ledger
        id: ledger
        env:
          EVENT_TYPE: ${{ github.event.action }}
          SALE_PAYLOAD: ${{ toJson(github.event.client_payload) }}
        run: |
          python - << 'EOF'
          import json
          import os
          from pathlib import Path

          payload = json.loads(os.environ["SALE_PAYLOAD"])
          event_type = os.environ["EVENT_TYPE"]

          ledger_file = Path("data/sales_ledger.jsonl")
          ledger_file.parent.mkdir(parents=True, exist_ok=True)

          record = {
              "event_type": event_type,
              "sale_id": payload.get("sale_id"),
              "order_number": payload.get("order_number"),
              "product_id": payload.get("product_id"),
              "product_name": payload.get("product_name"),
              "email": payload.get("email"),
              "price_cents": payload.get("price"),
              "fee_cents": payload.get("gumroad_fee"),
              "net_cents": payload.get("price", 0) - payload.get("gumroad_fee", 0),
              "currency": payload.get("currency"),
              "timestamp": payload.get("created_at"),
              "refunded": payload.get("refunded"),
              "disputed": payload.get("disputed")
          }

          with open(ledger_file, "a", encoding="utf-8") as f:
              f.write(json.dumps(record) + "\n")
              
          print("Ledger entry appended successfully.")
          EOF

      - name: Commit Ledger Update
        run: |
          git config --global user.name "Storefront Engine Bot"
          git config --global user.email "bot@autonomous-storefront.local"
          git add data/sales_ledger.jsonl
          git commit -m "chore(ledger): record transaction ${{ github.event.client_payload.sale_id }} [skip ci]" || echo "No changes to commit"
          git push origin main

  triage-dispute-or-refund:
    if: github.event.action == 'gumroad_refund' || github.event.action == 'gumroad_dispute'
    needs: sync-transaction
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Repository
        uses: actions/checkout@v4

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install Anthropic Client
        run: pip install anthropic requests

      - name: Execute Claude Dispute Analysis
        env:
          ANTHROPIC_API_KEY: ${{ secrets.ANTHROPIC_API_KEY }}
          EVENT_PAYLOAD: ${{ toJson(github.event.client_payload) }}
          EVENT_TYPE: ${{ github.event.action }}
        run: python scripts/triage_disputes.py
```

---

## 4. Autonomous AI Customer Support & Refund Triage Engine

Customer support requests, chargeback alerts, and refund demands must not sit in an email queue. The script below handles incoming queries via Claude 3.5 Sonnet. It evaluates whether an inquiry complies with the standard storefront refund policy and generates an automated triage decision along with a production-ready email draft.

### Storefront Policy Definition

| Policy ID | Condition | Standard Window | Action Taken |
| :--- | :--- | :--- | :--- |
| `POL-DIGITAL-01` | Pure digital download (files accessed) | 14 Calendar Days | Inspect file access logs; approve if non-delivered or access failure. Reject if delivered intact with download confirmation. |
| `POL-CORRUPT-02` | Unusable archive / corrupted file | Unlimited | Instant replacement issuance; refund if second delivery fails. |
| `POL-ACCIDENTAL` | Duplicate order of identical product within 48h | 48 Hours | Automatic refund of duplicate invoice without human intervention. |
| `POL-FRAUD-04` | Unauthorized payment claim / Dispute | Immediate | Direct response logging, product license deactivation via Gumroad API. |

### Support Triage Script (`scripts/triage_disputes.py`)

```python
#!/usr/bin/env python3
"""
scripts/triage_disputes.py
Production triage script for Gumroad events using Claude 3.5 Sonnet.
"""

import os
import sys
import json
import requests
import anthropic

CLAUDE_SUPPORT_SYSTEM_PROMPT = """
You are the Chief Customer Operations Officer for an autonomous digital software and media company selling on Gumroad.
Your role is to strictly and empathetically evaluate customer requests, dispute notifications, and refund alerts.

You operate under the following Operational Directives:
1. POL-DIGITAL-01: Digital products that are accessible and delivered are non-refundable unless technical non-viability is proven.
2. POL-CORRUPT-02: Corrupted downloads receive an immediate direct asset link and instructions.
3. POL-ACCIDENTAL: If an identical product was purchased twice within 48 hours by the same email address, approve immediate refund of the duplicate sale.
4. Professional, concise, completely devoid of corporate fluff, highly respectful.

Input Format:
A JSON payload containing the event context, customer email, order details, and raw customer message.

Output Requirement:
Return ONLY a valid JSON object with the following schema:
{
  "triage_verdict": "APPROVE_REFUND" | "REJECT_REFUND" | "TECHNICAL_ASSISTANCE" | "ESCALATE_MANUAL",
  "policy_code": "POL-DIGITAL-01" | "POL-CORRUPT-02" | "POL-ACCIDENTAL" | "POL-FRAUD-04" | "NONE",
  "confidence_score": 0.0 to 1.0,
  "internal_reasoning": "Clear explanation of the verdict",
  "customer_reply_subject": "Email Subject",
  "customer_reply_body": "Full Markdown/Plaintext email response body ready to send."
}
"""

def execute_gumroad_refund(sale_id: str, access_token: str) -> bool:
    """Executes a direct refund against Gumroad's API."""
    url = f"https://api.gumroad.com/v2/sales/{sale_id}/refund"
    headers = {"Authorization": f"Bearer {access_token}"}
    response = requests.post(url, headers=headers)
    return response.status_code == 200

def main():
    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if not api_key:
        print("CRITICAL: ANTHROPIC_API_KEY is not defined.")
        sys.exit(1)

    raw_event = os.environ.get("EVENT_PAYLOAD")
    event_type = os.environ.get("EVENT_TYPE")

    if not raw_event:
        print("CRITICAL: No EVENT_PAYLOAD passed.")
        sys.exit(1)

    payload = json.loads(raw_event)
    client = anthropic.Anthropic(api_key=api_key)

    user_prompt = f"""
    Event Type: {event_type}
    Sale ID: {payload.get('sale_id')}
    Customer Email: {payload.get('email')}
    Product Name: {payload.get('product_name')}
    Price: ${payload.get('price', 0) / 100:.2f}
    Currency: {payload.get('currency')}
    Timestamp: {payload.get('created_at')}
    
    Evaluate the dispute/refund event and provide the structured verdict.
    """

    message = client.messages.create(
        model="claude-3-5-sonnet-20241022",
        max_tokens=1500,
        temperature=0.1,
        system=CLAUDE_SUPPORT_SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user_prompt}]
    )

    response_text = message.content[0].text.strip()
    
    try:
        decision = json.loads(response_text)
    except json.JSONDecodeError:
        # Fallback extraction if wrapper formatting exists
        start = response_text.find("{")
        end = response_text.rfind("}") + 1
        decision = json.loads(response_text[start:end])

    print("Claude Triage Analysis Completed:")
    print(json.dumps(decision, indent=2))

    # Persist the triage event
    log_path = f"data/triage_log_{payload.get('sale_id', 'unknown')}.json"
    os.makedirs("data", exist_ok=True)
    with open(log_path, "w", encoding="utf-8") as f:
        json.dump({"raw_event": payload, "analysis": decision}, f, indent=2)

    # Automated execution if conditions are strictly met
    if decision["triage_verdict"] == "APPROVE_REFUND" and decision["confidence_score"] >= 0.95:
        gumroad_token = os.environ.get("GUMROAD_ACCESS_TOKEN")
        if gumroad_token and payload.get("sale_id"):
            success = execute_gumroad_refund(payload["sale_id"], gumroad_token)
            print(f"Automated refund execution result: {success}")
        else:
            print("GUMROAD_ACCESS_TOKEN not present; automated refund skipped.")

if __name__ == "__main__":
    main()
```

---

## 5. Daily Autonomous Sales & Revenue Markdown Dashboard

This workflow processes the raw sales ledger (`data/sales_ledger.jsonl`), aggregates business metrics, and rewrites the repository `DASHBOARD.md` daily at 00:00 UTC.

### Analytics Pipeline Script (`scripts/generate_sales_dashboard.py`)

```python
#!/usr/bin/env python3
"""
scripts/generate_sales_dashboard.py
Parses data/sales_ledger.jsonl and outputs a comprehensive DASHBOARD.md
"""

import json
from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict

LEDGER_FILE = Path("data/sales_ledger.jsonl")
OUTPUT_DASHBOARD = Path("DASHBOARD.md")

def load_ledger():
    if not LEDGER_FILE.exists():
        return []
    records = []
    with open(LEDGER_FILE, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records

def build_dashboard():
    records = load_ledger()
    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    # Metrics containers
    gross_volume_cents = 0
    fees_cents = 0
    net_volume_cents = 0
    total_sales_count = 0
    total_refunds_count = 0
    total_disputes_count = 0
    refunded_volume_cents = 0

    product_breakdown = defaultdict(lambda: {
        "sales_count": 0,
        "refund_count": 0,
        "gross_cents": 0,
        "net_cents": 0
    })

    recent_transactions = []

    for r in records:
        event = r.get("event_type")
        prod = r.get("product_name", "Unknown Product")
        price = r.get("price_cents", 0)
        fee = r.get("fee_cents", 0)
        net = r.get("net_cents", 0)

        if event == "gumroad_sale":
            total_sales_count += 1
            gross_volume_cents += price
            fees_cents += fee
            net_volume_cents += net
            product_breakdown[prod]["sales_count"] += 1
            product_breakdown[prod]["gross_cents"] += price
            product_breakdown[prod]["net_cents"] += net
        elif event == "gumroad_refund":
            total_refunds_count += 1
            refunded_volume_cents += price
            net_volume_cents -= net
            product_breakdown[prod]["refund_count"] += 1
            product_breakdown[prod]["gross_cents"] -= price
            product_breakdown[prod]["net_cents"] -= net
        elif event == "gumroad_dispute":
            total_disputes_count += 1

        recent_transactions.append({
            "timestamp": r.get("timestamp", "N/A"),
            "event": event,
            "product": prod,
            "email": r.get("email", "redacted"),
            "amount": f"${price / 100:.2f}"
        })

    # Keep only the last 15 transactions
    recent_transactions = recent_transactions[-15:]
    recent_transactions.reverse()

    # Calculations
    refund_rate = (total_refunds_count / total_sales_count * 100) if total_sales_count > 0 else 0.0
    avg_order_value = (gross_volume_cents / total_sales_count / 100) if total_sales_count > 0 else 0.0

    md = []
    md.append("# Storefront Operational Sales Dashboard")
    md.append(f"**Last Sync Engine Run:** `{now_utc}`\n")
    md.append("---")
    md.append("## Executive KPI Summary\n")
    md.append("| Metric | Value |")
    md.append("| :--- | :--- |")
    md.append(f"| **Gross Revenue** | `${gross_volume_cents / 100:,.2f}` |")
    md.append(f"| **Platform Fees** | `${fees_cents / 100:,.2f}` |")
    md.append(f"| **Net Revenue** | `${net_volume_cents / 100:,.2f}` |")
    md.append(f"| **Gross Sales Count** | `{total_sales_count}` |")
    md.append(f"| **Refunds Count** | `{total_refunds_count}` |")
    md.append(f"| **Disputes Count** | `{total_disputes_count}` |")
    md.append(f"| **Net Refund Rate** | `{refund_rate:.2f}%` |")
    md.append(f"| **Average Order Value (AOV)** | `${avg_order_value:.2f}` |\n")

    md.append("## Product Performance Breakdown\n")
    md.append("| Product Name | Completed Sales | Refunds | Net Revenue | Gross Revenue |")
    md.append("| :--- | :--- | :--- | :--- | :--- |")
    for prod, data in sorted(product_breakdown.items(), key=lambda x: x[1]['gross_cents'], reverse=True):
        md.append(
            f"| **{prod}** | `{data['sales_count']}` | `{data['refund_count']}` | "
            f"`${data['net_cents'] / 100:,.2f}` | `${data['gross_cents'] / 100:,.2f}` |"
        )
    md.append("\n")

    md.append("## Recent Activity Ledger (Last 15 Events)\n")
    md.append("| Timestamp | Event Type | Product | Customer | Value |")
    md.append("| :--- | :--- | :--- | :--- | :--- |")
    for tx in recent_transactions:
        # Obfuscate customer email for data protection
        parts = tx["email"].split("@")
        if len(parts) == 2:
            obfuscated = f"{parts[0][:2]}***@{parts[1]}"
        else:
            obfuscated = "anonymized"

        md.append(f"| `{tx['timestamp']}` | `{tx['event']}` | {tx['product']} | `{obfuscated}` | `{tx['amount']}` |")

    md.append("\n---\n*Dashboard auto-generated by GitHub Actions Engine via Claude OS.*")

    with open(OUTPUT_DASHBOARD, "w", encoding="utf-8") as f:
        f.write("\n".join(md))
        f.write("\n")
    
    print("DASHBOARD.md successfully generated.")

if __name__ == "__main__":
    build_dashboard()
```

### Analytics Cron Workflow (`.github/workflows/daily-analytics.yml`)

```yaml
name: Autonomous Daily Analytics Engine

on:
  schedule:
    # Executes daily at 00:00 UTC
    - cron: '0 0 * * *'
  workflow_dispatch:

permissions:
  contents: write

jobs:
  generate-dashboard:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Repository
        uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Run Dashboard Generator
        run: python scripts/generate_sales_dashboard.py

      - name: Commit Dashboard Update
        run: |
          git config --global user.name "Autonomous Analytics Engine"
          git config --global user.email "analytics@autonomous-storefront.local"
          git add DASHBOARD.md
          git commit -m "docs(analytics): refresh executive dashboard [skip ci]" || echo "No changes to commit"
          git push origin main
```

---

## 6. End-to-End Implementation Checklist

Execute this checklist step-by-step to activate the complete webhook routing, support triage, and analytics pipeline.

```
[ ] Step 1: Initialize Cloudflare Worker
    [ ] Run: npm create cloudflare@latest gumroad-webhook-router -- --type hello-world
    [ ] Paste the provided worker.js code into the Worker src/index.js
    [ ] Define worker secrets using Wrangler:
        $ wrangler secret put GITHUB_PAT
        $ wrangler secret put GUMROAD_SELLER_ID
    [ ] Deploy worker:
        $ wrangler deploy
    [ ] Note public Worker URL: https://gumroad-webhook-router.<subdomain>.workers.dev

[ ] Step 2: Configure Gumroad Ping Endpoint
    [ ] Navigate to Gumroad Dashboard -> Settings -> Advanced -> Developer
    [ ] Locate the "Ping" section
    [ ] Input Worker URL: https://gumroad-webhook-router.<subdomain>.workers.dev
    [ ] Click "Send test ping" and verify HTTP 200 return code

[ ] Step 3: Configure GitHub Repository Secrets
    [ ] Navigate to Repository -> Settings -> Secrets and variables -> Actions
    [ ] Add Secret: ANTHROPIC_API_KEY (Your Claude 3.5 Sonnet API key)
    [ ] Add Secret: GUMROAD_ACCESS_TOKEN (Gumroad API OAuth/Personal token for automated refunds)

[ ] Step 4: Deploy Pipeline Scripts
    [ ] Save Workflow 1 to: .github/workflows/gumroad-event-router.yml
    [ ] Save Workflow 2 to: .github/workflows/daily-analytics.yml
    [ ] Save Triage Engine to: scripts/triage_disputes.py
    [ ] Save Dashboard Generator to: scripts/generate_sales_dashboard.py
    [ ] Ensure directory data/ exists with an initial empty file: data/sales_ledger.jsonl
    [ ] Commit and push to main branch

[ ] Step 5: End-to-End Verification
    [ ] Fire a mock repository_dispatch event using GitHub CLI:
        $ gh api repos/:owner/:repo/dispatches \
            -F event_type='gumroad_sale' \
            -F client_payload[sale_id]='test_sale_123' \
            -F client_payload[price]=2900 \
            -F client_payload[gumroad_fee]=290 \
            -F client_payload[product_name]='The Autonomous Storefront OS' \
            -F client_payload[email]='test_buyer@domain.com'
    [ ] Confirm that the "Gumroad Event Router" Action triggered and finished with status SUCCESS
    [ ] Verify data/sales_ledger.jsonl contains the new sale record
    [ ] Manually trigger the "Autonomous Daily Analytics Engine" workflow
    [ ] Verify DASHBOARD.md is compiled and rendered cleanly on GitHub repository root

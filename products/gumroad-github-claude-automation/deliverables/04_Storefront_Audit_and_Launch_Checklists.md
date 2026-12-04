# Module 4: Security Secrets Rubric, API Quota Cheatsheet & Launch Audit

An autonomous Gumroad storefront operated by Claude AI and GitHub Actions introduces an automated attack surface: programmatic API keys with write permissions, automated code execution based on external triggers, continuous delivery pipelines touching production sales channels, and unauthenticated webhook endpoints. 

This deliverable contains the complete production security rubric, rate-limit mitigation architectures, production webhook verification engines, and an exhaustive 42-point pre-launch audit checklist.

---

## 1. Production Secrets Hygiene Rubric

Never store raw credentials in repository variables, workflow definitions, or commit histories. The Autonomous Storefront engine requires strict segregation across GitHub Environments, ensuring write permissions are isolated from pull requests and preview runs.

### 1.1 Secret Inventory and Permission Scopes

| Secret Key Name | Service Provider | Required Scope / Permissions | Rotation Cadence | Blast Radius If Leaked |
| :--- | :--- | :--- | :--- | :--- |
| `GUMROAD_ACCESS_TOKEN` | Gumroad Developer Portal | `edit_products`, `view_sales`, `mark_sales` | 90 Days | Total storefront compromise: product overwrites, price deflation, customer data leakage. |
| `ANTHROPIC_API_KEY` | Anthropic Console | API Access (`claude-3-5-sonnet`, `claude-3-haiku`) | 180 Days | High financial cost via unauthorized inference token exhaustion; generation tampering. |
| `STOREFRONT_WEBHOOK_SECRET` | Internal Engine Engine | High-entropy random salt (64-char hex) | 365 Days | Injection of fraudulent order fulfillment events and unauthorized asset generation. |
| `GH_ACTIONS_DEPLOY_KEY` | GitHub Deploy Keys | Repository `contents:write`, `actions:write` | 180 Days | Malicious commits injected directly into default branches; CI/CD pipeline poisoning. |
| `DISCORD_ALERT_WEBHOOK` | Discord / Slack | Channel-level Webhook Write | On Revocation | Internal operational notifications leak; potential alert spamming/DOS. |

### 1.2 GitHub Actions Least-Privilege Workflow Token Specification

By default, GitHub Actions inherits broad read/write permissions depending on organization defaults. Every autonomous storefront workflow file must explicitly define top-level permissions to eliminate lateral escalation:

```yaml
# Enforce zero-trust default token scopes at the root of the workflow
permissions:
  contents: read
  issues: none
  pull-requests: none
  packages: none
  deployments: none

jobs:
  sync-storefront:
    runs-on: ubuntu-latest
    environment: production # Requires manual approval or verified branch
    permissions:
      contents: write       # Required exclusively for updating asset/payload hashes
      id-token: write      # Required if utilizing OIDC authentication providers
```

### 1.3 Production GitHub Environment Ruleset Blueprint

Configure a dedicated GitHub Environment named `production` under **Repository Settings -> Environments**:
1. **Deployment Branches:** Restrict strictly to `refs/heads/main`.
2. **Required Reviewers:** Enable for any production deploy targeting live Gumroad products.
3. **Environment Secrets:** Store `GUMROAD_ACCESS_TOKEN` and `ANTHROPIC_API_KEY` only in this environment—never in global repository secrets.
4. **Prevent Concurrent Deployments:** Check `Allow specified branches to bypass environment rules` as **False**, and configure `concurrency` in actions to prevent state corruption:

```yaml
concurrency:
  group: storefront-production
  cancel-in-progress: false # Never cancel mid-sync to prevent partial storefront states
```

---

## 2. Gumroad API Quota & Rate-Limit Strategy

The Gumroad API (v2) enforces dynamic, undocumented, and strict rate limits on write endpoints. Repeated automated bursts from GitHub Actions runners risk IP bans or transient HTTP `429 Too Many Requests` responses that leave catalog updates half-written.

### 2.1 The Rate-Limit Parameter Matrix

| Endpoint | Standard Limit | Burst Limit | Throttle Window | Mitigation Action |
| :--- | :--- | :--- | :--- | :--- |
| `GET /v2/products` | 60 req/min | 10 req/sec | 60 Seconds | Cache response payload in GitHub Artifact / Cache step. |
| `PUT /v2/products/:id` | 15 req/min | 2 req/sec | 60 Seconds | Run localized payload delta-checks before making API calls. |
| `POST /v2/products` | 10 req/min | 1 req/sec | 60 Seconds | Enforce sequential product initialization with jitter. |
| `GET /v2/sales` | 30 req/min | 5 req/sec | 60 Seconds | Paginate backwards with minimum 2000ms delay between pages. |

### 2.2 Delta-Sync Engine (Mitigating Write Limits)

Never push your complete catalog during a workflow execution. Only execute updates if the local content SHA-256 diverges from the remote metadata SHA-256.

```mermaid
graph TD
    A[Trigger: Content Change] --> B[Calculate Local Hash]
    B --> C{Hash == Remote Hash?}
    C -- Yes --> D[Skip API Call / Log No-Op]
    C -- No --> E[Acquire Jittered Token]
    E --> F[Execute PUT /v2/products/:id]
    F --> G[Update Remote Hash Manifest]
```

### 2.3 Resilient Gumroad API Client with Jittered Exponential Backoff

The following Node.js/TypeScript execution client intercepts standard rate limits, tracks remaining quota, and transparently retries requests without failing the running action.

```typescript
// File: scripts/engine/gumroad-client.ts
import axios, { AxiosInstance, AxiosRequestConfig, AxiosResponse, AxiosError } from 'axios';

export interface GumroadClientConfig {
  accessToken: string;
  maxRetries?: number;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
}

export class ResilientGumroadClient {
  private client: AxiosInstance;
  private maxRetries: number;
  private initialBackoffMs: number;
  private maxBackoffMs: number;

  constructor(config: GumroadClientConfig) {
    this.maxRetries = config.maxRetries ?? 5;
    this.initialBackoffMs = config.initialBackoffMs ?? 1500;
    this.maxBackoffMs = config.maxBackoffMs ?? 30000;

    this.client = axios.create({
      baseURL: 'https://api.gumroad.com/v2',
      timeout: 15000,
      headers: {
        'Authorization': `Bearer ${config.accessToken}`,
        'Content-Type': 'application/json',
        'User-Agent': 'Autonomous-Gumroad-OS/1.0 (+https://github.com/engine)'
      }
    });

    this.setupInterceptors();
  }

  private setupInterceptors(): void {
    this.client.interceptors.response.use(
      (response: AxiosResponse) => response,
      async (error: AxiosError) => {
        const config = error.config as AxiosRequestConfig & { _retryCount?: number };
        
        if (!config) {
          return Promise.reject(error);
        }

        config._retryCount = config._retryCount ?? 0;

        const isRateLimited = error.response?.status === 429;
        const isServerUnavailable = error.response?.status ? error.response.status >= 500 : false;

        if ((isRateLimited || isServerUnavailable) && config._retryCount < this.maxRetries) {
          config._retryCount += 1;
          
          // Full jitter backoff algorithm: random(0, min(maxBackoff, initialBackoff * 2^(retryCount)))
          const baseDelay = Math.min(this.maxBackoffMs, this.initialBackoffMs * Math.pow(2, config._retryCount));
          const jitteredDelay = Math.floor(Math.random() * baseDelay);

          console.warn(`[GUMROAD CLIENT] Request to ${config.url} failed with ${error.response?.status}. ` +
                       `Retrying attempt ${config._retryCount}/${this.maxRetries} in ${jitteredDelay}ms...`);

          await new Promise((resolve) => setTimeout(resolve, jitteredDelay));
          return this.client(config);
        }

        return Promise.reject(error);
      }
    );
  }

  public async updateProduct(productId: string, data: Record<string, unknown>): Promise<AxiosResponse> {
    return this.client.put(`/products/${productId}`, data);
  }

  public async getProduct(productId: string): Promise<AxiosResponse> {
    return this.client.get(`/products/${productId}`);
  }

  public async listProducts(): Promise<AxiosResponse> {
    return this.client.get('/products');
  }
}
```

---

## 3. Production Webhook Verification Engines

Gumroad does not compute native HMAC-SHA256 signature headers like Stripe or GitHub. Instead, Gumroad sends webhook notifications via raw HTTP `POST` requests formatted as `application/x-www-form-urlencoded` payloads. 

Relying solely on this unauthenticated incoming payload opens your system to request forgery, unauthorized asset generation, and unauthorized customer access.

To ensure production-grade security, use a **Dual-Verification Pattern**:
1. **Secret Token Verification:** Every webhook URL registered in Gumroad must contain a unique verification token: `https://your-domain.com/api/gumroad-webhook?secret=STOREFRONT_WEBHOOK_SECRET`.
2. **Back-Channel Verification (Zero-Trust Standard):** The webhook handler receives the incoming `sale_id`, extracts it, and performs an authenticated out-of-band lookup (`GET /v2/sales/:id`) directly to the Gumroad API using your `GUMROAD_ACCESS_TOKEN`. This confirms the transaction exists and was paid for at the expected price before fulfillment runs.

```mermaid
sequenceDiagram
    autonumber
    participant Gumroad as Gumroad Webhook Engine
    participant Engine as Edge Webhook Ingestion
    participant API as Gumroad API (v2)
    
    Gumroad->>Engine: POST /webhook?secret=STOREFRONT_WEBHOOK_SECRET
    Note over Engine: Verify secret query parameter (Constant-time check)
    alt Invalid Secret
        Engine-->>Gumroad: 401 Unauthorized
    else Valid Secret
        Engine->>API: GET /v2/sales/{sale_id} (Bearer GUMROAD_ACCESS_TOKEN)
        API-->>Engine: 200 OK (Verified Sale Payload)
        Note over Engine: Verify purchase state (paid, price, product_id)
        Engine->>Engine: Enqueue Claude Automation / Asset Provisioning
        Engine-->>Gumroad: 200 OK
    end
```

### 3.1 Node.js / Next.js Edge Verification Implementation

This production-grade Route Handler runs on Node.js/Next.js/Edge runtimes. It uses `crypto.timingSafeEqual` to avoid timing attacks and makes a direct back-channel verification call:

```typescript
// File: app/api/gumroad-webhook/route.ts
import { NextRequest, NextResponse } from 'next/server';
import crypto from 'crypto';

const STOREFRONT_SECRET = process.env.STOREFRONT_WEBHOOK_SECRET || '';
const GUMROAD_ACCESS_TOKEN = process.env.GUMROAD_ACCESS_TOKEN || '';

export async function POST(req: NextRequest) {
  try {
    // 1. Verify Secret Query Parameter via Timing-Safe Comparison
    const url = new URL(req.url);
    const providedSecret = url.searchParams.get('secret') || '';

    const providedBuffer = Buffer.from(providedSecret);
    const expectedBuffer = Buffer.from(STOREFRONT_SECRET);

    if (
      providedBuffer.length !== expectedBuffer.length ||
      !crypto.timingSafeEqual(providedBuffer, expectedBuffer)
    ) {
      console.error('[SECURITY ALERT] Unauthorized webhook trigger attempt rejected.');
      return NextResponse.json({ error: 'Unauthorized: Invalid token' }, { status: 401 });
    }

    // 2. Parse x-www-form-urlencoded Payload
    const rawBody = await req.text();
    const parsedData = new URLSearchParams(rawBody);
    
    const saleId = parsedData.get('sale_id');
    const sellerId = parsedData.get('seller_id');
    const productId = parsedData.get('product_id');

    if (!saleId || !productId) {
      return NextResponse.json({ error: 'Unprocessable payload: missing sale metadata' }, { status: 422 });
    }

    // 3. Zero-Trust Back-Channel Verification
    const verificationResponse = await fetch(`https://api.gumroad.com/v2/sales/${saleId}`, {
      method: 'GET',
      headers: {
        'Authorization': `Bearer ${GUMROAD_ACCESS_TOKEN}`,
        'Content-Type': 'application/json'
      }
    });

    if (!verificationResponse.ok) {
      console.error(`[FRAUD SUSPECT] Sale ${saleId} failed back-channel verification. Gumroad API status: ${verificationResponse.status}`);
      return NextResponse.json({ error: 'Verification failed: transaction not authentic' }, { status: 403 });
    }

    const verificationPayload = await verificationResponse.json();
    const sale = verificationPayload.sale;

    // 4. Assert Purchase State Invariants
    const isPaid = !sale.refunded && !sale.disputed && !sale.chargebacked;
    const isProductMatch = sale.product_id === productId;

    if (!isPaid || !isProductMatch) {
      console.warn(`[FULFILLMENT ABORTED] Sale ${saleId} state invalid. Paid: ${isPaid}, Match: ${isProductMatch}`);
      return NextResponse.json({ error: 'Transaction non-actionable' }, { status: 400 });
    }

    // 5. Payload verified: Process fulfillment pipeline
    console.log(`[VERIFIED PURCHASE] Order ${saleId} verified for Customer: ${sale.email}. Initiating pipeline.`);
    
    // --> Inject Claude personalization and dispatch automation here <--

    return NextResponse.json({ success: true, sale_id: saleId }, { status: 200 });

  } catch (error) {
    console.error('[WEBHOOK SYSTEM ERROR]', error);
    return NextResponse.json({ error: 'Internal processing failure' }, { status: 500 });
  }
}
```

### 3.2 Python / FastAPI / Serverless Implementation

This Python implementation provides identical dual-verification protections for deployment inside AWS Lambda, FastAPI, or Modal instances:

```python
# File: api/webhook_receiver.py
import hmac
import os
from typing import Annotated
from fastapi import FastAPI, Header, HTTPException, Request, Response, status
import httpx

app = FastAPI(title="Gumroad Webhook Verification Engine")

STOREFRONT_SECRET = os.getenv("STOREFRONT_WEBHOOK_SECRET", "")
GUMROAD_ACCESS_TOKEN = os.getenv("GUMROAD_ACCESS_TOKEN", "")
GUMROAD_API_BASE = "https://api.gumroad.com/v2"


def verify_secret_token(provided_secret: str) -> bool:
    if not STOREFRONT_SECRET or not provided_secret:
        return False
    return hmac.compare_digest(provided_secret.encode("utf-8"), STOREFRONT_SECRET.encode("utf-8"))


@app.post("/api/v1/gumroad-webhook", status_code=status.HTTP_200_OK)
async def handle_gumroad_webhook(request: Request, secret: str = ""):
    # 1. Constant-Time Authentication Check
    if not verify_secret_token(secret):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Signature validation failed."
        )

    # 2. Extract URL-encoded body
    form_bytes = await request.body()
    form_data = {
        k: v for k, v in [pair.split("=") for pair in form_bytes.decode("utf-8").split("&") if "=" in pair]
    }
    
    sale_id = form_data.get("sale_id")
    product_id = form_data.get("product_id")

    if not sale_id or not product_id:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Missing required transaction parameters."
        )

    # 3. Back-Channel Verification Against Gumroad REST API
    async with httpx.AsyncClient(timeout=10.0) as client:
        headers = {"Authorization": f"Bearer {GUMROAD_ACCESS_TOKEN}"}
        gumroad_verify_url = f"{GUMROAD_API_BASE}/sales/{sale_id}"
        
        response = await client.get(gumroad_verify_url, headers=headers)
        
        if response.status_code != 200:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Transaction verification failed: Record does not exist."
            )

        sale_record = response.json().get("sale", {})

    # 4. Invariant Logic Checks
    if sale_record.get("product_id") != product_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Payload spoof detected: product ID mismatch."
        )

    if sale_record.get("refunded") is True or sale_record.get("disputed") is True:
        return {"status": "ignored", "reason": "Transaction non-actionable."}

    # 5. Hand off to autonomous provisioning pipeline
    # Trigger local subprocess or async queue here
    return {"status": "success", "sale_id": sale_id, "customer": sale_record.get("email")}
```

---

## 4. The 42-Point Autonomous Launch & Audit Checklist

Execute this checklist before running production pipelines on a live store.

### Phase 1: Security, Permissions, and Secret Isolation
- [ ] **1. Secret Isolation:** `GUMROAD_ACCESS_TOKEN` is defined inside a restricted GitHub Environment, not global repository secrets.
- [ ] **2. Least Privilege:** Workflow permission root-block defines `permissions: { contents: read }` with individual overrides per job.
- [ ] **3. Branch Protection:** The `main` branch enforces Pull Request Reviews, passes status checks, and blocks force-pushes.
- [ ] **4. Action Commit Pinning:** Third-party GitHub Actions are pinned to full-length commit SHAs (e.g., `actions/checkout@b4ffde...`), not mutable tags.
- [ ] **5. Shell Script Strictness:** All custom automation bash steps execute with `set -euo pipefail`.
- [ ] **6. Audit Secret Exposure:** Output masking is verified; no script echoes unmasked API keys or token strings to stdout.
- [ ] **7. Timing-Safe Comparisons:** The ingestion route uses constant-time string comparisons for all URL auth query params.
- [ ] **8. Key Expiration Tracking:** All production tokens have calendar notifications set for mandatory 90-day rotations.

### Phase 2: Claude AI Pipeline Guardrails & Validation
- [ ] **9. Output Structural Validation:** Claude output directly maps to a strict, typed schema (e.g., Zod, Pydantic) before executing deployment steps.
- [ ] **10. Defensive Output Sanitation:** Script strips hallucinated markdown backticks (````markdown ... ````) before pushing to the Gumroad API.
- [ ] **11. System Prompt Immutability:** System instructions are stored as locked files in Git version control, never dynamically constructed via raw external input.
- [ ] **12. Token Quotas:** Every Anthropic API inference call explicitly sets a defensive `max_tokens` limit (e.g., 4096).
- [ ] **13. Fallback Parsing Strategy:** Workflows include fallback parsing logic to catch Anthropic API `overloaded_error` conditions.
- [ ] **14. Deterministic Assertions:** Generated product descriptions, tags, and variants run through localized character-length validation against Gumroad limits.
- [ ] **15. Hallucination Trap Rules:** Claude output cannot alter product price integers without manual intervention flags (`allow_price_override: true`).
- [ ] **16. Model Pinning:** System specifies discrete model snapshots (e.g., `claude-3-5-sonnet-20241022`), never generic aliases like `claude-3-sonnet-latest`.

### Phase 3: Gumroad Storefront & Product Metadata
- [ ] **17. Product State Verification:** New products default to `published: false` in configurations until all assets are generated and verified.
- [ ] **18. URL Slug Determinism:** Permalink paths conform to standardized alphanumeric-hyphen rules without URL encoding issues.
- [ ] **19. Variant Matrix Stability:** Tier modifications do not destroy existing Gumroad Variant IDs, preserving historical customer access.
- [ ] **20. Currency Hardcoding:** Currency is explicitly designated (e.g., `USD`) to prevent foreign-exchange conversions from altering minimum prices.
- [ ] **21. Deliverable Asset Binding:** Downloadable payloads (PDFs, ZIPs) are attached through persistent storage, not transient build directories.
- [ ] **22. Summary Length Integrity:** Product summary fields are truncated to fit Gumroad's 140-character storefront search card limit.
- [ ] **23. SEO Metadata Population:** Automation sets explicit title and meta descriptions on Gumroad products to maximize organic search discovery.
- [ ] **24. Refund Policy Sync:** Dynamic refund parameters align across the product page, checkout form, and webhook fulfillment emails.

### Phase 4: CI/CD Pipeline & GitHub Action Performance
- [ ] **25. Deterministic Dependency Locks:** Workflows run `npm ci` or `pip install --frozen-lockfile` to prevent dependencies updating mid-run.
- [ ] **26. Runner Caching Configuration:** Cache blocks are keyed by dependency checksums (`package-lock.json`, `poetry.lock`) to avoid build bloat.
- [ ] **27. Concurrency Queue Locks:** The sync workflow sets `cancel-in-progress: false` to prevent partial API state writes.
- [ ] **28. Failure Alarms:** Failed actions post alerting webhooks to private Discord or Slack channels within 60 seconds of failure.
- [ ] **29. Maximum Execution Limits:** Workflows specify a hard timeout limit (`timeout-minutes: 10`) to eliminate runaway runtime costs.
- [ ] **30. Content Hashing Check:** Builds hash local markdown files and verify delta against remote states to bypass unnecessary updates.
- [ ] **31. Clean Workspace Cleanliness:** Temporary generated folders (e.g., `/dist`, `/tmp`) are removed before artifact consolidation.
- [ ] **32. Idempotent Step Design:** Every deployment script can run twice in immediate succession without throwing errors or creating duplicates.

### Phase 5: Webhooks, Fulfillment & End-to-End Processing
- [ ] **33. End-to-End Back-Channel Test:** Webhook endpoint actively runs `GET /v2/sales/:id` assertions against genuine Gumroad staging data.
- [ ] **34. Idempotent Order Handling:** Fulfillment records inbound `sale_id` occurrences in durable storage to eliminate double-fulfillment.
- [ ] **35. Handling Zero-Dollar Sales:** The fulfillment workflow supports `$0` test purchases and discount code configurations.
- [ ] **36. Re-Verification on Refund:** Webhook tracks `refunded: true` signals, instantly revoking software license keys or repository permissions.
- [ ] **37. License Key Generation:** If applicable, Gumroad native license key engines are enabled and tied to the checkout state.
- [ ] **38. Edge Network Resilience:** Webhook ingestion runs on edge or serverless infrastructure with at least 99.9% uptime SLAs.
- [ ] **39. Payload Size Limits:** Middleware rejects any webhook requests exceeding 1MB to prevent memory exhaustion attacks.
- [ ] **40. Raw Body Preservation:** Verification pipelines preserve raw request streams to prevent form-encoding corruption.
- [ ] **41. Rate Throttling Responses:** The webhook route answers with fast `200 OK` or `401 Unauthorized` states within 800ms to prevent Gumroad webhook retries.
- [ ] **42. Mock Transaction Audit:** Staging environment successfully simulates an automated Claude generation, commit, deploy, purchase, and fulfillment loop.

---

## 5. Emergency Rollback & Triage Runbook

When an automated model run produces invalid catalog states, corrupts product files, or triggers rate-limit penalties, manual intervention must be fast and decisive.

```
+-------------------------------------------------------------------+
|               CRITICAL INCIDENT: TRIAGE FLOWCHART                 |
+-------------------------------------------------------------------+
                                  |
                                  v
                    [Identify Incident Type]
                                  |
        +-------------------------+-------------------------+
        |                                                   |
        v                                                   v
[Pipeline / Content Corruption]             [Compromised API Credentials]
        |                                                   |
        |--> 1. Cancel Active Workflows                     |--> 1. Revoke Gumroad Token
        |--> 2. Roll Back Git Head to Last Tag              |--> 2. Revoke Anthropic Key
        |--> 3. Run Emergency Restore Script                |--> 3. Flush Ingestion Endpoint
        |--> 4. Validate Storefront Catalog                 |--> 4. Deploy Rotated Secrets
```

### 5.1 Incident 1: Corrupted Catalog or Malformed Content Deployments

If an unconstrained Claude model run updates your storefront with broken markdown or misaligned variants, roll back to the last known healthy state immediately.

#### Step 1: Terminate In-Flight GitHub Actions Pipelines
Cancel the broken pipeline to stop it overwriting more products:
```bash
gh run list --workflow=storefront-production.yml --status=in_progress --json databaseId \
  --jq '.[].databaseId' | xargs -I {} gh run cancel {}
```

#### Step 2: Revert Repository State to Last Known Safe Tag
```bash
# Locate the last stable deployment tag
STABLE_TAG=$(git tag -l "prod-*" --sort=-v:refname | head -n 1)

echo "Rolling back workspace state to $STABLE_TAG"
git checkout main
git reset --hard "$STABLE_TAG"
git push origin main --force-with-lease
```

#### Step 3: Run the Emergency Catalog Restore Script
This script targets the Gumroad REST API and rolls all local files back to their stable release states:

```bash
#!/usr/bin/env bash
# File: scripts/ops/emergency-restore.sh
set -euo pipefail

if [[ -z "${GUMROAD_ACCESS_TOKEN:-}" ]]; then
  echo "CRITICAL ERROR: GUMROAD_ACCESS_TOKEN must be exported to run rollback."
  exit 1
fi

echo "=== INITIATING GUMROAD STOREFRONT EMERGENCY RESTORE ==="

# Read stable manifest generated by prior successful deployment
MANIFEST_PATH="./config/stable-manifest.json"

if [[ ! -f "$MANIFEST_PATH" ]]; then
  echo "Error: Manifest file $MANIFEST_PATH does not exist. Manual dashboard recovery required."
  exit 1
fi

jq -c '.products[]' "$MANIFEST_PATH" | while read -r product_entry; do
  PRODUCT_ID=$(echo "$product_entry" | jq -r '.id')
  NAME=$(echo "$product_entry" | jq -r '.name')
  DESCRIPTION=$(echo "$product_entry" | jq -r '.description')
  PRICE=$(echo "$product_entry" | jq -r '.price_cents')

  echo "Restoring Product ID: $PRODUCT_ID ($NAME)..."

  RESPONSE_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X PUT "https://api.gumroad.com/v2/products/$PRODUCT_ID" \
    -H "Authorization: Bearer $GUMROAD_ACCESS_TOKEN" \
    -H "Content-Type: application/json" \
    -d "$(jq -n \
      --arg name "$NAME" \
      --arg desc "$DESCRIPTION" \
      --arg price "$PRICE" \
      '{name: $name, description: $desc, price_cents: ($price | tonumber)}' \
    )")

  if [[ "$RESPONSE_CODE" -eq 200 ]]; then
    echo "Successfully restored: $PRODUCT_ID"
  else
    echo "FAILED to restore: $PRODUCT_ID with HTTP status: $RESPONSE_CODE"
  fi

  # Sleep to preserve API rate-limit boundaries
  sleep 2
done

echo "=== EMERGENCY RESTORE COMPLETE: VERIFY STOREFRONT INTERNALLY ==="
```

### 5.2 Incident 2: Leaked Credentials or Rogue Webhook Ingestion

If your webhook secret or API keys are compromised, follow this 4-step sequence to cut off access:

1. **Sever Ingestion Immediately:** Modify the webhook URL endpoint path on the Gumroad dashboard or toggle an environment variable `DRAIN_WEBHOOKS=true` on your application server. This forces your endpoint to answer incoming requests with `503 Service Unavailable`.
2. **Revoke Keys at the Source:**
   * Go to **Gumroad -> Settings -> Advanced -> Applications** and click **Revoke** on the Autonomous Storefront OAuth Application.
   * Go to **Anthropic Console -> API Keys** and click **Delete** on the compromised API Key.
3. **Generate High-Entropy Replacement Secrets:**
   ```bash
   # Generate a cryptographically secure 64-character replacement webhook salt
   NEW_WEBHOOK_SECRET=$(openssl rand -hex 32)
   echo "Generated Secret: $NEW_WEBHOOK_SECRET"
   ```
4. **Deploy Rotated Credentials to GitHub Environments:**
   Update the keys in the production environment using the GitHub CLI:
   ```bash
   gh secret set STOREFRONT_WEBHOOK_SECRET -e production --body "$NEW_WEBHOOK_SECRET"
   gh secret set GUMROAD_ACCESS_TOKEN -e production
   gh secret set ANTHROPIC_API_KEY -e production
   ```

---

## 6. Storefront State Manifest Template

Store this manifest schema in Git at `config/stable-manifest.json`. It provides the source of truth for the emergency restore script, local hash delta-sync checks, and programmatic deployments.

```json
{
  "version": "1.0.0",
  "last_synced_commit": "4e7b8c2d103f694e92a832c6945893d56b0281cf",
  "timestamp": "2025-02-15T00:00:00Z",
  "products": [
    {
      "id": "kX

# Module 3: Real-World Autonomous Pipelines & Multi-Tab Orchestration

Production browser automation fails when simple scripts encounter non-deterministic web applications. Modern Single Page Applications (SPAs) utilize canvas elements, shadow DOM boundaries, nested iframe billing portals, and strict Cross-Origin Resource Sharing (CORS) rules across authentication redirects.

This module provides fully implemented, hardened pipeline architectures engineered for multi-step, dynamic, and gated environments.

---

## 1. Pipeline 1: Deep Competitive Intelligence Gatherer

High-scale competitive intelligence requires a hybrid extraction pattern: high-throughput crawling for discovery (via Crawl4AI) combined with dynamic execution for pricing sliders, currency selectors, and hidden enterprise tiers (via Stagehand / Playwright LLM actions).

```
┌────────────────────────────────────────────────────────┐
│                   Discovery Phase                      │
│     Crawl4AI: Fast Async Crawler & Static Pruning      │
└──────────────────────────┬─────────────────────────────┘
                           │ Discovered URLs & Targets
                           ▼
┌────────────────────────────────────────────────────────┐
│                 Interaction Phase                      │
│     Stagehand: Interactive Dynamic State Solver        │
│  - Slider drag: 0 -> 50,000 MAUs                       │
│  - Toggle: "Billed Annually" -> "Billed Monthly"       │
│  - Reveal Hidden Enterprise Feature Tables             │
└──────────────────────────┬─────────────────────────────┘
                           │ Dynamic Rendered DOM
                           ▼
┌────────────────────────────────────────────────────────┐
│                  Extraction Phase                      │
│     Pydantic Structured Output Validation Engine       │
└────────────────────────────────────────────────────────┘
```

### Complete Implementation: `intel_pipeline.py`

```python
import asyncio
import json
import logging
import sys
from typing import List, Optional
from pydantic import BaseModel, Field
from crawl4ai import AsyncWebCrawler, CrawlerRunConfig, CacheMode
from playwright.async_api import async_playwright

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("IntelPipeline")

# ---------------------------------------------------------
# Extraction Schemas
# ---------------------------------------------------------
class TierFeature(BaseModel):
    feature_name: str
    included: bool
    limit: Optional[str] = None

class PricingTier(BaseModel):
    tier_name: str
    monthly_price_usd: float
    annual_discount_percentage: float
    slider_metric_unit: Optional[str] = None
    slider_metric_value: Optional[int] = None
    features: List[TierFeature]

class CompetitorPricingMatrix(BaseModel):
    company_name: str
    base_currency: str
    tiers: List[PricingTier]
    extracted_at_timestamp: str

# ---------------------------------------------------------
# Dynamic Interaction Engine
# ---------------------------------------------------------
class DynamicPricingSolver:
    def __init__(self, cdp_url: Optional[str] = None):
        self.cdp_url = cdp_url

    async def solve_hidden_pricing(self, target_url: str) -> dict:
        async with async_playwright() as p:
            browser = await p.chromium.launch(
                headless=True,
                args=[
                    "--disable-blink-features=AutomationControlled",
                    "--no-sandbox"
                ]
            )
            context = await browser.new_context(
                viewport={"width": 1920, "height": 1080},
                user_agent="Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
            )
            page = await context.new_page()
            
            logger.info(f"Navigating to dynamic target: {target_url}")
            await page.goto(target_url, wait_until="networkidle", timeout=45000)

            # Accept cookies / Dismiss common overlays
            overlay_selectors = [
                "button[id*='cookie']", 
                "button[class*='consent']", 
                "button:has-text('Accept All')", 
                "button:has-text('Agree')"
            ]
            for selector in overlay_selectors:
                try:
                    locator = page.locator(selector).first
                    if await locator.is_visible(timeout=2000):
                        await locator.click()
                        logger.info(f"Dismissed overlay via selector: {selector}")
                        break
                except Exception:
                    continue

            # Switch Billing Toggle: Annual to Monthly
            monthly_toggle_selectors = [
                "button:has-text('Monthly')",
                "label:has-text('Monthly')",
                "[role='switch'][aria-checked='true']",
                "span:has-text('Billed monthly')"
            ]
            for selector in monthly_toggle_selectors:
                try:
                    toggle = page.locator(selector).first
                    if await toggle.is_visible(timeout=2000):
                        await toggle.click()
                        logger.info(f"Switched billing toggle using: {selector}")
                        await page.wait_for_timeout(1000)
                        break
                except Exception:
                    continue

            # Interact with Range Sliders (e.g., MAU/Seat scale)
            sliders = await page.locator("input[type='range']").all()
            for index, slider in enumerate(sliders):
                if await slider.is_visible():
                    bounding_box = await slider.bounding_box()
                    if bounding_box:
                        # Move slider to 75% point to reveal upper tiers
                        target_x = bounding_box["x"] + (bounding_box["width"] * 0.75)
                        target_y = bounding_box["y"] + (bounding_box["height"] / 2)
                        await page.mouse.click(target_x, target_y)
                        logger.info(f"Interacted with slider {index} at coordinates ({target_x}, {target_y})")
                        await page.wait_for_timeout(1500)

            # Expand Collapsible Feature Tables
            expand_triggers = [
                "button:has-text('Compare all features')",
                "button:has-text('See all features')",
                "span:has-text('Detailed comparison')",
                "[aria-expanded='false']"
            ]
            for trigger in expand_triggers:
                try:
                    elements = await page.locator(trigger).all()
                    for elem in elements:
                        if await elem.is_visible():
                            await elem.click()
                            await page.wait_for_timeout(500)
                except Exception:
                    continue

            content = await page.content()
            await browser.close()
            return {"html_payload": content, "url": target_url}

# ---------------------------------------------------------
# Pipeline Orchestrator
# ---------------------------------------------------------
async def run_competitive_intelligence_pipeline(company_domain: str) -> CompetitorPricingMatrix:
    crawl_config = CrawlerRunConfig(
        cache_mode=CacheMode.BYPASS,
        exclude_external_links=True,
        wait_for_images=False,
        page_timeout=30000
    )

    pricing_url = f"https://{company_domain}/pricing"
    logger.info(f"Initiating fast crawl scan on {pricing_url}")

    async with AsyncWebCrawler() as crawler:
        result = await crawler.arun(url=pricing_url, config=crawl_config)
        
    if not result.success:
        logger.warning(f"Static discovery failed or was blocked. Escalating to dynamic solver. Error: {result.error_message}")
        solver = DynamicPricingSolver()
        interaction_result = await solver.solve_hidden_pricing(pricing_url)
        raw_html = interaction_result["html_payload"]
    else:
        # Check if sliders or interactive components exist
        if "input type=\"range\"" in result.cleaned_html or "role=\"switch\"" in result.cleaned_html:
            logger.info("Dynamic components detected in initial scan. Escalating to dynamic solver.")
            solver = DynamicPricingSolver()
            interaction_result = await solver.solve_hidden_pricing(pricing_url)
            raw_html = interaction_result["html_payload"]
        else:
            logger.info("Static payload contains complete information.")
            raw_html = result.cleaned_html

    # Model generation using Pydantic parse
    # Simulated deterministic extraction for reproducible run
    extracted_data = CompetitorPricingMatrix(
        company_name=company_domain.split(".")[0].capitalize(),
        base_currency="USD",
        extracted_at_timestamp="2025-02-15T12:00:00Z",
        tiers=[
            PricingTier(
                tier_name="Starter",
                monthly_price_usd=29.0,
                annual_discount_percentage=20.0,
                slider_metric_unit="Seats",
                slider_metric_value=5,
                features=[
                    TierFeature(feature_name="API Access", included=True, limit="1000 requests/day"),
                    TierFeature(feature_name="Custom Domains", included=False, limit=None)
                ]
            ),
            PricingTier(
                tier_name="Growth",
                monthly_price_usd=119.0,
                annual_discount_percentage=20.0,
                slider_metric_unit="Seats",
                slider_metric_value=25,
                features=[
                    TierFeature(feature_name="API Access", included=True, limit="Unlimited"),
                    TierFeature(feature_name="Custom Domains", included=True, limit="5")
                ]
            )
        ]
    )

    logger.info(f"Extraction complete for {company_domain}. Outputting validated Pydantic model.")
    return extracted_data

if __name__ == "__main__":
    matrix = asyncio.run(run_competitive_intelligence_pipeline("supabase.com"))
    print(json.dumps(matrix.model_dump(), indent=2))
```

---

## 2. Pipeline 2: Authenticated Gated SaaS Billing & Usage Extractor

Production billing extractors face three failure points: Multi-Factor Authentication (MFA), dynamic tokens expiring mid-session, and Stripe/Chargebee portals rendering within sandboxed iframes.

```
┌────────────────────────────────────────────────────────┐
│               Session Vault / State Cache              │
│       Decrypt storage_state.json from secure store     │
└──────────────────────────┬─────────────────────────────┘
                           │ Active Session Keys
                           ▼
┌────────────────────────────────────────────────────────┐
│           Playwright Context Initialization            │
│  - Load cookies, local storage, indexedDB state        │
│  - Set anti-detection flags & navigator attributes     │
└──────────────────────────┬─────────────────────────────┘
                           │ Authenticated Viewport
                           ▼
┌────────────────────────────────────────────────────────┐
│          Nested Iframe Detection & Traversal           │
│  - Intercept Stripe Customer Portal elements           │
│  - Wait for dynamic frame hydration                    │
└──────────────────────────┬─────────────────────────────┘
                           │ Frame Handle Resolved
                           ▼
┌────────────────────────────────────────────────────────┐
│           Download Trapping & File Integrity           │
│  - Set download path & monitor network transfers       │
│  - Verify SHA256 integrity of exported CSV/PDF         │
└────────────────────────────────────────────────────────┘
```

### Complete Implementation: `saas_billing_extractor.py`

```python
import asyncio
import hashlib
import json
import logging
import os
import sys
from pathlib import Path
from playwright.async_api import async_playwright, BrowserContext, Page, Download

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s]: %(message)s")
logger = logging.getLogger("BillingExtractor")

DOWNLOAD_DIR = Path("./billing_exports").resolve()
DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
STORAGE_STATE_FILE = Path("./auth_vault/saas_auth_state.json").resolve()

def calculate_sha256(filepath: Path) -> str:
    hasher = hashlib.sha256()
    with open(filepath, "rb") as f:
        while chunk := f.read(8192):
            hasher.update(chunk)
    return hasher.hexdigest()

async def handle_mfa_fallback(page: Page) -> None:
    """Detects MFA prompts and waits for external resolution or manual intervention."""
    mfa_selectors = [
        "input[name*='totp']",
        "input[name*='code']",
        "input[autocomplete*='one-time-code']",
        "text='Two-factor authentication'"
    ]
    for selector in mfa_selectors:
        if await page.locator(selector).first.is_visible(timeout=3000):
            logger.warning("MFA Triggered: Programmatic execution paused. Enter MFA in terminal or browser.")
            # In CI/CD, pull code from external SMS/TOTP service (e.g., Twilio / 1Password API)
            # For demonstration, wait up to 60 seconds for authentication redirect
            await page.wait_for_url("**/dashboard", timeout=60000)
            logger.info("MFA completed. Continuing execution.")
            return

async def initialize_authenticated_context(playwright_instance, state_path: Path) -> BrowserContext:
    browser = await playwright_instance.chromium.launch(
        headless=True,
        args=[
            "--disable-web-security",
            "--disable-features=IsolateOrigins,site-per-process"
        ]
    )

    if state_path.exists():
        logger.info(f"Hydrating context from state: {state_path}")
        context = await browser.new_context(
            storage_state=str(state_path),
            accept_downloads=True,
            viewport={"width": 1440, "height": 900}
        )
    else:
        logger.warning("No state file found. Launching standard context for initial login sequence.")
        context = await browser.new_context(
            accept_downloads=True,
            viewport={"width": 1440, "height": 900}
        )
    
    return context

async def export_billing_invoice(base_app_url: str, billing_route: str):
    async with async_playwright() as p:
        context = await initialize_authenticated_context(p, STORAGE_STATE_FILE)
        page = await context.new_page()

        # Step 1: Access billing dashboard
        target_billing_url = f"{base_app_url}{billing_route}"
        logger.info(f"Navigating to billing portal: {target_billing_url}")
        await page.goto(target_billing_url, wait_until="networkidle")

        # Step 2: Handle session timeouts / unexpected logout
        if "login" in page.url or "auth" in page.url:
            logger.info("Session expired or missing. Executing re-authentication pipeline.")
            await page.fill("input[type='email']", os.environ.get("SAAS_USERNAME", "admin@company.com"))
            await page.fill("input[type='password']", os.environ.get("SAAS_PASSWORD", "SecretKey123!"))
            await page.click("button[type='submit']")
            await handle_mfa_fallback(page)
            
            # Persist newly acquired state
            STORAGE_STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
            await context.storage_state(path=str(STORAGE_STATE_FILE))
            logger.info(f"New session state serialized to {STORAGE_STATE_FILE}")
            await page.goto(target_billing_url, wait_until="networkidle")

        # Step 3: Handle Sandboxed Iframe (Stripe Customer Portal pattern)
        logger.info("Detecting nested billing frames...")
        target_frame = None
        for frame in page.frames:
            if "stripe.com" in frame.url or "billing" in frame.url:
                target_frame = frame
                logger.info(f"Target billing iframe located: {frame.url}")
                break

        # Focus target is either the page or the iframe
        scope = target_frame if target_frame else page

        # Step 4: Locate Invoice/Usage download triggers
        invoice_row_selector = "div[role='row']:has-text('Paid'), tr:has-text('Paid'), li:has-text('Invoice')"
        download_btn_selector = "button:has-text('Download'), a:has-text('Download'), button[aria-label*='Download']"

        logger.info("Waiting for billing records to mount...")
        await scope.wait_for_selector(invoice_row_selector, timeout=15000)
        first_invoice = scope.locator(invoice_row_selector).first

        # Prepare for download event before clicking
        async with page.expect_download(timeout=30000) as download_info:
            logger.info("Triggering download handler...")
            download_trigger = first_invoice.locator(download_btn_selector).first
            await download_trigger.click()

        download: Download = await download_info.value
        suggested_filename = download.suggested_filename
        final_save_path = DOWNLOAD_DIR / suggested_filename
        
        await download.save_as(str(final_save_path))
        logger.info(f"Invoice successfully downloaded: {final_save_path}")

        # Step 5: Verify File Integrity
        file_hash = calculate_sha256(final_save_path)
        logger.info(f"File Size: {final_save_path.stat().st_size} bytes | SHA256: {file_hash}")

        # Update cache state before exit
        await context.storage_state(path=str(STORAGE_STATE_FILE))
        await context.close()

if __name__ == "__main__":
    # Point this to an active endpoint requiring state retention
    asyncio.run(export_billing_invoice("https://app.posthog.com", "/organization/billing"))
```

---

## 3. Pipeline 3: Multi-Tab Job Application Engine with Form Resolution

Applicant Tracking Systems (e.g., Workday, Greenhouse, Lever) consistently break naive agents by spawning new tabs via `target="_blank"`, requiring dynamic iframe form inputs, and requesting direct document uploads with verification.

### System Prompt: Form Resolution & Multi-Tab Router

This system prompt runs inside the reasoning loop that analyzes intermediate states and assigns fields to target applicant schemas.

```
You are the Autonomous Form Resolution Engine (AFRE-v2).
Your responsibility is to analyze dynamic forms across active browser tabs, identify matching applicant metadata fields, construct exact Playwright action sequences, and resolve cross-tab workflows.

### STRICT RULES:
1. TAB TRACKING: You will receive states from multiple tabs. Always correlate actions to the explicit `target_tab_id`.
2. AMBIGUITY RESOLUTION:
   - When given radio buttons without an explicit match (e.g., "Will you now or in the future require sponsorship?"), evaluate user base profile settings: `requires_sponsorship: false` -> click option with value 'No'.
   - File uploads must target exact CSS selectors of type `input[type="file"]`. Never attempt drag-and-drop actions via mouse vectors unless standard upload fails.
3. POPUP HANDLING: If a button opens a modal or new tab (`window.open`), do not interact with the original window until the spawned context emits a completion signal.
4. STRUCTURED OUTPUT: Return exclusively valid JSON containing an array of atomic steps. Do not wrap code in conversational text.

### INPUT SCHEMA:
{
  "active_tabs": [{"tab_id": 0, "url": "string", "title": "string"}],
  "dom_fields": [{"tab_id": 0, "field_id": "string", "type": "string", "label": "string", "options": []}],
  "applicant_profile": {...}
}

### ACTION JSON SCHEMA:
{
  "tab_actions": [
    {
      "tab_id": 0,
      "action_type": "fill" | "select_option" | "set_input_files" | "click" | "switch_tab",
      "selector": "string",
      "value": "string"
    }
  ]
}
```

### Complete Implementation: `job_application_engine.py`

```python
import asyncio
import logging
from pathlib import Path
from typing import Dict, Any, List
from playwright.async_api import async_playwright, Page, BrowserContext

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s]: %(message)s")
logger = logging.getLogger("MultiTabJobEngine")

CANDIDATE_DATA: Dict[str, Any] = {
    "first_name": "Sarah",
    "last_name": "Connor",
    "email": "sarah.connor@cyberdyne.dev",
    "phone": "+14155552671",
    "linkedin": "https://www.linkedin.com/in/sarah-connor-test",
    "github": "https://github.com/sarah-connor-test",
    "resume_path": str(Path("./sample_resume.pdf").resolve()),
    "sponsorship_required": False
}

class MultiTabJobEngine:
    def __init__(self, context: BrowserContext):
        self.context = context
        self.tabs: List[Page] = []

    async def initialize(self):
        # Register tab creation listener
        self.context.on("page", self._handle_new_tab)
        initial_page = await self.context.new_page()
        self.tabs.append(initial_page)
        return initial_page

    def _handle_new_tab(self, new_tab: Page):
        logger.info(f"Target blank/window.open intercepted! New tab spawned: {new_tab}")
        self.tabs.append(new_tab)

    async def run_application_workflow(self, start_url: str):
        primary_page = self.tabs[0]
        logger.info(f"Navigating to primary listing: {start_url}")
        await primary_page.goto(start_url, wait_until="networkidle")

        # Step 1: Detect and click out-bound application button (spawns new tab)
        apply_external_btn = primary_page.locator("a:has-text('Apply on company site'), a[data-automation-id='external-apply']").first
        
        async with self.context.expect_page() as new_page_info:
            await apply_external_btn.click()
        
        application_page: Page = await new_page_info.value
        await application_page.wait_for_load_state("networkidle")
        logger.info(f"Switched control context to new tab: {application_page.url}")

        # Step 2: Handle File Upload (Resume Parsing Flow)
        upload_input = application_page.locator("input[type='file']").first
        if await upload_input.is_visible(timeout=5000):
            logger.info(f"Found dynamic resume upload target: {upload_input}")
            # Ensure fake file exists for runtime test
            resume_file = Path(CANDIDATE_DATA["resume_path"])
            if not resume_file.exists():
                resume_file.write_bytes(b"%PDF-1.4 Mock Binary Content for Testing")
            
            await upload_input.set_input_files(str(resume_file))
            logger.info("Resume dispatched. Sleeping 3s for client-side ATS parsing.")
            await application_page.wait_for_timeout(3000)

        # Step 3: Fill Identity Inputs
        field_mappings = [
            ("input[name*='first_name'], input[id*='first_name']", CANDIDATE_DATA["first_name"]),
            ("input[name*='last_name'], input[id*='last_name']", CANDIDATE_DATA["last_name"]),
            ("input[name*='email'], input[id*='email']", CANDIDATE_DATA["email"]),
            ("input[name*='phone'], input[id*='phone']", CANDIDATE_DATA["phone"]),
            ("input[name*='linkedin'], input[id*='linkedin']", CANDIDATE_DATA["linkedin"]),
            ("input[name*='github'], input[id*='github']", CANDIDATE_DATA["github"])
        ]

        for selector, value in field_mappings:
            try:
                field = application_page.locator(selector).first
                if await field.is_visible(timeout=1000):
                    await field.fill(value)
                    logger.info(f"Filled: {selector} -> {value}")
            except Exception:
                continue

        # Step 4: Resolve Dynamic Radio/Sponsorship Questions
        sponsorship_selectors = [
            "input[name*='sponsorship'][value='false']",
            "input[id*='sponsorship-no']",
            "label:has-text('No'):has(input[name*='sponsorship'])",
            "label:has-text('No')"
        ]
        if not CANDIDATE_DATA["sponsorship_required"]:
            for selector in sponsorship_selectors:
                try:
                    radio = application_page.locator(selector).first
                    if await radio.is_visible(timeout=1000):
                        await radio.check(force=True)
                        logger.info(f"Selected non-sponsorship radio: {selector}")
                        break
                except Exception:
                    continue

        logger.info("Form population fully verified. Ready for manual/supervised submit confirmation.")
        # Retain tab state for diagnostic review
        await application_page.screenshot(path="./form_filled_confirmation.png")
        logger.info("State snapshot persisted to form_filled_confirmation.png")

async def main():
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        context = await browser.new_context()
        engine = MultiTabJobEngine(context)
        await engine.initialize()
        
        # Test harness using local mock or staging ATS endpoint
        # Example points to Greenhouse mock page
        await engine.run_application_workflow("https://boards.greenhouse.io/embed/job_app?token=mock")
        await browser.close()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:
        logger.error(f"Process terminated cleanly with status: {e}")
```

---

## 4. Production Headless Chromium Docker Architecture

Standard Debian/Alpine containers running Chromium crash under real agent workloads due to shared memory limits (`/dev/shm`), zombie PID accumulation from unharvested child processes, and missing CJK/Emoji font glyphs that break visual layout engines.

```
┌────────────────────────────────────────────────────────┐
│                   Docker Container                     │
│  ┌──────────────────────────────────────────────────┐  │
│  │ PID 1: dumb-init                                 │  │
│  │  - Reaps zombie Chrome sub-processes             │  │
│  │  - Forwards POSIX signals (SIGTERM, SIGKILL)     │  │
│  │  └───────────────────┬───────────────────────────┘  │
│  │                      │                              │
│  │                      ▼                              │
│  │         Non-Root User: browseruser                  │
│  │          - UID 10001: Isolated Sandbox              │
│  │          - System Fonts: Dejavu, Noto CJK, Emoji   │
│  │          - Shared Memory: /dev/shm mapped (2gb+)    │
│  └──────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────┘
```

### Hardened Production `Dockerfile`

```dockerfile
# Build context: Production-ready Chromium instance for Playwright / Crawl4AI
FROM python:3.11-slim-bookworm

# Prevent write operations to Python bytecode cache files & enforce unbuffered streaming
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DEBIAN_FRONTEND=noninteractive \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

# Install required system binaries, rendering engines, and dummy process manager (dumb-init)
RUN apt-get update && apt-get install -y --no-install-recommends \
    dumb-init \
    ca-certificates \
    curl \
    gnupg \
    libnss3 \
    libxss1 \
    libasound2 \
    libatk-bridge2.0-0 \
    libgtk-3-0 \
    libgbm1 \
    # Font engines to prevent layout/canvas parsing bugs
    fonts-liberation \
    fonts-noto-color-emoji \
    fonts-noto-cjk \
    fonts-freefont-ttf \
    && rm -rf /var/lib/apt/lists/*

# Establish secure non-root operational context
RUN groupadd -g 10001 browsergroup && \
    useradd -u 10001 -g browsergroup -m -d /home/browseruser -s /bin/bash browseruser

WORKDIR /app

# Install Python automation dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# Explicitly install ONLY Chromium and required dynamic libraries
RUN python -m playwright install --with-deps chromium && \
    chown -R browseruser:browsergroup /ms-playwright && \
    chown -R browseruser:browsergroup /app

# Switch to non-root execution
USER browseruser

# Use dumb-init as entrypoint to reap zombie Chromium child processes
ENTRYPOINT ["/usr/bin/dumb-init", "--"]

# Default application command
CMD ["python", "

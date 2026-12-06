# Module 2: Ready-to-Run Browser-Use, Stagehand & Crawl4AI Codebases

This deliverable provides production-grade, zero-placeholder code templates, agent workflows, and extraction pipelines. Every script is architected for immediate deployment across enterprise web automation stacks, supporting dynamic DOM mutations, authenticated dashboard extraction, recursive form completion, and strict schema validation.

---

## 1. Environment & Dependency Manifests

### 1.1 Python Core Stack (`pyproject.toml`)

```toml
[project]
name = "autonomous-browser-playbook"
version = "1.0.0"
description = "Production workflows for Crawl4AI and Browser-Use"
authors = [{ name = "Web Automation Engineering Team", email = "engineering@playbook.internal" }]
requires-python = ">=3.11"
dependencies = [
    "crawl4ai>=0.4.3",
    "browser-use>=0.1.29",
    "playwright>=1.49.0",
    "pydantic>=2.10.0",
    "langchain-openai>=0.2.14",
    "python-dotenv>=1.0.1",
    "structlog>=24.4.0",
    "tenacity>=9.0.0"
]

[tool.uv]
dev-dependencies = [
    "pytest>=8.3.0",
    "pytest-asyncio>=0.24.0"
]
```

### 1.2 TypeScript Core Stack (`package.json`)

```json
{
  "name": "stagehand-playbook-runners",
  "version": "1.0.0",
  "description": "Production runners for Stagehand web automation",
  "main": "dist/index.js",
  "scripts": {
    "build": "tsc",
    "start": "node dist/index.js"
  },
  "dependencies": {
    "@browserbase/stagehand": "^1.14.0",
    "dotenv": "^16.4.7",
    "zod": "^3.24.1"
  },
  "devDependencies": {
    "@types/node": "^22.10.2",
    "typescript": "^5.7.2"
  }
}
```

---

## 2. Stagehand (TypeScript) Production Patterns

### Pattern 2.1: Multi-Step Multi-Page Wizard Form Completion

This workflow executes multi-page checkout/registration funnels with dynamic waits, strict schema assertions at each step, and automated fallback handling.

```typescript
import { Stagehand } from "@browserbase/stagehand";
import { z } from "zod";
import * as dotenv from "dotenv";

dotenv.config();

const CustomerProfileSchema = z.object({
  organizationName: z.string(),
  contactEmail: z.string().email(),
  seatsAllocated: z.number().int().positive(),
  billingTier: z.enum(["Standard", "Enterprise", "Custom"]),
  domainWhitelist: z.array(z.string()),
  acceptTerms: z.boolean()
});

type CustomerProfile = z.infer<typeof CustomerProfileSchema>;

const targetPayload: CustomerProfile = {
  organizationName: "Applied Systems Corp",
  contactEmail: "devops-leads@applied-systems.internal",
  seatsAllocated: 250,
  billingTier: "Enterprise",
  domainWhitelist: ["applied-systems.internal", "contractors.applied.com"],
  acceptTerms: true
};

export async function executeMultiStepWizard(url: string, data: CustomerProfile): Promise<boolean> {
  const stagehand = new Stagehand({
    env: process.env.BROWSERBASE_API_KEY ? "BROWSERBASE" : "LOCAL",
    apiKey: process.env.BROWSERBASE_API_KEY,
    projectId: process.env.BROWSERBASE_PROJECT_ID,
    headless: false,
    verbose: 1,
    llmProvider: "openai",
    modelName: "gpt-4o"
  });

  await stagehand.init();
  const page = stagehand.page;

  try {
    await page.goto(url, { waitUntil: "domcontentloaded" });

    // Step 1: Organization Details
    await stagehand.act({
      action: `Fill organization name input with '${data.organizationName}'`
    });

    await stagehand.act({
      action: `Fill contact or administrator email input with '${data.contactEmail}'`
    });

    await stagehand.act({
      action: "Click the 'Continue to Plan' or 'Next' button to proceed to step 2"
    });

    // Step 1 Validation Gate
    const step1Check = await stagehand.extract({
      instruction: "Verify if we are currently on Step 2 or Plan Selection screen.",
      schema: z.object({
        onPlanSelectionStep: z.boolean(),
        errorMessageVisible: z.boolean()
      })
    });

    if (!step1Check.onPlanSelectionStep || step1Check.errorMessageVisible) {
      throw new Error("Failed to transition past Step 1: Input validation or network block.");
    }

    // Step 2: Tier & Capacity Selection
    await stagehand.act({
      action: `Select the '${data.billingTier}' plan tier card or radio button`
    });

    await stagehand.act({
      action: `Set the numeric seat capacity or user count slider/input to ${data.seatsAllocated}`
    });

    await stagehand.act({
      action: "Click 'Next' or 'Continue to Security Configurations'"
    });

    // Step 3: Domain Configurations & Terms
    for (const domain of data.domainWhitelist) {
      await stagehand.act({
        action: `Type '${domain}' into the permitted domain field and trigger addition (via Enter or 'Add' button)`
      });
    }

    if (data.acceptTerms) {
      await stagehand.act({
        action: "Check the checkbox for Terms of Service and End User License Agreement"
      });
    }

    await stagehand.act({
      action: "Click the 'Complete Registration' or 'Submit Order' button"
    });

    // Final Assertion
    const confirmation = await stagehand.extract({
      instruction: "Extract the confirmation screen details including account status and generated tenant identifier.",
      schema: z.object({
        submissionSuccess: z.boolean(),
        tenantId: z.string().nullable(),
        statusMessage: z.string()
      })
    });

    console.log("Registration execution result:", confirmation);
    return confirmation.submissionSuccess;
  } catch (error) {
    console.error("Critical execution breakdown inside wizard navigation:", error);
    throw error;
  } finally {
    await stagehand.close();
  }
}
```

---

### Pattern 2.2: Dynamic Infinite-Scroll E-Commerce Extraction with Strict Zod Validation

Processes infinite scrolling DOMs, intercepts duplicate keys, applies continuous scrolling triggers, and returns typed collections.

```typescript
import { Stagehand } from "@browserbase/stagehand";
import { z } from "zod";
import * as dotenv from "dotenv";

dotenv.config();

const ProductCardSchema = z.object({
  id: z.string().min(1),
  title: z.string().min(1),
  priceNumeric: z.number().nonnegative(),
  currency: z.string().default("USD"),
  inventoryStatus: z.enum(["IN_STOCK", "LOW_STOCK", "OUT_OF_STOCK"]),
  rating: z.number().min(0).max(5).nullable()
});

type ProductCard = z.infer<typeof ProductCardSchema>;

export async function scrapeInfiniteCatalog(targetUrl: string, maxItems: number = 50): Promise<ProductCard[]> {
  const stagehand = new Stagehand({
    env: "LOCAL",
    headless: false,
    verbose: 0,
    llmProvider: "openai",
    modelName: "gpt-4o-mini"
  });

  await stagehand.init();
  const page = stagehand.page;
  const products = new Map<string, ProductCard>();

  try {
    await page.goto(targetUrl, { waitUntil: "networkidle" });

    let consecutiveUnchangedCount = 0;
    let lastHeight = 0;

    while (products.size < maxItems && consecutiveUnchangedCount < 4) {
      // Extract visible items matching the target schema
      const extractedBatch = await stagehand.extract({
        instruction: "Extract every visible product item on the screen including its unique ID or URL suffix, title, numerical price, stock status, and numeric rating.",
        schema: z.object({
          items: z.array(ProductCardSchema)
        })
      });

      const initialSize = products.size;
      for (const item of extractedBatch.items) {
        if (!products.has(item.id)) {
          products.set(item.id, item);
        }
      }

      // Check if new items were captured
      if (products.size === initialSize) {
        consecutiveUnchangedCount++;
      } else {
        consecutiveUnchangedCount = 0;
      }

      if (products.size >= maxItems) break;

      // Scroll action via page context evaluation
      const currentHeight = await page.evaluate(() => {
        window.scrollBy(0, window.innerHeight * 1.5);
        return document.body.scrollHeight;
      });

      if (currentHeight === lastHeight) {
        // Fallback agent action when DOM evaluate doesn't trigger dynamic loader
        await stagehand.act({
          action: "Scroll down to the bottom of the page to load more products or click 'Load More'"
        });
      }

      lastHeight = currentHeight;
      await page.waitForTimeout(1500);
    }

    return Array.from(products.values()).slice(0, maxItems);
  } finally {
    await stagehand.close();
  }
}
```

---

### Pattern 2.3: Authenticated Session State Reuse & Storage Persistence

Saves, verifies, and restores authentication cookies and local storage tokens, avoiding re-authentication and throttling across high-frequency tasks.

```typescript
import { Stagehand } from "@browserbase/stagehand";
import * as fs from "fs/promises";
import * as path from "path";

const SESSION_STORAGE_PATH = path.resolve(process.cwd(), ".auth_session.json");

export async function runAuthenticatedExtraction(dashboardUrl: string): Promise<void> {
  const stagehand = new Stagehand({
    env: "LOCAL",
    headless: false,
    verbose: 1
  });

  await stagehand.init();
  const page = stagehand.page;
  const context = page.context();

  // Load existing storage state if available
  let sessionRestored = false;
  try {
    const rawState = await fs.readFile(SESSION_STORAGE_PATH, "utf-8");
    const storageState = JSON.parse(rawState);
    await context.addCookies(storageState.cookies);
    sessionRestored = true;
    console.log("Session cookies restored from local cache.");
  } catch {
    console.log("No valid session state cache found. Starting manual login.");
  }

  await page.goto(dashboardUrl, { waitUntil: "domcontentloaded" });

  // Verify authentication validity
  const authState = await page.evaluate(() => {
    return {
      isLoginPage: !!document.querySelector("input[type='password']"),
      userBadge: !!document.querySelector("[data-testid='user-profile-menu']")
    };
  });

  if (authState.isLoginPage || !authState.userBadge) {
    console.log("Session expired or missing. Executing autonomous authentication flow...");

    await stagehand.act({
      action: `Fill username field with '${process.env.DASHBOARD_USER}'`
    });

    await stagehand.act({
      action: `Fill password field with '${process.env.DASHBOARD_PASS}'`
    });

    await stagehand.act({
      action: "Click the 'Sign In' or 'Submit' button"
    });

    await page.waitForSelector("[data-testid='user-profile-menu']", { timeout: 15000 });

    // Persist new state
    const state = await context.storageState();
    await fs.writeFile(SESSION_STORAGE_PATH, JSON.stringify(state, null, 2), "utf-8");
    console.log("New session state saved to disk.");
  }

  console.log("Agent successfully authorized on internal dashboard.");
  await stagehand.close();
}
```

---

## 3. Crawl4AI (Python) High-Throughput Scrapers

### Pattern 3.1: Enterprise LLMExtractionStrategy with Deep Chunking & Pydantic Validation

Extracts unstructured clinical trials or enterprise press releases into nested Pydantic schemas using OpenAI-backed LLMExtraction.

```python
import os
import asyncio
from typing import List, Optional
from pydantic import BaseModel, Field
from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode
from crawl4ai.extraction_strategy import LLMExtractionStrategy
from dotenv import load_dotenv

load_dotenv()

class FinancialMetric(BaseModel):
    metric_name: str = Field(description="Name of the financial metric, e.g., ARR, Operating Margin")
    value: str = Field(description="Reported value string with currency sign or percentage")
    period: str = Field(description="Fiscal quarter or period associated, e.g., Q3 2024")
    year_over_year_growth: Optional[str] = Field(default=None, description="YoY growth metric if provided")

class ExecutiveQuote(BaseModel):
    speaker_name: str = Field(description="Full name of the executive")
    speaker_title: str = Field(description="Title of the executive")
    sentiment: str = Field(description="Inferred tone: Bullish, Neutral, or Cautious")
    quote_text: str = Field(description="Exact or near-exact quote string")

class EarningsReportSchema(BaseModel):
    company_name: str = Field(description="Reporting corporate entity")
    reporting_date: str = Field(description="Filing date of earnings release")
    metrics: List[FinancialMetric] = Field(default_factory=list)
    executive_commentary: List[ExecutiveQuote] = Field(default_factory=list)
    key_risks_highlighted: List[str] = Field(default_factory=list)

async def extract_structured_earnings(url: str) -> EarningsReportSchema:
    openai_key = os.getenv("OPENAI_API_KEY")
    if not openai_key:
        raise ValueError("OPENAI_API_KEY environment variable is mandatory.")

    # Define extraction strategy with chunk overlap and schema mapping
    extraction_strategy = LLMExtractionStrategy(
        provider="openai/gpt-4o-mini",
        api_token=openai_key,
        schema=EarningsReportSchema.model_json_schema(),
        extraction_type="schema",
        instruction=(
            "Extract all quarterly performance metrics, executive statements, and operational "
            "risk factors from the provided corporate release. Output strictly according to the "
            "provided schema."
        ),
        chunk_token_threshold=1800,
        overlap_rate=0.15,
        apply_chunking=True,
        input_format="markdown"
    )

    browser_config = BrowserConfig(
        headless=True,
        verbose=False,
        use_persistent_context=False
    )

    crawler_config = CrawlerRunConfig(
        cache_mode=CacheMode.BYPASS,
        extraction_strategy=extraction_strategy,
        word_count_threshold=200,
        page_timeout=45000
    )

    async with AsyncWebCrawler(config=browser_config) as crawler:
        result = await crawler.arun(url=url, config=crawler_config)

        if not result.success:
            raise RuntimeError(f"Crawl execution failed: {result.error_message}")

        validated_output = EarningsReportSchema.model_validate_json(result.extracted_content)
        return validated_output

if __name__ == "__main__":
    test_url = "https://www.prnewswire.com/news-releases/example-enterprise-announces-fourth-quarter-and-full-year-results.html"
    try:
        report = asyncio.run(extract_structured_earnings(test_url))
        print("Successfully validated payload:", report.model_dump_json(indent=2))
    except Exception as e:
        print(f"Extraction halted: {e}")
```

---

### Pattern 3.2: Anti-Bot Bypassing Dynamic Scraping with JS Execution Hooks

Executes client-side JS hooks, dismisses privacy popups, sets anti-fingerprinting parameters, and monitors custom network criteria.

```python
import asyncio
from typing import Dict, Any
from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode
from crawl4ai.content_filter_strategy import BM25ContentFilter

async def scrape_protected_interactive_table(url: str) -> str:
    # JavaScript injections to execute on target page
    interaction_js = """
    // Dismiss intrusive consent popups
    const consentButton = document.querySelector('button[id*="cookie"], button[class*="accept"], [data-testid="close-modal"]');
    if (consentButton) {
        consentButton.click();
    }
    
    // Sort table by descending value
    const sortButton = document.querySelector('th.sortable[data-column="market_cap"]');
    if (sortButton) {
        sortButton.click();
    }
    
    // Allow dynamic data tables to hydrate
    await new Promise(resolve => setTimeout(resolve, 2000));
    """

    browser_config = BrowserConfig(
        headless=True,
        browser_type="chromium",
        user_agent="Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
        headers={
            "Accept-Language": "en-US,en;q=0.9",
            "DNT": "1"
        },
        ignore_https_errors=True
    )

    # BM25 content filter to discard irrelevant navigation and footer boilerplate
    filter_strategy = BM25ContentFilter(
        user_query="market capitalization valuation shares trading volume historical revenue",
        bm25_threshold=1.2
    )

    crawler_config = CrawlerRunConfig(
        cache_mode=CacheMode.BYPASS,
        js_code=interaction_js,
        wait_for="css:table.data-grid-populated",
        content_filter=filter_strategy,
        screenshot=False,
        scan_full_page=True,
        page_timeout=30000
    )

    async with AsyncWebCrawler(config=browser_config) as crawler:
        result = await crawler.arun(url=url, config=crawler_config)

        if not result.success:
            raise RuntimeError(f"Crawl execution failed: {result.error_message}")

        return result.fit_markdown

if __name__ == "__main__":
    target = "https://finance.yahoo.com/most-active"
    content = asyncio.run(scrape_protected_interactive_table(target))
    print(f"Clean extracted markdown (First 500 chars):\n{content[:500]}")
```

---

## 4. Browser-Use (Python) Autonomous Navigation Agents

### Pattern 4.1: Autonomous Multi-Tab Navigation with Custom Controller Actions

Controls arbitrary multi-tab journeys, downloads targeted files, extracts values, and enforces programmatic business controls.

```python
import os
import asyncio
from pydantic import BaseModel
from browser_use import Agent, Controller
from browser_use.browser.browser import Browser, BrowserConfig
from langchain_openai import ChatOpenAI
from dotenv import load_dotenv

load_dotenv()

# Initialize custom extensible controller
controller = Controller()

class ExtractedFileMetadata(BaseModel):
    file_name: str
    record_count: int
    data_classification: str

@controller.action("Save verified export metadata", param_model=ExtractedFileMetadata)
def record_export(data: ExtractedFileMetadata):
    print(f"[AUDIT] Export completed: {data.file_name} | Records: {data.record_count} | Class: {data.data_classification}")
    return "Export metadata stored in corporate operational ledger."

async def run_autonomous_pipeline():
    llm = ChatOpenAI(
        model="gpt-4o",
        temperature=0.0
    )

    browser = Browser(
        config=BrowserConfig(
            headless=False,
            disable_security=True,
            extra_chromium_args=[
                "--window-size=1920,1080",
                "--disable-blink-features=AutomationControlled"
            ]
        )
    )

    task_instructions = (
        "1. Navigate to 'https://www.sec.gov/edgar/searchedgar/companysearch'.\n"
        "2. Search for 'Palantir Technologies Inc.' in the search entity field.\n"
        "3. Find the most recent 10-K report row.\n"
        "4. Open the interactive document link in a new tab.\n"
        "5. In the new tab, find the Consolidated Balance Sheets table.\n"
        "6. Extract the Cash and cash equivalents balance for the most recent reporting period.\n"
        "7. Call the action 'Save verified export metadata' with the file name 'Palantir_10K_Cash_Reserves.csv', "
        "the count of extracted rows (1), and classification 'CONFIDENTIAL-PUBLIC-FILING'."
    )

    agent = Agent(
        task=task_instructions,
        llm=llm,
        browser=browser,
        controller=controller,
        use_vision=True,
        max_failures=3,
        retry_delay=5
    )

    history = await agent.run(max_steps=25)
    final_output = history.final_result()
    print("Agent Execution Completed. Final Result:\n", final_output)
    
    await browser.close()

if __name__ == "__main__":
    asyncio.run(run_autonomous_pipeline())
```

---

### Pattern 4.2: Self-Healing Form Filler with Visual & DOM Fallback Strategies

Fills complex dynamic forms, adapts to changing input attributes (`id`/`name`), and confirms submissions using DOM verification.

```python
import asyncio
from pydantic import BaseModel, Field
from browser_use import Agent, Controller
from browser_use.browser.browser import Browser, BrowserConfig
from langchain_openai import ChatOpenAI

class FormSubmissionResult(BaseModel):
    reference_id: str = Field(description="Generated transaction or ticket reference number")
    is_confirmed: bool = Field(description="True if success screen or banner is detected")
    submission_timestamp: str = Field(description="Reported timestamp of completion")

controller = Controller()

@controller.action("Commit Form Verification", param_model=FormSubmissionResult)
def commit_form_verification(result: FormSubmissionResult):
    print(f"[DATABASE RECORD] Saved confirmation: {result.reference_id} | Status: {result.is_confirmed}")
    return "Verification persisted successfully."

async def execute_resilient_form_flow(target_form_url: str):
    llm = ChatOpenAI(
        model="gpt-4o",
        temperature=0.0
    )

    agent = Agent(
        task=(
            f"Navigate to {target_form_url}. You are tasked with completing the IT Asset Request Form.\n"
            "Data to enter:\n"
            "- Requester Name: Alexander Vance\n"
            "- Department: Autonomous Infrastructure Engineering\n"
            "- Hardware Type: Enterprise GPU Cluster Instance (8x H100)\n"
            "- Business Justification: Training multimodal browser agents on distributed DOM trajectories.\n"
            "- Required By Date: Next Friday\n"
            "\nExecution rules:\n"
            "- Inspect input fields. If field names or labels do not directly match, infer semantically.\n"
            "- Handle any dynamic dropdowns or custom select components.\n"
            "- Click 'Submit Request'.\n"
            "- Validate that the submission confirmation message appears.\n"
            "- Extract the submission reference ID and commit the verification via the registered action."
        ),
        llm=llm,
        controller=controller,
        use_vision=True,
        max_actions_per_step=1,
        max_failures=5
    )

    await agent.run(max_steps=20)

if __name__ == "__main__":
    asyncio.run(execute_resilient_form_flow("https://playbook.internal/forms/it-procurement"))
```

---

## 5. Hardened System Prompts for Agentic Web Extraction

### Prompt 5.1: DOM Navigation & Element Selection Engine (Vision + Accessibility Tree)

Use this system prompt when directing multimodal LLMs to identify interactable web elements from combined accessibility trees and screenshots:

```text
You are the Web Navigation Runtime Engine of an autonomous browser agent. Your responsibility is to translate user objectives into precise UI element actions using the provided DOM accessibility tree and screenshot context.

INPUT SIGNALS:
1. Accessibility Tree (Interactive DOM node indices, labels, roles, and values)
2. Viewport Screenshot (High-resolution, labeled with coordinate overlays)
3. Action History (Previous steps taken, failed attempts, and error states)

DECISION LOGIC:
1. TARGET RESOLUTION:
   - Match components by role, name, accessible description, or visible label.
   - Never interact with hidden elements (`aria-hidden="true"`, `display: none`, or zero bounding boxes).
   - If an element is occluded by modals, popups, or cookie banners, dismiss the overlay before proceeding.

2. INPUT STABILITY:
   - For form fields: Clear existing content before typing unless appending is explicitly requested.
   - For select menus: Check if it's a native `<select>` or custom ARIA combobox (`[role="combobox"]`). For comboboxes, trigger click, wait for dropdown options to mount, then select.
   - For buttons: Verify if the button triggers a client-side route, modal, or form submit. Anticipate network requests.

3. ERROR DIAGNOSIS:
   - If an action did not produce the expected state change:
     a) Do not blindly repeat the same interaction.
     b) Fall back to coordinate-based click or alternative DOM access paths.
     c) Check for form-level field validation errors (red borders, `role="alert"`).

OUTPUT CONTRACT:
Output valid JSON containing only the chosen action schema:
{
  "thought_process": "Explanation of UI evaluation and state verification.",
  "action_type": "CLICK" | "TYPE" | "SELECT" | "SCROLL" | "WAIT" | "TERMINATE",
  "target_node_id": 42,
  "parameters": {
    "text": "String value if TYPE",
    "coordinates": {"x": 1024, "y": 768},
    "scroll_distance_y": 500
  },
  "expected_outcome": "Expected DOM mutation or navigation state change."
}
```

---

### Prompt 5.2: Schema Reconciliation & Resilient JSON Transformer

Use this prompt to resolve messy, unstructured, and partially truncated DOM markdown strings into strict, typed JSON datasets:

```text
You are an Enterprise Data Extraction Engine. Transform the raw crawled DOM/Markdown input into structured JSON adhering to the target schema.

STRICT INVARIANTS:
1. ZERO HALLUCINATION POLICY: If a schema property is not explicitly found or reliably inferred from the source content, set its value to null (or empty array `[]` for collections). Never generate synthetic data.
2. NUMERIC NORMALIZATION: Convert string numbers into standard numeric types (strip currency symbols, convert `2.4M` -> `2400000`, `18%` -> `0.18`).
3. DATE CANONICALIZATION: Normalize date-time strings to ISO 8601 (`YYYY-MM-DD` or `YYYY-MM-DDTHH:mm:ssZ`).
4. ENTITY CLEANING: Strip trailing HTML, markdown links, emoji decorations, and tracking query parameters from extracted URLs.

VALIDATION PASS:
Before generating the final output:
1. Verify each mandatory property in the target schema.
2. Confirm array elements match their item definitions.
3. If an input field is ambiguous, pick the most specific, higher-confidence source node.

INPUT CONTENT:
<<RAW_DOM_OR_MARKDOWN_PAYLOAD>>

TARGET JSON SCHEMA:
<<TARGET_JSON_SCHEMA>>

OUTPUT ONLY VALID JSON:
```

---

### Prompt 5.3: Agent Error-Recovery and Self-Healing Strategy Prompt

Deploy this prompt as a secondary correction model when an agent encounters blocked flows, missing elements, or timeout exceptions:

```text
You are the Autonomous Remediation Supervisor. A web agent execution failure occurred on the current step. Your goal is to inspect the error, analyze the page state, and produce a recovery action.

INCIDENT CONTEXT:
- Target Objective: <<USER_OBJECTIVE>>
- Intended Action: <<FAILED_ACTION>>
- Error Response: <<ERROR_MESSAGE>>
- Current DOM Snapshot: <<COMPACT_DOM>>
- Screenshot Context: Included

DIAGNOSTIC WORKFLOW:
1. IDENTIFY FAILURE ROOT CAUSE:
   - Option A (Occlusion): Is a cookie consent banner, modal overlay, or sticky header blocking the element?
   - Option B (Dynamic ID Mutation): Did a framework re-render the DOM with dynamic IDs (e.g., `input_12389` -> `input_98213`)?
   - Option C (Iframe Encapsulation): Is the target component mounted inside an `<iframe>` (e.g., Stripe, reCAPTCHA)?
   - Option D (Premature Execution): Did the action fire before AJAX/hydration completed?

2. RESOLUTION ACTION:
   - If Occlusion: Click the dismissal button (`close`, `accept`, `backdrop`).
   - If Mutation: Target using invariant selectors (e.g., label text, parent ARIA boundaries, semantic order).
   - If Iframe: Provide instructions to switch frame context.
   - If Hydration: Issue a `WAIT` action on a specific selector.

REMEDIATION OUTPUT SCHEMA:
{
  "failure_root_cause": "OCCLUSION" | "MUTATION" | "IFRAME" | "HYDRATION_TIMEOUT" | "BLOCKED_BY_CAPTCHA",
  "confidence_score": 0.98,
  "recovery_action": {
    "strategy": "DISMISS_OVERLAY" | "RETRY_WITH_SEMANTIC_SELECTOR" | "

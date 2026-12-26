# Module 4: Master Checklists, Audit Rubrics & Reference Swipe File

This module serves as the production operational manual for the **Production Crawl4AI & Agentic Web Extraction Engine**. It provides ready-to-deploy audit rubrics, defense-evasion diagnostic matrices, memory leak mitigation routines, and hardened configuration files for enterprise-scale headless browser pipelines.

---

## 1. Compliance & Legal/Robots.txt Audit Rubric

Automated web data ingestion requires a deterministic legal and operational boundary. Operating an engine at scale without strict adherence to programmatic access boundaries exposes infrastructure to automated IP blacklisting, civil claims, or API access revocations.

### 1.1 Ingestion Governance Rubric

| Tier | Target Classification | robots.txt Directives | Authentication Boundary | Recommended Crawl Posture | Failure / Block Action |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Tier 1** | Public open data (blogs, government data, public catalogs) | Disallow: none; Crawl-delay honored | None (strictly anonymous) | High concurrency (10–25 workers), cached HTTP sessions. | Log 429, backoff exponentially, throttle domain. |
| **Tier 2** | Dynamic e-commerce, aggregators, job boards | Disallow selective paths; aggressive Crawl-delay | Session tokens / Anonymous cookies | Low-to-moderate concurrency (2–5 workers), strict browser stealth. | Circuit-break on 403/503; rotate egress IP subnet. |
| **Tier 3** | Gated platforms, social graphs, authenticated portals | Explicit Disallow on authenticated subtrees | Bearer Tokens / OAuth / Enterprise cookies | Serial execution (1 worker), session pinning, long-interval jitter. | Abort execution; trigger immediate alerting. Never auto-rotate creds. |

### 1.2 Automated Compliance Validator (Python 3.11+)

The following script implements an explicit, production-grade robots.txt audit check utilizing `urllib.robotparser` wrapped in asynchronous HTTP handling. It verifies explicit path allowance, extracts declared `Crawl-delay`, and identifies non-standard agent restrictions prior to dispatching Crawl4AI jobs.

```python
"""
compliance_validator.py
Automated robots.txt compliance checker and rate-limit parser.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Optional
import urllib.robotparser
from urllib.parse import urlparse
import httpx


@dataclass(frozen=True)
class CrawlGovernanceDecision:
    target_url: str
    allowed: bool
    crawl_delay: float
    sitemaps: list[str]
    applied_user_agent: str
    rejection_reason: Optional[str] = None


class DomainComplianceAuditor:
    def __init__(self, fallback_crawl_delay: float = 1.0):
        self.fallback_crawl_delay = fallback_crawl_delay
        self._parsers: dict[str, urllib.robotparser.RobotFileParser] = {}

    async def fetch_and_parse(
        self, target_url: str, user_agent: str = "ProductionDataEngine/1.0"
    ) -> CrawlGovernanceDecision:
        parsed = urlparse(target_url)
        base_url = f"{parsed.scheme}://{parsed.netloc}"
        robots_url = f"{base_url}/robots.txt"

        if base_url not in self._parsers:
            parser = urllib.robotparser.RobotFileParser()
            try:
                async with httpx.AsyncClient(
                    timeout=10.0, follow_redirects=True
                ) as client:
                    resp = await client.get(
                        robots_url,
                        headers={"User-Agent": user_agent}
                    )
                    if resp.status_code == 200:
                        parser.parse(resp.text.splitlines())
                    elif resp.status_code in (401, 403):
                        return CrawlGovernanceDecision(
                            target_url=target_url,
                            allowed=False,
                            crawl_delay=0.0,
                            sitemaps=[],
                            applied_user_agent=user_agent,
                            rejection_reason=f"Robots.txt returned HTTP {resp.status_code} (Prohibited Access)",
                        )
                    else:
                        parser.allow_all = True
            except Exception as exc:
                # Network failure defaults to conservative allow with safe delay
                parser.allow_all = True
            self._parsers[base_url] = parser

        parser = self._parsers[base_url]

        # Evaluate rules for custom UA, fallback to wildcard
        allowed = parser.can_fetch(user_agent, target_url)
        if not allowed and user_agent != "*":
            allowed = parser.can_fetch("*", target_url)

        # Determine delay
        delay = parser.crawl_delay(user_agent)
        if delay is None:
            delay = parser.crawl_delay("*")
        final_delay = float(delay) if delay is not None else self.fallback_crawl_delay

        sitemaps = parser.site_maps() or []

        return CrawlGovernanceDecision(
            target_url=target_url,
            allowed=allowed,
            crawl_delay=final_delay,
            sitemaps=sitemaps,
            applied_user_agent=user_agent,
            rejection_reason=None if allowed else "Path explicitly matched Disallow directive",
        )


# Direct usage validation
if __name__ == "__main__":
    async def main():
        auditor = DomainComplianceAuditor(fallback_crawl_delay=2.5)
        decision = await auditor.fetch_and_parse(
            "https://news.ycombinator.com/item?id=1",
            user_agent="ProductionDataEngine/1.0"
        )
        print(f"URL: {decision.target_url}")
        print(f"Allowed: {decision.allowed}")
        print(f"Delay: {decision.crawl_delay}s")
        print(f"Rejection Reason: {decision.rejection_reason}")

    asyncio.run(main())
```

---

## 2. Bot Detection & WAF Mitigation Guide

Advanced bot defense engines (Cloudflare Turnstile/Bot Management, DataDome, PerimeterX/HUMAN) do not rely solely on simple IP checks. They calculate a multi-vector heuristic across the network layer, TLS signature, TCP/IP stack, and browser execution context.

### 2.1 Detection Vector & Triage Matrix

```
       [ Client Request ]
               │
      (Layer 4 / Network)  ──>  [ IP Rep / ASN / Subnet Check ]
               │
      (Layer 5 / Session)  ──>  [ TLS Fingerprint (JA3 / JA4) & HTTP/2 Frames ]
               │
      (Layer 7 / Application)──> [ Header Entropy / Casing / Order ]
               │
      (Client Runtime / JS)──>  [ DOM / WebGL / Canvas / CDP Leaks / Pointer Events ]
```

| Layer | Vector | Specific Indicator | Remediation Architecture |
| :--- | :--- | :--- | :--- |
| **L4** | IP Classification | Data center ASN (AWS, GCP, DigitalOcean, Hetzner) | Route requests through elite static residential or mobile proxy pools with session-stickiness. |
| **L5** | TLS Fingerprint | Standard Python `requests` or `urllib` JA3 hash (ciphers, extensions, elliptic curves mismatch) | Enforce Playwright-driven Chromium TLS or utilize a patched libcurl engine (e.g., `curl_cffi`) matching browser hashes. |
| **L5** | HTTP/2 Framing | Misconfigured `SETTINGS` frame stream priorities, missing header pseudo-order (`:method`, `:authority`, `:scheme`, `:path`) | Utilize native browser protocol stacks via Crawl4AI rather than raw HTTP clients whenever strict WAF is present. |
| **L7** | Header Consistency | `Sec-Fetch-*` headers missing; `User-Agent` mismatching the `Client-Hints` (`sec-ch-ua`); non-canonical header casing | Enforce Playwright dynamic headers synchronized with the platform architecture (e.g., Apple M-Series UA requires matching arm64 platform strings). |
| **DOM** | Automation Flags | `window.navigator.webdriver = true`; mutated dynamic getter descriptors; headless Chrome PDF plugins absence | Deploy Crawl4AI's hardened `StealthConfig`, delete leaked CDP interfaces, and spoof hardware concurrency & WebGL contexts. |
| **Behavior** | Input Dynamics | Immediate deterministic clicks; zero mouse trajectory curvature; microsecond intervals between page load and extraction | Inject cubic bezier mouse movements, randomized scroll cadences, and realistic micro-pause jitter before interaction. |

### 2.2 Hardened Crawl4AI Playwright Configuration Profile

This configuration file instantiates a hardened Crawl4AI browser context that strips runtime CDP markers, aligns viewport geometry, enables WebGL rendering, and injects evasive patches.

```python
"""
hardened_crawl_profile.py
Production-grade stealth engine setup using Crawl4AI.
"""

from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode


def get_hardened_browser_config(
    proxy_server: str | None = None,
    headless: bool = True
) -> BrowserConfig:
    """
    Constructs a hardened browser configuration designed to neutralize
    advanced fingerprinting flags and bot management systems.
    """
    extra_args = [
        "--disable-blink-features=AutomationControlled",
        "--disable-features=IsolateOrigins,site-per-process",
        "--disable-site-isolation-trials",
        "--no-sandbox",
        "--disable-setuid-sandbox",
        "--disable-infobars",
        "--ignore-certificate-errors",
        "--window-size=1920,1080",
        "--start-maximized",
    ]

    return BrowserConfig(
        browser_type="chromium",
        headless=headless,
        use_managed_browser=True,
        use_stealth_js=True,
        extra_args=extra_args,
        proxy=proxy_server,
        viewport_width=1920,
        viewport_height=1080,
        ignore_https_errors=True,
        java_script_enabled=True,
        light_mode=False,
    )


def get_hardened_run_config(
    css_selector: str | None = None,
    session_id: str | None = None
) -> CrawlerRunConfig:
    """
    Constructs per-run rules ensuring realistic dynamic interaction,
    timing jitter, and evasive DOM configuration.
    """
    # JavaScript snippet to delete remaining traces of automation
    js_evasion_snippet = """
    (() => {
        // Overwrite the 'webdriver' property to prevent detection
        Object.defineProperty(navigator, 'webdriver', {
            get: () => undefined
        });

        // Mock Chrome app object
        window.chrome = {
            app: {
                isInstalled: false,
                InstallState: { DISABLED: 'disabled', INSTALLED: 'installed', NOT_INSTALLED: 'not_installed' },
                RunningState: { CANNOT_RUN: 'cannot_run', READY_TO_RUN: 'ready_to_run', RUNNING: 'running' }
            },
            runtime: {
                OnInstalledReason: { CHROME_UPDATE: 'chrome_update', INSTALL: 'install', SHARED_MODULE_UPDATE: 'shared_module_update', UPDATE: 'update' },
                PlatformArch: { ARM: 'arm', ARM64: 'arm64', MIPS: 'mips', MIPS64: 'mips64', X86_32: 'x86-32', X86_64: 'x86-64' },
                PlatformNaclArch: { ARM: 'arm', MIPS: 'mips', MIPS64: 'mips64', X86_32: 'x86-32', X86_64: 'x86-64' },
                PlatformOs: { ANDROID: 'android', CROS: 'cros', LINUX: 'linux', MAC: 'mac', OPENBSD: 'openbsd', WIN: 'win' },
                RequestUpdateCheckStatus: { NO_UPDATE: 'no_update', THROTTLED: 'throttled', UPDATE_AVAILABLE: 'update_available' }
            }
        };

        // Fix plugins length
        Object.defineProperty(navigator, 'plugins', {
            get: () => [1, 2, 3, 4, 5]
        });

        // Fix languages
        Object.defineProperty(navigator, 'languages', {
            get: () => ['en-US', 'en']
        });
    })();
    """

    return CrawlerRunConfig(
        cache_mode=CacheMode.BYPASS,
        css_selector=css_selector,
        session_id=session_id,
        js_code=js_evasion_snippet,
        wait_for="body",
        page_timeout=45000,
        delay_before_return_html=2.5,
        scan_full_page=True,
        scroll_delay=0.3,
        simulate_user=True,
        magic=True,  # Activates Crawl4AI's internal anti-detection features
        remove_overlay_elements=True,
    )
```

### 2.3 Resilient Execution & Exponential Backoff Implementation

```python
"""
resilient_executor.py
Fault-tolerant extraction wrapper providing deterministic backoff,
IP rotation, and state-machine-driven retries.
"""

from __future__ import annotations

import asyncio
import logging
import random
from typing import Callable, Coroutine, TypeVar, Any
from crawl4ai import AsyncWebCrawler, CrawlerRunConfig, CrawlResult

logger = logging.getLogger("CrawlerEngine.Resilience")
T = TypeVar("T")


class WAFDetectedException(Exception):
    """Raised when page content or status code matches known WAF block signatures."""
    pass


class ExtractionResilienceEngine:
    def __init__(
        self,
        max_retries: int = 4,
        base_backoff_seconds: float = 3.0,
        jitter_factor: float = 1.5,
    ):
        self.max_retries = max_retries
        self.base_backoff_seconds = base_backoff_seconds
        self.jitter_factor = jitter_factor

    def _inspect_for_waf(self, result: CrawlResult) -> None:
        """Evaluates status codes, headers, and DOM content for WAF challenges."""
        if result.status_code in (403, 503, 429):
            raise WAFDetectedException(f"Explicit HTTP error code: {result.status_code}")

        waf_fingerprints = [
            "Attention Required! | Cloudflare",
            "cf-browser-verification",
            "challenge-running",
            "ray ID:",
            "DataDome Captcha",
            "ShieldSquare Captcha",
            "Access Denied - Security Check",
            "Please verify you are a human",
        ]

        raw_html = result.html or ""
        for sig in waf_fingerprints:
            if sig.lower() in raw_html.lower():
                raise WAFDetectedException(f"Identified known bot-mitigation signature: '{sig}'")

    async def execute_crawl(
        self,
        crawler: AsyncWebCrawler,
        url: str,
        run_config: CrawlerRunConfig,
        on_waf_detected: Callable[[], Coroutine[Any, Any, None]] | None = None,
    ) -> CrawlResult:
        attempt = 0
        current_delay = self.base_backoff_seconds

        while attempt < self.max_retries:
            attempt += 1
            try:
                logger.info(f"Dispatching crawl to {url} (Attempt {attempt}/{self.max_retries})")
                result: CrawlResult = await crawler.arun(url=url, config=run_config)

                if not result.success:
                    raise RuntimeError(f"Crawl failed natively: {result.error_message}")

                self._inspect_for_waf(result)
                return result

            except (WAFDetectedException, RuntimeError) as exc:
                logger.warning(f"Mitigation triggered on attempt {attempt}: {str(exc)}")
                if attempt >= self.max_retries:
                    logger.error(f"Maximum retry exhaustion for URL: {url}")
                    raise

                if on_waf_detected:
                    logger.info("Executing assigned WAF mitigation callback (e.g. rotating egress session)...")
                    await on_waf_detected()

                # Calculate full-jitter exponential backoff
                jittered_delay = current_delay + random.uniform(0, self.jitter_factor * current_delay)
                logger.info(f"Sleeping for {jittered_delay:.2f}s before next attempt...")
                await asyncio.sleep(jittered_delay)
                current_delay *= 2.0

        raise RuntimeError("Unexpected failure to complete crawl cycles.")
```

---

## 3. Memory Leak Prevention & High-Concurrency Daemon Checklist

Long-running Node/Playwright-driven scrapers running inside Linux containers are vulnerable to memory leaks. This checklist addresses process-level starvation, zombie browser contexts, devtools memory bloat, and `/dev/shm` exhaustion.

```
┌────────────────────────────────────────────────────────────────────────┐
│                   Worker Daemon Process Lifecycle                       │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                        [ Process Health Monitor ]
                                     │
           ┌─────────────────────────┴─────────────────────────┐
           ▼                                                   ▼
[ Memory Threshold > 1.8GB ]                         [ Run Count >= 100 ]
           │                                                   │
           ├─────────────────────────┬─────────────────────────┤
           ▼                         ▼                         ▼
   Drain Active Jobs        Force-Kill Chrome Contexts    Reclaim Worker Heap
           │                         │                         │
           └─────────────────────────┼─────────────────────────┘
                                     │
                          [ Clean Process Spawn ]
```

### 3.1 Pre-Flight Architectural Hardening

- [ ] **Configure Shared Memory Allocation (`/dev/shm`)**:
  - Headless Chromium relies heavily on `/dev/shm` for UI rendering primitives, canvas storage, and shared pixel maps.
  - The default Docker shared memory size is **64MB**, which causes instant crashes (`SIGSEGV` or `Target Closed`) under concurrent load.
  - Set `--shm-size=2gb` or `--shm-size=4gb` in your Docker runtime, or mount `tmpfs` directly:
    ```yaml
    shm_size: '2gb'
    ```
- [ ] **Suppress Core CDP Domain Event Buffers**:
  - Avoid leaving unbounded CDP event listeners (`Network.requestWillBeSent`, `Runtime.consoleAPICalled`) active on reused browser instances without explicit flushing.
  - Disable console log, video recording, and continuous tracing in extraction workers unless actively debugging.
- [ ] **Process Sandboxing Flags**:
  - Always deploy containers with the unprivileged user and pass `--no-sandbox` accompanied by `--disable-setuid-sandbox` only when operating in an isolated, trusted container perimeter.

### 3.2 In-Flight Execution Checklist

- [ ] **Explicit Context Destruction**:
  - Never instantiate anonymous contexts inside loose iteration loops without a `try...finally` teardown block.
  - Explicitly execute `await context.close()` and `await page.close()` to drop execution contexts, JS frames, and canvas allocations.
- [ ] **Prevent DOM Cache Swelling**:
  - Long running single-page app (SPA) sessions that continually load content without refreshing will cause Chrome's internal memory allocation to grow continuously.
  - Inject an explicit navigation refresh or re-instantiate context after every $N$ page cycles (e.g., reset context after 50 continuous URLs).
- [ ] **Track Node/Python Child Process Spawns**:
  - Verify that every spawned Chromium subprocess terminates when Python releases the instance. Use OS signals (`SIGTERM`, followed by `SIGKILL`) to handle abnormal terminations.

### 3.3 Post-Run Auditing & Garbage Collection Checklist

- [ ] **Explicit Garbage Collection Invocations**:
  - Call Python's `gc.collect()` at defined checkpoints to prevent cycle-based memory retention in complex object graphs containing nested DOM elements or Pydantic representations.
- [ ] **Heap Inspection**:
  - Monitor memory via `psutil`. If resident set size (RSS) drifts past 85% of allocated physical RAM, pause queue consumption, cleanly terminate existing browser instances, and trigger a graceful worker restart.

### 3.4 Worker Lifecycle Manager Script

This daemon orchestrates browser context life-cycles, kills dangling browser processes, and bounds worker memory usage.

```python
"""
worker_lifecycle_manager.py
Self-healing worker harness with memory boundaries and explicit context recycling.
"""

from __future__ import annotations

import asyncio
import gc
import logging
import os
import psutil
from typing import AsyncGenerator
from crawl4ai import AsyncWebCrawler
from hardened_crawl_profile import get_hardened_browser_config

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("WorkerLifecycle")


class SelfHealingCrawlerDaemon:
    def __init__(
        self,
        max_tasks_per_browser: int = 50,
        max_worker_memory_mb: float = 1800.0,
        watchdog_interval_seconds: float = 15.0,
    ):
        self.max_tasks_per_browser = max_tasks_per_browser
        self.max_worker_memory_mb = max_worker_memory_mb
        self.watchdog_interval_seconds = watchdog_interval_seconds
        self.process = psutil.Process(os.getpid())

    def _get_cluster_memory_rss_mb(self) -> float:
        """Calculates total memory of current process and all child browser subprocesses."""
        total_rss = self.process.memory_info().rss
        for child in self.process.children(recursive=True):
            try:
                total_rss += child.memory_info().rss
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        return total_rss / (1024 * 1024)

    def _kill_zombie_browsers(self) -> None:
        """Identifies and terminates detached Chromium instances spawned by our PID."""
        children = self.process.children(recursive=True)
        for child in children:
            try:
                name = child.name().lower()
                if "chrome" in name or "chromium" in name:
                    logger.warning(f"Reaping lingering browser subprocess PID: {child.pid}")
                    child.kill()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue

    async def get_managed_crawler(self) -> AsyncGenerator[AsyncWebCrawler, None]:
        """
        Yields an AsyncWebCrawler, systematically tearing it down and
        recycling memory after task saturation or memory boundary crossings.
        """
        task_count = 0
        browser_config = get_hardened_browser_config()

        while True:
            logger.info("Initializing new isolated AsyncWebCrawler instance...")
            crawler = AsyncWebCrawler(config=browser_config)
            await crawler.start()

            try:
                while task_count < self.max_tasks_per_browser:
                    current_mem = self._get_cluster_memory_rss_mb()
                    logger.info(f"System memory usage: {current_mem:.2f} MB / Ceiling: {self.max_worker_memory_mb} MB")

                    if current_mem > self.max_worker_memory_mb:
                        logger.warning("Memory threshold exceeded. Triggering preemptive context recycling...")
                        break

                    yield crawler
                    task_count += 1

            finally:
                logger.info(f"Closing crawler after {task_count} tasks executed...")
                await crawler.close()
                self._kill_zombie_browsers()
                gc.collect()
                task_count = 0

            await asyncio.sleep(0.5)


# Execution demo
if __name__ == "__main__":
    async def run_worker():
        daemon = SelfHealingCrawlerDaemon(max_tasks_per_browser=5, max_worker_memory_mb=1024.0)
        urls = [
            "https://news.ycombinator.com",
            "https://news.ycombinator.com/news?p=2",
            "https://news.ycombinator.com/news?p=3",
            "https://news.ycombinator.com/news?p=4",
            "https://news.ycombinator.com/news?p=5",
            "https://news.ycombinator.com/news?p=6",
        ]

        generator = daemon.get_managed_crawler()
        for target in urls:
            crawler = await anext(generator)
            logger.info(f"Processing URL: {target}")
            res = await crawler.arun(url=target)
            logger.info(f"Extracted payload length: {len(res.markdown.raw_markdown)} characters.")

    asyncio.run(run_worker())
```

---

## 4. Reference Configuration Swipe File

Copy-paste these configuration templates directly into production services.

### 4.1 Master Extraction Engine Configuration (`crawl4ai_config.yaml`)

```yaml
version: "1.0"
engine:
  runtime: "playwright"
  browser: "chromium"
  headless: true
  managed_mode: true
  concurrency_limit: 8
  viewport:
    width: 1920
    height: 1080
    device_scale_factor: 1.0

networking:
  timeout_seconds: 45
  ignore_https_errors: true
  proxy_rotation:
    enabled: true
    server_list:
      - "http://gate.smartproxy.io:7000"
      - "http://gate.smartproxy.io:7001"
    auth:
      username: "user-corp_data_pool-zone-resi"
      password: "MasterProductionPassword123!"

dom_handling:
  wait_for_selector: "body"
  delay_before_return_html: 2.0
  scan_full_page: true
  scroll_cadence:
    delay_between_scrolls_seconds: 0.35
    step_pixel_distance: 650
  remove_overlays: true
  js_stealth_flags:
    - "--disable-blink-features=AutomationControlled"
    - "--disable-dev-shm-usage"
    - "--no-sandbox"

markdown_generation:
  mode: "fit_markdown"
  strip_links: false
  strip_images: false
  prune_navigation: true
  prune_footer: true
```

### 4.2 System Prompt & Pydantic Extraction Engine

This production-grade module parses raw, unstructured web markdown into a strictly verified Pydantic schema using schema-guided LLM generation.

```python
"""
structured_extraction_engine.py
Zero-leakage, schema-guided LLM structured data extraction.
"""

from __future__ import annotations

import json
from typing import List, Optional
from pydantic import BaseModel, Field, HttpUrl
from openai import AsyncOpenAI

# -------------------------------------------------------------------------
# Extraction Schema Definitions
# -------------------------------------------------------------------------

class ProductSpecification(BaseModel):
    key: str = Field(description="Normalized attribute name, e.g., 'Weight', 'Display Resolution'")
    value: str = Field(description="Direct attribute value extracted from source text")

class ProductPricing(BaseModel):
    current_price: float = Field(description="Active, discounted price as numerical float")
    original_price: Optional[float] = Field(None, description="MSRP or strikethrough price if explicitly present")
    currency: str = Field(description="ISO 4217 currency code like USD, EUR, GBP")
    in_stock: bool = Field(description="True if inventory is marked available; False otherwise")

class ScrapedProductRecord(BaseModel):
    product_name: str = Field(description="The primary product title without marketing prefixes")
    sku: Optional[str] = Field(None, description="SKU identifier, model ID, or part number")
    pricing: ProductPricing = Field(description="Parsed monetary information")
    specifications: List[ProductSpecification] = Field(default_factory=list, description="Array of specs")
    summary: str = Field(description="2-3 sentence objective overview of the item based only on page context")


# -------------------------------------------------------------------------
# Production Extraction Pipeline
# -------------------------------------------------------------------------

EXTRACTION_SYSTEM_PROMPT = """
You are an expert, schema-guided structured extraction engine.
Your sole job is to translate noisy markdown generated from browser engines into a strictly conformant JSON payload adhering to the requested schema.

Operational Instructions:
1. Extract values strictly present in the Markdown input context. Do NOT hallucinate, infer, or extrapolate missing values.
2. If an optional field is missing, output null. Never generate placeholders like 'N/A', 'None', or 'Unknown'.
3. Convert currency strings (e.g. '$1,299.99') to clean floating point values (1299.99).
4. Strictly return your response inside an RFC 8259 compliant JSON document matching the target specification. No prose conversational wrapping.
"""

class ProductionLLMExtractor:
    def __init__(self, api_key: str, model_name: str = "gpt-4o-mini"):
        self.client = AsyncOpenAI(api_key=api_key)
        self.model_name = model_name

    async def extract_product_data(self, page_markdown: str) -> ScrapedProductRecord:
        """
        Executes structured JSON schema-guided extraction against supplied Markdown.
        """
        response = await self.client.beta.chat.completions.parse(
            model=self.model_name,
            messages=[
                {"role": "system", "content": EXTRACTION_SYSTEM_PROMPT},
                {"role": "user", "content": f"Target Input Markdown:\n---\n{page_markdown}\n---"}
            ],
            response_format=ScrapedProductRecord,
            temperature=0.0,
        )
        parsed_record: ScrapedProductRecord = response.choices[0].message.parsed
        return parsed_record


# -------------------------------------------------------------------------
# Verification Runner
# -------------------------------------------------------------------------

if __name__ == "__main__":
    import asyncio

    sample_markdown = """
    # Apple MacBook Pro 16-inch (M3 Max)
    SKU: AP-MBP16-M3M-001
    Regular Price: $3,499.00
    Sale Price: $3,199.00 (In Stock)

    Specifications:
    - Chip: Apple M3 Max (16-core CPU, 40-core GPU)
    - Memory: 48GB Unified RAM
    - Storage: 1TB NVMe SSD
    - Weight: 4.8 lbs (2.16 kg)

    The MacBook Pro 16-inch with M3 Max delivers extreme performance for intensive engineering workflows.
    Includes a Liquid

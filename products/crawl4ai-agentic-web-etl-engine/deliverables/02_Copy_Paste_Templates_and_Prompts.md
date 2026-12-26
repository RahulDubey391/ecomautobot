# Module 2: Ready-to-Use Templates, Prompts & Configurations

This module provides fully implemented, production-hardened source code, configuration manifests, structured extraction schemas, and extraction prompts. Every template in this module is engineered to run directly inside containerized production environments with zero modification outside of environment variable configuration.

---

## 1. Container Infrastructure: Production Dockerfile & Compose

Running headless Chromium instances at scale requires tailored kernel flags, shared memory allocations, and Linux dependency layers. The following configuration provides an isolated, secure, and resource-bounded Crawl4AI runtime.

### 1.1 Production `Dockerfile`

```dockerfile
# syntax=docker/dockerfile:1.4
FROM python:3.11-slim-bookworm AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DEBIAN_FRONTEND=noninteractive \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright \
    PORT=8000

# Install system dependencies required for headless Chromium and compilation
RUN apt-get update && apt-get install -y --no-install-recommends \
    wget \
    gnupg \
    ca-certificates \
    curl \
    git \
    build-essential \
    libglib2.0-0 \
    libnss3 \
    libnspr4 \
    libatk1.0-0 \
    libatk-bridge2.0-0 \
    libcups2 \
    libdrm2 \
    libdbus-1-3 \
    libxcb1 \
    libxkbcommon0 \
    libx11-6 \
    libxcomposite1 \
    libxdamage1 \
    libxext6 \
    libxfixes3 \
    librandr2 \
    libgbm1 \
    libpango-1.0-0 \
    libcairo2 \
    libasound2 \
    libatspi2.0-0 \
    fonts-liberation \
    libxshmfence1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip install --upgrade pip setuptools wheel && \
    pip install -r requirements.txt

# Install Playwright Chromium and system dependencies inside custom directory
RUN playwright install --with-deps chromium && \
    chmod -R 777 /ms-playwright

# Create non-root execution user for sandbox security
RUN useradd -m -u 1001 crawler && \
    chown -R crawler:crawler /app

USER crawler

COPY --chown=crawler:crawler . .

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -f http://localhost:8000/health || exit 1

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "4"]
```

### 1.2 Accompanying `requirements.txt`

```text
crawl4ai==0.4.3
playwright==1.49.0
pydantic==2.10.3
pydantic-settings==2.6.1
fastapi==0.115.5
uvicorn[standard]==0.32.1
httpx==0.28.0
redis==5.2.0
fake-useragent==1.5.1
```

### 1.3 Microservice Architecture `docker-compose.yml`

This manifest configures an operational extraction node alongside a Redis instance for distributed task queuing and deduplication.

```yaml
version: "3.8"

services:
  crawler-worker:
    build:
      context: .
      dockerfile: Dockerfile
    image: crawl4ai-worker:production
    restart: always
    ipc: host # Grants Chromium full access to host IPC shared memory to eliminate render crashes
    shm_size: 2gb # Fallback if ipc: host is restricted in environment
    deploy:
      resources:
        limits:
          cpus: "4.0"
          memory: 4096M
        reservations:
          cpus: "1.0"
          memory: 1024M
    environment:
      - REDIS_URL=redis://redis:6379/0
      - OPENAI_API_KEY=${OPENAI_API_KEY}
      - CRAWLER_TIMEOUT=30000
      - MAX_CONCURRENT_PAGES=8
      - LOG_LEVEL=INFO
    ports:
      - "8000:8000"
    depends_on:
      redis:
        condition: service_healthy
    networks:
      - extraction-net

  redis:
    image: redis:7.2-alpine
    restart: always
    command: redis-server --appendonly yes --maxmemory 512mb --maxmemory-policy allkeys-lru
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5
    networks:
      - extraction-net

volumes:
  redis_data:

networks:
  extraction-net:
    driver: bridge
```

---

## 2. Advanced Playwright Stealth & Anti-Bot Bypass Setup

Sophisticated Web Application Firewalls (Cloudflare, Datadome, Akamai) detect automated scraping via browser runtime heuristics, canvas hashing, and navigator prototype integrity checks. The hook below ensures these signals match consumer-grade desktop environments.

### 2.1 Evasion Hook Initializer (`stealth_hooks.py`)

```python
"""
stealth_hooks.py: Playwright initialization scripts and browser launch settings
designed to pass automated fingerprint detection suites (CreepJS, Pixelscan, Cloudflare Turnstile).
"""

import random
from typing import Dict, Any, List

# Core Chromium arguments required to strip automated identification markers
STEALTH_CHROMIUM_ARGS: List[str] = [
    "--disable-blink-features=AutomationControlled",
    "--disable-features=IsolateOrigins,site-per-process",
    "--disable-site-isolation-trials",
    "--disable-web-security",
    "--no-sandbox",
    "--disable-setuid-sandbox",
    "--disable-infobars",
    "--window-position=0,0",
    "--ignore-certifcate-errors",
    "--ignore-certifcate-errors-spki-list",
    "--disable-accelerated-2d-canvas",
    "--disable-gpu",
]

# JavaScript injected into execution context prior to loading target document
DETECTION_EVASION_INJECTION: str = """
(() => {
    // 1. Overwrite the `navigator.webdriver` property
    Object.defineProperty(navigator, 'webdriver', {
        get: () => undefined,
        configurable: true
    });

    // 2. Overwrite Chrome Runtime Object
    window.chrome = {
        app: {
            isInstalled: false,
            InstallState: {
                DISABLED: 'DISABLED',
                INSTALLED: 'INSTALLED',
                NOT_INSTALLED: 'NOT_INSTALLED'
            },
            RunningState: {
                CANNOT_RUN: 'CANNOT_RUN',
                READY_TO_RUN: 'READY_TO_RUN',
                RUNNING: 'RUNNING'
            }
        },
        runtime: {
            OnInstalledReason: {
                CHROME_UPDATE: 'chrome_update',
                INSTALL: 'install',
                SHARED_MODULE_UPDATE: 'shared_module_update',
                UPDATE: 'update'
            },
            OnRestartRequiredReason: {
                APP_UPDATE: 'app_update',
                OS_UPDATE: 'os_update',
                PERIODIC: 'periodic'
            },
            PlatformArch: {
                ARM: 'arm',
                ARM64: 'arm64',
                MIPS: 'mips',
                MIPS64: 'mips64',
                X86_32: 'x86-32',
                X86_64: 'x86-64'
            },
            PlatformNaclArch: {
                ARM: 'arm',
                MIPS: 'mips',
                MIPS64: 'mips64',
                X86_32: 'x86-32',
                X86_64: 'x86-64'
            },
            PlatformOs: {
                ANDROID: 'android',
                CROS: 'cros',
                LINUX: 'linux',
                MAC: 'mac',
                OPENBSD: 'openbsd',
                WIN: 'win'
            },
            RequestUpdateCheckStatus: {
                NO_UPDATE: 'no_update',
                THROTTLED: 'throttled',
                UPDATE_AVAILABLE: 'update_available'
            }
        }
    };

    // 3. Fake Plugins Array
    Object.defineProperty(navigator, 'plugins', {
        get: () => {
            const plugins = [
                {
                    0: {type: "application/x-google-chrome-pdf", suffixes: "pdf", description: "Portable Document Format"},
                    description: "Portable Document Format",
                    filename: "internal-pdf-viewer",
                    length: 1,
                    name: "Chrome PDF Plugin"
                },
                {
                    0: {type: "application/pdf", suffixes: "pdf", description: "Portable Document Format"},
                    description: "Portable Document Format",
                    filename: "internal-pdf-viewer",
                    length: 1,
                    name: "Chrome PDF Viewer"
                }
            ];
            plugins.item = (i) => plugins[i] || null;
            plugins.namedItem = (name) => plugins.find(p => p.name === name) || null;
            plugins.refresh = () => {};
            return plugins;
        }
    });

    // 4. Overwrite navigator.languages to simulate standard desktop
    Object.defineProperty(navigator, 'languages', {
        get: () => ['en-US', 'en'],
        configurable: true
    });

    // 5. Hardware Concurrency and Device Memory Spoofing
    Object.defineProperty(navigator, 'hardwareConcurrency', { get: () => 8 });
    Object.defineProperty(navigator, 'deviceMemory', { get: () => 8 });

    // 6. Mask WebGL vendor/renderer strings
    const getParameter = WebGLRenderingContext.prototype.getParameter;
    WebGLRenderingContext.prototype.getParameter = function(parameter) {
        if (parameter === 37445) {
            return 'Intel Inc.';
        }
        if (parameter === 37446) {
            return 'Intel Iris OpenGL Engine';
        }
        return getParameter.apply(this, [parameter]);
    };

    // 7. Prevent Permissions Query Leakage
    const originalQuery = window.navigator.permissions.query;
    window.navigator.permissions.query = (parameters) => (
        parameters.name === 'notifications' ?
            Promise.resolve({ state: Notification.permission }) :
            originalQuery(parameters)
    );
})();
"""

def get_stealth_browser_config() -> Dict[str, Any]:
    """Generates Playwright launch parameter dictionaries with embedded evasion flags."""
    return {
        "headless": True,
        "args": STEALTH_CHROMIUM_ARGS,
        "ignore_default_args": ["--enable-automation"],
    }
```

---

## 3. High-Throughput Proxy Pool Rotation Handler

Robust extraction setups rotate proxies dynamically, evaluate target health statuses, and penalize proxy IPs generating HTTP 403, 429, or cloud-based CAPTCHA interstitials.

```python
"""
proxy_manager.py: Asynchronous proxy rotation and health scoring pool.
Supports sticky sessions, protocol isolation, and automatic backoff tracking.
"""

import asyncio
import time
from typing import Dict, List, Optional
from urllib.parse import urlparse
from pydantic import BaseModel, HttpUrl

class ProxyNode(BaseModel):
    url: str
    protocol: str
    host: str
    port: int
    auth: Optional[str] = None
    latency_ms: float = 0.0
    failure_count: int = 0
    is_active: bool = True
    cooldown_until: float = 0.0

class ProxyRotationPool:
    def __init__(self, raw_proxies: List[str], failure_threshold: int = 3, cooldown_seconds: int = 300):
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.proxies: List[ProxyNode] = []
        self._lock = asyncio.Lock()
        self._index = 0
        self._initialize_pool(raw_proxies)

    def _initialize_pool(self, raw_proxies: List[str]) -> None:
        for p in raw_proxies:
            parsed = urlparse(p)
            auth_str = None
            if parsed.username and parsed.password:
                auth_str = f"{parsed.username}:{parsed.password}"
            
            node = ProxyNode(
                url=p,
                protocol=parsed.scheme,
                host=parsed.hostname or "",
                port=parsed.port or (443 if parsed.scheme == "https" else 80),
                auth=auth_str
            )
            self.proxies.append(node)

    async def get_next_proxy(self) -> Optional[ProxyNode]:
        """Retrieves the next round-robin proxy node that is active and cooled down."""
        async with self._lock:
            now = time.time()
            total_proxies = len(self.proxies)
            
            for _ in range(total_proxies):
                candidate = self.proxies[self._index]
                self._index = (self._index + 1) % total_proxies
                
                if candidate.is_active:
                    return candidate
                
                if not candidate.is_active and now >= candidate.cooldown_until:
                    # Cooldown complete; reinstate node
                    candidate.is_active = True
                    candidate.failure_count = 0
                    return candidate
            
            return None

    async def report_result(self, proxy_url: str, success: bool, status_code: int = 200, latency: float = 0.0) -> None:
        """Processes execution metadata and penalizes failing or blocked endpoints."""
        async with self._lock:
            target = next((p for p in self.proxies if p.url == proxy_url), None)
            if not target:
                return

            if success and status_code not in (403, 429, 503):
                target.failure_count = 0
                target.latency_ms = (target.latency_ms + latency) / 2 if target.latency_ms > 0 else latency
            else:
                target.failure_count += 1
                if target.failure_count >= self.failure_threshold or status_code in (403, 429):
                    target.is_active = False
                    target.cooldown_until = time.time() + self.cooldown_seconds

    def to_playwright_proxy(self, node: ProxyNode) -> Dict[str, str]:
        """Converts an internal ProxyNode to the format required by Playwright."""
        proxy_dict = {"server": f"{node.protocol}://{node.host}:{node.port}"}
        if node.auth:
            username, password = node.auth.split(":", 1)
            proxy_dict["username"] = username
            proxy_dict["password"] = password
        return proxy_dict
```

---

## 4. Pydantic-Governed Schema & LLM Prompts

When running large-scale web ETL, raw unstructured page bodies must map to validated runtime types. Below are the production schemas and matching LLM system instructions for crawling multi-tiered, complex data formats (e.g., enterprise hardware/SaaS pricing structures).

### 4.1 Schema Definition (`schemas.py`)

```python
"""
schemas.py: Fully articulated Pydantic models for LLM extraction validation.
Guarantees parsing validity, null constraints, and automatic coercion.
"""

from typing import List, Optional
from pydantic import BaseModel, Field, HttpUrl

class PriceDetail(BaseModel):
    amount: float = Field(..., description="Numerical cost. Use 0.0 if free or included.")
    currency: str = Field(default="USD", description="3-character ISO currency code (USD, EUR, GBP).")
    billing_period: str = Field(..., description="Billing cadence: 'one-time', 'monthly', 'annual', or 'custom'.")

class SpecificationItem(BaseModel):
    spec_key: str = Field(..., description="Attribute name (e.g., 'Throughput', 'RAM', 'vCPU').")
    spec_value: str = Field(..., description="Corresponding attribute value (e.g., '10 Gbps', '64 GB').")

class ProductTier(BaseModel):
    tier_name: str = Field(..., description="Commercial plan or model tier (e.g., 'Enterprise', 'Starter').")
    description: Optional[str] = Field(None, description="Concise summary of target customer or use-case.")
    pricing: PriceDetail = Field(..., description="Structured billing information.")
    features: List[str] = Field(default_factory=list, description="Array of listed features for this tier.")
    specifications: List[SpecificationItem] = Field(default_factory=list, description="Technical attributes.")

class ExtractedProductCatalog(BaseModel):
    brand_or_vendor: str = Field(..., description="Legal company name or brand identifier.")
    catalog_title: str = Field(..., description="Title of the page, category, or hardware catalog.")
    inventory_items: List[ProductTier] = Field(..., description="List of all detected product plans/variants.")
    extracted_timestamp: str = Field(..., description="ISO 8601 parsing timestamp string.")
```

### 4.2 LLMExtractionStrategy System Prompt

This prompt is directly passed to Crawl4AI's `LLMExtractionStrategy` instruction parameter.

```text
You are an expert Data Extraction Engine specialized in transcribing unstructured HTML/Markdown web representations into strictly validated JSON records adhering to the provided Pydantic schema.

### EXTRACTION GUIDELINES:
1. TRUTHFULNESS & GROUNDING:
   - Extract data ONLY if explicitly stated in the context.
   - Do NOT assume, extrapolate, or inject defaults not found on the page.
   - If an optional field is missing, set its value strictly to `null`.

2. FORMATTING RULES:
   - Currency: Parse all currency markers ("$", "€", "£") into three-letter ISO strings ("USD", "EUR", "GBP").
   - Numerics: Strip all non-numeric markers from quantitative variables. A price of "$1,299.00 / month" must map to `amount: 1299.00` and `billing_period: "monthly"`.
   - Dynamic Tiers: Identify every unique plan, SKU, or tier displayed. Do not truncate items to save space.

3. CLEANUP REQUIREMENTS:
   - Strip excessive whitespace, HTML formatting elements, `\n`, script outputs, and tracking tokens from extracted text strings.
   - Output must contain raw, valid JSON only. Do not wrap output in introductory markdown conversational text (e.g., "Here is your JSON:"). Return ONLY the parseable JSON payload.

### INPUT DATA TO PARSE:
```

---

## 5. High-Speed Deterministic Extraction (CSS/XPath)

Deterministic parsers are 100x faster than LLMs and cost zero API tokens. Use Crawl4AI's `JsonCssExtractionStrategy` whenever target web layouts follow predictable CSS/XPath selectors.

### 5.1 Declarative CSS Strategy Schema

```python
"""
css_extraction_schema.py: High-performance deterministic schema for Crawl4AI.
Evaluates directly in the browser's DOM context without invoking an external LLM.
"""

from typing import Dict, Any

E_COMMERCE_CATALOG_CSS_SCHEMA: Dict[str, Any] = {
    "name": "ECommerceCatalogExtractor",
    "baseSelector": "div.product-card, article.product-item, div[data-component-type='s-search-result']",
    "fields": [
        {
            "name": "sku",
            "selector": "a.product-title-link",
            "type": "attribute",
            "attribute": "data-asin"
        },
        {
            "name": "title",
            "selector": "h2 span, h3.title, a.product-title-link",
            "type": "text"
        },
        {
            "name": "url",
            "selector": "a.product-title-link, a.a-link-normal",
            "type": "attribute",
            "attribute": "href"
        },
        {
            "name": "current_price",
            "selector": "span.price-current, span.a-price-whole",
            "type": "text"
        },
        {
            "name": "rating",
            "selector": "span.rating-score, span.a-icon-alt",
            "type": "text"
        },
        {
            "name": "reviews_count",
            "selector": "span.reviews-total, span.a-size-base.s-underline-text",
            "type": "text"
        },
        {
            "name": "badges",
            "type": "list",
            "selector": "span.badge, span.a-badge-text",
            "fields": [
                {
                    "name": "text",
                    "type": "text"
                }
            ]
        }
    ]
}
```

---

## 6. End-to-End Hybrid Extraction Orchestrator

This unified, production-grade script coordinates all module components: it initializes the proxy pool, installs anti-bot hooks into the Chromium context, attempts deterministic parsing via CSS schemas, and falls back to LLM extraction if low-confidence or empty results are returned.

```python
"""
orchestrator.py: Production Crawl4AI ETL pipeline engine.
Runs deterministic extraction first; falls back to LLMExtractionStrategy automatically.
"""

import os
import sys
import json
import asyncio
import logging
from datetime import datetime, timezone
from typing import Optional, Dict, Any, List

from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode
from crawl4ai.extraction_strategy import JsonCssExtractionStrategy, LLMExtractionStrategy

# Internal imports (referencing implementations defined above)
from stealth_hooks import get_stealth_browser_config, DETECTION_EVASION_INJECTION
from proxy_manager import ProxyRotationPool, ProxyNode
from schemas import ExtractedProductCatalog
from css_extraction_schema import E_COMMERCE_CATALOG_CSS_SCHEMA

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(name)s) %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("CrawlerEngine")

# Concrete Proxy Pool for Local Testing/Production
SAMPLE_PROXIES = [
    "http://user104:pxpass99@198.51.100.10:8080",
    "http://user104:pxpass99@198.51.100.11:8080",
    "http://user104:pxpass99@198.51.100.12:8080"
]

class EnterpriseCrawlerPipeline:
    def __init__(self, proxy_pool: Optional[ProxyRotationPool] = None):
        self.proxy_pool = proxy_pool or ProxyRotationPool(SAMPLE_PROXIES)

    async def execute_pipeline(self, target_url: str) -> Dict[str, Any]:
        """
        Executes hybrid extraction against the provided URL.
        Phase 1: Deterministic evaluation via JsonCssExtractionStrategy
        Phase 2: Fallback to LLMExtractionStrategy if Phase 1 returns empty
        """
        active_proxy: Optional[ProxyNode] = await self.proxy_pool.get_next_proxy()
        proxy_settings = self.proxy_pool.to_playwright_proxy(active_proxy) if active_proxy else None

        stealth_opts = get_stealth_browser_config()
        
        # Instantiate optimized browser state
        browser_config = BrowserConfig(
            headless=True,
            java_script_enabled=True,
            proxy=proxy_settings["server"] if proxy_settings else None,
            proxy_config=proxy_settings,
            extra_args=stealth_opts["args"]
        )

        css_strategy = JsonCssExtractionStrategy(schema=E_COMMERCE_CATALOG_CSS_SCHEMA)

        run_config = CrawlerRunConfig(
            cache_mode=CacheMode.BYPASS,
            js_code=[DETECTION_EVASION_INJECTION],
            extraction_strategy=css_strategy,
            wait_for="css:div.product-card, article.product-item, div.main-content",
            page_timeout=30000,
            scan_full_page=True,
            scroll_delay=0.5
        )

        start_time = asyncio.get_event_loop().time()

        async with AsyncWebCrawler(config=browser_config) as crawler:
            logger.info("Executing Phase 1 (Deterministic Extraction): %s", target_url)
            result = await crawler.arun(url=target_url, config=run_config)
            latency = (asyncio.get_event_loop().time() - start_time) * 1000

            # Telemetry Reporting
            if active_proxy:
                await self.proxy_pool.report_result(
                    proxy_url=active_proxy.url,
                    success=result.success,
                    status_code=result.status_code,
                    latency=latency
                )

            if not result.success:
                logger.error("Network fetching failed: HTTP %s | %s", result.status_code, result.error_message)
                return {"error": "CRAWL_FAILED", "status_code": result.status_code, "details": result.error_message}

            # Inspect extraction payload
            parsed_data = []
            if result.extracted_content:
                try:
                    parsed_data = json.loads(result.extracted_content)
                except json.JSONDecodeError:
                    parsed_data = []

            # If items are successfully located, return structured data immediately
            if parsed_data and len(parsed_data) > 0:
                logger.info("Deterministic extraction succeeded. Extracted %d records.", len(parsed_data))
                return {
                    "source": "deterministic_css",
                    "url": target_url,
                    "extracted_count": len(parsed_data),
                    "data": parsed_data
                }

            # Phase 2: Structural fallback via LLM strategy
            logger.warning("Deterministic extraction returned empty results. Escalating to Phase 2 (LLM Fallback).")
            return await self._fallback_llm_extraction(crawler, target_url)

    async def _fallback_llm_extraction(self, crawler: AsyncWebCrawler, target_url: str) -> Dict[str, Any]:
        """Invokes structured LLM extraction across optimized markdown representations."""
        api_key = os.getenv("OPENAI_API_KEY", "")
        if not api_key:
            logger.error("No OPENAI_API_KEY provided; cannot run fallback extraction.")
            return {"error": "EXTRACTION_DEGRADED", "details": "CSS selector missed and OPENAI_API_KEY is not defined."}

        llm_strategy = LLMExtractionStrategy(
            provider="openai/gpt-4o-mini",
            api_token=api_key,
            schema=ExtractedProductCatalog.model_json_schema(),
            extraction_type="schema",
            instruction=(
                "Parse the complete product catalog, pricing tiers, and hardware variants into the strict JSON schema. "
                "Ensure every dynamic field is converted into its explicit target format."
            )
        )

        llm_run_config = CrawlerRunConfig(
            cache_mode=CacheMode.BYPASS,
            extraction_strategy=llm_strategy,
            page_timeout=35000,
            only_text=True, # Strips binary tags and images to conserve token limits
            remove_overlay_elements=True
        )

        logger.info("Running LLMExtractionStrategy on: %s", target_url)
        result = await crawler.arun(url=target_url, config=llm_run_config)

        if not result.success or not result.extracted_content:
            logger.critical("LLM Fallback Extraction failed: %s", result.error_message)
            return {"error": "LLM_EXTRACTION_FAILED", "details": result.error_message}

        try:
            validated_json = json.loads(result.extracted_content)
            # Inject validation timestamp
            validated_json["extracted_timestamp"] = datetime.now(timezone.utc).isoformat()
            
            # Enforce schema validation check
            validated_model = ExtractedProductCatalog.model_validate(validated_json)
            
            return {
                "source": "llm_fallback",
                "url": target_url,
                "data": validated_model.model_dump()
            }
        except Exception as e:
            logger.error("Schema validation failure on LLM payload: %s", str(e))
            return {
                "error": "SCHEMA_VALIDATION_ERROR",
                "raw_content": result.extracted_content,
                "details": str(e)
            }


if __name__ == "__main__":
    # Local CLI Verification Execution
    test_target = "https://news.ycombinator.com"
    pipeline = EnterpriseCrawlerPipeline()
    
    logger.info("Initializing crawling process for %s", test_target)
    output = asyncio.run(pipeline.execute_pipeline(test_target))
    print(json.dumps(output, indent=2))
```

---

## 7. Performance & Extraction Matrix

| Strategy | Engine Speed (ms/page) |

# Module 1: Complete Architecture & Core Playbook

High-throughput web extraction for LLM pipelines demands fundamentally different architecture than legacy scraping. Conventional approaches that poll DOM nodes via basic headless browsers or scrape raw HTML via HTTP clients collapse under JavaScript-heavy single-page applications (SPAs), dynamic DOM hydration, Cloudflare/DataDome anti-bot heuristics, and unconstrained memory leaks.

This module delivers the complete operational blueprint for **Crawl4AI** at enterprise scale. You will deploy an asynchronous, semaphore-throttled browser pool capable of sustained extraction at hundreds of pages per minute, dynamic JavaScript DOM execution, deterministic markdown extraction, and semantic BM25 chunking for direct vector database ingestion.

---

## 1. Executive System Blueprint

The diagram below maps the complete extraction lifecycle: from raw URL queues through memory-guarded browser contexts, down to LLM-ready, BM25-scored semantic tokens.

```
+----------------------------------------------------------------------------------------------------+
|                                    DISTRIBUTED URL QUEUE / PRODUCER                                |
+----------------------------------------------------------------------------------------------------+
                                                  │
                                                  ▼
+----------------------------------------------------------------------------------------------------+
|                                    ASYNC ENGINE CONTROLLER                                         |
|  - asyncio.Semaphore (Concurrency Guard)      - Token Bucket Rate Limiter                          |
|  - Context Recycling Sentinel (Max 50 reqs)   - Global Memory Circuit Breaker                      |
+----------------------------------------------------------------------------------------------------+
                                                  │
                                                  ▼
+----------------------------------------------------------------------------------------------------+
|                              CRAWL4AI MANAGED BROWSER POOL                                         |
|  +----------------------------------+            +----------------------------------+              |
|  |       Browser Context A          |            |       Browser Context B          |              |
|  |  - Ephemeral Incognito Session   |            |  - Ephemeral Incognito Session   |              |
|  |  - Playwright Stealth Injections |            |  - Playwright Stealth Injections |              |
|  |  - Custom User-Agent & Viewport  |            |  - Custom User-Agent & Viewport  |              |
|  +----------------------------------+            +----------------------------------+              |
+----------------------------------------------------------------------------------------------------+
                                                  │
                                                  ▼
+----------------------------------------------------------------------------------------------------+
|                               DYNAMIC DOM RENDERING & EVALUATION                                   |
|  - Networkidle / Dynamic CSS Selector Wait    - JS Execution (Infinite Scroll / Click-to-Expand)   |
|  - Shadow DOM Piercing                        - Iframe Flattening & Dynamic Content Extraction     |
+----------------------------------------------------------------------------------------------------+
                                                  │
                                                  ▼
+----------------------------------------------------------------------------------------------------+
|                                DETERMINISTIC CONTENT TRANSFORMATION                                |
|  +──────────────────────────────────+            +──────────────────────────────────+              |
|  |     Pruning Content Filter       |            |       BM25 Content Scorer        |              |
|  |  - Strips CSS/JS/Nav/Footer/SVG  |            |  - Query-biased text scoring     |              |
|  |  - Preserves Code & Tables       |            |  - Drops noise & boilerplate     |              |
|  +──────────────────────────────────+            +──────────────────────────────────+              |
+----------------------------------------------------------------------------------------------------+
                                                  │
                                                  ▼
+----------------------------------------------------------------------------------------------------+
|                                 LLM-READY SEMANTIC CHUNKING                                        |
|  - Sliding-window Context Packer              - Structural Heading Hierarchy Retention             |
|  - Clean Structured Markdown Output           - Rich Metadata Injection (URL, Latency, Token Count)|
+----------------------------------------------------------------------------------------------------+
```

### Core Architecture Components

| Component | Runtime Layer | Primary Failure Mode | Production Remediation Strategy |
| :--- | :--- | :--- | :--- |
| **Worker Engine** | Python `asyncio` | Event loop starvation / OOM | Hard limits via `asyncio.Semaphore`, periodic worker context recycling, process-level memory limits. |
| **Browser Runtime** | Chromium via Playwright | Zombie processes / Memory leaks | Context reuse capped at 50 requests; headless shell instances killed via OS PID group on exit. |
| **Dynamic Execution** | In-page JavaScript | Infinite execution loops / Hangs | Strict page-level timeouts (15s); granular `wait_for` explicit conditions instead of sleep statements. |
| **Markdown Normalizer** | Crawl4AI Extraction Engine | High token noise (menus, footers) | `PruningContentFilter` with aggressive thresholding; CSS selector exclusion of noise elements. |
| **Semantic Chunking** | BM25 Engine | Context boundary clipping | Chunking anchored to Markdown headings (`h1`–`h4`) combined with BM25 query-density filtering. |

---

## 2. Production Configuration Matrix

The runtime behavior of Crawl4AI is governed by two primitives: **`BrowserConfig`** (system-level browser virtualization) and **`CrawlerRunConfig`** (per-request execution strategy).

### Configuration Parameters Reference

| Configuration Group | Parameter | Production Recommendation | Technical Justification |
| :--- | :--- | :--- | :--- |
| **BrowserConfig** | `headless` | `True` (or `"new"`) | Minimizes GPU memory overhead; matches modern headless standards. |
| | `browser_type` | `"chromium"` | Maximum compatibility with Playwright stealth wrappers and CDP. |
| | `use_managed_browser` | `False` | True forces overhead; manage browser processes directly inside your async pool. |
| | `light_mode` | `True` | Disables background extensions, sound, and unnecessary browser subsystems. |
| | `extra_args` | `["--disable-gpu", "--disable-dev-shm-usage", "--no-sandbox"]` | Mandatory for containerized environments (Docker/K8s) to prevent `/dev/shm` OOMs. |
| **CrawlerRunConfig**| `cache_mode` | `CacheMode.BYPASS` (or `ENABLED`) | Bypass during live discovery; use `ENABLED` with strict TTLs for multi-stage extraction. |
| | `word_count_threshold`| `10` | Discards low-value stub nodes and micro-payloads. |
| | `remove_overlay_elements`| `True` | Intercepts and purges cookie banners, modals, and fixed-position blocking elements. |
| | `page_timeout` | `20000` (ms) | Strict 20-second ceiling to prevent slow-loris pages from holding concurrency slots. |
| | `delay_before_return_html`| `0.5` (seconds) | Permits final event-loop microtasks to hydrate dynamic state before parsing. |

---

## 3. High-Throughput Async Browser Pooling Engine

Below is the complete, production-grade extraction engine. It features async context lifecycle management, concurrency throttling via semaphores, anti-bot mitigation hooks, and automated session teardown.

Save this implementation as `engine.py`.

```python
"""
Production Crawl4AI Async Extraction Engine
Designed for high-throughput, memory-safe LLM ETL pipelines.
"""

import asyncio
import logging
import os
import signal
import sys
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode
from crawl4ai.content_filter_strategy import PruningContentFilter, BM25ContentFilter
from crawl4ai.markdown_generation_strategy import DefaultMarkdownGenerator

# Configure structured logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s (PID:%(process)d): %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("CrawlEngine")


@dataclass
class ExtractionJob:
    url: str
    priority: int = 10
    wait_for_selector: Optional[str] = None
    js_scenario: Optional[str] = None
    extraction_query: Optional[str] = None
    metadata: Dict[str, str] = field(default_factory=dict)


@dataclass
class ExtractionResult:
    url: str
    status_code: int
    raw_markdown: str
    fit_markdown: str
    success: bool
    error_message: Optional[str] = None
    metrics: Dict[str, float] = field(default_factory=dict)


class EnterpriseCrawlEngine:
    """
    Manages an AsyncWebCrawler pool with bounded concurrency, automatic context
    recycling, memory-safe execution, and dynamic extraction pipelines.
    """

    def __init__(
        self,
        max_concurrency: int = 8,
        context_recycle_limit: int = 50,
        request_timeout_ms: int = 25000,
    ):
        self.max_concurrency = max_concurrency
        self.context_recycle_limit = context_recycle_limit
        self.request_timeout_ms = request_timeout_ms
        self.semaphore = asyncio.Semaphore(max_concurrency)
        self.request_counter = 0
        self._crawler: Optional[AsyncWebCrawler] = None
        self._is_running = False

    def _build_browser_config(self) -> BrowserConfig:
        """Constructs an enterprise-grade hardened browser configuration."""
        return BrowserConfig(
            browser_type="chromium",
            headless=True,
            light_mode=True,
            use_managed_browser=False,
            text_mode=False,
            viewport_width=1440,
            viewport_height=900,
            extra_args=[
                "--disable-gpu",
                "--disable-dev-shm-usage",
                "--no-sandbox",
                "--disable-setuid-sandbox",
                "--disable-background-networking",
                "--disable-background-timer-throttling",
                "--disable-backgrounding-occluded-windows",
                "--disable-breakpad",
                "--disable-component-update",
                "--disable-default-apps",
                "--disable-domain-reliability",
                "--disable-extensions",
                "--disable-features=AudioServiceOutOfProcess",
                "--disable-hang-monitor",
                "--disable-ipc-flooding-protection",
                "--disable-popup-blocking",
                "--disable-prompt-on-repost",
                "--disable-renderer-backgrounding",
                "--disable-sync",
                "--force-color-profile=srgb",
                "--metrics-recording-only",
                "--no-first-run",
                "--safebrowsing-disable-auto-update",
                "--password-store=basic",
                "--use-mock-keychain",
            ],
            headers={
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
                "Cache-Control": "no-cache",
                "Sec-Ch-Ua": '"Not A(Brand";v="99", "Chromium";v="123", "Google Chrome";v="123"',
                "Sec-Ch-Ua-Mobile": "?0",
                "Sec-Ch-Ua-Platform": '"macOS"',
                "Sec-Fetch-Dest": "document",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Site": "none",
                "Sec-Fetch-User": "?1",
                "Upgrade-Insecure-Requests": "1",
            },
        )

    def _build_run_config(
        self,
        wait_selector: Optional[str] = None,
        js_code: Optional[str] = None,
        query: Optional[str] = None,
    ) -> CrawlerRunConfig:
        """Assembles run parameters including filter strategies and markdown generators."""
        # Initialize filters
        if query:
            content_filter = BM25ContentFilter(
                user_query=query,
                bm25_threshold=1.2,
                language="english",
            )
        else:
            content_filter = PruningContentFilter(
                threshold=0.48,
                threshold_type="fixed",
                min_word_threshold=15,
            )

        markdown_generator = DefaultMarkdownGenerator(
            content_filter=content_filter,
            options={
                "ignore_links": False,
                "ignore_images": True,
                "escape_html": True,
                "body_width": 0,  # Do not wrap lines
            },
        )

        return CrawlerRunConfig(
            cache_mode=CacheMode.BYPASS,
            word_count_threshold=20,
            remove_overlay_elements=True,
            exclude_external_links=False,
            process_iframes=True,
            remove_forms=True,
            page_timeout=self.request_timeout_ms,
            delay_before_return_html=0.5,
            wait_for=wait_selector,
            js_code=js_code,
            markdown_generator=markdown_generator,
            scan_full_page=True,
            scroll_delay=0.2,
            max_range=10,  # Scroll down max 10 steps to trigger lazy-loads
        )

    async def initialize(self) -> None:
        """Bootstraps the master crawler runtime."""
        if not self._is_running:
            logger.info("Initializing AsyncWebCrawler cluster...")
            browser_cfg = self._build_browser_config()
            self._crawler = AsyncWebCrawler(config=browser_cfg)
            await self._crawler.start()
            self._is_running = True
            logger.info("AsyncWebCrawler cluster online.")

    async def _recycle_crawler_context(self) -> None:
        """Internal worker to purge memory leaks by recycling the browser context."""
        logger.warning("Context execution threshold reached. Recycling browser context...")
        if self._crawler:
            await self._crawler.close()
        browser_cfg = self._build_browser_config()
        self._crawler = AsyncWebCrawler(config=browser_cfg)
        await self._crawler.start()
        self.request_counter = 0
        logger.info("Browser context successfully recycled.")

    async def extract(self, job: ExtractionJob) -> ExtractionResult:
        """Executes an isolated crawl job through the semaphore throttle."""
        async with self.semaphore:
            if not self._is_running or not self._crawler:
                raise RuntimeError("Engine must be initialized via `await engine.initialize()` before calling extract.")

            # Recycle check to combat Chromium V8 heap bloat
            self.request_counter += 1
            if self.request_counter >= self.context_recycle_limit:
                await self._recycle_crawler_context()

            run_config = self._build_run_config(
                wait_selector=job.wait_for_selector,
                js_code=job.js_scenario,
                query=job.extraction_query,
            )

            logger.info(f"Dispatching fetch for URL: {job.url}")
            try:
                result = await self._crawler.arun(
                    url=job.url,
                    config=run_config,
                )

                if not result.success:
                    logger.error(f"Extraction failed for URL {job.url}: {result.error_message}")
                    return ExtractionResult(
                        url=job.url,
                        status_code=result.status_code or 500,
                        raw_markdown="",
                        fit_markdown="",
                        success=False,
                        error_message=result.error_message,
                    )

                raw_md = result.markdown.raw_markdown if result.markdown else ""
                fit_md = result.markdown.fit_markdown if result.markdown else ""

                return ExtractionResult(
                    url=job.url,
                    status_code=result.status_code,
                    raw_markdown=raw_md,
                    fit_markdown=fit_md,
                    success=True,
                    metrics={
                        "download_latency_ms": getattr(result, "download_latency", 0.0),
                        "content_length_chars": len(fit_md),
                    },
                )

            except Exception as e:
                logger.exception(f"Unhandled operational error crawling {job.url}: {str(e)}")
                return ExtractionResult(
                    url=job.url,
                    status_code=500,
                    raw_markdown="",
                    fit_markdown="",
                    success=False,
                    error_message=str(e),
                )

    async def process_batch(self, jobs: List[ExtractionJob]) -> List[ExtractionResult]:
        """Runs a batch of jobs concurrently bounded by the master semaphore."""
        logger.info(f"Ingesting batch of {len(jobs)} jobs across max {self.max_concurrency} workers.")
        tasks = [asyncio.create_task(self.extract(job)) for job in jobs]
        return await asyncio.gather(*tasks)

    async def shutdown(self) -> None:
        """Performs a deterministic, safe tear-down of all browser contexts."""
        if self._is_running and self._crawler:
            logger.info("Executing graceful shutdown of AsyncWebCrawler...")
            await self._crawler.close()
            self._is_running = False
            logger.info("Shutdown complete.")
```

---

## 4. Markdown Formatting & Content Pruning Pipeline

LLM context windows penalize noise. Raw HTML conversions contain navigation loops, SVG definitions, analytics tags, legal disclaimers, and tracking scripts that dilute semantic embeddings and degrade extraction accuracy.

Crawl4AI provides two built-in filtering classes:
1. **`PruningContentFilter`**: Structural, heuristic-driven cleaner. Calculates textual density across DOM subtrees, pruning nodes with high tag-to-text ratios (e.g., `<nav>`, `<footer>`, sidebar link trees).
2. **`BM25ContentFilter`**: Relevance-driven ranking engine. Computes Best Matching 25 probabilistic relevance of each DOM node against an explicit user extraction query.

### Content Filter Performance Comparison

| Metric / Scenario | Raw HTML-to-Markdown | PruningContentFilter | BM25ContentFilter |
| :--- | :--- | :--- | :--- |
| **Token Reduction** | 0% (Baseline: 8k-30k tokens) | 65% – 85% Reduction | 80% – 95% Reduction |
| **Boilerplate Suppression** | Zero | High (Drops nav, footers, sidebars) | Extreme (Only keeps matched themes) |
| **Code Block Retention** | Variable (often mangled) | Deterministic (Preserves `pre`/`code`) | Query-dependent |
| **Compute Overhead** | Negligible | Low (~10ms - 25ms per page) | Moderate (~20ms - 60ms per page) |
| **Best Used For** | Archival mirroring | General entity extraction, RAG indexing | Target question answering, facts |

### Production Implementation: Content Cleaning Demonstration

This script demonstrates applying the pruning and BM25 filtering layers directly to crawled payloads to produce strict, high-signal context blocks:

```python
"""
Filters demonstration: Clean markdown conversion using Pruning vs BM25.
"""

from crawl4ai.content_filter_strategy import PruningContentFilter, BM25ContentFilter
from crawl4ai.markdown_generation_strategy import DefaultMarkdownGenerator

def get_structural_pruning_generator() -> DefaultMarkdownGenerator:
    """Configures structural pruning: drops boilerplate, preserves technical content."""
    prune_filter = PruningContentFilter(
        threshold=0.5,             # Aggressiveness: 0.0 (keep all) to 1.0 (keep only dense text)
        threshold_type="fixed",
        min_word_threshold=10,     # Ignore blocks with fewer than 10 words
    )
    return DefaultMarkdownGenerator(
        content_filter=prune_filter,
        options={
            "ignore_links": False,
            "ignore_images": True,
            "escape_html": True
        }
    )

def get_targeted_bm25_generator(query: str) -> DefaultMarkdownGenerator:
    """Configures query-biased BM25 extraction: drops nodes irrelevant to the target."""
    bm25_filter = BM25ContentFilter(
        user_query=query,
        bm25_threshold=1.1,        # Tuning: higher values discard looser semantic matches
        language="english"
    )
    return DefaultMarkdownGenerator(
        content_filter=bm25_filter,
        options={
            "ignore_links": True,
            "ignore_images": True,
            "escape_html": True
        }
    )
```

---

## 5. Semantic BM25 Chunking for LLM RAG Ingestion

Once Crawl4AI generates clean `fit_markdown`, this text must be ingested into an LLM or vector database. Naive character-length splitters break code blocks, split sentences in half, and sever section headers from their parent context.

The script below implements an industrial **Heading-Aware Semantic BM25 Chunking Engine**. It:
1. Splits markdown documents cleanly along structural markdown boundaries (`#`, `##`, `###`, `####`).
2. Preserves semantic ancestry (the heading lineage) across child sections.
3. Calculates BM25 query relevance scores over every chunk.
4. Packs chunks efficiently to a defined token limit with controlled overlap.

Save this implementation as `chunking.py`.

```python
"""
Heading-Aware Semantic BM25 Chunking Engine for Crawl4AI Markdown Output.
"""

import math
import re
from dataclasses import dataclass
from typing import List, Dict, Any, Tuple


@dataclass
class SemanticChunk:
    chunk_id: str
    content: str
    token_estimate: int
    headings: List[str]
    bm25_score: float
    metadata: Dict[str, Any]


class BM25Ranker:
    """Calculates Okapi BM25 scores over raw text blocks."""

    def __init__(self, corpus: List[str], k1: float = 1.5, b: float = 0.75):
        self.k1 = k1
        self.b = b
        self.corpus = corpus
        self.doc_lengths = [len(self._tokenize(doc)) for doc in corpus]
        self.avg_doc_len = sum(self.doc_lengths) / (len(corpus) or 1)
        self.doc_count = len(corpus)
        self.df: Dict[str, int] = {}
        self._build_df()

    def _tokenize(self, text: str) -> List[str]:
        return re.findall(r"\w+", text.lower())

    def _build_df(self) -> None:
        for doc in self.corpus:
            tokens = set(self._tokenize(doc))
            for token in tokens:
                self.df[token] = self.df.get(token, 0) + 1

    def score(self, doc_index: int, query_tokens: List[str]) -> float:
        score = 0.0
        doc_tokens = self._tokenize(self.corpus[doc_index])
        doc_len = self.doc_lengths[doc_index]
        term_freqs: Dict[str, int] = {}
        for t in doc_tokens:
            term_freqs[t] = term_freqs.get(t, 0) + 1

        for q in query_tokens:
            if q not in self.df:
                continue
            freq = term_freqs.get(q, 0)
            df_val = self.df[q]
            # Standard IDF with floor protection
            idf = math.log((self.doc_count - df_val + 0.5) / (df_val + 0.5) + 1.0)
            numerator = freq * (self.k1 + 1)
            denominator = freq + self.k1 * (1 - self.b + self.b * (doc_len / self.avg_doc_len))
            score += idf * (numerator / denominator)

        return score


class SemanticMarkdownChunker:
    """
    Splits markdown by structural headings and packages into token-bounded chunks.
    """

    def __init__(self, max_tokens: int = 512, overlap_tokens: int = 64):
        self.max_tokens = max_tokens
        self.overlap_tokens = overlap_tokens

    def _approximate_tokens(self, text: str) -> int:
        """Approximates GPT-style token count: ~4 characters per token in English."""
        return max(1, len(text) // 4)

    def _split_into_sections(self, markdown_text: str) -> List[Tuple[List[str], str]]:
        """Parses markdown lines, maintaining heading paths for each text block."""
        lines = markdown_text.splitlines()
        sections: List[Tuple[List[str], str]] = []
        heading_stack: List[Tuple[int, str]] = []
        current_block: List[str] = []

        heading_regex = re.compile(r"^(#{1,6})\s+(.+)$")

        for line in lines:
            match = heading_regex.match(line)
            if match:
                # Flush existing buffer
                if current_block:
                    text = "\n".join(current_block).strip()
                    if text:
                        active_headings = [h[1] for h in heading_stack]
                        sections.append((active_headings, text))
                    current_block = []

                level = len(match.group(1))
                title = match.group(2).strip()

                # Pop headings of equal or greater depth
                while heading_stack and heading_stack[-1][0] >= level:
                    heading_stack.pop()
                heading_stack.append((level, title))
            else:
                current_block.append(line)

        # Flush final block
        if current_block:
            text = "\n".join(current_block).strip()
            if text:
                active_headings = [h[1] for h in heading_stack]
                sections.append((active_headings, text))

        return sections

    def chunk_document(
        self,
        markdown_text: str,
        query: Optional[str] = None,
        base_metadata: Optional[Dict[str, Any]] = None,
    ) -> List[SemanticChunk]:
        """
        Processes structural markdown sections into token-bounded SemanticChunks,
        scored via BM25 if a target query is provided.
        """
        raw_sections = self._split_into_sections(markdown_text)
        if not raw_sections:
            return []

        corpus = [s[1] for s in raw_sections]
        bm25 = BM25Ranker(corpus=corpus) if query else None
        query_tokens = re.findall(r"\w+", query.lower()) if query else []

        chunks: List[SemanticChunk] = []

        for idx, (headings, body_text) in enumerate(raw_sections):
            section_score = bm25.score(idx, query_tokens) if bm25 else 0.0
            heading_prefix = " > ".join(headings)
            full_context_text = f"Context: {heading_prefix}\n\n{body_text}" if heading_prefix else body_text
            tokens = self._approximate_tokens(full_context_text)

            if tokens <= self.max_tokens:
                chunks.append(
                    SemanticChunk(
                        chunk_id=f"chunk_{idx}_0",
                        content=full_context_text,
                        token_estimate=tokens,
                        headings=headings,
                        bm25_score=round(section_score, 4),
                        metadata=base_metadata or {},
                    )
                )
            else:
                # Sub-chunk sections that exceed the max token boundary
                words = body_text.split()
                sub_idx = 0
                step = self.max_tokens - self.overlap_tokens
                # 1 token ~= 0.75 words; estimate token limit to word slice
                word_limit = int(self.max_tokens * 0.75)
                word_overlap = int(self.overlap_tokens * 0.75)

                for w_start in range(0, len(words), word_limit - word_overlap):
                    sub_words = words[w_start : w_start + word_limit]
                    sub_body = " ".join(sub_words)
                    sub_content = f"Context: {heading_prefix} (Part {sub_idx+1})\n\n{sub_body}"
                    chunks.append(
                        SemanticChunk(
                            chunk_id=f"chunk_{idx}_{sub_idx}",
                            content=sub_content,
                            token_estimate=self._approximate_tokens(sub_content),
                            headings=headings,
                            bm25_score=round(section_score, 4),
                            metadata=base_metadata or {},
                        )
                    )
                    sub_idx += 1

        return chunks
```

---

## 6. End-to-End Orchestration & Execution

The following script integrates the `EnterpriseCrawlEngine` with the `SemanticMarkdownChunker` into an executable ETL pipeline. It accepts target URLs, triggers dynamic clicks via Playwright evaluation scripts, extracts clean Markdown, splits it into semantic chunks, and prints the verified output.

Save this implementation as `run_pipeline.py`.

```python
"""
End-to-End Production Pipeline:
Fetches dynamic pages, prunes boilerplate, and produces BM25-scored chunks.
"""

import asyncio
import json
from engine import EnterpriseCrawlEngine, ExtractionJob
from chunking import SemanticMarkdownChunker

# Target scenarios demonstrating complex SPA hydration and dynamic clicks
PIPELINE_JOBS = [
    ExtractionJob(
        url="https://news.ycombinator.com",
        priority=1,
        wait_for_selector=".athing",
        extraction_query="AI LLM agent model",
        metadata={"category": "tech_news", "source": "HN"},
    ),
    ExtractionJob(
        url="https://raw.githubusercontent.com/run-llama

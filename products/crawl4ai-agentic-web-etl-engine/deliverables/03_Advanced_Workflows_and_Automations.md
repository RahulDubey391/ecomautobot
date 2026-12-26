# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

Welcome to Module 3. This module moves beyond single-page scraping mechanics into industrial-grade, multi-stage pipelines. You will implement four end-to-end production blueprints engineered for high reliability, strict schema validation, anti-detection resilience, and seamless downstream analytical integration:

1. **Agentic Deep Research Engine**: Recursive discovery, autonomous semantic link evaluation, and deterministic markdown synthesis.
2. **E-Commerce Monitoring Pipeline**: Differential change detection (CDC), shadow DOM traversal, session rotation, and dead-letter queues.
3. **Automated PDF & Tabular Harvester**: Stream-intercepting unstructured files, converting byte arrays via headless engines, and parsing messy HTML tables.
4. **Lakehouse ETL Ingestion Pipeline**: Direct, zero-copy batch streaming from Crawl4AI output into Apache Parquet with Snappy compression, hive-partitioned on S3/MinIO.

---

## Blueprint 1: Multi-Page Agentic Deep Research Engine

Traditional scrapers break when facing arbitrary site architectures. This blueprint couples Crawl4AI’s asynchronous core with an evaluator-director LLM loop that crawls, assesses information density, follows contextually relevant links up to depth $N$, and synthesizes an exhaustive research brief.

```
                  ┌───────────────────────────────┐
                  │    Target URL / Search Seed   │
                  └──────────────┬────────────────┘
                                 │
                                 ▼
                  ┌───────────────────────────────┐
                  │  AsyncWebCrawler (Crawl4AI)   │
                  │   - CacheMode.BYPASS          │
                  │   - Prune unneeded tags       │
                  └──────────────┬────────────────┘
                                 │
               ┌─────────────────┴─────────────────┐
               ▼                                   ▼
      ┌─────────────────┐                 ┌─────────────────┐
      │ Clean Markdown  │                 │ Discovered URLs │
      └────────┬────────┘                 └────────┬────────┘
               │                                   │
               │         ┌───────────────┐         │
               └────────►│  Link Filter  │◄────────┘
                         │   Evaluator   │
                         └───────┬───────┘
                                 │
                     ┌───────────┴───────────┐
                     │ Meets Information Gap?│
                     └─────┬───────────┬─────┘
                       Yes │           │ No
                           ▼           ▼
                   [Add to Queue]   [Prune]
                           │
                           ▼
             (Recurse until Depth Limit)
                           │
                           ▼
            ┌─────────────────────────────┐
            │ Final Synthesis (Instructor)│
            └──────────────┬──────────────┘
                           │
                           ▼
            ┌─────────────────────────────┐
            │  Structured Research Report │
            └─────────────────────────────┘
```

### 1.1 Complete Implementation: Recursive Agentic Crawler

Save this implementation as `agentic_researcher.py`. It requires `crawl4ai`, `pydantic`, `instructor`, and `openai`.

```python
import asyncio
import os
from typing import List, Set, Dict, Optional
from pydantic import BaseModel, Field
import instructor
from openai import AsyncOpenAI
from crawl4ai import AsyncWebCrawler, CrawlerRunConfig, CacheMode
from crawl4ai.content_filter_strategy import PruningContentFilter
from crawl4ai.markdown_generation_strategy import DefaultMarkdownGenerator

# ---------------------------------------------------------
# Schemas
# ---------------------------------------------------------

class LinkEvaluation(BaseModel):
    url: str = Field(description="The fully qualified absolute URL analyzed.")
    relevance_score: float = Field(
        description="Relevance score from 0.0 to 1.0 indicating value toward research goals."
    )
    reasoning: str = Field(description="One-sentence justification for the score.")
    should_follow: bool = Field(
        description="True if relevance_score >= 0.75 and URL is not administrative/shallow."
    )

class LinkScoringBatch(BaseModel):
    evaluations: List[LinkEvaluation]

class SectionSynthesis(BaseModel):
    subtopic: str
    key_findings: List[str]
    identified_risks: List[str]
    source_urls: List[str]

class FinalResearchReport(BaseModel):
    executive_summary: str
    deep_dive_sections: List[SectionSynthesis]
    dissenting_opinions_or_contradictions: List[str]
    resolved_sources_count: int

# ---------------------------------------------------------
# Agentic Researcher Core
# ---------------------------------------------------------

class AgenticResearcher:
    def __init__(self, target_topic: str, max_depth: int = 2, max_breadth: int = 4):
        self.target_topic = target_topic
        self.max_depth = max_depth
        self.max_breadth = max_breadth
        self.visited_urls: Set[str] = set()
        self.collected_content: Dict[str, str] = {}
        self.client = instructor.from_openai(AsyncOpenAI(api_key=os.environ["OPENAI_API_KEY"]))

        # Configure deterministic Crawl4AI content filtering
        self.md_generator = DefaultMarkdownGenerator(
            content_filter=PruningContentFilter(
                threshold=0.48, 
                threshold_type="fixed", 
                min_word_threshold=100
            ),
            options={"ignore_links": False, "skip_internal_links": False}
        )
        self.crawler_config = CrawlerRunConfig(
            cache_mode=CacheMode.BYPASS,
            word_count_threshold=50,
            excluded_tags=["nav", "footer", "aside", "header", "script", "style"],
            markdown_generator=self.md_generator,
            page_timeout=30000
        )

    async def evaluate_links(self, current_url: str, internal_links: List[str]) -> List[str]:
        if not internal_links:
            return []

        # Deduplicate and truncate to prevent context window explosion
        clean_links = list(set([lnk for lnk in internal_links if lnk not in self.visited_urls]))[:25]
        if not clean_links:
            return []

        prompt = f"""
        Research Goal: '{self.target_topic}'
        Current Location: {current_url}
        Candidate Links:
        {chr(10).join(clean_links)}
        
        Evaluate each link. Flag 'should_follow = true' ONLY for links directly expanding upon the topic.
        Reject marketing pages, privacy policies, contact pages, and high-level catalogs.
        """

        response: LinkScoringBatch = await self.client.chat.completions.create(
            model="gpt-4o-mini",
            response_model=LinkScoringBatch,
            messages=[
                {"role": "system", "content": "You are a deterministic scraping triage agent."},
                {"role": "user", "content": prompt}
            ],
            temperature=0.0
        )

        prioritized = sorted(
            [e for e in response.evaluations if e.should_follow], 
            key=lambda x: x.relevance_score, 
            reverse=True
        )
        return [e.url for e in prioritized[:self.max_breadth]]

    async def crawl_node(self, crawler: AsyncWebCrawler, url: str, depth: int):
        if depth > self.max_depth or url in self.visited_urls:
            return
        
        self.visited_urls.add(url)
        print(f"[Depth {depth}] Crawling: {url}")

        result = await crawler.arun(url=url, config=self.crawler_config)
        
        if not result.success:
            print(f"[-] Crawl failed for {url}: {result.error_message}")
            return

        # Store cleaned fit markdown
        content = result.markdown.fit_markdown or result.markdown.raw_markdown
        self.collected_content[url] = content

        if depth < self.max_depth:
            # Extract raw internal links from Crawl4AI result metadata
            raw_links = [
                link.get("href") for link in result.links.get("internal", []) 
                if link.get("href") and link.get("href").startswith("http")
            ]
            
            chosen_urls = await self.evaluate_links(url, raw_links)
            tasks = [self.crawl_node(crawler, nxt, depth + 1) for nxt in chosen_urls]
            await asyncio.gather(*tasks)

    async def execute(self, root_url: str) -> FinalResearchReport:
        async with AsyncWebCrawler(verbose=False) as crawler:
            await self.crawl_node(crawler, root_url, depth=0)

        print(f"\n[+] Crawl complete. Aggregated {len(self.collected_content)} distinct deep nodes.")
        print("[+] Synthesizing structured intelligence dossier...")

        # Pack aggregated context
        corpus = "\n\n---\n\n".join(
            [f"SOURCE URL: {url}\nCONTENT:\n{text[:3000]}" for url, text in self.collected_content.items()]
        )

        synthesis_prompt = f"""
        Research Goal: {self.target_topic}
        Extracted Web Corpus:
        {corpus[:50000]}
        
        Synthesize this raw data into an analytical brief meeting the strict schema output.
        Ensure every assertion is linked back to one of the provided SOURCE URLs.
        """

        final_report: FinalResearchReport = await self.client.chat.completions.create(
            model="gpt-4o",
            response_model=FinalResearchReport,
            messages=[
                {"role": "system", "content": "You are a Principal Intelligence Analyst."},
                {"role": "user", "content": synthesis_prompt}
            ],
            temperature=0.1
        )
        return final_report

if __name__ == "__main__":
    # Test entrypoint
    researcher = AgenticResearcher(
        target_topic="DeepSeek V3 model architecture, MoE routing, and training optimizations", 
        max_depth=1, 
        max_breadth=2
    )
    result = asyncio.run(researcher.execute("https://github.com/deepseek-ai/DeepSeek-V3"))
    print(result.model_dump_json(indent=2))
```

---

## Blueprint 2: Continuous E-Commerce Monitoring Engine

E-commerce targets employ anti-bot protections, nested shadow DOM structures, dynamic client-side hydration, and frequent DOM mutations. The following production blueprint provides:
- Automated price change detection (CDC).
- Safe shadow DOM extraction.
- User-Agent, viewport, and browser fingerprint randomization.
- Dead-letter queuing with automated retry backoffs.

```
                           ┌───────────────────────────┐
                           │ Product Seeds (DB / Seed) │
                           └─────────────┬─────────────┘
                                         │
                                         ▼
                           ┌───────────────────────────┐
                           │   Proxy & Anti-Detection   │
                           │   Fingerprint Generator   │
                           └─────────────┬─────────────┘
                                         │
                                         ▼
                           ┌───────────────────────────┐
                           │   AsyncWebCrawler Engine  │
                           │    - Wait for Selectors   │
                           │    - Shadow DOM JS Hooks  │
                           └─────────────┬─────────────┘
                                         │
                         ┌───────────────┴───────────────┐
                   Success                               Failure
                         │                                       │
                         ▼                                       ▼
            ┌──────────────────────────┐             ┌───────────────────────┐
            │ Extract Dynamic Content  │             │ Dead-Letter Queue     │
            │ & Normalize Schemas      │             │ Exponential Backoff   │
            └────────────┬─────────────┘             └───────────────────────┘
                         │
                         ▼
            ┌──────────────────────────┐
            │ Changed Data Capture     │
            │ (Hash & Value Matching)  │
            └────────────┬─────────────┘
                         │
              ┌──────────┴──────────┐
          Identical              Changed
              │                     │
              ▼                     ▼
          [No-op]          ┌──────────────────┐
                           │ Dispatch Alert   │
                           │ Record Snapshot  │
                           └──────────────────┘
```

### 2.1 Complete Implementation: High-Throughput Monitor with Dead-Letter Handling

Save this implementation as `ecommerce_monitor.py`.

```python
import asyncio
import json
import random
import time
from typing import Dict, List, Optional
from pydantic import BaseModel, Field
from crawl4ai import AsyncWebCrawler, CrawlerRunConfig, CacheMode
from crawl4ai.extraction_strategy import JsonCssExtractionStrategy

# ---------------------------------------------------------
# Schemas & Storage Abstractions
# ---------------------------------------------------------

class ProductRecord(BaseModel):
    sku: str
    title: str
    price: float
    currency: str
    in_stock: bool
    seller_name: str
    timestamp: float = Field(default_factory=time.time)

class DeadLetterItem(BaseModel):
    url: str
    sku: str
    attempts: int
    last_error: str
    failed_at: float

class PriceDelta(BaseModel):
    sku: str
    old_price: float
    new_price: float
    delta_percentage: float
    detected_at: float

# In-memory persistence layers (Replace with PostgreSQL / Redis in prod)
HISTORICAL_STATE: Dict[str, ProductRecord] = {}
DEAD_LETTER_QUEUE: List[DeadLetterItem] = []

# Dynamic CSS Extraction Schema optimized for modern dynamic storefronts
ECOMMERCE_EXTRACTION_SCHEMA = {
    "name": "ECommerceProductScraper",
    "baseSelector": "div#product-root, div.product-detail-view, main",
    "fields": [
        {"name": "title", "selector": "h1.product-title, h1[data-testid='product-name']", "type": "text"},
        {"name": "raw_price", "selector": "span.price-current, div.sale-price, span[data-testid='price']", "type": "text"},
        {"name": "seller", "selector": "div.seller-information, a.merchant-link", "type": "text", "default": "Storefront Native"},
        {"name": "availability", "selector": "button#add-to-cart-button, div.out-of-stock", "type": "attribute", "attribute": "id"}
    ]
}

# ---------------------------------------------------------
# Monitoring Pipeline
# ---------------------------------------------------------

class ProductMonitorEngine:
    def __init__(self, proxy_pool: Optional[List[str]] = None):
        self.proxy_pool = proxy_pool or []
        self.user_agents = [
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
        ]

    def _get_random_crawler_config(self) -> CrawlerRunConfig:
        """Emits anti-detection fingerprints per request."""
        ua = random.choice(self.user_agents)
        
        # JS snippet traversing Shadow DOM to expose price attributes safely to top-level DOM
        shadow_dom_piercer = """
        () => {
            const el = document.querySelector('product-island-host');
            if (el && el.shadowRoot) {
                const innerPrice = el.shadowRoot.querySelector('#shadow-price');
                if (innerPrice) {
                    const hostElem = document.createElement('div');
                    hostElem.setAttribute('id', 'shadow-exposed-price');
                    hostElem.innerText = innerPrice.innerText;
                    document.body.appendChild(hostElem);
                }
            }
        }
        """

        strategy = JsonCssExtractionStrategy(ECOMMERCE_EXTRACTION_SCHEMA)

        return CrawlerRunConfig(
            cache_mode=CacheMode.BYPASS,
            extraction_strategy=strategy,
            js_code=[shadow_dom_piercer],
            user_agent=ua,
            override_navigator=True,
            wait_for="css:h1.product-title, h1[data-testid='product-name']",
            page_timeout=15000,
            delay_before_return_html=1.5  # Let hydration settle
        )

    def _normalize_price(self, raw_str: str) -> float:
        if not raw_str:
            return 0.0
        cleaned = ''.join(c for c in raw_str if c.isdigit() or c in '.,')
        cleaned = cleaned.replace(',', '.')
        try:
            return float(cleaned)
        except ValueError:
            return 0.0

    async def scan_sku(self, crawler: AsyncWebCrawler, sku: str, url: str, attempt: int = 1) -> Optional[PriceDelta]:
        config = self._get_random_crawler_config()
        
        try:
            result = await crawler.arun(url=url, config=config)
            
            if not result.success:
                raise RuntimeError(f"Crawl failed with status: {result.status_code} | Msg: {result.error_message}")

            extracted_data = json.loads(result.extracted_content)
            if not extracted_data:
                raise ValueError("Extraction yielded empty dataset; anti-bot check or DOM mutation suspected.")

            node = extracted_data[0]
            price = self._normalize_price(node.get("raw_price", "0"))
            in_stock = node.get("availability") == "add-to-cart-button"
            
            record = ProductRecord(
                sku=sku,
                title=node.get("title", "Unknown"),
                price=price,
                currency="USD",
                in_stock=in_stock,
                seller_name=node.get("seller", "Unknown")
            )

            # Change Data Capture (CDC) logic
            delta = None
            if sku in HISTORICAL_STATE:
                prior = HISTORICAL_STATE[sku]
                if prior.price != record.price and prior.price > 0:
                    delta_pct = ((record.price - prior.price) / prior.price) * 100.0
                    delta = PriceDelta(
                        sku=sku,
                        old_price=prior.price,
                        new_price=record.price,
                        delta_percentage=round(delta_pct, 2),
                        detected_at=time.time()
                    )
            
            # Commit new snapshot state
            HISTORICAL_STATE[sku] = record
            return delta

        except Exception as e:
            if attempt < 3:
                # Exponential jittered backoff
                wait_time = (2 ** attempt) + random.uniform(0.5, 1.5)
                await asyncio.sleep(wait_time)
                return await self.scan_sku(crawler, sku, url, attempt=attempt + 1)
            else:
                DEAD_LETTER_QUEUE.append(DeadLetterItem(
                    url=url,
                    sku=sku,
                    attempts=attempt,
                    last_error=str(e),
                    failed_at=time.time()
                ))
                return None

    async def run_batch(self, targets: List[Dict[str, str]]):
        async with AsyncWebCrawler(headless=True) as crawler:
            tasks = [self.scan_sku(crawler, item["sku"], item["url"]) for item in targets]
            results = await asyncio.gather(*tasks)
            
            deltas = [r for r in results if r is not None]
            return deltas

# ---------------------------------------------------------
# Run Execution Example
# ---------------------------------------------------------

if __name__ == "__main__":
    test_suite = [
        {"sku": "LAPTOP-OLED-01", "url": "https://httpbin.org/html"},
        {"sku": "FAILING-PROXY-02", "url": "https://httpbin.org/status/500"},
    ]
    
    engine = ProductMonitorEngine()
    print("[*] Dispatching resilient dynamic scraper batch...")
    deltas = asyncio.run(engine.run_batch(test_suite))
    
    print(f"\n[+] Scan Pass Complete.")
    print(f"Price Deltas Detected: {deltas}")
    print(f"Dead Letter Queue Depth: {len(DEAD_LETTER_QUEUE)}")
    for dl in DEAD_LETTER_QUEUE:
        print(f"  - Dead Letter Alert: SKU={dl.sku} Reason='{dl.last_error}' Attempts={dl.attempts}")
```

---

## Blueprint 3: Automated PDF & Tabular Data Harvesting Engine

Sites hosting financial records, ESG disclosures, and clinical trials often omit REST APIs, publishing complex multi-header HTML tables or linking out to dynamic binary PDFs. 

This engine intercepts PDF binaries directly during headless navigation, routes them through an optimized layout-aware OCR/parser, and processes jagged HTML tables into typed, verified records using deterministic Crawl4AI hooks.

```
                           ┌───────────────────────────┐
                           │      Target URL Seed      │
                           └─────────────┬─────────────┘
                                         │
                                         ▼
                           ┌───────────────────────────┐
                           │  Crawl4AI Execution Hook  │
                           │   - Intercept Network     │
                           └─────────────┬─────────────┘
                                         │
                     ┌───────────────────┴───────────────────┐
                     │ Content-Type                          │
                     ▼                                       ▼
           ┌───────────────────┐                   ┌───────────────────┐
           │ application/pdf   │                   │ text/html         │
           └─────────┬─────────┘                   └─────────┬─────────┘
                     │                                       │
                     ▼                                       ▼
           ┌───────────────────┐                   ┌───────────────────┐
           │ PyMuPDF Parser    │                   │ BeautifulSoup     │
           │ Structural Layout │                   │ Multi-Header Node │
           └─────────┬─────────┘                   └─────────┬─────────┘
                     │                                       │
                     └───────────────────┬───────────────────┘
                                         │
                                         ▼
                           ┌───────────────────────────┐
                           │ Clean DataFrame Structure │
                           └─────────────┬─────────────┘
                                         │
                                         ▼
                           ┌───────────────────────────┐
                           │ Strict Pydantic Validator │
                           └───────────────────────────┘
```

### 3.1 Complete Implementation: Deep Tabular and Document Harvester

Save this code as `tabular_pdf_harvester.py`. Dependencies: `crawl4ai`, `fitz` (PyMuPDF), `pandas`, `beautifulsoup4`.

```python
import asyncio
import io
import re
from typing import List, Dict, Any, Union
import fitz  # PyMuPDF
import pandas as pd
from bs4 import BeautifulSoup
from pydantic import BaseModel, Field
from crawl4ai import AsyncWebCrawler, CrawlerRunConfig, CacheMode

# ---------------------------------------------------------
# Schemas
# ---------------------------------------------------------

class ParsedFinancialRow(BaseModel):
    metric_name: str = Field(description="Normalized balance sheet or financial metric")
    reporting_period: str = Field(description="Quarter or FY timestamp string")
    amount: float = Field(description="Decimal numerical representation of metric")
    unit: str = Field(default="USD", description="Currency unit or factor scale")

class ExtractionBundle(BaseModel):
    source_url: str
    extraction_type: str
    row_count: int
    data: List[Dict[str, Any]]

# ---------------------------------------------------------
# Extraction Engine
# ---------------------------------------------------------

class TabularDocumentHarvester:
    def __init__(self):
        self.config = CrawlerRunConfig(
            cache_mode=CacheMode.BYPASS,
            process_iframes=True,
            remove_overlay_elements=True,
            page_timeout=45000
        )

    def parse_pdf_stream(self, binary_stream: bytes) -> List[Dict[str, Any]]:
        """Extracts and normalizes complex tables within a PDF document."""
        records = []
        doc = fitz.open(stream=binary_stream, filetype="pdf")
        
        for page_num in range(len(doc)):
            page = doc[page_num]
            # Leverage PyMuPDF's low-level structural table finder
            tabs = page.find_tables()
            for tab in tabs:
                df = tab.extract()
                # Treat row 0 as header, discard empty columns
                headers = [str(col).strip() if col else f"col_{i}" for i, col in enumerate(df[0])]
                for row_data in df[1:]:
                    row_dict = {}
                    for idx, cell in enumerate(row_data):
                        if idx < len(headers):
                            row_dict[headers[idx]] = str(cell).strip() if cell else ""
                    if any(row_dict.values()):
                        records.append(row_dict)
        return records

    def parse_html_tables(self, raw_html: str) -> List[Dict[str, Any]]:
        """Parses complex, multi-span HTML tables into tabular formats."""
        soup = BeautifulSoup(raw_html, "html.parser")
        tables = soup.find_all("table")
        all_rows = []

        for table in tables:
            # Parse table headers handling multi-level rows
            header_rows = table.find_all("tr")
            if not header_rows:
                continue

            extracted_headers = []
            thead = table.find("thead")
            if thead:
                th_elements = thead.find_all("th")
                extracted_headers = [th.get_text(separator=" ").strip() for th in th_elements]

            if not extracted_headers:
                # Infer headers from the first tr
                extracted_headers = [td.get_text(separator=" ").strip() for td in header_rows[0].find_all(["th", "td"])]
                body_rows = header_rows[1:]
            else:
                tbody = table.find("tbody")
                body_rows = tbody.find_all("tr") if tbody else header_rows

            for row in body_rows:
                cells = row.find_all(["td", "th"])
                if not cells:
                    continue
                row_vals = [c.get_text(separator=" ").strip() for c in cells]
                
                # Align asymmetric row/header counts
                row_dict = {}
                for idx, val in enumerate(row_vals):
                    key = extracted_headers[idx] if idx < len(extracted_headers) else f"extra_{idx}"
                    # Normalize empty tokens
                    val = re.sub(r'\s+', ' ', val)
                    row_dict[key] = val
                
                if row_dict:
                    all_rows.append(row_dict)
                    
        return all_rows

    def normalize_metrics(self, raw_rows: List[Dict[str, Any]]) -> List[ParsedFinancialRow]:
        """Translates dynamic row structures into validated financial metrics."""
        normalized = []
        for row in raw_rows:
            keys = list(row.keys())
            if len(keys) < 2:
                continue
            
            metric = row[keys[0]]
            for period_key in keys[1:]:
                raw_val = row[period_key]
                # Filter out pure strings, headers duplicated in body, or spacer columns
                val_clean = re.sub(r'[\$,()]', '', raw_val).strip()
                if not val_clean:
                    continue
                
                try:
                    num_val = float(val_clean)
                    if '(' in raw_val or ')' in raw_val:
                        num_val = -abs(num_val)
                    
                    normalized.append(ParsedFinancialRow(
                        metric_name=metric,
                        reporting_period=period_key,
                        amount=num_val,
                        unit="USD"
                    ))
                except ValueError:
                    # Non-numerical informational column, discard from financial metrics
                    continue
        return normalized

    async def harvest(self, url: str) -> ExtractionBundle:
        async with AsyncWebCrawler() as crawler:
            print(f"[*] Navigating to source: {url}")
            result = await crawler.arun(url=url, config=self.config)

            if not result.success:
                raise RuntimeError(f"Crawl operation aborted: {result.error_message}")

            # Branch 1: The target is a dynamic or static PDF download link
            if url.lower().endswith(".pdf") or "application/pdf" in str(result.response_headers.get("content-type", "")):
                print("[*] Processing targeted route as Binary PDF stream...")
                # Fetch bytes via crawler session context
                pdf_bytes = result.pdf if hasattr(result, "pdf") and result.pdf else None
                if not pdf_bytes:
                    import urllib.request
                    pdf_bytes = urllib.request.urlopen(url).read()
                
                raw_records = self.parse_pdf_stream(pdf_bytes)
                return ExtractionBundle(
                    source_url=url,
                    extraction_type="PDF_TABLES",
                    row_count=len(raw_records),
                    data=raw_records
                )

            # Branch 2: Standard Complex HTML Tables
            print("[*] Parsing extracted DOM layout for tabular arrays...")
            raw_records = self.parse_html_tables(result.html)
            
            # Optional semantic schema mapping
            normalized_models = self.normalize_metrics(raw_records)
            
            return ExtractionBundle(
                source_url=url,
                extraction_type="HTML_TABLES",
                row_count=len(normalized_models),
                data=[m.model_dump() for m in normalized_models]
            )

# ---------------------------------------------------------
# Execution Test Driver
# ---------------------------------------------------------

if __name__ == "__main__":
    harvester = TabularDocumentHarvester()
    # Test on an SEC Edgar or financial equivalent sample page containing tables
    test_target = "https://www.w3schools.com/html/html_tables.asp"
    bundle = asyncio.run(harvester.harvest(test_target))
    print(f"\n[+] Extraction complete! Parsed {bundle.row_count} structural rows.")
    print(f"[+] Extraction Sample:\n", bundle.data[:3])
```

---

## Blueprint 4: Production Lakehouse Parquet Pipeline

Raw JSON files in object storage degrade downstream analytics. To achieve ultra-fast analytical queries in DuckDB, ClickHouse, Snowflake, or AWS Athena, you must convert Crawl4AI markdown and extraction outputs directly into columnar **Apache Parquet**, apply structural type constraints, partition datasets by logical keys, and write directly into a Lakehouse bucket.

```
┌────────────────────────────────────────────────────────┐
│ AsyncWebCrawler Pipeline (Crawl4AI)                    │
└───────────────────────────┬────────────────────────────┘
                            │
                            ▼
┌────────────────────────────────────────────────────────┐
│ Extract Transform Load (ETL) Worker Layer              │
│ - Validate Record Integrity (Pydantic)                 │
│ - Type Cast String Numerics to INT / FLOAT             │
│ - Derive Hive Partition Keys (e.g., domain=x/dt=y)     │
└───────────────────────────┬────────────────────────────┘
                            │
                            ▼
┌────────────────────────────────────────────────────────┐
│ PyArrow Ingestion Core                                 │
│ - Cast to pyarrow.Table                                │
│ - Apply Static Explicit Schema                         │
└───────────────────────────┬────────────────────────────┘
                            │
                            ▼
┌────────────────────────────────────────────────────────┐
│ PyArrow Parquet Multi-Threaded Partition Writer        │
│ - Compression: Snappy                                  │
│ - Row Group Batch Size: 64MB                           │
└───────────────────────────┬────────────────────────────┘
                            │
                            ▼
┌────────────────────────────────────────────────────────┐
│ Cloud / Local Object Storage Layout                    │
│ s3://lakehouse/crawls/domain=xyz.com/year=2025/month=03│
└────────────────────────────────────────────────────────┘
```

### 4.1 PyArrow Lakehouse Partitioning Schema

Below is the type registry mapped explicitly to arrow internals for optimal columnar compression:

| Output Field | PyArrow Data Type | Nullable | Compression Strategy |
| :--- | :--- | :--- | :--- |
| `crawl_id` | `pa.string()` | False | Dictionary Encoding |
| `domain` | `pa.string()` | False | Dictionary Encoding |
| `url` | `pa.string()` | False | Bit-packed |
| `http_status` | `pa.int32()` | False | Run-length |
| `response_time_ms`| `pa.float64()` | True | Default (Snappy) |
| `page_markdown` | `pa.large_string()` | False | Snappy Compressed Chunk |
| `extracted_json` | `pa.large_string()` | True | Snappy Compressed Chunk |
| `ingested_at` | `pa.timestamp('ms')` | False | Delta Binary Packed |

### 4.2 Complete Implementation: End-to-End Parquet Streaming Ingest

Save this as `parquet_lakehouse_pipeline.py`. Dependencies: `crawl4ai`, `pyarrow`, `pandas`, `pydantic`.

```python
import asyncio
import os
import uuid
import datetime
from typing import List, Dict, Any
from urllib.parse import urlparse
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, HttpUrl
from crawl4ai import AsyncWebCrawler, CrawlerRunConfig, CacheMode

# ---------------------------------------------------------
# PyArrow Schema Definition
# ---------------------------------------------------------

PARQUET_LAKEHOUSE_SCHEMA = pa.schema([
    pa.field("crawl_id", pa.string(), nullable=False),
    pa.field("domain", pa.string(), nullable=False),
    pa.field("url", pa.string(), nullable=False),
    pa.field("http_status", pa.int32(), nullable=False),
    pa.field("response_time_ms", pa.float64(), nullable=True),
    pa.field("page_markdown", pa.large_string(), nullable=False),
    pa.field("extracted_json", pa.large_string(), nullable=True),
    pa.field("ingested_at", pa.timestamp("ms"), nullable=False),
    # Partition Keys explicitly designated
    pa.field("partition

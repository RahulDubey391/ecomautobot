# Production Crawl4AI & Agentic Web Extraction Engine

High-performance, LLM-ready asynchronous crawling and structured data ETL pipeline powered by [Crawl4AI](https://github.com/unclecode/crawl4ai), Playwright stealth browsing, and schema-guided validation.

## Core Architecture
- **Stealth Browsing & Evasion**: Custom user-agent rotation, viewport randomization, fingerprint cloaking, and DOM settlement hooks.
- **Schema-Guided Extraction**: Strong Pydantic data schemas executed via LLM-based structured extraction strategies or high-speed CSS selectors.
- **Dual-Mode Fallback**: Operates in live web crawling mode or local HTML mock mode with zero cloud credentials required for initial testing.
- **ETL Storage**: Normalized JSON Lines output with schema validation and extraction confidence metrics.

---

## Prerequisites
- Python 3.10+
- Chromium browser binaries via Playwright

## Quickstart

### 1. Install Dependencies & Playwright Browsers
```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
playwright install chromium
```

### 2. Configure Environment
```bash
cp .env.example .env
```
*Note: An `OPENAI_API_KEY` is optional for initial testing; the crawler falls back to schema-guided CSS extraction if no key is provided.*

### 3. Run Extraction Pipeline
Run the test pipeline with default sample targets (includes live tech blogs and an offline fallback page):
```bash
python -m src.pipeline
```

To pass custom URLs and specify an output file:
```bash
python -m src.pipeline --urls https://news.ycombinator.com https://en.wikipedia.org/wiki/Web_scraping --output data/results.jsonl
```

### 4. Inspect Extracted Records
```bash
cat data/extracted_records.jsonl
```

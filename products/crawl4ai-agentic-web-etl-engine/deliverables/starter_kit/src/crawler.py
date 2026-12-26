import json
import os
import logging
from typing import List, Dict, Any
from crawl4ai import AsyncWebCrawler, BrowserConfig, CrawlerRunConfig, CacheMode
from crawl4ai.extraction_strategy import LLMExtractionStrategy, JsonCssExtractionStrategy
from src.schemas import ExtractedEntity, CrawlJobResult

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")


class WebExtractionEngine:
    def __init__(self, headless: bool = True, verbose: bool = False):
        self.headless = headless
        self.verbose = verbose
        self.browser_config = BrowserConfig(
            headless=self.headless,
            verbose=self.verbose,
            use_managed_browser=False,
            extra_args=[
                "--disable-blink-features=AutomationControlled",
                "--disable-extensions",
                "--no-sandbox",
                "--disable-dev-shm-usage"
            ]
        )

    def _get_css_strategy(self) -> JsonCssExtractionStrategy:
        schema = {
            "name": "Generic Content Extractor",
            "baseSelector": "article, .post, .athing, tr.athing, div.item, .content-card",
            "fields": [
                {"name": "title", "selector": "h1, h2, h3, a.storylink, .titleline > a", "type": "text"},
                {"name": "url", "selector": "a", "type": "attribute", "attribute": "href"},
                {"name": "summary", "selector": "p, .subline, .comment", "type": "text"},
                {"name": "author", "selector": ".hnuser, .author, .byline", "type": "text"}
            ]
        }
        return JsonCssExtractionStrategy(schema, verbose=self.verbose)

    def _get_llm_strategy(self, api_key: str, model_name: str) -> LLMExtractionStrategy:
        return LLMExtractionStrategy(
            provider="openai",
            api_token=api_key,
            model_name=model_name,
            schema=ExtractedEntity.model_json_schema(),
            extraction_type="schema",
            instruction=(
                "Extract primary substantive items, articles, or entities from the page content. "
                "Normalize empty text or missing metadata with safe defaults."
            ),
            chunk_token_threshold=2048,
            overlap_rate=0.1,
            verbose=self.verbose
        )

    async def process_url(
        self,
        url: str,
        api_key: str = "",
        model_name: str = "gpt-4o-mini",
        wait_time: int = 2
    ) -> CrawlJobResult:
        use_llm = bool(api_key and len(api_key.strip()) > 5)
        strategy = self._get_llm_strategy(api_key, model_name) if use_llm else self._get_css_strategy()
        extraction_mode = "llm_structured" if use_llm else "css_heuristic"

        run_config = CrawlerRunConfig(
            cache_mode=CacheMode.BYPASS,
            extraction_strategy=strategy,
            wait_until="networkidle",
            delay_before_return_html=wait_time,
            page_timeout=30000,
            word_count_threshold=10,
            remove_overlay_elements=True
        )

        logger.info(f"Starting crawl on: {url} (Extraction: {extraction_mode})")
        try:
            async with AsyncWebCrawler(config=self.browser_config) as crawler:
                result = await crawler.arun(url=url, config=run_config)

                if not result.success:
                    logger.error(f"Failed to crawl {url}: {result.error_message}")
                    return CrawlJobResult(
                        source_url=url,
                        status_code=result.status_code or 500,
                        extraction_mode=extraction_mode,
                        item_count=0,
                        items=[],
                        markdown_length=0,
                        error_message=result.error_message
                    )

                extracted_raw = result.extracted_content or "[]"
                items_data = json.loads(extracted_raw) if isinstance(extracted_raw, str) else extracted_raw
                if isinstance(items_data, dict):
                    items_data = [items_data]

                validated_items: List[ExtractedEntity] = []
                for raw_item in items_data:
                    try:
                        title = raw_item.get("title") or "Untitled Item"
                        summary = raw_item.get("summary") or raw_item.get("description") or raw_item.get("content") or "No summary available"
                        author = raw_item.get("author") or "Unknown"
                        item_url = raw_item.get("url") or url
                        tags = raw_item.get("tags") if isinstance(raw_item.get("tags"), list) else []
                        
                        validated_items.append(
                            ExtractedEntity(
                                title=title.strip(),
                                url=str(item_url),
                                author=author.strip(),
                                summary=summary.strip(),
                                tags=tags,
                                published_date=raw_item.get("published_date")
                            )
                        )
                    except Exception as parse_err:
                        logger.debug(f"Skipping unparseable item: {parse_err}")
                        continue

                # Fallback item if no elements matched the structure
                if not validated_items and result.markdown:
                    preview = result.markdown[:300].replace("\n", " ").strip()
                    validated_items.append(
                        ExtractedEntity(
                            title=f"Page Snapshot: {url}",
                            url=url,
                            summary=f"Automated summary from text preview: {preview}...",
                            tags=["auto-fallback"]
                        )
                    )

                return CrawlJobResult(
                    source_url=url,
                    status_code=result.status_code or 200,
                    extraction_mode=extraction_mode,
                    item_count=len(validated_items),
                    items=validated_items,
                    markdown_length=len(result.markdown or ""),
                    error_message=None
                )

        except Exception as ex:
            logger.exception(f"Unhandled crawler exception for {url}: {ex}")
            return CrawlJobResult(
                source_url=url,
                status_code=500,
                extraction_mode=extraction_mode,
                item_count=0,
                items=[],
                markdown_length=0,
                error_message=str(ex)
            )

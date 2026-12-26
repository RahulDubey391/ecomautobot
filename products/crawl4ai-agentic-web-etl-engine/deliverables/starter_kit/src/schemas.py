from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel, Field, HttpUrl


class ExtractedEntity(BaseModel):
    title: str = Field(description="Title or headline of the entity/article/item")
    url: Optional[str] = Field(default=None, description="Direct link associated with the item")
    author: Optional[str] = Field(default="Unknown", description="Author, maintainer, or poster")
    summary: str = Field(description="Concise summary or description of the content")
    tags: List[str] = Field(default_factory=list, description="Extracted topical keywords, tags, or badges")
    published_date: Optional[str] = Field(default=None, description="Date published or last updated if available")


class CrawlJobResult(BaseModel):
    source_url: str
    status_code: int
    crawl_timestamp: datetime = Field(default_factory=datetime.utcnow)
    extraction_mode: str = Field(description="'llm_structured' or 'css_heuristic'")
    item_count: int
    items: List[ExtractedEntity]
    markdown_length: int
    error_message: Optional[str] = None

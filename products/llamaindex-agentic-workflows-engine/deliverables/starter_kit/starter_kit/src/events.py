"""Event definitions for the Agentic RAG workflow."""

from typing import List, Optional
from llama_index.core.workflow import Event
from llama_index.core.schema import NodeWithScore


class RoutingEvent(Event):
    """Emitted once intent has been classified."""
    strategy: str  # "rag" | "direct"
    query: str
    sub_questions: List[str]


class RetrievalEvent(Event):
    """Carries retrieved context chunks into the verification layer."""
    query: str
    nodes: List[NodeWithScore]


class ValidationEvent(Event):
    """Carries evaluated sufficiency score of retrieved context."""
    query: str
    nodes: List[NodeWithScore]
    is_sufficient: bool
    critique: Optional[str] = None
    retry_count: int = 0

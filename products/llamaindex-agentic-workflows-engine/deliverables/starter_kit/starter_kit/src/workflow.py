"""Production-ready event-driven agentic RAG workflow."""

import os
from typing import Any, List
from llama_index.core.workflow import Workflow, StartEvent, StopEvent, step, Context
from llama_index.core.schema import Document, NodeWithScore, TextNode
from llama_index.core import VectorStoreIndex
from llama_index.core.llms import LLM

from src.events import RoutingEvent, RetrievalEvent, ValidationEvent


class EnterpriseAgenticWorkflow(Workflow):
    """Event-driven workflow featuring dynamic intent routing, retrieval verification,
    and iterative query reflection."""

    def __init__(self,
                 index: VectorStoreIndex,
                 llm: LLM,
                 max_retries: int = 2,
                 **kwargs: Any):
        super().__init__(**kwargs)
        self.index = index
        self.retriever = index.as_retriever(similarity_top_k=3)
        self.llm = llm
        self.max_retries = max_retries

    @step
    async def route_query(self, ctx: Context, ev: StartEvent) -> RoutingEvent:
        query = ev.get("query")
        if not query:
            raise ValueError("StartEvent must contain 'query' field")

        await ctx.set("original_query", query)
        await ctx.set("retry_count", 0)

        prompt = (
            f"Classify this query. If it requires technical docs or SLA details, "
            f"reply 'rag'. If it is a generic greeting/general knowledge, reply 'direct'.\nQuery: {query}\nAnswer:"
        )
        response = await self.llm.acomplete(prompt)
        choice = response.text.strip().lower()
        strategy = "rag" if "rag" in choice else "direct"

        return RoutingEvent(strategy=strategy, query=query, sub_questions=[query])

    @step
    async def handle_routing(self, ctx: Context, ev: RoutingEvent) -> RetrievalEvent | StopEvent:
        if ev.strategy == "direct":
            prompt = f"Answer succinctly: {ev.query}"
            response = await self.llm.acomplete(prompt)
            return StopEvent(result={"answer": response.text.strip(), "source": "direct_llm"})

        nodes = await self.retriever.aretrieve(ev.query)
        return RetrievalEvent(query=ev.query, nodes=nodes)

    @step
    async def validate_retrieval(self, ctx: Context, ev: RetrievalEvent) -> ValidationEvent:
        retry_count = await ctx.get("retry_count", default=0)
        context_summary = " ".join([n.node.get_content() for n in ev.nodes])

        if not ev.nodes or len(context_summary.strip()) < 20:
            return ValidationEvent(
                query=ev.query,
                nodes=ev.nodes,
                is_sufficient=False,
                critique="No relevant text found in candidate chunks.",
                retry_count=retry_count
            )

        eval_prompt = (
            f"Does the following context contain enough information to answer: '{ev.query}'?\n"
            f"Context: {context_summary}\n"
            f"Reply 'YES' or 'NO' followed by a short critique."
        )
        res = await self.llm.acomplete(eval_prompt)
        text = res.text.strip()
        is_sufficient = text.upper().startswith("YES")

        return ValidationEvent(
            query=ev.query,
            nodes=ev.nodes,
            is_sufficient=is_sufficient,
            critique=text,
            retry_count=retry_count
        )

    @step
    async def synthesize_or_reflect(self, ctx: Context, ev: ValidationEvent) -> RetrievalEvent | StopEvent:
        if ev.is_sufficient or ev.retry_count >= self.max_retries:
            context_text = "\n\n".join([n.node.get_content() for n in ev.nodes])
            orig_query = await ctx.get("original_query", default=ev.query)
            synth_prompt = (
                f"You are an enterprise support architect. Synthesize a definitive answer using context.\n"
                f"Context:\n{context_text}\n\nQuestion: {orig_query}\nAnswer:"
            )
            answer = await self.llm.acomplete(synth_prompt)
            return StopEvent(result={
                "answer": answer.text.strip(),
                "sources": [n.node.node_id for n in ev.nodes],
                "retries": ev.retry_count,
                "critique": ev.critique
            })

        # Reflection: rephrase search query to recover missing context
        next_retry = ev.retry_count + 1
        await ctx.set("retry_count", next_retry)
        reflection_prompt = (
            f"Context retrieval was insufficient. Critique: {ev.critique}.\n"
            f"Original query: {ev.query}\n"
            f"Generate a single improved search term to locate the missing details:"
        )
        new_query_res = await self.llm.acomplete(reflection_prompt)
        new_query = new_query_res.text.strip().replace('"', '')

        nodes = await self.retriever.aretrieve(new_query)
        return RetrievalEvent(query=new_query, nodes=nodes)

# Production LlamaIndex Workflows & Agentic Architecture Engine

A production-grade, event-driven Agentic RAG implementation built on `llama-index-core` workflows. It replaces fragile DAG chains with asynchronous, stateful event streams supporting dynamic routing, semantic reflection, and human/schema validation.

## Architecture

```text
      [StartEvent: user query]
                 │
                 ▼
         (route_and_plan)
          ┌──────┴──────┐
          ▼             ▼
    [RetrieveEvent] [DirectAnswerEvent]
          │             │
          ▼             │
    (retrieve_docs)     │
          │             │
          ▼             │
   [ValidateEvent]      │
          │             │
   ┌──────┴──────┐      │
   │ (passed)    │      │
   ▼             ▼      ▼
(synthesize)   (reflect_and_retry)
   │
   ▼
[StopEvent: final answer]
```

## Prerequisites

- Python 3.10+
- An OpenAI API Key (or use built-in Mock mode for offline testing)

## Quickstart

1. **Clone and setup virtual environment:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. **Configure environment:**
   ```bash
   cp .env.example .env
   # Edit .env with your OPENAI_API_KEY, or keep MOCK_LLM=true to test offline
   ```

3. **Run the workflow:**
   ```bash
   # Offline / dry-run mode (no API key needed)
   python -m src.main --mock

   # Live execution against enterprise vector store & OpenAI
   python -m src.main --query "What are the disaster recovery SLAs for tier-1 storage services?"
   ```

4. **Inspect workflow events:**
   Pass `--verbose` to view each intermediate step and context state transformation.

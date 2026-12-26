# Production PydanticAI & Type-Safe Agent Engine

This starter kit provides a production-ready, type-safe agent engine built on [PydanticAI](https://ai.pydantic.dev/). It showcases runtime schema validation, dynamic dependency injection, structured output validation, and a deterministic offline test harness using `TestModel`.

## Core Architecture Patterns

- **Strict Structured Outputs**: LLM outputs conform to typed Pydantic models (`SupportTicketResolution`), eliminating string-parsing fragility.
- **Runtime Dependency Injection**: State, database clients, and external API gateways are injected via `pydantic_ai.RunContext` rather than global state.
- **Type-Safe Tool Registration**: Tools use native Python type hints and Pydantic validation for incoming tool arguments.
- **Dual-Mode Execution**: Runs against live OpenAI-compatible LLMs when configured, or transparently falls back to `pydantic_ai.models.test.TestModel` for local offline verification.

## Prerequisites

- Python 3.10 or higher
- `pip` or `uv`

## Quickstart

1. **Clone & Set Up Virtual Environment**:
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # On Windows: .venv\Scripts\activate
   pip install -e .
   ```

2. **Configure Environment**:
   ```bash
   cp .env.example .env
   ```
   *(Optional: Add your `OPENAI_API_KEY` to run against live OpenAI models; otherwise, the runner defaults to offline evaluation mode).* 

3. **Run the Interactive Agent Pipeline**:
   ```bash
   python -m src.main
   ```

4. **Run the Automated Test Suite**:
   ```bash
   pytest tests/
   ```

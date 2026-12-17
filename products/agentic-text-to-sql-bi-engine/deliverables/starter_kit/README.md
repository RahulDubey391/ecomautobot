# Production Agentic Text-to-SQL & Conversational BI Engine

This starter kit implements an enterprise-grade agentic Text-to-SQL pipeline with:
1. **Dynamic Schema Pruning**: Token-efficient context generation based on question semantics.
2. **Few-Shot Retrieval**: In-memory cosine similarity retrieval for relevant SQL exemplars.
3. **AST Validation & Security Guardrails**: `sqlglot`-powered AST parsing enforcing read-only permissions, dialect standardization, and schema entity verification before execution.
4. **Self-Healing Execution Loop**: Catches AST and database runtime errors (e.g., missing group-bys, column typos) and re-prompts the model with precise error traces.

## Prerequisites
- Python 3.10+
- Virtual environment manager (`venv` or `conda`)

## Quickstart

1. **Install dependencies**:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```

2. **Run the Engine**:
   ```bash
   python -m src.main
   ```
   *Note: Runs out-of-the-box in simulated LLM mode without requiring external API keys. To connect live OpenAI models, set `OPENAI_API_KEY` in your environment or a `.env` file.*

## Architecture
- `src/validator.py`: SQLGlot AST validation, read-only guarantees, and dynamic schema catalog.
- `src/retriever.py`: Vector/term similarity retrieval for relevant few-shot exemplars.
- `src/agent.py`: Self-healing loop with state tracking, error feedback, and execution.
- `src/main.py`: SQLite fixture setup (enterprise e-commerce schema) and verification runner.

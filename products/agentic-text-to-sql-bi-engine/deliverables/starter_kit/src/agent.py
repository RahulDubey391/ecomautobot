import sqlite3
import os
from typing import Optional, List, Dict, Any
from src.validator import ASTValidator, DynamicSchemaPruner
from src.retriever import FewShotRetriever


class LLMBackend:
    """Dispatches to OpenAI when API key is set; otherwise operates in deterministic recovery simulation."""

    def __init__(self):
        self.api_key = os.getenv("OPENAI_API_KEY", "").strip()

    def generate_sql(self, prompt: str, attempt: int, error_feedback: Optional[str] = None) -> str:
        if self.api_key:
            from openai import OpenAI
            client = OpenAI(api_key=self.api_key)
            response = client.chat.completions.create(
                model=os.getenv("OPENAI_MODEL", "gpt-4o-mini"),
                messages=[{"role": "user", "content": prompt}],
                temperature=0.0,
            )
            content = response.choices[0].message.content or ""
            return content.replace("```sql", "").replace("```", "").strip()

        # Deterministic simulation demonstrating self-healing behavior
        if "top spending customer" in prompt.lower():
            if attempt == 1:
                # Bug 1: references non-existent column 'total_price' instead of 'total_amount'
                return "SELECT c.customer_name, SUM(o.total_price) as spent FROM customers c JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.customer_name ORDER BY spent DESC LIMIT 1;"
            # Corrected query
            return "SELECT c.customer_name, SUM(o.total_amount) as spent FROM customers c JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.customer_name ORDER BY spent DESC LIMIT 1;"

        if "average order value by category" in prompt.lower():
            if attempt == 1:
                # Bug 2: Missing group by
                return "SELECT p.category, AVG(o.total_amount) as aov FROM products p JOIN orders o ON p.product_id = o.product_id;"
            return "SELECT p.category, ROUND(AVG(o.total_amount), 2) as aov FROM products p JOIN orders o ON p.product_id = o.product_id GROUP BY p.category ORDER BY aov DESC;"

        # Default fallback standard query
        return "SELECT COUNT(*) as total_orders, SUM(total_amount) as gross_revenue FROM orders;"


class TextToSQLAgent:
    """Self-healing Text-to-SQL Agent with pruning, AST validation, and execution guards."""

    def __init__(
        self,
        db_conn: sqlite3.Connection,
        full_schema: Dict[str, Dict[str, str]],
        exemplars: List[Dict[str, str]],
        max_attempts: int = 3,
    ):
        self.conn = db_conn
        self.pruner = DynamicSchemaPruner(full_schema)
        self.retriever = FewShotRetriever(exemplars)
        catalog = {table: list(cols.keys()) for table, cols in full_schema.items()}
        self.validator = ASTValidator(catalog)
        self.backend = LLMBackend()
        self.max_attempts = max_attempts

    def _build_prompt(self, question: str, pruned_schema: str, few_shots: List[Dict[str, str]], error_context: Optional[str]) -> str:
        examples_text = "\n\n".join(
            f"Question: {ex['question']}\nSQL: {ex['sql']}" for ex in few_shots
        )
        feedback_block = f"\nPREVIOUS ERROR TRACE (Fix this immediately):\n{error_context}\n" if error_context else ""

        return f"""You are a precise SQLite SQL BI specialist. Generate ONLY raw executable SQL without markdown or explanation.

Database Schema:
{pruned_schema}

Reference Examples:
{examples_text}
{feedback_block}
Question: {question}
SQL:"""

    def execute_conversational_bi(self, user_question: str) -> Dict[str, Any]:
        pruned_schema = self.pruner.prune(user_question)
        few_shots = self.retriever.retrieve(user_question, top_k=2)
        
        error_trace: Optional[str] = None
        generated_sql = ""
        history = []

        for attempt in range(1, self.max_attempts + 1):
            prompt = self._build_prompt(user_question, pruned_schema, few_shots, error_trace)
            generated_sql = self.backend.generate_sql(prompt, attempt=attempt, error_feedback=error_trace)
            
            # Step 1: AST and Guardrail Verification
            is_valid, val_result, stage = self.validator.validate(generated_sql, dialect="sqlite")
            if not is_valid:
                error_trace = f"[AST Validation Failed at {stage}]: {val_result}"
                history.append({"attempt": attempt, "sql": generated_sql, "error": error_trace})
                continue

            clean_sql = val_result

            # Step 2: Database Execution Guardrail
            try:
                cursor = self.conn.cursor()
                cursor.execute(clean_sql)
                columns = [desc[0] for desc in cursor.description] if cursor.description else []
                rows = cursor.fetchall()
                return {
                    "status": "SUCCESS",
                    "question": user_question,
                    "attempts": attempt,
                    "sql": clean_sql,
                    "columns": columns,
                    "data": rows,
                    "history": history,
                }
            except sqlite3.OperationalError as db_err:
                error_trace = f"[Database Runtime OperationalError]: {str(db_err)}"
                history.append({"attempt": attempt, "sql": clean_sql, "error": error_trace})
            except Exception as ex:
                error_trace = f"[Execution Error]: {str(ex)}"
                history.append({"attempt": attempt, "sql": clean_sql, "error": error_trace})

        return {
            "status": "FAILED",
            "question": user_question,
            "attempts": self.max_attempts,
            "last_sql": generated_sql,
            "error": error_trace,
            "history": history,
        }

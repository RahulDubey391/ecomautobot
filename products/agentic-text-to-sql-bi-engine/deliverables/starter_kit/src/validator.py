import sqlglot
from sqlglot import exp
from typing import Dict, List, Set, Tuple


class ASTValidator:
    """Validates and inspects SQL queries using Abstract Syntax Trees via sqlglot."""

    ALLOWED_STATEMENTS = {exp.Select}
    FORBIDDEN_EXPRESSIONS = (
        exp.Insert,
        exp.Update,
        exp.Delete,
        exp.Drop,
        exp.Alter,
        exp.Create,
    )

    def __init__(self, schema_catalog: Dict[str, List[str]]):
        # Dict mapping lowercase table name -> list of lowercase column names
        self.schema_catalog = {
            t.lower(): [c.lower() for c in cols] for t, cols in schema_catalog.items()
        }

    def validate(self, query: str, dialect: str = "sqlite") -> Tuple[bool, str, str]:
        """
        Parses and validates that query is syntactically correct, strictly read-only,
        and references legitimate tables.
        
        Returns: (is_valid, normalized_sql_or_error, error_stage)
        """
        try:
            parsed = sqlglot.parse_one(query, read=dialect)
        except sqlglot.errors.ParseError as pe:
            return False, f"SQL Syntax Error: {str(pe)}", "SYNTAX_PARSER"

        if parsed is None:
            return False, "Query parsed to empty statement.", "EMPTY_QUERY"

        # Security Check: Ensure query is read-only SELECT
        if any(parsed.find(expr) for expr in self.FORBIDDEN_EXPRESSIONS):
            return False, "Security violation: Non-SELECT queries (INSERT, UPDATE, DELETE, DROP, ALTER) are forbidden.", "SECURITY_GUARDRAIL"

        if not isinstance(parsed, exp.Select) and not parsed.find(exp.Select):
            return False, "Statement must be a valid SELECT query.", "SECURITY_GUARDRAIL"

        # Verify referenced tables exist in catalog
        tables: Set[str] = {t.name.lower() for t in parsed.find_all(exp.Table) if t.name}
        missing_tables = [t for t in tables if t not in self.schema_catalog]
        if missing_tables:
            return False, f"Referenced non-existent tables: {missing_tables}. Available tables: {list(self.schema_catalog.keys())}", "SCHEMA_INTEGRITY"

        normalized_sql = parsed.sql(dialect=dialect, pretty=True)
        return True, normalized_sql, "OK"


class DynamicSchemaPruner:
    """Prunes schema documentation to only relevant tables and columns based on question tokens."""

    def __init__(self, full_schema: Dict[str, Dict[str, str]]):
        # full_schema format: { table_name: { column_name: data_type } }
        self.full_schema = full_schema

    def prune(self, user_question: str) -> str:
        keywords = set(user_question.lower().replace("?", "").replace(",", "").split())
        pruned: Dict[str, Dict[str, str]] = {}

        for table, columns in self.full_schema.items():
            table_match = table.lower() in keywords
            col_match = any(c.lower() in keywords for c in columns.keys())
            
            # If question explicitly mentions parts of schema, or always keep main entities
            if table_match or col_match or len(self.full_schema) <= 4:
                pruned[table] = columns

        schema_lines = []
        for table, cols in pruned.items():
            col_defs = ", ".join(f"{c} ({t})" for c, t in cols.items())
            schema_lines.append(f"CREATE TABLE {table} ({col_defs});")

        return "\n".join(schema_lines)

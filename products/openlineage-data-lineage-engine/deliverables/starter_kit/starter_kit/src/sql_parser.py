from dataclasses import dataclass, field
from typing import Dict, List, Set
import openlineage_sql

@dataclass
class ColumnMapping:
    output_column: str
    input_columns: List[str] = field(default_factory=list)
    transform_description: str = "DIRECT"

@dataclass
class LineageExtractionResult:
    in_tables: List[str]
    out_tables: List[str]
    column_mappings: Dict[str, ColumnMapping]

class SQLLineageParser:
    """Extracts table and column-level lineage from Spark / dbt SQL queries."""

    def __init__(self, default_namespace: str = "iceberg_warehouse"):
        self.namespace = default_namespace

    def parse_query(self, sql_query: str) -> LineageExtractionResult:
        metadata = openlineage_sql.parse([sql_query])
        
        in_tables = [f"{t.name}" for t in metadata.inputs]
        out_tables = [f"{t.name}" for t in metadata.outputs]
        column_mappings: Dict[str, ColumnMapping] = {}

        # openlineage-sql extracts column-level lineage relationships
        if hasattr(metadata, "column_lineage") and metadata.column_lineage:
            for col_lineage in metadata.column_lineage:
                out_col = col_lineage.descendant.name
                sources = [
                    f"{anc.origin.name}.{anc.name}" if anc.origin else anc.name
                    for anc in col_lineage.lineage
                ]
                column_mappings[out_col] = ColumnMapping(
                    output_column=out_col,
                    input_columns=sources,
                    transform_description="TRANSFORMED"
                )
        
        # Fallback heuristic parser if syntax is a direct CREATE/INSERT projection
        if not column_mappings and "SELECT" in sql_query.upper():
            column_mappings = self._fallback_select_parser(sql_query, in_tables)

        return LineageExtractionResult(
            in_tables=in_tables,
            out_tables=out_tables,
            column_mappings=column_mappings
        )

    def _fallback_select_parser(self, sql: str, in_tables: List[str]) -> Dict[str, ColumnMapping]:
        mappings = {}
        primary_in = in_tables[0] if in_tables else "unknown_source"
        try:
            select_part = sql.upper().split("SELECT")[1].split("FROM")[0]
            cols = [c.strip() for c in select_part.split(",")]
            for col in cols:
                tokens = col.split(" AS ")
                out_col = tokens[-1].strip().lower()
                in_col = tokens[0].strip().lower()
                clean_in_col = in_col.split(".")[-1]
                mappings[out_col] = ColumnMapping(
                    output_column=out_col,
                    input_columns=[f"{primary_in}.{clean_in_col}"],
                    transform_description="PROJECT"
                )
        except Exception:
            pass
        return mappings

import os
from typing import List, Optional, Dict, Any
import yaml
from pydantic import BaseModel, Field
from rich.console import Console
from rich.table import Table
from src.lakehouse import get_duckdb_connection, seed_lakehouse

console = Console()

class QueryRequest(BaseModel):
    metrics: List[str] = Field(..., min_length=1, description="List of metrics defined in the manifest")
    dimensions: List[str] = Field(default_factory=list, description="List of dimensions to group by")
    time_dimension: Optional[str] = Field(default=None, description="Time dimension name (e.g., created_at)")
    time_grain: Optional[str] = Field(default="month", description="Aggregation granularity: day, week, month, year")
    filters: Optional[Dict[str, Any]] = Field(default_factory=dict, description="Key-value filter mapping")

class SemanticCompiler:
    def __init__(self, manifest_path: str = "config/semantic_manifest.yaml"):
        with open(manifest_path, "r") as f:
            self.manifest = yaml.safe_load(f)
        self.models = {m["name"]: m for m in self.manifest["models"]}
        self.metrics = {m["name"]: m for m in self.manifest["metrics"]}
        self.joins = self.manifest.get("joins", [])

    def _resolve_dimension(self, dim_name: str):
        for m_name, model in self.models.items():
            for dim in model.get("dimensions", []):
                if dim["name"] == dim_name:
                    return m_name, dim
        raise ValueError(f"Dimension '{dim_name}' not defined in semantic manifest.")

    def _resolve_measure(self, measure_name: str):
        for m_name, model in self.models.items():
            for measure in model.get("measures", []):
                if measure["name"] == measure_name:
                    return m_name, measure
        raise ValueError(f"Measure '{measure_name}' not defined in semantic manifest.")

    def compile(self, req: QueryRequest) -> str:
        required_measures = set()
        for m_name in req.metrics:
            if m_name not in self.metrics:
                raise ValueError(f"Metric '{m_name}' not declared in manifest.")
            required_measures.update(self.metrics[m_name]["required_measures"])

        needed_models = set()
        measure_sqls = []
        for m_name in required_measures:
            model_name, measure_def = self._resolve_measure(m_name)
            needed_models.add(model_name)
            agg = measure_def["agg"].lower()
            expr = measure_def["expr"]
            if agg == "count_distinct":
                measure_sqls.append(f"COUNT(DISTINCT {expr}) AS {m_name}")
            elif agg in ("sum", "avg", "min", "max", "count"):
                measure_sqls.append(f"{agg.upper()}({expr}) AS {m_name}")
            else:
                measure_sqls.append(f"{expr} AS {m_name}")

        select_dims = []
        group_by_positions = []
        col_idx = 1

        if req.time_dimension:
            t_model, t_dim = self._resolve_dimension(req.time_dimension)
            needed_models.add(t_model)
            grain = req.time_grain or "month"
            time_col_expr = f"date_trunc('{grain}', {t_dim['expr']})::DATE AS {req.time_dimension}_{grain}"
            select_dims.append(time_col_expr)
            group_by_positions.append(str(col_idx))
            col_idx += 1

        for d_name in req.dimensions:
            d_model, dim_def = self._resolve_dimension(d_name)
            needed_models.add(d_model)
            select_dims.append(f"{dim_def['expr']} AS {d_name}")
            group_by_positions.append(str(col_idx))
            col_idx += 1

        # Resolve base model & joins
        base_model_name = "orders" if "orders" in needed_models else list(needed_models)[0]
        from_clause = f"FROM read_parquet('{self.models[base_model_name]['table']}') AS {base_model_name}"

        for join in self.joins:
            if join["left"] == base_model_name and join["right"] in needed_models:
                target = join["right"]
                from_clause += f" {join['type'].upper()} JOIN read_parquet('{self.models[target]['table']}') AS {target} ON {join['on']}"

        where_clauses = []
        if req.filters:
            for k, v in req.filters.items():
                where_clauses.append(f"{k} = '{v}'" if isinstance(v, str) else f"{k} = {v}")
        where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

        # Aggregation CTE
        measures_inner = ", ".join(measure_sqls)
        dims_inner = (", ".join(select_dims) + ", ") if select_dims else ""
        group_clause = f"GROUP BY {', '.join(group_by_positions)}" if group_by_positions else ""

        cte_sql = f"""
        SELECT
            {dims_inner}
            {measures_inner}
        {from_clause}
        {where_sql}
        {group_clause}
        """

        # Outer query computing final metric formulas
        final_projections = []
        if req.time_dimension:
            final_projections.append(f"{req.time_dimension}_{req.time_grain or 'month'}")
        for d in req.dimensions:
            final_projections.append(d)
        for m_name in req.metrics:
            formula = self.metrics[m_name]["formula"]
            final_projections.append(f"{formula} AS {m_name}")

        compiled_sql = f"""
WITH semantic_base AS (
{cte_sql.strip()}
)
SELECT
    {', '.join(final_projections)}
FROM semantic_base
ORDER BY 1 DESC
"""
        return compiled_sql.strip()

    def execute(self, req: QueryRequest):
        sql = self.compile(req)
        con = get_duckdb_connection()
        res = con.execute(sql).df()
        return sql, res

if __name__ == "__main__":
    if not os.path.exists("data/lakehouse/orders.parquet"):
        seed_lakehouse()

    compiler = SemanticCompiler()
    sample_query = QueryRequest(
        metrics=["net_revenue", "active_subscribers", "arpu"],
        dimensions=["customer_tier"],
        time_dimension="created_at",
        time_grain="month"
    )
    sql, df = compiler.execute(sample_query)
    console.print("[bold green]=== Generated Pushdown SQL ===[/bold green]")
    console.print(sql)
    console.print("\n[bold cyan]=== Metric Result DataFrame ===[/bold cyan]")
    console.print(df.to_string(index=False))

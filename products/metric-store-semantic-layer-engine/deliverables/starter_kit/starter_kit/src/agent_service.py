from typing import Dict, Any, List
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from src.compiler import SemanticCompiler, QueryRequest
from src.lakehouse import seed_lakehouse
import os

app = FastAPI(
    title="Lakehouse Semantic Layer & Metric Store",
    description="Hallucination-free canonical metric compiler for LLM Agents and BI tools.",
    version="1.0.0"
)

compiler = SemanticCompiler()

@app.on_event("startup")
def startup_event():
    if not os.path.exists("data/lakehouse/orders.parquet"):
        seed_lakehouse()

class MetricCatalogItem(BaseModel):
    name: str
    description: str
    formula: str
    required_measures: List[str]

class QueryResponse(BaseModel):
    compiled_sql: str
    columns: List[str]
    data: List[Dict[str, Any]]
    row_count: int
    lineage: Dict[str, Any]

@app.get("/api/v1/metrics", response_model=List[MetricCatalogItem])
def list_metrics():
    """Catalog endpoint for AI Agents to inspect available deterministic business metrics."""
    manifest_metrics = compiler.metrics.values()
    return [
        MetricCatalogItem(
            name=m["name"],
            description=m.get("description", ""),
            formula=m["formula"],
            required_measures=m.get("required_measures", [])
        )
        for m in manifest_metrics
    ]

@app.post("/api/v1/metrics/query", response_model=QueryResponse)
def execute_metric_query(request: QueryRequest):
    """
    Deterministic query interface for LLMs and BI tools.
    Guarantees no ad-hoc SQL hallucinations by compiling declared metrics down to Lakehouse SQL.
    """
    try:
        sql, df = compiler.execute(request)
        clean_df = df.where(df.notnull(), None)
        records = clean_df.to_dict(orient="records")
        return QueryResponse(
            compiled_sql=sql,
            columns=list(df.columns),
            data=records,
            row_count=len(records),
            lineage={
                "requested_metrics": request.metrics,
                "dimensions": request.dimensions,
                "engine": "DuckDB/Parquet (Iceberg-compatible)"
            }
        )
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.get("/health")
def health():
    return {"status": "healthy", "semantic_models_loaded": len(compiler.models)}

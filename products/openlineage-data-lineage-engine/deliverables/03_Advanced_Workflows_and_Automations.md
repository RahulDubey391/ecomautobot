# Module 3: End-to-End Extraction Pipelines & Breaking Change CI/CD

## 1. Architectural Overview & Blast-Radius Engine

Data engineering teams face severe operational risk when modifying upstream schemas in lakehouses and transformation layers. A single renamed column in an Apache Iceberg base table can silently break downstream dbt models, Airflow orchestration jobs, and executive BI dashboards. 

This module implements a closed-loop CI/CD validation system. It consumes OpenLineage events, builds a column-level directed acyclic graph (DAG) using NetworkX, computes the precise blast radius of schema modifications in pull requests, and emits cross-platform lineage traces bridging Apache Iceberg table snapshots directly to downstream BI endpoints.

```
+-----------------------------------------------------------------------------------+
|                            PULL REQUEST WORKFLOW                                  |
|                                                                                   |
|  +--------------------+        +---------------------+        +----------------+  |
|  | PR Schema Mutation | -----> | Schema Diff Engine  | -----> | Blast-Radius   |  |
|  | (dbt/Iceberg DDL)  |        | (AST & Type Check)  |        | Analysis       |  |
|  +--------------------+        +---------------------+        +-------+--------+  |
+-----------------------------------------------------------------------|-----------+
                                                                        |
                                                                        v
+-----------------------------------------------------------------------+-----------+
|                          LINEAGE RESOLUTION                                       |
|                                                                                   |
|  +--------------------+        +---------------------+        +----------------+  |
|  | Marquez / OL API   | -----> | NetworkX Graph Engine| -----> | Markdown PR    |  |
|  | Metadata Store     |        | (Column & Table DAG)|        | Status Matrix  |  |
|  +--------------------+        +---------------------+        +----------------+  |
+-----------------------------------------------------------------------------------+
```

---

## 2. Column-Level Lineage Graph Engine (NetworkX)

The script below fetches lineage metadata from an OpenLineage-compliant backend (such as Marquez), builds an in-memory directed graph of datasets and column-level transformations, and calculates the transitive blast radius of any schema modification.

Save this file as `lineage_engine/graph_builder.py`.

```python
"""
lineage_engine/graph_builder.py
Column-level Lineage Graph Builder & Impact Analysis Engine using NetworkX.
"""

from typing import Dict, List, Set, Tuple, Optional, Any
import requests
import networkx as nx
from pydantic import BaseModel, Field


class ColumnImpact(BaseModel):
    dataset: str
    column: str
    depth: int
    transformation_type: Optional[str] = None


class BlastRadiusReport(BaseModel):
    root_dataset: str
    root_column: str
    affected_datasets_count: int
    affected_columns_count: int
    impacted_bi_assets: List[str]
    impact_paths: List[List[str]]
    direct_downstream: List[ColumnImpact]
    transitive_downstream: List[ColumnImpact]


class LineageGraphEngine:
    def __init__(self, marquez_base_url: str, namespace: str = "default"):
        self.base_url = marquez_base_url.rstrip("/")
        self.namespace = namespace
        self.graph = nx.DiGraph()

    def fetch_lineage_events(self, node_id: str, depth: int = 10) -> Dict[str, Any]:
        """Fetch lineage graph payload from Marquez API."""
        url = f"{self.base_url}/api/v1/lineage"
        params = {
            "nodeId": f"dataset:{self.namespace}:{node_id}",
            "depth": depth
        }
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        return response.json()

    def build_graph(self, root_dataset: str, depth: int = 10) -> None:
        """Parse OpenLineage graph API responses into a typed NetworkX DiGraph."""
        data = self.fetch_lineage_events(root_dataset, depth)
        graph_nodes = data.get("graph", [])

        for node in graph_nodes:
            node_id = node.get("id")
            node_type = node.get("type")
            node_data = node.get("data", {})
            
            # Add table/dataset node
            self.graph.add_node(
                node_id,
                type=node_type,
                name=node_data.get("name"),
                namespace=node_data.get("namespace"),
                facets=node_data.get("facets", {})
            )

            # Process columnLineage facet if present
            facets = node_data.get("facets", {})
            column_lineage = facets.get("columnLineage", {}).get("fields", {})

            for target_col, col_meta in column_lineage.items():
                target_col_node = f"{node_id}#{target_col}"
                self.graph.add_node(
                    target_col_node,
                    type="COLUMN",
                    column=target_col,
                    dataset=node_id
                )
                # Link column to its parent dataset
                self.graph.add_edge(node_id, target_col_node, relationship="CONTAINS")

                # Map input column upstream dependencies
                for input_field in col_meta.get("inputFields", []):
                    source_dataset = f"dataset:{input_field.get('namespace')}:{input_field.get('name')}"
                    source_col = input_field.get("field")
                    source_col_node = f"{source_dataset}#{source_col}"

                    self.graph.add_node(
                        source_col_node,
                        type="COLUMN",
                        column=source_col,
                        dataset=source_dataset
                    )
                    # Directed edge: Upstream Column -> Downstream Column
                    self.graph.add_edge(
                        source_col_node,
                        target_col_node,
                        relationship="DERIVED_FROM",
                        transformation=col_meta.get("transformationType", "IDENTITY"),
                        description=col_meta.get("transformationDescription", "")
                    )

            # Process Dataset level in/out edges
            in_edges = node.get("inEdges", [])
            for edge in in_edges:
                origin_id = edge.get("origin")
                destination_id = edge.get("destination")
                self.graph.add_edge(origin_id, destination_id, relationship="FLOWS_TO")

    def compute_column_blast_radius(self, dataset_name: str, column_name: str) -> BlastRadiusReport:
        """Calculate every downstream column, model, and BI tool impacted by a column change."""
        root_node = f"dataset:{self.namespace}:{dataset_name}#{column_name}"
        
        if not self.graph.has_node(root_node):
            return BlastRadiusReport(
                root_dataset=dataset_name,
                root_column=column_name,
                affected_datasets_count=0,
                affected_columns_count=0,
                impacted_bi_assets=[],
                impact_paths=[],
                direct_downstream=[],
                transitive_downstream=[]
            )

        # Find all reachable downstream column nodes using DFS
        descendants = nx.descendants(self.graph, root_node)
        
        direct_downstream: List[ColumnImpact] = []
        transitive_downstream: List[ColumnImpact] = []
        impacted_bi_assets: Set[str] = set()
        affected_datasets: Set[str] = set()
        impact_paths: List[List[str]] = []

        for desc in descendants:
            node_data = self.graph.nodes[desc]
            if node_data.get("type") == "COLUMN":
                ds_name = node_data.get("dataset", "")
                c_name = node_data.get("column", "")
                affected_datasets.add(ds_name)
                
                # Check if dataset belongs to a BI namespace
                if "dashboard" in ds_name or "superset" in ds_name or "tableau" in ds_name:
                    impacted_bi_assets.add(ds_name)

                # Calculate shortest path length for depth
                try:
                    path = nx.shortest_path(self.graph, source=root_node, target=desc)
                    depth = (len(path) - 1) // 2  # Normalize based on derivation hops
                    impact_paths.append(path)
                    
                    impact = ColumnImpact(
                        dataset=ds_name,
                        column=c_name,
                        depth=max(1, depth),
                        transformation_type=self.graph.edges[path[-2], path[-1]].get("transformation", "UNKNOWN") if len(path) >= 2 else None
                    )

                    if len(path) == 2:
                        direct_downstream.append(impact)
                    else:
                        transitive_downstream.append(impact)
                except nx.NetworkXNoPath:
                    continue

        return BlastRadiusReport(
            root_dataset=dataset_name,
            root_column=column_name,
            affected_datasets_count=len(affected_datasets),
            affected_columns_count=len(descendants),
            impacted_bi_assets=sorted(list(impacted_bi_assets)),
            impact_paths=impact_paths,
            direct_downstream=direct_downstream,
            transitive_downstream=transitive_downstream
        )
```

---

## 3. Pull-Request Schema Diff & Breaking Change Validator

This validator inspects repository changes (dbt YAML schema definitions or Iceberg table definitions) against the live OpenLineage/Marquez catalog. It identifies breaking changes, queries the `LineageGraphEngine`, and outputs an impact matrix.

Create `ci/schema_diff_validator.py`.

```python
"""
ci/schema_diff_validator.py
Automated PR Schema Diff Engine and Blast-Radius Reporter.
"""

import sys
import json
import yaml
from pathlib import Path
from typing import Dict, List, Any
import requests
from pydantic import BaseModel
from lineage_engine.graph_builder import LineageGraphEngine, BlastRadiusReport


class ColumnSchema(BaseModel):
    name: str
    data_type: str
    description: str = ""


class BreakingChange(BaseModel):
    dataset: str
    column: str
    change_type: str  # DROPPED, TYPE_CHANGED, NULLABILITY_CHANGED
    old_value: str
    new_value: str
    blast_radius: BlastRadiusReport


def load_dbt_yaml_schema(file_path: Path) -> Dict[str, Dict[str, str]]:
    """Parse local dbt schema YAML file to extract column names and data types."""
    with open(file_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    schemas = {}
    for model in data.get("models", []):
        model_name = model.get("name")
        columns = {}
        for col in model.get("columns", []):
            columns[col.get("name").lower()] = col.get("data_type", "UNKNOWN").lower()
        schemas[model_name] = columns
    return schemas


def get_production_schema(marquez_url: str, namespace: str, dataset_name: str) -> Dict[str, str]:
    """Retrieve existing deployed schema from Marquez dataset facet."""
    url = f"{marquez_url.rstrip('/')}/api/v1/namespaces/{namespace}/datasets/{dataset_name}"
    resp = requests.get(url, timeout=10)
    if resp.status_code == 404:
        return {}
    resp.raise_for_status()
    payload = resp.json()
    
    facets = payload.get("facets", {})
    schema_fields = facets.get("schema", {}).get("fields", [])
    
    return {field["name"].lower(): field["type"].lower() for field in schema_fields}


def evaluate_schema_breaking_changes(
    marquez_url: str,
    namespace: str,
    local_schemas: Dict[str, Dict[str, str]]
) -> List[BreakingChange]:
    """Compare local PR definitions against production and trace column blast radius."""
    engine = LineageGraphEngine(marquez_base_url=marquez_url, namespace=namespace)
    breaking_changes: List[BreakingChange] = []

    for model_name, new_cols in local_schemas.items():
        prod_cols = get_production_schema(marquez_url, namespace, model_name)
        if not prod_cols:
            continue  # New table, non-breaking to existing downstream assets

        # Initialize graph for this model context
        engine.build_graph(model_name, depth=8)

        # 1. Detect dropped columns
        for col_name, col_type in prod_cols.items():
            if col_name not in new_cols:
                report = engine.compute_column_blast_radius(model_name, col_name)
                breaking_changes.append(
                    BreakingChange(
                        dataset=model_name,
                        column=col_name,
                        change_type="DROPPED_COLUMN",
                        old_value=col_type,
                        new_value="None",
                        blast_radius=report
                    )
                )

        # 2. Detect type mutations
        for col_name, new_type in new_cols.items():
            if col_name in prod_cols:
                old_type = prod_cols[col_name]
                if old_type != "unknown" and new_type != "unknown" and old_type != new_type:
                    # Incompatible cast check
                    if not is_widening_cast(old_type, new_type):
                        report = engine.compute_column_blast_radius(model_name, col_name)
                        breaking_changes.append(
                            BreakingChange(
                                dataset=model_name,
                                column=col_name,
                                change_type="TYPE_MUTATION",
                                old_value=old_type,
                                new_value=new_type,
                                blast_radius=report
                            )
                        )

    return breaking_changes


def is_widening_cast(old_t: str, new_t: str) -> bool:
    """Evaluate if type mutation is safe (e.g., INT -> BIGINT) or unsafe (e.g., BIGINT -> INT)."""
    widening_paths = {
        "int": ["bigint", "numeric", "decimal"],
        "integer": ["bigint", "numeric", "decimal"],
        "smallint": ["int", "integer", "bigint"],
        "float": ["double"],
        "varchar": ["text", "string"],
    }
    return new_t in widening_paths.get(old_t, [])


def generate_markdown_comment(breaking_changes: List[BreakingChange]) -> str:
    """Generate Markdown report for GitHub Pull Request comments."""
    if not breaking_changes:
        return "###  Lineage CI Guard: No breaking schema changes detected."

    md = []
    md.append("## Lineage CI Guard: Breaking Schema Changes Detected")
    md.append("The modifications in this Pull Request introduce breaking changes to downstream dependencies.\n")
    md.append("| Dataset | Column | Change Type | Delta | Blast Radius (Datasets / Cols) | Downstream BI Endpoints |")
    md.append("|:---|:---|:---|:---|:---|:---|")

    critical_bi_impact = False

    for bc in breaking_changes:
        bi_alerts = ", ".join(f"`{bi}`" for bi in bc.blast_radius.impacted_bi_assets)
        if not bi_alerts:
            bi_alerts = "_None detected_"
        else:
            critical_bi_impact = True

        delta = f"`{bc.old_value}` -> `{bc.new_value}`"
        stats = f"{bc.blast_radius.affected_datasets_count} datasets / {bc.blast_radius.affected_columns_count} columns"
        
        md.append(f"| `{bc.dataset}` | `{bc.column}` | **{bc.change_type}** | {delta} | {stats} | {bi_alerts} |")

    md.append("\n### Detailed Impact Lineage Paths")
    for bc in breaking_changes:
        if bc.blast_radius.impact_paths:
            md.append(f"<details><summary>Trace: <code>{bc.dataset}.{bc.column}</code></summary>\n")
            for path in bc.blast_radius.impact_paths[:5]:  # Limit output to 5 explicit paths
                cleaned_path = " -> ".join([p.split(":")[-1] for p in path])
                md.append(f"- `{cleaned_path}`")
            if len(bc.blast_radius.impact_paths) > 5:
                md.append(f"- _...and {len(bc.blast_radius.impact_paths) - 5} more paths_")
            md.append("\n</details>")

    if critical_bi_impact:
        md.append("\n> [!CAUTION]\n> **CRITICAL**: This PR impacts upstream tables feeding registered production BI dashboards. Deploying will cause direct metric failures.")

    return "\n".join(md)


if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Usage: python schema_diff_validator.py <marquez_url> <namespace> <dbt_schema_path>")
        sys.exit(1)

    url = sys.argv[1]
    ns = sys.argv[2]
    schema_path = Path(sys.argv[3])

    if not schema_path.exists():
        print(f"File not found: {schema_path}")
        sys.exit(1)

    parsed_schemas = load_dbt_yaml_schema(schema_path)
    violations = evaluate_schema_breaking_changes(url, ns, parsed_schemas)
    comment = generate_markdown_comment(violations)

    # Output to stdout and write to file for GitHub Actions artifact ingestion
    print(comment)
    with open("lineage_blast_radius_report.md", "w", encoding="utf-8") as f:
        f.write(comment)

    if violations:
        # Exit with non-zero status code to fail CI check if violations exist
        sys.exit(2)
```

---

## 4. Production CI/CD Pipeline Configuration

This GitHub Actions workflow intercepts schema alterations, executes the lineage blast-radius engine, and injects actionable impact reports directly onto the Pull Request.

Save this configuration as `.github/workflows/lineage_blast_radius.yml`.

```yaml
name: "Lineage Schema Guard & Blast Radius Engine"

on:
  pull_request:
    paths:
      - 'models/**/*.sql'
      - 'models/**/*.yml'
      - 'models/**/*.yaml'
      - 'schemas/iceberg/**'

permissions:
  contents: read
  pull-requests: write

jobs:
  validate-schema-lineage:
    name: "Evaluate Schema Breaking Changes"
    runs-on: ubuntu-latest
    steps:
      - name: "Checkout Base Code"
        uses: actions/checkout@v4

      - name: "Setup Python 3.11"
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: "pip"

      - name: "Install Engineering Dependencies"
        run: |
          python -m pip install --upgrade pip
          pip install requests networkx pydantic pyyaml

      - name: "Identify Altered Model Schemas"
        id: files
        run: |
          git fetch origin ${{ github.base_ref }} --depth=1
          # Get list of altered YAML schema files
          CHANGED_FILES=$(git diff --name-only origin/${{ github.base_ref }} HEAD | grep -E 'models/.*\.ya?ml$' || true)
          echo "changed_files=${CHANGED_FILES}" >> $GITHUB_OUTPUT

      - name: "Execute Lineage Engine Analysis"
        id: run_engine
        env:
          MARQUEZ_URL: ${{ secrets.MARQUEZ_PRODUCTION_URL }}
          LINEAGE_NAMESPACE: "lakehouse_prod"
        run: |
          EXIT_CODE=0
          if [ -z "${{ steps.files.outputs.changed_files }}" ]; then
            echo "No schema definition files modified."
            echo "has_changes=false" >> $GITHUB_OUTPUT
            exit 0
          fi
          
          echo "has_changes=true" >> $GITHUB_OUTPUT
          
          # Initialize report collector
          echo "" > final_report.md
          
          for file in ${{ steps.files.outputs.changed_files }}; do
            echo "Evaluating schema: $file"
            python ci/schema_diff_validator.py "$MARQUEZ_URL" "$LINEAGE_NAMESPACE" "$file" >> final_report.md || EXIT_CODE=$?
          done
          
          echo "validation_exit_code=${EXIT_CODE}" >> $GITHUB_OUTPUT

      - name: "Post Blast Radius Report to PR"
        if: steps.run_engine.outputs.has_changes == 'true'
        uses: actions/github-script@v7
        with:
          github-token: ${{ secrets.GITHUB_TOKEN }}
          script: |
            const fs = require('fs');
            const reportBody = fs.readFileSync('final_report.md', 'utf8');
            if (reportBody.trim().length > 0) {
              github.rest.issues.createComment({
                issue_number: context.issue.number,
                owner: context.repo.owner,
                repo: context.repo.repo,
                body: reportBody
              });
            }

      - name: "Halt Pipeline on Breaking Changes"
        if: steps.run_engine.outputs.validation_exit_code != '0'
        run: |
          echo "CRITICAL: Schema drift breaks production downstream assets."
          exit 1
```

---

## 5. Apache Iceberg-to-BI Cross-Platform Lineage Bridging

Traditional metadata tracking terminates at the lakehouse edge. Query engines materialize Iceberg tables, but OpenLineage often loses context when datasets are exposed via trino/presto views into BI layers (e.g., Superset, Tableau, PowerBI).

The script below captures an Apache Iceberg table commit event (metadata snapshot, changed partitions, added/deleted files), binds it to downstream BI semantic layer models, and emits a standard `RunEvent` to the OpenLineage backend.

Create `bridges/iceberg_bi_lineage_bridge.py`.

```python
"""
bridges/iceberg_bi_lineage_bridge.py
Lineage Bridge connecting Apache Iceberg Snapshot Metadata to Downstream BI Endpoints.
"""

import sys
import uuid
from datetime import datetime, timezone
from typing import List, Dict, Any
import requests
from pydantic import BaseModel, Field


class IcebergSnapshotMetadata(BaseModel):
    catalog_name: str
    database: str
    table_name: str
    snapshot_id: int
    parent_snapshot_id: int
    operation: str  # append, overwrite, delete
    manifest_list: str
    summary: Dict[str, str]
    schema_fields: List[Dict[str, str]]


class BISemanticModel(BaseModel):
    bi_system: str  # superset, tableau, powerbi
    dashboard_id: str
    dashboard_name: str
    chart_id: str
    chart_name: str
    source_query: str
    referenced_columns: List[str]


class LineageEmitter:
    def __init__(self, openlineage_endpoint: str):
        self.endpoint = openlineage_endpoint.rstrip("/") + "/api/v1/lineage"

    def emit_iceberg_to_bi_lineage(
        self,
        iceberg_meta: IcebergSnapshotMetadata,
        bi_models: List[BISemanticModel]
    ) -> None:
        """Construct and emit OpenLineage RunEvent linking Iceberg directly to BI models."""
        run_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()
        job_name = f"sync_{iceberg_meta.catalog_name}.{iceberg_meta.database}.{iceberg_meta.table_name}_to_bi"

        # 1. Build Iceberg Input Dataset
        iceberg_full_name = f"{iceberg_meta.catalog_name}.{iceberg_meta.database}.{iceberg_meta.table_name}"
        input_dataset = {
            "namespace": f"iceberg://{iceberg_meta.catalog_name}",
            "name": f"{iceberg_meta.database}.{iceberg_meta.table_name}",
            "facets": {
                "icebergCommit": {
                    "_producer": "https://github.com/production-openlineage/engine",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DatasourceDatasetFacet.json",
                    "snapshotId": iceberg_meta.snapshot_id,
                    "parentSnapshotId": iceberg_meta.parent_snapshot_id,
                    "operation": iceberg_meta.operation,
                    "manifestList": iceberg_meta.manifest_list,
                    "addedRecords": iceberg_meta.summary.get("added-records", "0"),
                    "deletedRecords": iceberg_meta.summary.get("deleted-records", "0")
                },
                "schema": {
                    "_producer": "https://github.com/production-openlineage/engine",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/SchemaDatasetFacet.json",
                    "fields": iceberg_meta.schema_fields
                }
            }
        }

        # 2. Build Output Datasets representing BI consumption targets
        output_datasets = []
        for bi in bi_models:
            output_datasets.append({
                "namespace": f"{bi.bi_system}://dashboards",
                "name": f"{bi.dashboard_id}_{bi.chart_id}",
                "facets": {
                    "biMetadata": {
                        "_producer": "https://github.com/production-openlineage/engine",
                        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/CustomDatasetFacet.json",
                        "dashboardName": bi.dashboard_name,
                        "chartName": bi.chart_name,
                        "query": bi.source_query
                    },
                    "columnLineage": {
                        "_producer": "https://github.com/production-openlineage/engine",
                        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/ColumnLineageDatasetFacet.json",
                        "fields": {
                            col: {
                                "inputFields": [
                                    {
                                        "namespace": f"iceberg://{iceberg_meta.catalog_name}",
                                        "name": f"{iceberg_meta.database}.{iceberg_meta.table_name}",
                                        "field": col
                                    }
                                ],
                                "transformationDescription": "Direct Direct-to-BI Aggregation",
                                "transformationType": "DIRECT_QUERY"
                            }
                            for col in bi.referenced_columns
                        }
                    }
                }
            })

        # 3. Assemble Complete OpenLineage RunEvent
        payload = {
            "eventType": "COMPLETE",
            "eventTime": now,
            "run": {
                "runId": run_id,
                "facets": {
                    "nominalTime": {
                        "_producer": "https://github.com/production-openlineage/engine",
                        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/NominalTimeRunFacet.json",
                        "nominalStartTime": now
                    }
                }
            },
            "job": {
                "namespace": "bi_bridge_engine",
                "name": job_name,
                "facets": {
                    "jobType": {
                        "_producer": "https://github.com/production-openlineage/engine",
                        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/JobTypeJobFacet.json",
                        "processingType": "BATCH",
                        "integration": "ICEBERG_BI_BRIDGE",
                        "jobType": "METADATA_EXTRACT"
                    }
                }
            },
            "inputs": [input_dataset],
            "outputs": output_datasets,
            "producer": "https://github.com/production-openlineage/engine"
        }

        headers = {"Content-Type": "application/json"}
        resp = requests.post(self.endpoint, json=payload, headers=headers, timeout=10)
        resp.raise_for_status()
        print(f"Successfully emitted OpenLineage bridge event: {run_id} ({len(output_datasets)} BI outputs mapped)")


# ---------------------------------------------------------
# Integration Demonstration / Execution Mock
# ---------------------------------------------------------
if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python iceberg_bi_lineage_bridge.py <openlineage_endpoint>")
        sys.exit(1)

    ol_url = sys.argv[1]
    
    # 1. Emulate Iceberg Engine Catalog Inspection
    mock_iceberg_metadata = IcebergSnapshotMetadata(
        catalog_name="glue_prod",
        database="analytics",
        table_name="customer_orders",
        snapshot_id=648172948192749102,
        parent_snapshot_id=648172948192749000,
        operation="overwrite",
        manifest_list="s3://lakehouse-storage/analytics/customer_orders/metadata/snap-648172948192749102-1.avro",
        summary={
            "added-records": "45000",
            "deleted-records": "45000",
            "total-records": "1200000"
        },
        schema_fields=[
            {"name": "order_id", "type": "string"},
            {"name": "customer_id", "type": "string"},
            {"name": "gross_revenue", "type": "decimal(18,2)"},
            {"name": "order_timestamp", "type": "timestamp"}

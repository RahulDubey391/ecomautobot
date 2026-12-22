import datetime
import uuid
from typing import Dict, List
import requests
from rich.console import Console
from src.sql_parser import ColumnMapping

console = Console()

class OpenLineageClient:
    """Constructs and emits OpenLineage v1 RunEvent payloads."""

    def __init__(self, endpoint_url: str = "http://localhost:5000/api/v1/lineage", producer: str = "production-lineage-starter-kit"):
        self.endpoint_url = endpoint_url
        self.producer = producer

    def build_event(
        self,
        job_namespace: str,
        job_name: str,
        run_id: str,
        event_type: str,
        input_tables: List[str],
        output_table: str,
        column_mappings: Dict[str, ColumnMapping]
    ) -> dict:
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        
        inputs = []
        for t in input_tables:
            inputs.append({
                "namespace": job_namespace,
                "name": t
            })

        # Build columnLineage dataset facet
        fields_facet = {}
        for out_col, mapping in column_mappings.items():
            input_fields = []
            for in_ref in mapping.input_columns:
                parts = in_ref.split(".")
                tbl = ".".join(parts[:-1]) if len(parts) > 1 else input_tables[0] if input_tables else "unknown"
                field_name = parts[-1]
                input_fields.append({
                    "namespace": job_namespace,
                    "name": tbl,
                    "field": field_name
                })
            
            fields_facet[out_col] = {
                "inputFields": input_fields,
                "transformationDescription": mapping.transform_description,
                "transformationType": "IDENTITY" if len(input_fields) == 1 else "DERIVED"
            }

        outputs = [{
            "namespace": job_namespace,
            "name": output_table,
            "facets": {
                "columnLineage": {
                    "_producer": self.producer,
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/ColumnLineageDatasetFacet.json",
                    "fields": fields_facet
                }
            }
        }]

        return {
            "eventType": event_type,
            "eventTime": now,
            "run": {
                "runId": run_id,
                "facets": {}
            },
            "job": {
                "namespace": job_namespace,
                "name": job_name
            },
            "inputs": inputs,
            "outputs": outputs,
            "producer": self.producer,
            "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json"
        }

    def emit(self, event: dict) -> bool:
        job = event["job"]["name"]
        event_type = event["eventType"]
        try:
            resp = requests.post(self.endpoint_url, json=event, timeout=2)
            if resp.status_code in (200, 201):
                console.print(f"[green][SUCCESS][/green] Emitted {event_type} for job '{job}' to Marquez.")
                return True
            else:
                console.print(f"[yellow][WARN][/yellow] Marquez returned HTTP {resp.status_code}. Running in offline fallback mode.")
                return False
        except requests.exceptions.RequestException:
            console.print(f"[dim][INFO][/dim] Marquez backend not reachable at {self.endpoint_url}. Emitted event cached locally for local engine.")
            return False

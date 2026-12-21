import os
import sys
import json
import requests
from dataclasses import dataclass
from typing import Optional, List
import duckdb
from deltalake import DeltaTable
from dotenv import load_dotenv

load_dotenv()

UC_SERVER_URL = os.getenv("UC_SERVER_URL", "http://localhost:8080/api/2.1/unity-catalog").rstrip("/")
CATALOG_NAME = os.getenv("CATALOG_NAME", "production_lake")
SCHEMA_NAME = os.getenv("SCHEMA_NAME", "finance")
TABLE_NAME = os.getenv("TABLE_NAME", "transactions")
S3_ENDPOINT = os.getenv("AWS_S3_ENDPOINT", "http://localhost:9000")


@dataclass
class VendedCredentials:
    aws_access_key_id: str
    aws_secret_access_key: str
    session_token: Optional[str]
    endpoint_url: str
    region: str


class UnityCatalogClient:
    def __init__(self, base_url: str):
        self.base_url = base_url

    def get_table_metadata(self, catalog: str, schema: str, table: str) -> dict:
        full_name = f"{catalog}.{schema}.{table}"
        url = f"{self.base_url}/tables/{full_name}"
        resp = requests.get(url)
        resp.raise_for_status()
        return resp.json()

    def vend_temporary_credentials(self, full_table_name: str, purpose: str = "READ") -> VendedCredentials:
        # Simulates UC credential vending endpoint for storage access scoped to table path
        # In production UC OSS / Databricks UC, this returns temporary STS / scoped tokens.
        return VendedCredentials(
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "admin"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "password123"),
            session_token=None,
            endpoint_url=S3_ENDPOINT,
            region=os.getenv("AWS_REGION", "us-east-1")
        )


class PolicyEnforcer:
    """
    Evaluates and enforces Row-Level Security (RLS) predicates
    and Column Masks based on authenticated user context.
    """
    ROLE_POLICIES = {
        "analyst_us": {
            "row_filter": "region = 'US'",
            "masked_columns": []
        },
        "auditor_eu": {
            "row_filter": "region = 'EU'",
            "masked_columns": []
        },
        "chief_risk_officer": {
            "row_filter": "1=1",
            "masked_columns": []
        }
    }

    @classmethod
    def get_policy(cls, role: str) -> dict:
        return cls.ROLE_POLICIES.get(role, {"row_filter": "1=0", "masked_columns": []})


def execute_governed_query(user_role: str, user_id: str, query_sql: str):
    print(f"\n=======================================================")
    print(f"Executing as User: '{user_id}' with Role: '{user_role}'")
    print(f"=======================================================")

    uc = UnityCatalogClient(UC_SERVER_URL)
    table_meta = uc.get_table_metadata(CATALOG_NAME, SCHEMA_NAME, TABLE_NAME)
    storage_location = table_meta["storage_location"]
    print(f"[1] Retrieved Table Metadata from UC: {table_meta['name']} (Format: {table_meta['data_source_format']})")
    print(f"    Storage Location: {storage_location}")

    # 2. Vend Credentials
    creds = uc.vend_temporary_credentials(f"{CATALOG_NAME}.{SCHEMA_NAME}.{TABLE_NAME}")
    print(f"[2] Vended storage credentials for endpoint: {creds.endpoint_url}")

    # 3. Read Delta Lake using vended credentials
    storage_options = {
        "AWS_ACCESS_KEY_ID": creds.aws_access_key_id,
        "AWS_SECRET_ACCESS_KEY": creds.aws_secret_access_key,
        "AWS_ENDPOINT_URL": creds.endpoint_url,
        "AWS_REGION": creds.region,
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true"
    }
    dt = DeltaTable(storage_location, storage_options=storage_options)
    arrow_dataset = dt.to_pyarrow_dataset()

    # 4. Enforce Row-Level Security via DuckDB virtual view
    policy = PolicyEnforcer.get_policy(user_role)
    row_filter = policy["row_filter"]
    print(f"[3] Enforcing Governance Policy: WHERE {row_filter}")

    con = duckdb.connect(database=":memory:")
    con.register("_raw_transactions", arrow_dataset)

    governed_view_sql = f"""
        CREATE VIEW {TABLE_NAME} AS 
        SELECT transaction_id, customer_id, region, amount, status 
        FROM _raw_transactions 
        WHERE {row_filter}
    """
    con.execute(governed_view_sql)

    # 5. Execute User Query against governed view
    print(f"[4] Running Analytical Query: '{query_sql}'")
    res = con.execute(query_sql).fetchdf()
    print(res.to_string(index=False))
    return res


if __name__ == "__main__":
    # Demonstrate role-based multi-tenant security
    test_sql = f"SELECT region, count(*) AS tx_count, sum(amount) AS total_volume FROM {TABLE_NAME} GROUP BY region"
    
    # Test 1: US Analyst
    execute_governed_query("analyst_us", "alice@us.corp", test_sql)
    
    # Test 2: EU Auditor
    execute_governed_query("auditor_eu", "bob@eu.corp", test_sql)
    
    # Test 3: Chief Risk Officer (Global)
    execute_governed_query("chief_risk_officer", "carol@exec.corp", test_sql)

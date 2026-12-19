# Module 3: End-to-End Orchestration, Semantic Caching & AI Routing

## 1. Enterprise Multi-Engine Architecture & Orchestration

This production architecture orchestrates Lakehouse query execution across Apache Iceberg, Trino, DuckDB, Cube Core, and Redis. It separates cold-path analytical processing from sub-second warm-path semantic delivery.

```
                  ┌─────────────────────────────────────────────────────────┐
                  │                 Consumer Ingestion Layer                │
                  │   (Agentic AI Router, Streamlit, BI Tools, REST APIs)   │
                  └────────────────────────────┬────────────────────────────┘
                                               │
                                               ▼
                  ┌─────────────────────────────────────────────────────────┐
                  │                 Cube Core Semantic Layer                │
                  │    - Metric Definitions, Dimensions, Joins, Rollups     │
                  │    - Pre-aggregations Engine & Dynamic Routing Logic    │
                  └──────────────┬───────────────────────────┬──────────────┘
                                 │                           │
                   Cache Miss /  │                           │ Query Cache /
                   Warm Path     │                           │ Invalidation
                                 ▼                           ▼
                  ┌────────────────────────┐   ┌────────────────────────────┐
                  │   Local DuckDB Engine   │   │  Redis Enterprise Cluster  │
                  │  (Sub-Second In-Memory  │   │ (Warm Semantic Query Cache │
                  │     Pre-Aggregations)   │   │   & Pre-Agg Invalidation)  │
                  └──────────────┬─────────┘   └────────────────────────────┘
                                 │
                   Cold Path /   │ Full Scan / Spillover
                   Iceberg Merge │
                                 ▼
                  ┌─────────────────────────────────────────────────────────┐
                  │                    Trino Query Engine                   │
                  │       - Distributed Partition Pruning & Pushdown        │
                  │       - Native Iceberg REST Catalog Integration         │
                  └────────────────────────────┬────────────────────────────┘
                                               │
                                               ▼
                  ┌─────────────────────────────────────────────────────────┐
                  │              MinIO / S3 Object Storage Layer            │
                  │     (Parquet Data Files, Metadata Trees, Puffin Files)  │
                  └─────────────────────────────────────────────────────────┘
```

### Complete `docker-compose.yml` Infrastructure Stack

This configuration provisions the complete local and staging multi-engine environment with MinIO, Iceberg REST Catalog, Trino, Cube Core, and Redis.

```yaml
version: '3.8'

services:
  minio:
    image: minio/minio:RELEASE.2024-03-30T09-41-56Z
    container_name: lakehouse-minio
    environment:
      MINIO_ROOT_USER: admin
      MINIO_ROOT_PASSWORD: password123
    ports:
      - "9000:9000"
      - "9001:9001"
    volumes:
      - minio_data:/data
    command: server /data --console-address ":9001"
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]
      interval: 5s
      timeout: 5s
      retries: 5

  mc:
    image: minio/mc:RELEASE.2024-03-30T15-29-54Z
    container_name: lakehouse-mc
    depends_on:
      minio:
        condition: service_healthy
    entrypoint: >
      /bin/sh -c "
      /usr/bin/mc alias set myminio http://minio:9000 admin password123;
      /usr/bin/mc mb myminio/warehouse --ignore-existing;
      /usr/bin/mc anonymous set public myminio/warehouse;
      exit 0;
      "

  iceberg-rest:
    image: tabulario/iceberg-rest:0.7.0
    container_name: lakehouse-iceberg-rest
    ports:
      - "8181:8181"
    environment:
      - AWS_ACCESS_KEY_ID=admin
      - AWS_SECRET_ACCESS_KEY=password123
      - AWS_REGION=us-east-1
      - CATALOG_WAREHOUSE=s3://warehouse/
      - CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
      - CATALOG_S3_ENDPOINT=http://minio:9000
      - CATALOG_S3_PATH_STYLE_ACCESS=true
    depends_on:
      mc:
        condition: service_completed_successfully

  trino:
    image: trinodb/trino:442
    container_name: lakehouse-trino
    ports:
      - "8080:8080"
    volumes:
      - ./trino/etc:/etc/trino
    depends_on:
      - iceberg-rest
      - minio

  redis:
    image: redis:7.2.4-alpine
    container_name: semantic-redis
    ports:
      - "6379:6379"
    command: redis-server --save 60 1 --loglevel warning --requirepass redissecure123
    healthcheck:
      test: ["CMD", "redis-cli", "-a", "redissecure123", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  cube:
    image: cubejs/cube:v0.35.61
    container_name: semantic-cube
    ports:
      - "4000:4000"
      - "15432:15432"
    environment:
      - CUBEJS_DB_TYPE=trino
      - CUBEJS_DB_HOST=trino
      - CUBEJS_DB_PORT=8080
      - CUBEJS_DB_NAME=iceberg
      - CUBEJS_DB_USER=admin
      - CUBEJS_DEV_MODE=true
      - CUBEJS_CACHE_AND_QUEUE_DRIVER=redis
      - CUBEJS_REDIS_URL=redis://:redissecure123@redis:6379/0
      - CUBEJS_SQL_PORT=15432
      - CUBEJS_SQL_USER=cube
      - CUBEJS_SQL_PASSWORD=cubepassword
      - CUBEJS_PG_SQL_PORT=15432
    volumes:
      - ./cube/conf:/cube/conf
      - ./cube/model:/cube/model
    depends_on:
      trino:
        condition: service_started
      redis:
        condition: service_healthy

volumes:
  minio_data:
```

### Complete Trino Configuration Templates

#### `trino/etc/catalog/iceberg.properties`
```ini
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://iceberg-rest:8181
iceberg.rest-catalog.warehouse=s3://warehouse/
hive.s3.endpoint=http://minio:9000
hive.s3.aws-access-key=admin
hive.s3.aws-secret-key=password123
hive.s3.path-style-access=true
hive.s3.ssl.enabled=false
```

#### `trino/etc/config.properties`
```ini
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
query.max-memory=4GB
query.max-memory-per-node=1GB
query.max-total-memory-per-node=2GB
discovery.uri=http://trino:8080
```

#### `trino/etc/jvm.config`
```text
-server
-Xmx4G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError
-Djdk.attach.allowAttachSelf=true
-Dsun.net.inetaddr.ttl=30
```

---

## 2. Production Cube.js Semantic Schema with DuckDB Pre-Aggregations

This configuration sets up Cube Core to run analytical queries over Apache Iceberg via Trino, while targeting an in-memory/embedded DuckDB instance for ultra-fast, pre-aggregated rollups.

### Cube System Configuration: `cube/conf/cube.js`

```javascript
module.exports = {
  telemetry: false,
  orchestratorOptions: {
    queryCacheOptions: {
      refreshKeyRenewalThreshold: 300,
      queueOptions: {
        concurrency: 8,
      },
    },
  },
  preAggregationsSchema: 'cube_pre_aggregations',
  preAggregationsDriver: 'duckdb',
  duckdbOptions: {
    initSql: 'SET threads TO 4; SET memory_limit = "2GB";',
  },
  queryRewrite: (query, { securityContext }) => {
    // Dynamic tenant or role-based query boundary rewriting
    if (securityContext && securityContext.tenantId) {
      query.filters = query.filters || [];
      query.filters.push({
        member: 'Orders.tenantId',
        operator: 'equals',
        values: [securityContext.tenantId],
      });
    }
    return query;
  },
};
```

### Cube Semantic Model: `cube/model/Orders.js`

```javascript
cube(`Orders`, {
  sql: `SELECT * FROM iceberg.governed_lakehouse.fact_orders`,

  refreshKey: {
    every: '5 minutes',
    sql: `SELECT MAX(last_modified_timestamp) FROM iceberg.governed_lakehouse.fact_orders`
  },

  preAggregations: {
    MonthlyProductMetrics: {
      measures: [
        CUBE.grossRevenue,
        CUBE.netRevenue,
        CUBE.orderCount,
        CUBE.completedOrderCount
      ],
      dimensions: [
        CUBE.productId,
        CUBE.orderStatus,
        CUBE.customerId
      ],
      timeDimension: CUBE.orderTimestamp,
      granularity: `month`,
      partitionGranularity: `month`,
      refreshKey: {
        sql: `SELECT MAX(last_modified_timestamp) FROM iceberg.governed_lakehouse.fact_orders WHERE order_timestamp >= CURRENT_TIMESTAMP - INTERVAL '6' MONTH`
      },
      indexes: {
        productStatusIdx: {
          columns: [CUBE.productId, CUBE.orderStatus]
        }
      }
    }
  },

  joins: {
    Products: {
      relationship: `belongsTo`,
      sql: `${CUBE}.product_id = ${Products}.product_id`
    },
    Customers: {
      relationship: `belongsTo`,
      sql: `${CUBE}.customer_id = ${Customers}.customer_id`
    }
  },

  measures: {
    orderCount: {
      type: `count`,
      description: `Absolute volume of processed order events`
    },

    completedOrderCount: {
      type: `count`,
      filters: [{ sql: `${CUBE.orderStatus} = 'COMPLETED'` }],
      description: `Volume of finalized and settled transactions`
    },

    grossRevenue: {
      sql: `gross_amount_usd`,
      type: `sum`,
      format: `currency`,
      description: `Total gross sales revenue prior to refunds, taxes, and customer adjustments`
    },

    netRevenue: {
      sql: `net_amount_usd`,
      type: `sum`,
      format: `currency`,
      description: `Actual captured revenue reflecting aggregate discounts and realized deductions`
    },

    churnRiskAOV: {
      sql: `${grossRevenue} / NULLIF(${orderCount}, 0)`,
      type: `number`,
      format: `currency`,
      description: `Average Order Value utilized by retention and predictive risk modeling pipelines`
    }
  },

  dimensions: {
    orderId: {
      sql: `order_id`,
      type: `string`,
      primaryKey: true
    },

    customerId: {
      sql: `customer_id`,
      type: `string`
    },

    productId: {
      sql: `product_id`,
      type: `string`
    },

    orderStatus: {
      sql: `order_status`,
      type: `string`
    },

    orderTimestamp: {
      sql: `order_timestamp`,
      type: `time`
    },

    tenantId: {
      sql: `tenant_id`,
      type: `string`
    }
  }
});
```

---

## 3. High-Performance Redis Semantic Caching Layer

This standalone Python engine implements warm semantic caching. It intercepts standardized analytic requests, hashes canonical AST representations to prevent cache misses on syntactic variations, enforces strict TTL profiles, and flushes subtrees upon partition ingestion.

```python
"""
high_performance_cache.py
Implements AST hashing, semantic Redis caching, and metric cache invalidation.
"""

import json
import hashlib
import time
from typing import Any, Dict, Optional, Tuple
import redis


class SemanticCacheManager:
    def __init__(
        self,
        redis_host: str = "localhost",
        redis_port: int = 6379,
        redis_password: str = "redissecure123",
        db: int = 0
    ) -> None:
        self.pool = redis.ConnectionPool(
            host=redis_host,
            port=redis_port,
            password=redis_password,
            db=db,
            decode_responses=False,
            max_connections=32
        )
        self.client = redis.Redis(connection_pool=self.pool)

    @staticmethod
    def canonicalize_query(payload: Dict[str, Any]) -> str:
        """
        Normalizes variations in formatting, filters, and list order to generate 
        an invariant canonical AST representation.
        """
        normalized: Dict[str, Any] = {
            "measures": sorted(payload.get("measures", [])),
            "dimensions": sorted(payload.get("dimensions", [])),
            "timeDimensions": sorted(
                payload.get("timeDimensions", []),
                key=lambda x: (x.get("dimension", ""), x.get("granularity", ""))
            ),
            "filters": sorted(
                payload.get("filters", []),
                key=lambda x: (x.get("member", ""), x.get("operator", ""))
            ),
            "order": payload.get("order", {}),
            "limit": payload.get("limit", 10000),
            "offset": payload.get("offset", 0)
        }
        return json.dumps(normalized, sort_keys=True, separators=(",", ":"))

    def compute_semantic_key(self, tenant_id: str, payload: Dict[str, Any]) -> str:
        canonical_ast = self.canonicalize_query(payload)
        digest = hashlib.sha256(canonical_ast.encode("utf-8")).hexdigest()
        return f"semantic:{tenant_id}:{digest}"

    def get_query_result(
        self, tenant_id: str, query_payload: Dict[str, Any]
    ) -> Tuple[Optional[Dict[str, Any]], bool]:
        """Returns (deserialized_data, cache_hit_boolean)."""
        cache_key = self.compute_semantic_key(tenant_id, query_payload)
        start_time = time.perf_counter()
        raw_data = self.client.get(cache_key)

        if raw_data:
            data = json.loads(raw_data.decode("utf-8"))
            elapsed = (time.perf_counter() - start_time) * 1000
            data["_cache_metadata"] = {
                "hit": True,
                "latency_ms": round(elapsed, 3),
                "cache_key": cache_key
            }
            return data, True

        return None, False

    def set_query_result(
        self,
        tenant_id: str,
        query_payload: Dict[str, Any],
        results: Dict[str, Any],
        ttl_seconds: int = 1800
    ) -> None:
        """Stores the payload in Redis and adds it to the tenant tracking set."""
        cache_key = self.compute_semantic_key(tenant_id, query_payload)
        serialized_data = json.dumps(results, separators=(",", ":"))
        
        pipe = self.client.pipeline()
        pipe.setex(name=cache_key, time=ttl_seconds, value=serialized_data)
        pipe.sadd(f"catalog:tenant:{tenant_id}:keys", cache_key)
        pipe.execute()

    def invalidate_tenant_cache(self, tenant_id: str) -> int:
        """Flushes all cached queries associated with a specific tenant."""
        tenant_set_key = f"catalog:tenant:{tenant_id}:keys"
        keys_to_delete = self.client.smembers(tenant_set_key)
        
        if not keys_to_delete:
            return 0

        pipe = self.client.pipeline()
        for k in keys_to_delete:
            pipe.delete(k)
        pipe.delete(tenant_set_key)
        results = pipe.execute()
        return sum(1 for r in results if r > 0)


if __name__ == "__main__":
    cache = SemanticCacheManager()
    
    test_query_payload = {
        "dimensions": ["Orders.orderStatus", "Orders.productId"],
        "measures": ["Orders.netRevenue", "Orders.orderCount"],
        "filters": [{"member": "Orders.orderStatus", "operator": "equals", "values": ["COMPLETED"]}],
        "limit": 100
    }
    
    tenant = "tenant_enterprise_01"
    
    # Simulate a cache write
    mock_data = {
        "queryType": "regularQuery",
        "data": [
            {"Orders.orderStatus": "COMPLETED", "Orders.productId": "SKU-992", "Orders.netRevenue": "19402.10"}
        ]
    }
    cache.set_query_result(tenant, test_query_payload, mock_data, ttl_seconds=300)
    
    # Retrieve cached item
    result, hit = cache.get_query_result(tenant, test_query_payload)
    print(f"Cache Hit: {hit}")
    print(f"Response: {result}")
    
    # Clean up and invalidate
    deleted = cache.invalidate_tenant_cache(tenant)
    print(f"Invalidated keys: {deleted}")
```

---

## 4. Production CI/CD Metric Regression & Governance Pipeline

This end-to-end GitHub Actions workflow triggers on pull requests targeting schema or configuration changes. It spins up the complete Iceberg-Trino-Cube stack, injects synthetic ground-truth data, runs regression test suites, detects numerical metric drifts, and rejects breaking schema changes.

### `.github/workflows/metric-regression-guard.yml`

```yaml
name: Semantic Layer Metric Regression CI

on:
  pull_request:
    paths:
      - 'cube/**'
      - 'trino/**'
      - 'ci/**'
      - '.github/workflows/metric-regression-guard.yml'

jobs:
  validate-semantic-stability:
    runs-on: ubuntu-latest
    timeout-minutes: 20

    services:
      redis:
        image: redis:7.2.4-alpine
        ports:
          - 6379:6379
        options: >-
          --health-cmd "redis-cli ping"
          --health-interval 5s
          --health-timeout 5s
          --health-retries 5

    steps:
      - name: Checkout Source Repository
        uses: actions/checkout@v4

      - name: Set up Python 3.11 Runtime
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'
          cache: 'pip'

      - name: Install Validation Dependencies
        run: |
          pip install --upgrade pip
          pip install requests pytest trino pandas duckdb redis tabulate

      - name: Spin Up Local Stack (Trino, MinIO, REST Catalog, Cube)
        run: |
          docker compose -f docker-compose.yml up -d minio mc iceberg-rest trino
          echo "Awaiting core storage engine initialization..."
          sleep 15
          docker compose -f docker-compose.yml up -d cube
          echo "Awaiting semantic engine compile..."
          sleep 30

      - name: Seed Synthetic Golden Dataset into Iceberg
        run: |
          python ci/seed_test_lakehouse.py

      - name: Execute Metric Drift & Validation Suite
        run: |
          pytest -v --durations=0 ci/test_metric_drift.py
```

### Supporting CI Script: `ci/seed_test_lakehouse.py`

```python
"""
ci/seed_test_lakehouse.py
Initializes the Iceberg schema and seeds a deterministic golden baseline.
"""

from trino.dbapi import connect
from trino.auth import BasicAuthentication


def seed_iceberg_test_dataset():
    conn = connect(
        host="localhost",
        port=8080,
        user="admin",
        catalog="iceberg",
        schema="default",
        auth=BasicAuthentication("admin", "")
    )
    cur = conn.cursor()

    cur.execute("CREATE SCHEMA IF NOT EXISTS iceberg.governed_lakehouse")
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS iceberg.governed_lakehouse.fact_orders (
            order_id VARCHAR,
            customer_id VARCHAR,
            product_id VARCHAR,
            order_status VARCHAR,
            gross_amount_usd DOUBLE,
            net_amount_usd DOUBLE,
            order_timestamp TIMESTAMP(6) WITH TIME ZONE,
            tenant_id VARCHAR,
            last_modified_timestamp TIMESTAMP(6) WITH TIME ZONE
        )
        WITH (
            format = 'PARQUET',
            partitioning = ARRAY['order_status']
        )
    """)

    cur.execute("DELETE FROM iceberg.governed_lakehouse.fact_orders")

    cur.execute("""
        INSERT INTO iceberg.governed_lakehouse.fact_orders VALUES
        ('ORD-001', 'CUST-10', 'PROD-A', 'COMPLETED', 150.00, 140.00, TIMESTAMP '2024-03-01 10:00:00 UTC', 'tenant_01', TIMESTAMP '2024-03-01 10:00:00 UTC'),
        ('ORD-002', 'CUST-11', 'PROD-B', 'COMPLETED', 200.00, 180.00, TIMESTAMP '2024-03-01 11:30:00 UTC', 'tenant_01', TIMESTAMP '2024-03-01 11:30:00 UTC'),
        ('ORD-003', 'CUST-12', 'PROD-A', 'CANCELLED',  50.00,   0.00, TIMESTAMP '2024-03-02 09:15:00 UTC', 'tenant_01', TIMESTAMP '2024-03-02 09:15:00 UTC'),
        ('ORD-004', 'CUST-10', 'PROD-C', 'COMPLETED', 500.00, 450.00, TIMESTAMP '2024-03-03 14:00:00 UTC', 'tenant_01', TIMESTAMP '2024-03-03 14:00:00 UTC'),
        ('ORD-005', 'CUST-13', 'PROD-B', 'COMPLETED', 100.00,  90.00, TIMESTAMP '2024-03-04 16:45:00 UTC', 'tenant_01', TIMESTAMP '2024-03-04 16:45:00 UTC')
    """)
    
    print("Seed data successfully injected into Iceberg.")


if __name__ == "__main__":
    seed_iceberg_test_dataset()
```

### Supporting Metric Drift Test Suite: `ci/test_metric_drift.py`

```python
"""
ci/test_metric_drift.py
Evaluates programmatic definitions against golden tolerances to prevent metric regression.
"""

import requests
import pytest
from typing import Dict, Any

CUBE_API_URL = "http://localhost:4000/cubejs-api/v1/load"
CUBE_SECRET_TOKEN = ""


def execute_cube_query(query: Dict[str, Any]) -> Dict[str, Any]:
    headers = {"Content-Type": "application/json"}
    if CUBE_SECRET_TOKEN:
        headers["Authorization"] = f"Bearer {CUBE_SECRET_TOKEN}"
    
    response = requests.post(CUBE_API_URL, json={"query": query}, headers=headers, timeout=30)
    assert response.status_code == 200, f"Query failed with status {response.status_code}: {response.text}"
    return response.json()


def test_gross_and_net_revenue_tolerances():
    payload = {
        "measures": [
            "Orders.orderCount",
            "Orders.completedOrderCount",
            "Orders.grossRevenue",
            "Orders.netRevenue",
            "Orders.churnRiskAOV"
        ],
        "filters": [
            {
                "member": "Orders.tenantId",
                "operator": "equals",
                "values": ["tenant_01"]
            }
        ]
    }

    result = execute_cube_query(payload)
    data = result["data"][0]

    # Deterministic evaluations against golden values
    expected_order_count = 5
    expected_completed_count = 4
    expected_gross_rev = 1000.00
    expected_net_rev = 860.00
    expected_aov = 200.00

    drift_tolerance = 0.0001

    assert int(data["Orders.orderCount"]) == expected_order_count, "Order count drifted"
    assert int(data["Orders.completedOrderCount"]) == expected_completed_count, "Completed count drifted"
    assert abs(float(data["Orders.grossRevenue"]) - expected_gross_rev) < drift_tolerance, "Gross revenue drifted"
    assert abs(float(data["Orders.netRevenue"]) - expected_net_rev) < drift_tolerance, "Net revenue drifted"
    assert abs(float(data["Orders.churnRiskAOV"]) - expected_aov) < drift_tolerance, "AOV drifted"


def test_status_segmentation():
    payload = {
        "dimensions": ["Orders.orderStatus"],
        "measures": ["Orders.orderCount"],
        "order": {"Orders.orderCount": "desc"}
    }

    result = execute_cube_query(payload)
    rows = result["data"]

    status_map = {row["Orders.orderStatus"]: int(row["Orders.orderCount"]) for row in rows}
    
    assert status_map.get("COMPLETED") == 4, "Breakdown logic regression for COMPLETED orders"
    assert status_map.get("CANCELLED") == 1, "Breakdown logic regression for CANCELLED orders"
```

---

## 5. Agentic AI Semantic Router Implementation

This production Python semantic router enables LLMs to query the governed metric store without hallucinating schemas. It forces execution through verified metrics and dimensional boundaries, validates inputs against a semantic registry, and dynamically executes queries against the Cube Core REST API.

```python
"""
agentic_metric_router.py
Provides a deterministic semantic router that grounds LLM agents in governed metrics.
"""

import os
import json
import requests
from typing import List, Dict, Any, Optional
from pydantic import BaseModel, Field, ValidationError


# ---------------------------------------------------------------------------
# Strict Governance Schema Registry
# ---------------------------------------------------------------------------

GOVERNED_SEMANTIC_REGISTRY = {
    "cubes": {
        "Orders": {
            "description": "Governed transactions, financial revenue, and order state transitions.",
            "measures": {
                "orderCount": "Total aggregate raw transactions registered.",
                "completedOrderCount": "Successful, completed transactions.",
                "grossRevenue": "Raw unadjusted revenue prior to deductions.",
                "netRevenue": "Captured, final settled revenue post deductions.",
                "churnRiskAOV": "Average Order Value across all recorded transactions."
            },
            "dimensions": {
                "orderId": "Unique order identifier.",
                "customerId": "Customer identifier.",
                "productId": "Product catalog identification token.",
                "orderStatus": "Lifecycle status (e.g., COMPLETED, CANCELLED).",
                "tenantId": "SaaS multi-tenant identifier."
            },
            "timeDimensions": {
                "orderTimestamp": "System timestamp when transaction occurred."
            }
        }
    }
}


# ---------------------------------------------------------------------------
# Pydantic Structural Grammar for LLM Structured Outputs
# ---------------------------------------------------------------------------

class SemanticFilter(BaseModel):
    member: str = Field(description="Fully qualified Dimension name (e.g. Orders.orderStatus)")
    operator: str = Field(description="Operator: equals, notEquals, contains, set, notSet, gt, gte, lt, lte")
    values: List[str] = Field(description="Literal values to filter on")


class SemanticTimeDimension(BaseModel):
    dimension: str = Field(description="Fully qualified Time Dimension name (e.g. Orders.orderTimestamp)")
    granularity: str = Field(description="Aggregation window: hour, day, week, month, quarter, year")
    dateRange: Optional[List[str]] = Field(
        default=None, 
        description="Explicit range: ['YYYY-MM-DD', 'YYYY-MM-DD'] or natural strings: ['from 30 days ago to now']"
    )


class GovernedMetricIntent(BaseModel):
    measures: List[str] = Field(description="Target governed measures (e.g. Orders.grossRevenue)")
    dimensions: List[str] = Field(default=[], description="Group-by dimensions (e.g. Orders.productId)")
    timeDimensions: List[SemanticTimeDimension] = Field(default=[])
    filters: List[SemanticFilter] = Field(default=[])
    limit: Optional[int] = Field(default=100)


# ---------------------------------------------------------------------------
# Agentic Router & Validation Engine
# ---------------------------------------------------------------------------

class SemanticMetricRouter:
    def __init__(self, cube_api_endpoint: str = "http://localhost:4000/cubejs-api/v1/load"):
        self.endpoint = cube_api_endpoint
        self.registry = GOVERNED_SEMANTIC_REGISTRY

    def get_system_prompt(self) -> str:
        """Constructs an unalterable, context-free system prompt enforcing strict metadata fidelity."""
        return (
            "You are the Governed Metric Engine AI Copilot. You translate user analytical requests "
            "into structured mathematical operations against our corporate semantic layer.\n\n"
            "SYSTEM POLICIES AND INVARIANTS:\n"
            "1. NEVER invent, project, or hallucinate metrics, dimensions, or filters not present in the catalog.\n"
            "2. Direct SQL generation over raw lakehouse storage is FORBIDDEN. All answers MUST pass through the semantic layer.\n"
            "3. If a request does not clearly map to the registered catalog, decline to answer and present valid metrics.\n"
            "4. Construct the query using the following verified catalog:\n"
            f"{json.dumps(self.registry, indent=2)}\n\n"
            "Your output MUST strictly match the schema requirements for GovernedMetricIntent."
        )

    def validate_ast(self, intent: GovernedMetricIntent) -> None:
        """Validates that all requested measures, dimensions, and filters exist in the catalog."""
        valid_measures = set()
        valid_dimensions = set()
        valid_time_dimensions = set()

        for c_name, c_def in self.registry["cubes"].items():
            for m in c_def["measures"]:
                valid_measures.add(f"{c_name}.{m}")
            for d in c_def["dimensions"]:
                valid_dimensions.add(f"{c_name}.{d}")
            for td in c_def["timeDimensions"]:
                valid_time_dimensions.add(f"{c_name}.{td}")

        for m in intent.measures:
            if m not in valid_measures:
                raise ValueError(f"CRITICAL: Metric hallucination detected -> '{m}' does not exist in registry.")

        for d in intent.dimensions:
            if d not in valid_dimensions:
                raise ValueError(f"CRITICAL: Dimension hallucination detected -> '{d}' does not exist in registry.")

        for f in intent.filters:
            if f.member not in valid_dimensions and f.member not in valid_time_dimensions:
                raise ValueError(f"CRITICAL: Filter condition target invalid -> '{f.member}' not in registry.")

        for td in intent.timeDimensions:
            if td.dimension not in valid_time_dimensions:
                raise ValueError(f"CRITICAL: Time dimension invalid -> '{td.dimension}' not in registry.")

    def execute_semantic_query(self, intent: GovernedMetricIntent) -> Dict[str, Any]:
        """Validates the intent and dispatches it directly to Cube Core."""
        # 1. Structural and catalog validation
        self.validate_ast(intent)

        # 2. Convert to Cube Core format
        payload = {
            "query": {
                "measures": intent.measures,
                "dimensions": intent.dimensions,
                "timeDimensions": [td.model_dump() for td in intent.timeDimensions],
                "filters": [f.model_dump() for f in intent.filters],
                "limit": intent.limit
            }
        }

        # 3. Network dispatch
        response = requests.post(self.endpoint, json=payload, timeout=45)
        if

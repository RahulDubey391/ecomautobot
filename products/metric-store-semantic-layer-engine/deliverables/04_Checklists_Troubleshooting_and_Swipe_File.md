# Module 4: Performance Audits, Latency Tuning & Production Checklist

## 1. Pre-Flight Production Launch Checklist

Deploying a lakehouse semantic layer into production requires strict operational tolerances across storage formats, execution engines, caching tiers, and downstream LLM consumption interfaces. This checklist establishes the definitive gating criteria for production readiness.

| Subsystem | Audit Verification Item | Target Production Metric / Threshold | Verification Command or Query | Remediation Action if Failed |
| :--- | :--- | :--- | :--- | :--- |
| **Iceberg Storage** | Small File Compaction | File count to data ratio: 128MB to 512MB per Parquet data file | `SELECT file_path, file_size_in_bytes FROM "<catalog>"."<db>"."<table>$files" WHERE file_size_in_bytes < 33554432;` | Execute `ALTER TABLE <table> EXECUTE optimize(file_size_threshold => '128MB');` |
| **Iceberg Metadata** | Snapshot Log Retention | Snapshot history $\le$ 7 days; Manifest files $\le$ 50MB total | `SELECT count(*) FROM "<catalog>"."<db>"."<table>$snapshots";` | Run `ALTER TABLE <table> EXECUTE expire_snapshots(retention_threshold => '7d');` followed by `remove_orphan_files`. |
| **Trino Engine** | Memory Spill to Disk | Active spill count = 0 during peak concurrent query load | `SELECT query_id, spill_data_size_in_bytes FROM system.runtime.queries WHERE state = 'RUNNING' AND spill_data_size_in_bytes > 0;` | Increase `query.max-memory-per-node` or redistribute cluster memory away from system reservation. |
| **Trino Engine** | Catalog Metadata Latency | Iceberg catalog metadata fetch $< 150\text{ ms}$ at 95th percentile | Check Trino JMX: `trino.plugin.iceberg:name=IcebergMetadata,type=MetadataManager` -> `GetTableMetadataTime`. | Enable `iceberg.metadata-cache.enabled=true` with a 20-minute TTL and max 1,000 cached tables in `iceberg.properties`. |
| **Semantic Layer** | Pre-aggregation Hit Rate | Serving tier pre-aggregate hit rate $\ge 85\%$ for BI/AI traffic | `SELECT sum(cache_hits) * 1.0 / sum(total_requests) FROM metric_store_internal.query_telemetry WHERE window_start >= now() - INTERVAL '24' HOUR;` | Run the pre-aggregation build pipeline over missed dimensional combinations; lower time granularity to hourly. |
| **DuckDB Serving** | Local Buffer Pool Saturation | Cache buffer usage $\le 80\%$ of assigned RAM; zero OS page swapping | Execute via DuckDB connection: `PRAGMA database_size;` and check system memory via OS `vmstat 1`. | Increase `SET max_memory = 'XGB';` or reduce concurrency slot allocation in the gateway layer. |
| **Agentic AI** | Metric Schema Token Budget | Injected semantic schema payload $\le 3,500\text{ tokens}$ per context window | Run Python token counter (`tiktoken` with `cl100k_base`) on the exposed JSON schema payload. | Apply schema pruning: hide internal technical keys, unindexed attributes, and raw dimension keys from the prompt context. |
| **Agentic AI** | Deterministic Generation | Zero non-existent dimension or measure hallucinations in generated plans | Run integration test suite against semantic compiler validator using evaluation prompt harness. | Hard-fail compilation via AST validation against the semantic manifest; route query to rejection handler. |

---

## 2. Memory Sizing Formulas & Concurrency Mathematics

Improperly balanced memory allocations cause distributed engines to fail through `Query exceeded per-node memory limit` errors or trigger Linux Out-Of-Memory (OOM) killer terminations. Apply these deterministic formulas before sizing worker nodes.

### Trino Engine Memory Sizing Formula

Trino requires deterministic distribution across OS reserve, JVM heap, user memory, and system memory.

```
Total Node RAM (Physical) = M_phys
OS / Daemon Reservation    = M_os   = min(0.10 * M_phys, 16 GB)
JVM Heap Allocation        = M_jvm  = M_phys - M_os
Query Max Memory Per Node  = M_qmn  = M_jvm * 0.70
System Memory Pool         = M_sys  = M_jvm * 0.30
```

Where concurrency ($C$) dictates the upper bound of single-query memory thresholds:

$$\text{Query Max Total Memory (Cluster)} = M_{\text{qmn}} \times N_{\text{workers}} \times 0.75$$

$$\text{Target Concurrency per Worker} = \left\lfloor \frac{M_{\text{jvm}} \times 0.70}{\text{P95 Query Memory Footprint}} \right\rfloor$$

#### Concrete Trino Production Sizing Configuration
For an AWS `r6i.8xlarge` instance (32 vCPU, 256 GB RAM):

```properties
# /etc/trino/jvm.config
-server
-Xmx230G
-Xms230G
-XX:+UseG1GC
-XX:G1ReservePercent=15
-XX:InitiatingHeapOccupancyPercent=40
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError

# /etc/trino/config.properties
query.max-memory=3500GB
query.max-total-memory=4200GB
query.max-memory-per-node=161GB
query.max-total-memory-per-node=184GB
memory.heap-headroom-per-node=46GB
```

### DuckDB In-Process Semantic Caching Tier Sizing

When utilizing embedded DuckDB nodes to serve pre-aggregated Parquet data directly to BI tools or LLM agents, sizing follows a single-process thread-to-buffer ratio:

$$\text{DuckDB Memory Limit} = (\text{Allocated Process Memory}) - (\text{Thread Count} \times 256\text{ MB})$$

```sql
-- Apply immediately upon thread-pool initialization
SET preserve_insertion_order = false;
SET max_memory = '64GB';
SET threads = 16;
SET temp_directory = '/mnt/nvme/duckdb_spill';
```

### Pre-Aggregation Rollup Compression Ratio

To predict storage costs and scan speeds, compute the dimension cardinality expansion factor ($E$):

$$E = \prod_{i=1}^{k} \min(C_{d_i}, T)$$

Where $C_{d_i}$ is the distinct cardinality of dimension $i$ within time-window $T$. 

$$\text{Expected Footprint (Bytes)} = E \times \left( \sum_{m=1}^{n} S_m + \sum_{i=1}^{k} S_{d_i} \right) \times (1 - \text{ParquetCompressionRatio})$$

*   $S_m$: Average raw byte size of measure column $m$ (typically 8 bytes for `DOUBLE` or `BIGINT`).
*   $S_{d_i}$: Average raw byte size of dimension column $d_i$ (e.g., 16 bytes for UUIDs, 4 bytes for dates).
*   $\text{ParquetCompressionRatio}$: Assume $0.85$ (85% reduction) for dictionary/RLE-encoded partitioned temporal data.

---

## 3. Sub-Second Latency Tuning Playbook: Pre-Aggregations & Materializations

To achieve sub-second execution across billions of records, raw transactional Iceberg tables must be compiled into intermediate pre-aggregated structures, then queried directly or cached in DuckDB.

### Step 1: Automated Iceberg Table Optimization

Execute this compaction script weekly or after high-volume ingest jobs to prevent small file manifest overhead:

```sql
-- Run inside Trino CLI or scheduled through an orchestrator
ALTER TABLE metric_catalog.gold.fact_orders 
EXECUTE optimize(
    file_size_threshold => '134217728' -- 128MB
);

ALTER TABLE metric_catalog.gold.fact_orders 
EXECUTE expire_snapshots(
    retention_threshold => '3d'
);

ALTER TABLE metric_catalog.gold.fact_orders 
EXECUTE remove_orphan_files(
    created_before => CURRENT_TIMESTAMP - INTERVAL '2' DAY
);
```

### Step 2: Deterministic Pre-Aggregation DDL (Iceberg)

Create a dimensionally aggregated rollup table partitioned by a deterministic temporal dimension.

```sql
CREATE TABLE metric_catalog.gold.agg_daily_customer_orders
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['order_date_day'],
    sorted_by = ARRAY['tenant_id', 'customer_region'],
    location = 's3://lakehouse-gold-metrics/pre_aggregations/agg_daily_customer_orders/'
) AS 
SELECT 
    CAST(date_trunc('day', order_timestamp) AS DATE) AS order_date_day,
    tenant_id,
    customer_region,
    customer_tier,
    COUNT(DISTINCT order_id) AS total_order_count,
    SUM(net_amount) AS total_net_revenue,
    SUM(discount_amount) AS total_discount_amount,
    COUNT(DISTINCT customer_id) AS active_purchasers
FROM metric_catalog.gold.fact_orders
GROUP BY 
    CAST(date_trunc('day', order_timestamp) AS DATE),
    tenant_id,
    customer_region,
    customer_tier;
```

### Step 3: Fast-Path Serving via Embedded DuckDB

Use DuckDB to read pre-aggregated Iceberg Parquet files directly from S3, applying predicate pushdown and zero intermediate serialization to deliver sub-100ms responses.

```python
import duckdb

def query_fast_path(tenant_id: str, start_date: str, end_date: str) -> list[dict]:
    con = duckdb.connect(database=":memory:")
    
    con.execute("""
        INSTALL httpfs;
        LOAD httpfs;
        SET s3_region = 'us-east-1';
        SET s3_use_ssl = true;
    """)
    
    query = """
        SELECT 
            order_date_day,
            customer_region,
            SUM(total_net_revenue) AS revenue,
            SUM(total_order_count) AS orders,
            ROUND(SUM(total_net_revenue) / NULLIF(SUM(total_order_count), 0), 2) AS aov
        FROM read_parquet('s3://lakehouse-gold-metrics/pre_aggregations/agg_daily_customer_orders/order_date_day=*/*.parquet')
        WHERE tenant_id = $tenant_id
          AND order_date_day BETWEEN $start_date AND $end_date
        GROUP BY 
            order_date_day,
            customer_region
        ORDER BY 
            order_date_day ASC, 
            revenue DESC;
    """
    
    df = con.execute(query, {
        "tenant_id": tenant_id,
        "start_date": start_date,
        "end_date": end_date
    }).fetchdf()
    
    con.close()
    return df.to_dict(orient="records")
```

---

## 4. Semantic Query Optimization Rubrics

Before any query generated by BI or an LLM reaches storage, it must be evaluated against this optimization rubric.

```
                   Semantic Query AST Generation
                                |
                                v
               [Check 1: Non-Additive Metric?]
                               / \
                             YES  NO
                             /     \
    [Apply HLL / Pushdown Split]   [Use Additive Direct Scan]
                             \     /
                              v   v
                [Check 2: Join Path Cyclic?]
                               / \
                             YES  NO
                             /     \
      [Route via Bridge Table]     [Standard Join Tree]
                             \     /
                              v   v
                [Check 3: Predicate Pushdown?]
                               / \
                             YES  NO
                             /     \
             [Inject Partition]     [Rewrite Filter Tree]
                               \   /
                                 v
                     [Explain Plan Execution]
                                 |
                                 v
               Cost Threshold > Max Allowed Cost?
                               / \
                             YES  NO
                             /     \
       [Rewrite: Materialize Scan]  [Submit to Trino/DuckDB Engine]
```

### Rubric Execution Criteria

1.  **Partition Pruning Enforcement**: 
    *   *Violation*: Missing temporal filters on Iceberg partition columns (`order_timestamp`, `event_date`).
    *   *Resolution*: Inject default lookback constraints (e.g., `WHERE event_date >= CURRENT_DATE - INTERVAL '30' DAY`) during AST compilation.
2.  **Projection Pushdown Audit**:
    *   *Violation*: `SELECT *` emissions from intermediate semantic nodes.
    *   *Resolution*: Prune unused measures and unreferenced dimension foreign keys before building the SQL text.
3.  **Cross-Join Elimination**:
    *   *Violation*: Joining dimensions lacking direct relationships in the semantic model graph without traversing intermediate fact nodes.
    *   *Resolution*: Throw a semantic compilation error (`E_UNCONNECTED_NODES`) rather than emitting Cartesian products.

---

## 5. Debugging Swipe File: Anti-Patterns & Root-Cause Fixes

### Anti-Pattern 1: The Chasm Trap (Fan-Out Aggregation Multipliers)

**Problem Description:** A user asks for `Total Net Revenue` (from `fact_orders`) alongside `Total Support Tickets Raised` (from `fact_support_tickets`) sliced by `Customer`. Because one customer has multiple orders and multiple support tickets, joining `fact_orders` directly to `fact_support_tickets` on `customer_id` produces a Cartesian product between the two child tables, multiplying revenue and support counts exponentially.

#### The Broken SQL

```sql
-- WRONG: Results in gross metric inflation
SELECT 
    c.customer_id,
    c.customer_name,
    SUM(o.net_amount) AS broken_inflated_revenue,
    COUNT(DISTINCT t.ticket_id) AS ticket_count
FROM metric_catalog.gold.dim_customers c
LEFT JOIN metric_catalog.gold.fact_orders o ON c.customer_id = o.customer_id
LEFT JOIN metric_catalog.gold.fact_support_tickets t ON c.customer_id = t.customer_id
GROUP BY 1, 2;
```

#### The Production-Grade Semantic Layer Fix

The engine must implement **Symmetric Aggregations** or use **Isolated Common Table Expression (CTE) Subqueries** joined on the shared conformable dimension:

```sql
-- CORRECT: Isolate aggregation contexts before joining
WITH metric_orders AS (
    SELECT 
        customer_id,
        SUM(net_amount) AS total_revenue
    FROM metric_catalog.gold.fact_orders
    GROUP BY customer_id
),
metric_tickets AS (
    SELECT 
        customer_id,
        COUNT(ticket_id) AS total_tickets
    FROM metric_catalog.gold.fact_support_tickets
    GROUP BY customer_id
)
SELECT 
    c.customer_id,
    c.customer_name,
    COALESCE(mo.total_revenue, 0.0) AS total_net_revenue,
    COALESCE(mt.total_tickets, 0) AS total_support_tickets
FROM metric_catalog.gold.dim_customers c
LEFT JOIN metric_orders mo ON c.customer_id = mo.customer_id
LEFT JOIN metric_tickets mt ON c.customer_id = mt.customer_id;
```

---

### Anti-Pattern 2: Non-Additive Metric Mismatches (Count Distinct Over Rollups)

**Problem Description:** A semantic engine uses a daily rollup pre-aggregation table containing a column `daily_active_users` (calculated via `COUNT(DISTINCT user_id)`). When the user asks for *Monthly Active Users (MAU)*, the engine sums the daily distinct counts. This is mathematically invalid because users active on multiple days are double counted.

#### The Broken SQL

```sql
-- WRONG: Summing distinct counts introduces duplicate user identities across dates
SELECT 
    date_trunc('month', order_date_day) AS order_month,
    SUM(daily_active_users) AS invalid_mau
FROM metric_catalog.gold.agg_daily_user_metrics
GROUP BY 1;
```

#### The Production-Grade Semantic Layer Fix

To maintain fast pre-aggregations without dropping back to raw transactional fact tables, use **HyperLogLog (HLL)** state sketches. Store the serialized sketch binary directly in the Iceberg rollup table and re-aggregate sketches at query time.

```sql
-- Step 1: Materialization Job (Pre-aggregation build)
CREATE TABLE metric_catalog.gold.agg_daily_user_sketches
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['order_date_day']
) AS 
SELECT 
    CAST(date_trunc('day', activity_timestamp) AS DATE) AS order_date_day,
    tenant_id,
    cast(approx_set(user_id) AS varbinary) AS hll_user_sketch
FROM metric_catalog.gold.fact_user_activity
GROUP BY 1, 2;

-- Step 2: Query-Time Execution (Trino Semantic Engine Compilation)
SELECT 
    date_trunc('month', order_date_day) AS order_month,
    cardinality(merge(cast(hll_user_sketch AS HyperLogLog))) AS precise_mau
FROM metric_catalog.gold.agg_daily_user_sketches
WHERE tenant_id = 'tenant_enterprise_01'
  AND order_date_day BETWEEN DATE '2024-01-01' AND DATE '2024-03-31'
GROUP BY 1;
```

---

### Anti-Pattern 3: Circular Dependencies in Semantic Layer Graph DAGs

**Problem Description:** Model definitions create cycles when dimensions join to facts which join to other dimensions that circularly reference the original fact. This causes infinite recursion inside the semantic layer compiler's Abstract Syntax Tree (AST) parser.

```
[dim_organizations] 
      | (1:N)
      v
[fact_subscriptions] ---> [dim_plans] 
      ^                         |
      |-------------------------| (Cyclic reference: Plan requires Account Org context)
```

#### Production Python Graph Validator (Prevents Circular Joins at Compile Time)

Implement this Directed Acyclic Graph (DAG) validator within your metric engine ingestion pipeline:

```python
from collections import defaultdict, deque

class SemanticModelCycleValidator:
    def __init__(self):
        self.adjacency_list = defaultdict(list)
        self.in_degree = defaultdict(int)
        self.nodes = set()

    def add_relationship(self, from_node: str, to_node: str):
        self.nodes.add(from_node)
        self.nodes.add(to_node)
        self.adjacency_list[from_node].append(to_node)
        self.in_degree[to_node] += 1
        if from_node not in self.in_degree:
            self.in_degree[from_node] = 0

    def validate_acyclic(self) -> None:
        """
        Validates topological sorting using Kahn's algorithm.
        Raises ValueError if a circular join dependency is detected.
        """
        in_degree_copy = self.in_degree.copy()
        queue = deque([node for node in self.nodes if in_degree_copy[node] == 0])
        visited_count = 0

        while queue:
            current = queue.popleft()
            visited_count += 1
            for neighbor in self.adjacency_list[current]:
                in_degree_copy[neighbor] -= 1
                if in_degree_copy[neighbor] == 0:
                    queue.append(neighbor)

        if visited_count != len(self.nodes):
            cyclic_nodes = [node for node, deg in in_degree_copy.items() if deg > 0]
            raise ValueError(
                f"FATAL: Circular join graph dependency detected in Semantic Layer manifest. "
                f"Offending cyclical nodes: {cyclic_nodes}. Break the cycle using role-playing dimensions "
                f"or isolated CTE subquery definitions."
            )

# Production assertion harness
validator = SemanticModelCycleValidator()
validator.add_relationship("dim_organizations", "fact_subscriptions")
validator.add_relationship("fact_subscriptions", "dim_plans")
# Introduce the break: Instead of pointing dim_plans back to fact_subscriptions,
# define an aliased/role-playing node:
validator.add_relationship("dim_plans", "dim_organizations_billing_context")
validator.validate_acyclic() # Passes cleanly
```

---

### Anti-Pattern 4: Late-Arriving Fact Rows Causing Silent Data Degradation

**Problem Description:** A streaming or batch micro-partition ingestion job writes records with event timestamps occurring 48 hours in the past into an Iceberg table. If your pre-aggregation tables rely on a simple `order_timestamp >= CURRENT_DATE - INTERVAL '1' DAY` watermark, late-arriving events are ignored in rollups, leading to discrepancies between the raw table and the pre-aggregation tier.

#### Production Self-Healing Merge (Trino SQL)

Run this idempotent reconciliation script on a scheduled 6-hour lookback window to absorb late-arriving records into the pre-aggregated summary layer:

```sql
MERGE INTO metric_catalog.gold.agg_daily_customer_orders target
USING (
    SELECT 
        CAST(date_trunc('day', order_timestamp) AS DATE) AS order_date_day,
        tenant_id,
        customer_region,
        customer_tier,
        COUNT(DISTINCT order_id) AS total_order_count,
        SUM(net_amount) AS total_net_revenue,
        SUM(discount_amount) AS total_discount_amount,
        COUNT(DISTINCT customer_id) AS active_purchasers
    FROM metric_catalog.gold.fact_orders
    WHERE order_timestamp >= CURRENT_TIMESTAMP - INTERVAL '3' DAY
    GROUP BY 
        CAST(date_trunc('day', order_timestamp) AS DATE),
        tenant_id,
        customer_region,
        customer_tier
) source
ON (
    target.order_date_day = source.order_date_day AND
    target.tenant_id = source.tenant_id AND
    target.customer_region = source.customer_region AND
    target.customer_tier = source.customer_tier
)
WHEN MATCHED THEN
    UPDATE SET 
        total_order_count = source.total_order_count,
        total_net_revenue = source.total_net_revenue,
        total_discount_amount = source.total_discount_amount,
        active_purchasers = source.active_purchasers
WHEN NOT MATCHED THEN
    INSERT (
        order_date_day, 
        tenant_id, 
        customer_region, 
        customer_tier, 
        total_order_count, 
        total_net_revenue, 
        total_discount_amount, 
        active_purchasers
    )
    VALUES (
        source.order_date_day, 
        source.tenant_id, 
        source.customer_region, 
        source.customer_tier, 
        source.total_order_count, 
        source.total_net_revenue, 
        source.total_discount_amount, 
        source.active_purchasers
    );
```

---

## 6. AI Agent Semantic Validation System Prompt

When routing user questions to an LLM for metric generation, enforce this system prompt. It prevents hallucinated entities and mandates output compatible with the semantic engine compiler.

```markdown
You are the deterministic semantic query planner for a production metric store.
Your job is to translate user natural language questions into an intermediate semantic query AST (Abstract Syntax Tree) represented as JSON.

STRICT OPERATIONAL DIRECTIVES:
1. ONLY reference measures, dimensions, and filters defined explicitly in the SEMANTIC SCHEMA below.
2. NEVER generate raw SQL tables, joins, or arbitrary column names.
3. If the user query is ambiguous, select the most constrained time window and lowest grain aggregation available.
4. Non-additive measures (e.g., Distinct Counts, Percentiles) MUST NOT be combined across disparate dimensions without explicit grouping.
5. If the request requires a measure or dimension that does not exist in the manifest, reject the request with error code "METRIC_NOT_FOUND".

### SEMANTIC SCHEMA MANIFEST:
{
  "semantic_models": [
    {
      "name": "orders",
      "measures": [
        {"name": "net_revenue", "agg": "SUM", "data_type": "DOUBLE"},
        {"name": "order_count", "agg": "COUNT_DISTINCT", "data_type": "BIGINT"},
        {"name": "average_order_value", "expr": "net_revenue / order_count", "data_type": "DOUBLE"}
      ],
      "dimensions": [
        {"name": "tenant_id", "type": "CATEGORICAL"},
        {"name": "customer_region", "type": "CATEGORICAL"},
        {"name": "customer_tier", "type": "CATEGORICAL"},
        {"name": "order_timestamp", "type": "TEMPORAL"}
      ]
    }
  ]
}

### REQUIRED OUTPUT FORMAT:
Emit ONLY valid JSON using this structure:
{
  "model": "orders",
  "measures": ["net_revenue"],
  "dimensions": ["customer_region"],
  "time_dimension": {
    "dimension": "order_timestamp",
    "granularity": "month",
    "date_range": {
      "start": "2024-01-01",
      "end": "2024-03-31"
    }
  },
  "filters": [
    {"dimension": "tenant_id", "operator": "EQUALS", "value": "acme_corp"}
  ],
  "order_by": [
    {"field": "net_revenue", "direction": "DESC"}
  ],
  "limit": 100
}
```

---

## 7. Operational Incident Runbook

Execute these steps during a high-severity metric engine incident.

```
                       Production Outage / Latency Alert
                                       |
                                       v
               +-----------------------------------------------+
               | Check System Health: Trino UI / Cluster Stats |
               +-----------------------------------------------+
                                       |
                   Query Queue Time > 2000ms or Queries Failing?
                                      / \
                                    YES  NO
                                    /     \
                                   /       v
                                  /  [Check DuckDB / Edge Gateway Logs]
                                 /   - Buffer limits hit?
                                /    - Cache hit rate drops?
                               v     - Restart Edge Gateway processes.
      +-----------------------------------------------------+
      | 1. Check Trino System Spill and Running Query Count |
      |    `system.runtime.queries`                         |
      +-----------------------------------------------------+
                               |
              Are queries spilling to disk or hung?
                              / \
                            YES  NO
                            /     \
                           v       v
+-------------------------------+ +------------------------------------+
| 2. Kill offending long-running| | 3. Check Iceberg Metadata Latency  |
|    queries:                   | |    - Snapshot count > 10,000?      |
|    `CALL system.runtime.kill_ | |    - Manifest list > 100MB?        |
|     query('query_id');`       | +------------------------------------+
+-------------------------------+                    |
               |                        Snapshot bloated?
               v                                    / \
+-------------------------------+                 YES  NO
| Restart Trino worker pool     |                 /     \
| with clean JVM memory state.  |                v       v
+-------------------------------+   +----------------+ +---------------+
                                    | Run Iceberg    | | Check Catalog |
                                    | maintenance:   | | connectivity  |
                                    | expire_        | | (Hive/Glue/   |
                                    | snapshots()    | | Nessie).      |
                                    +----------------+ +---------------+
```

### Remediation Protocol: Emergency Pre-Aggregation Bypass

If pre-aggregations are corrupted, unaligned, or failing after an upstream schema migration, invoke this runtime fallback flag directly in your metric engine configuration layer:

```json
{
  "semantic_engine_flags": {
    "force_direct_lakehouse_scan": true,
    "bypass_preaggregations": true,
    "max_allowed_scan_window_days": 14,
    "enforce_partition_predicates": true,
    "concurrency_limit_override": 10
  }
}
```

This configuration protects the Trino cluster from unbounded table scans while routing critical user traffic directly around corrupted rollup tables to base Iceberg partitions.

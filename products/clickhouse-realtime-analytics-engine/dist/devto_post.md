---
title: How to Build Sub-Second Real-Time Analytics Pipelines with ClickHouse
published: true
tags: dataengineering, devops, opensource, tutorial
---

When event streams scale beyond 100,000 events per second, traditional relational databases quickly fold under write amplification. Even purpose-built analytical systems often choke if ingestion patterns, index topologies, and storage tiers are misconfigured.

The most common symptom in high-throughput ClickHouse clusters is the dreaded `DB::Exception: Too many parts` error. This happens when ingest streams insert high-frequency single records or small micro-batches, forcing the background merge pipeline into starvation while real-time analytical queries compete for compute.

To achieve sub-second query latencies across billions of rows, we must decouple ingest routing, optimize the underlying MergeTree engine, and configure intelligent multi-tier lakehouse storage.

---

### ⚡ Pattern 1: Batching Ingestion to Tame Part Explosions

ClickHouse is strictly optimized for bulk appends. Every `INSERT` statement creates an immutable data part directory containing compressed columnar files. Inserting 10,000 individual events per second will generate 10,000 distinct filesystem parts per second, rapidly exceeding merge thresholds.

To prevent this, place an intermediate pipeline aggregator—such as Vector, a buffering Kafka consumer, or ClickHouse Buffer tables—upstream of your storage nodes. Group raw events into micro-batches of **50,000 to 100,000 rows** (or flush intervals between 1 to 5 seconds).

If you ingest directly through an event pipeline into a target table, ensure your batching parameters mirror standard bulk insert behaviors:

```python
# Example ingest worker using clickhouse-connect
import clickhouse_connect

client = clickhouse_connect.get_client(
    host='ch-node-01',
    port=8123,
    username='analytics_writer',
    password='secure_password'
)

def flush_batch(batch_rows):
    client.insert(
        table='telemetry_events',
        data=batch_rows,
        column_names=['event_id', 'tenant_id', 'timestamp', 'duration_ms', 'payload']
    )
```

---

### 🛠️ Pattern 2: Configuring Multi-Tier Storage (NVMe to Object Storage)

Running high-IOPS local NVMe disks for months of analytical data is cost-prohibitive. Instead, define a tiered storage policy where incoming hot writes land on high-throughput NVMe flash and automatically transition to cold object storage (S3/GCS) via background policy enforcement.

Add this disk and policy configuration to `/etc/clickhouse-server/config.d/storage.xml`:

```xml
<clickhouse>
  <storage_configuration>
    <disks>
      <hot_nvme>
        <path>/var/lib/clickhouse/hot/</path>
      </hot_nvme>
      <cold_s3>
        <type>s3</type>
        <endpoint>https://s3.amazonaws.com/analytics-lakehouse/data/</endpoint>
        <access_key_id>ENV_ACCESS_KEY</access_key_id>
        <secret_access_key>ENV_SECRET_KEY</secret_access_key>
      </cold_s3>
    </disks>
    <policies>
      <hot_to_cold_policy>
        <volumes>
          <hot>
            <disk>hot_nvme</disk>
          </hot>
          <cold>
            <disk>cold_s3</disk>
          </cold>
        </volumes>
        <move_factor>0.15</move_factor>
      </hot_to_cold_policy>
    </policies>
  </storage_configuration>
</clickhouse>
```

Now configure the table schema to automatically shift parts older than 7 days from fast NVMe storage down to S3:

```sql
CREATE TABLE telemetry_events (
    event_id UUID,
    tenant_id UInt32,
    timestamp DateTime64(3, 'UTC'),
    duration_ms Float32,
    payload String
) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/telemetry_events', '{replica}')
PARTITION BY toYYYYMM(timestamp)
PRIMARY KEY (tenant_id, timestamp)
ORDER BY (tenant_id, timestamp, event_id)
TTL timestamp + INTERVAL 7 DAY TO VOLUME 'cold'
SETTINGS storage_policy = 'hot_to_cold_policy';
```

---

### 📌 Pattern 3: Selecting Optimal Primary and Sorting Keys

Unlike traditional B-tree indexes that map unique pointers to row addresses, ClickHouse utilizes a **sparse primary index**. By default, it stores one index mark for every 8,192 rows (`index_granularity = 8192`).

Follow these guidelines to avoid scanning unnecessary data:

1. **Sort by Cardinality Progression**: Place lower-cardinality filter columns (such as `tenant_id` or `status_code`) first, followed by range-query columns (such as `timestamp`).
2. **Keep the Primary Key Lean**: ClickHouse keeps the primary index entirely in RAM. Only include columns that are actively filtered in the `WHERE` clause.
3. **Decouple `PRIMARY KEY` from `ORDER BY`**: You can optimize RAM usage by declaring a smaller `PRIMARY KEY` prefix while keeping a wider `ORDER BY` tuple for on-disk compression.

```sql
-- Lean primary key for low memory usage, precise sorting for compression
PRIMARY KEY (tenant_id, timestamp)
ORDER BY (tenant_id, timestamp, event_id)
```

---

### 🚀 Operational Production Checklist

Before deploying your ClickHouse analytics engine into production, verify these operational fundamentals:

- [ ] **Keeper Cluster**: Deploy a dedicated 3-node ClickHouse Keeper quorum to manage DDL metadata and replica sync without ZooKeeper overhead.
- [ ] **Filesystem Selection**: Use **XFS** on local volumes with `noatime` enabled to maximize write throughput.
- [ ] **Resource Limits**: Set `max_execution_time`, `max_memory_usage`, and `max_threads` per user profile to protect against rogue analytic queries.
- [ ] **Partition Hygiene**: Avoid partitioning by day (`toYYYYMMDD`) if row volume per day is low; use monthly partitions (`toYYYYMM`) to keep total part counts manageable.

---

👉 If you are building high-throughput analytical systems and need end-to-end architectural blueprints, multi-node configuration templates, and benchmarked ingestion playbooks, check out the complete guide: [Production ClickHouse Real-Time Analytics Engine](https://pallavipanda.gumroad.com/l/clickhouse-realtime-analytics-engine).
# Module 3: Advanced Upserts, Hybrid Routing & Cold Lakehouse Tiering

Executing sub-second queries over mutable event streams requires strict coordination between stream partitioners, in-memory segment indices, background Minion workers, and distributed query engines. This module details production architectures for partial upserts, multi-tenant isolation, hybrid table routing with Trino federation, automated Minion merge-rollups, and cold tier offloading to Apache Iceberg.

---

## 1. Partial Upsert Architecture & Custom Mergers

Pinot supports real-time partial upserts by maintaining an in-memory primary key index that tracks the location of the latest record version across all segments of a partition. To avoid cross-node communication during ingest, stream partitioning must be strictly aligned with Pinot’s segment assignment.

### 1.1 Kafka-to-Pinot Partition Collocation Invariant

For partial upserts to function correctly:
1. The Kafka topic must be partitioned by the Pinot primary key using a deterministic partitioner (`org.apache.kafka.clients.producer.internals.DefaultPartitioner` or Murmur2).
2. The Pinot table must assign stream partitions directly to Pinot server instances without cross-partition shuffling.
3. Every Pinot server processing partition $N$ must receive *all* updates, deletes, and inserts for partition $N$.

```
[Kafka Topic: orders]
  ├── Partition 0  ──────> Pinot Server 0 (Hosts REALTIME segments for Partition 0)
  ├── Partition 1  ──────> Pinot Server 1 (Hosts REALTIME segments for Partition 1)
  └── Partition 2  ──────> Pinot Server 2 (Hosts REALTIME segments for Partition 2)
```

If Kafka partitions are re-keyed or dynamic message routing distributes the same primary key to multiple partitions, Pinot will write duplicate entries without raising an exception, breaking state consistency.

### 1.2 Partial Upsert Table Configuration

The following configuration demonstrates custom per-column merge strategies (`INCREMENT`, `OVERWRITE`, `MAX`, and `UNION`) along with an explicit `comparisonColumn` to discard out-of-order stream events.

Save as `order_events_upsert_table.json`:

```json
{
  "tableName": "order_events_REALTIME",
  "tableType": "REALTIME",
  "segmentsConfig": {
    "timeColumnName": "updated_at_ms",
    "timeType": "MILLISECONDS",
    "schemaName": "order_events",
    "replicasPerPartition": "2",
    "replication": "2",
    "retentionTimeUnit": "DAYS",
    "retentionTimeValue": "7"
  },
  "tenants": {
    "broker": "Tenant_Brokers",
    "server": "Tenant_Realtime_Upsert"
  },
  "tableIndexConfig": {
    "loadMode": "MMAP",
    "nullHandlingEnabled": true
  },
  "routing": {
    "instanceSelectorType": "strictReplicaGroup"
  },
  "upsertConfig": {
    "mode": "PARTIAL",
    "partialUpsertStrategies": {
      "total_amount_cents": "INCREMENT",
      "order_status": "OVERWRITE",
      "last_updated_by": "OVERWRITE",
      "retry_count": "MAX",
      "applied_promotion_ids": "UNION",
      "created_at_ms": "IGNORE"
    },
    "comparisonColumn": "updated_at_ms",
    "enableSnapshot": true,
    "snapshotRefreshIntervalMs": 3600000,
    "maxNumRecordsPerSegment": 5000000
  },
  "ingestionConfig": {
    "streamIngestionConfig": {
      "streamConfigMaps": [
        {
          "streamType": "kafka",
          "stream.kafka.topic.name": "production.events.orders",
          "stream.kafka.broker.list": "kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092",
          "stream.kafka.consumer.type": "lowlevel",
          "stream.kafka.consumer.factory.class.name": "org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory",
          "stream.kafka.decoder.class.name": "org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder",
          "stream.kafka.consumer.prop.auto.offset.reset": "latest",
          "stream.kafka.buffer.size.bytes": "1048576"
        }
      ]
    }
  }
}
```

### 1.3 Schema Definition for Partial Upsert

Save as `order_events_schema.json`:

```json
{
  "schemaName": "order_events",
  "dimensionFieldSpecs": [
    {
      "name": "order_id",
      "dataType": "STRING"
    },
    {
      "name": "customer_id",
      "dataType": "STRING"
    },
    {
      "name": "order_status",
      "dataType": "STRING"
    },
    {
      "name": "last_updated_by",
      "dataType": "STRING"
    },
    {
      "name": "applied_promotion_ids",
      "dataType": "STRING",
      "singleValueField": false
    }
  ],
  "metricFieldSpecs": [
    {
      "name": "total_amount_cents",
      "dataType": "LONG"
    },
    {
      "name": "retry_count",
      "dataType": "INT"
    }
  ],
  "dateTimeFieldSpecs": [
    {
      "name": "created_at_ms",
      "dataType": "LONG",
      "format": "1:MILLISECONDS:EPOCH",
      "granularity": "1:MILLISECONDS"
    },
    {
      "name": "updated_at_ms",
      "dataType": "LONG",
      "format": "1:MILLISECONDS:EPOCH",
      "granularity": "1:MILLISECONDS"
    }
  ],
  "primaryKeyColumns": [
    "order_id"
  ]
}
```

### 1.4 Primary Key Memory Sizing Calculations

The partial upsert engine holds all primary keys in memory using an off-heap or on-heap hash map:

$$\text{RAM per Key} \approx \text{Key Length (bytes)} + 8\text{ bytes (docId)} + 8\text{ bytes (segmentRef)} + 16\text{ bytes (hash map overhead)}$$

For a string primary key of 36 bytes (UUID):
- Bytes per key = $36 + 8 + 8 + 16 = 68\text{ bytes}$.
- With 100,000,000 unique keys per partition across two replicas:
  $$\text{Memory required} = 100{,}000{,}000 \times 68\text{ bytes} \approx 6.8\text{ GB Off-Heap RAM}$$

Enable `enableSnapshot: true` in production. This writes valid-doc-id snapshots to disk upon segment commit or broker-driven flush, reducing Pinot Server startup and recovery times from hours (reading historical segments to rebuild the hash map) down to seconds.

---

## 2. Multi-Tenant Isolation & Server Tagging

In large-scale enterprise deployments, multi-tenant isolation prevents noisy-neighbor resource starvation between real-time, compute-heavy streaming ingestion and large batch-loaded analytical queries.

```
Cluster Hardware Topology
├── Brokers
│    ├── Tenant_Brokers_AdHoc     (Tag: Tenant_Brokers_AdHoc)
│    └── Tenant_Brokers_Realtime  (Tag: Tenant_Brokers_Realtime)
└── Servers
     ├── Server 1..4 (NVMe, 64 Core, Tag: Tenant_Realtime_Upsert_REALTIME)
     └── Server 5..8 (EBS/HDD, 16 Core, Tag: Tenant_Batch_Reporting_OFFLINE)
```

### 2.1 Cluster Provisioning via Pinot REST API

Create dedicated Broker and Server tenants using `curl` commands sent to the Pinot Controller API:

```bash
# 1. Create Real-Time Tenant for Upserts
curl -X POST "http://pinot-controller:9000/tenants" \
  -H "accept: application/json" \
  -H "Content-Type: application/json" \
  -d '{
    "tenantRole": "SERVER",
    "tenantName": "Tenant_Realtime_Upsert",
    "numberOfInstances": 4,
    "offlineInstances": 0,
    "realtimeInstances": 4
  }'

# 2. Create Offline Tenant for Deep Historical Scans
curl -X POST "http://pinot-controller:9000/tenants" \
  -H "accept: application/json" \
  -H "Content-Type: application/json" \
  -d '{
    "tenantRole": "SERVER",
    "tenantName": "Tenant_Batch_Reporting",
    "numberOfInstances": 4,
    "offlineInstances": 4,
    "realtimeInstances": 0
  }'

# 3. Create Dedicated Broker Tenant for Customer-Facing Latency SLAs
curl -X POST "http://pinot-controller:9000/tenants" \
  -H "accept: application/json" \
  -H "Content-Type: application/json" \
  -d '{
    "tenantRole": "BROKER",
    "tenantName": "Tenant_Brokers_Realtime",
    "numberOfInstances": 3
  }'
```

### 2.2 Instance Configuration and Server Tag Overrides

Servers dynamically read tags from their configuration file upon boot. Ensure the `/opt/pinot/conf/pinot-server.conf` file specifies its explicit tags:

```properties
pinot.server.instance.id=Server_10.0.1.24_8098
pinot.server.netty.port=8098
pinot.server.adminapi.port=8097

# Exact hardware tag assignments
pinot.server.instance.tags=Tenant_Realtime_Upsert_REALTIME

# Direct memory allocation for upsert maps
pinot.server.instance.realtime.allocator.type=POOLED_DIRECT_BYTE_BUFFER
```

---

## 3. Hybrid Table Routing & Trino/Presto Federation

A Pinot Hybrid Table shares a single logical name (e.g., `order_events`) across both an `order_events_REALTIME` table and an `order_events_OFFLINE` table. Pinot Brokers maintain a dynamic **Time Boundary Service** to ensure segments are queried across both engines without returning duplicate or missing data.

### 3.1 The Time Boundary Protocol

```
                  Query: SELECT count(*) FROM order_events
                                     │
                             [ Pinot Broker ]
                                     │
                    Calculates Time Boundary (e.g., T - 2h)
                    ┌────────────────┴────────────────┐
                    ▼                                 ▼
         [ OFFLINE Table ]                   [ REALTIME Table ]
        Segments: (-inf, T - 2h]            Segments: (T - 2h, now]
```

1. Offline data pipelines process raw logs, build optimal segments offline, and upload them to `order_events_OFFLINE`.
2. The Pinot Controller detects the newest segment in `order_events_OFFLINE` and identifies the maximum timestamp: $T_{\max}$.
3. The Broker establishes $T_{\max}$ as the `Time Boundary`.
4. Incoming queries targeting `order_events` are automatically decomposed into:
   - `SELECT ... FROM order_events_OFFLINE WHERE timestamp <= T_max`
   - `SELECT ... FROM order_events_REALTIME WHERE timestamp > T_max`
5. The Broker merges the intermediate result sets and returns a unified response to the client.

### 3.2 Offline Table Configuration

Save as `order_events_offline_table.json`:

```json
{
  "tableName": "order_events_OFFLINE",
  "tableType": "OFFLINE",
  "segmentsConfig": {
    "timeColumnName": "updated_at_ms",
    "timeType": "MILLISECONDS",
    "schemaName": "order_events",
    "replication": "2",
    "retentionTimeUnit": "DAYS",
    "retentionTimeValue": "365"
  },
  "tenants": {
    "broker": "Tenant_Brokers_Realtime",
    "server": "Tenant_Batch_Reporting"
  },
  "tableIndexConfig": {
    "loadMode": "MMAP",
    "invertedIndexColumns": [
      "customer_id",
      "order_status"
    ],
    "sortedColumn": [
      "customer_id"
    ]
  }
}
```

### 3.3 Trino Pinot Connector Setup

Trino can federate analytical queries across Pinot, allowing operators to run heavy sub-second aggregations on Pinot while joining with larger datasets stored in Hive, Iceberg, or Snowflake.

Configure the catalog configuration file at `/etc/trino/catalog/pinot.properties`:

```properties
connector.name=pinot
pinot.controller-urls=pinot-controller-1:9000,pinot-controller-2:9000

# Strict aggregation pushdown to preserve sub-second SLA
pinot.pushdown-topn-broker=true
pinot.pushdown-aggregate-broker=true

# Segment streaming limits
pinot.max-rows-per-split-for-segment-queries=500000
pinot.segments-per-split=2

# Authentication & Connection limits
pinot.connection-timeout=8s
pinot.request-timeout=30s
pinot.service-header.User-Agent=Trino-Federation-Engine
```

Execute federated queries combining real-time Pinot indices with cold Parquet lakehouses:

```sql
-- Joining real-time Pinot order states with deep Iceberg customer history
SELECT 
    p.order_id,
    p.order_status,
    p.total_amount_cents,
    c.customer_tier,
    c.lifetime_value
FROM pinot.default.order_events p
JOIN iceberg.lakehouse.dim_customer c
  ON p.customer_id = c.customer_id
WHERE p.updated_at_ms >= to_unixtime(NOW() - INTERVAL '15' MINUTE) * 1000
  AND c.customer_tier = 'PLATINUM';
```

---

## 4. Pinot Minion Automation: Merge-Rollup & Purge Tasks

Streaming ingestion produces thousands of small, unoptimized segments that can cause segment fragmentation, high ZooKeeper state overhead, and degraded query performance. The Pinot Minion framework runs automated, distributed background tasks to merge, sort, and compress these segments into uniform sizes.

### 4.1 Real-Time to Offline Rollup with `MergeRollupTask`

Add the `task` configuration block to the `order_events_REALTIME` table configuration:

```json
{
  "task": {
    "taskTypeConfigsMap": {
      "MergeRollupTask": {
        "1d.bucketTimePeriod": "1d",
        "1d.bufferTimePeriod": "2d",
        "1d.roundBucketTimePeriod": "1d",
        "1d.mergeType": "rollup",
        "1d.maxNumRecordsPerSegment": "5000000",
        "1d.aggregation.total_amount_cents": "SUM",
        "1d.aggregation.retry_count": "MAX",
        
        "7d.bucketTimePeriod": "7d",
        "7d.bufferTimePeriod": "14d",
        "7d.roundBucketTimePeriod": "7d",
        "7d.mergeType": "dedup",
        "7d.maxNumRecordsPerSegment": "10000000"
      }
    }
  }
}
```

### 4.2 Minion Worker Configuration

Deploy Minion worker nodes using `/opt/pinot/conf/pinot-minion.conf`:

```properties
pinot.minion.instance.id=Minion_10.0.2.55_9514
pinot.minion.adminapi.port=9514
pinot.minion.controller.urls=pinot-controller-1:9000,pinot-controller-2:9000

# Limit disk I/O and CPU context switches during active ingest
pinot.minion.task.MergeRollupTask.maxConcurrentTasks=2
pinot.minion.task.PurgeTask.maxConcurrentTasks=1
```

Trigger scheduled task generation through Pinot Controller’s cron orchestrator via the REST API:

```bash
# Force execution of MergeRollupTask on table
curl -X POST "http://pinot-controller:9000/tasks/schedule?taskType=MergeRollupTask&tableName=order_events_REALTIME" \
  -H "accept: application/json"
```

Inspect task execution status:

```bash
# Query Minion execution track state
curl -X GET "http://pinot-controller:9000/tasks/task/MergeRollupTask/state" \
  -H "accept: application/json"
```

---

## 5. Cold Lakehouse Tiering to S3 and Apache Iceberg

Keeping multi-terabyte tables entirely in local NVMe storage can be cost-prohibitive. Pinot's multi-tiered storage architecture lets you route segments between distinct storage profiles based on segment age.

### 5.1 Storage Tiering Architecture

```
[ Ingest Stream ]
        │
        ▼
[ Server Tier 1: NVMe Direct Storage ] (Age: 0 - 30 Days)
   └── Sub-second real-time indexing & user analytics
        │
        ▼  (Automated Segment Relocation via Helix)
[ Server Tier 2: S3 Deep Storage MMAP Cache ] (Age: > 30 Days)
   └── Reduced CPU allocation, cold reporting queries
```

### 5.2 Multi-Tier Table Configuration

The following table definition establishes an automated tiering pipeline. Segments older than 30 days are automatically rescheduled and mapped to cold infrastructure using remote S3 deep storage mounting.

Add the `tierConfigs` array directly to `order_events_REALTIME` or `order_events_OFFLINE`:

```json
{
  "tierConfigs": [
    {
      "name": "ColdS3Tier",
      "segmentSelectorType": "time",
      "segmentAge": "30d",
      "storageType": "PINOT_SERVER",
      "serverTag": "Tenant_Cold_Storage_OFFLINE"
    }
  ]
}
```

Configure deep store access in `/opt/pinot/conf/pinot-server.conf` on `Tenant_Cold_Storage_OFFLINE` instances:

```properties
# Enable direct reading from Amazon S3 / Ceph object stores
pinot.server.instance.tier.backend.ColdS3Tier.type=S3
pinot.server.instance.tier.backend.ColdS3Tier.s3.accessKey=AKIAIOSFODNN7EXAMPLE
pinot.server.instance.tier.backend.ColdS3Tier.s3.secretKey=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
pinot.server.instance.tier.backend.ColdS3Tier.s3.region=us-east-1
pinot.server.instance.tier.backend.ColdS3Tier.s3.bucket=production-pinot-deep-store
```

### 5.3 Exporting Pinot Historical Segments to Apache Iceberg

To query cold Pinot data directly from tools like Spark, DuckDB, or AWS Athena, run a Pinot Minion `SegmentExportTask` that converts completed Pinot segments to Apache Iceberg Parquet partitions on object storage.

Add to `order_events_OFFLINE` table configuration:

```json
{
  "task": {
    "taskTypeConfigsMap": {
      "SegmentGenerationAndPushTask": {
        "schedule": "0 2 * * * ?",
        "push.mode": "metadata",
        "output.format": "PARQUET"
      },
      "ExportToIcebergTask": {
        "schedule": "0 4 * * * ?",
        "iceberg.catalog.type": "glue",
        "iceberg.catalog.warehouse": "s3://production-lakehouse-warehouse/analytics",
        "iceberg.database.name": "lakehouse",
        "iceberg.table.name": "order_events_iceberg",
        "iceberg.partition.columns": "order_status",
        "sync.frequency.hours": "24"
      }
    }
  }
}
```

---

## 6. Production Operational Verification & Runbooks

### 6.1 Critical Prometheus Metrics Matrix

Configure Prometheus scraping to target Pinot JMX metric ports (`8097` on Servers, `8099` on Brokers):

| Metric String | Alert Rule Target | Threshold | Root Cause / Mitigation Action |
| :--- | :--- | :--- | :--- |
| `pinot_server_upsertOutOfMemoryRisk_gauge` | Server Upsert Heap/Direct Pressure | `> 0.85` | Segment metadata exhaustion; scale server tenant or increase `snapshotRefreshIntervalMs`. |
| `pinot_server_partialUpsertMergeTimeMs_bucket` | Merge Strategy Ingestion Latency | `p99 > 250ms` | High merge complexity on columns (e.g., large array `UNION`); allocate larger off-heap block allocations. |
| `pinot_broker_timeBoundaryDifference_gauge` | Time Boundary Desynchronization | `> 14400s (4h)` | Offline pipeline failed to push data; Hybrid table missing current records in offline layer. |
| `pinot_server_realtimeIngestionDelayMs_gauge` | Kafka Consumer Group Lag | `> 60000ms` | Real-time ingestion bottlenecked; check partition balancing, segment commit locks, or network throughput. |
| `pinot_minion_taskExecutionErrors_count` | Background Job Engine Failures | `> 0` | Minion task crashed (OOM or remote S3 timeouts during `MergeRollupTask`); scale worker pool resources. |

### 6.2 Operational Troubleshooting Runbook

#### Runbook A: Resolving Ingestion Lag Caused by Upsert Memory Pressure

**Symptoms:** `pinot_server_realtimeIngestionDelayMs_gauge` rises continuously; Pinot server logs show `OutOfMemoryError: Direct buffer memory`.

```bash
# 1. Inspect off-heap memory allocation on the impacted Pinot Server
jcmd $(pgrep -f "PinotServerStarter") VM.native_memory baseline
jcmd $(pgrep -f "PinotServerStarter") VM.native_memory detail.diff

# 2. Trigger an immediate table snapshot via the Broker Admin REST API
# This commits valid-doc-ids and flushes memory to disk
curl -X POST "http://pinot-controller:9000/tables/order_events_REALTIME/forceCommit" \
  -H "accept: application/json"

# 3. Increase segment capacity limit to force larger, fewer segments
# Update the table configuration dynamically via Pinot Controller API:
curl -X PUT "http://pinot-controller:9000/tables/order_events_REALTIME" \
  -H "Content-Type: application/json" \
  -d @order_events_upsert_table.json
```

#### Runbook B: Handling Stale Time Boundaries in Hybrid Tables

**Symptoms:** Queries return stale data between the offline batch load timestamp and the stream consumer's head.

```bash
# 1. Fetch current time boundary known to Broker router
curl -X GET "http://pinot-broker:8099/debug/timeBoundary/order_events" \
  -H "accept: application/json"

# 2. If the time boundary shows anomalous gaps, verify segment status in OFFLINE table
curl -X GET "http://pinot-controller:9000/segments/order_events_OFFLINE" \
  -H "accept: application/json"

# 3. Force rebuild of table routing caches on all brokers
curl -X POST "http://pinot-broker:8099/debug/routing/rebuild/order_events" \
  -H "accept: application/json"
```

---

## 7. Zero-Downtime Tenant Migration Checklist

Execute these steps when reallocating tables to new compute/storage tiers without interrupting query traffic:

- [ ] **Step 1: Deploy New Instances**  
  Deploy the new Pinot server instances. Ensure their `/opt/pinot/conf/pinot-server.conf` includes the new tenant tags:
  ```properties
  pinot.server.instance.tags=Tenant_Realtime_Upsert_V2_REALTIME
  ```
- [ ] **Step 2: Verify Helix Registration**  
  Confirm the controller's Apache Helix state shows the new instances in `ONLINE` status:
  ```bash
  curl -X GET "http://pinot-controller:9000/instances" | jq '.instances[] | select(contains("V2"))'
  ```
- [ ] **Step 3: Update Table Configuration**  
  Point the target table to the new server tenant:
  ```bash
  curl -X PUT "http://pinot-controller:9000/tables/order_events_REALTIME" \
    -H "Content-Type: application/json" \
    -d '{
      "tableName": "order_events_REALTIME",
      "tableType": "REALTIME",
      "tenants": {
        "broker": "Tenant_Brokers_Realtime",
        "server": "Tenant_Realtime_Upsert_V2"
      }
    }'
  ```
- [ ] **Step 4: Trigger Helix Segment Rebalance**  
  Run the table rebalancer to move existing segments to the new nodes while preserving replication requirements:
  ```bash
  curl -X POST "http://pinot-controller:9000/tables/order_events_REALTIME/rebalance" \
    -H "accept: application/json" \
    -H "Content-Type: application/json" \
    -d '{
      "dryRun": false,
      "reassignInstances": true,
      "includeConsuming": true,
      "downtime": false,
      "minAvailableReplicas": 1
    }'
  ```
- [ ] **Step 5: Monitor Rebalance Progress**  
  Poll the rebalance job until the status returns `DONE`:
  ```bash
  curl -X GET "http://pinot-controller:9000/tables/order_events_REALTIME/rebalanceStatus"
  ```
- [ ] **Step 6: Decommission Old Instances**  
  Confirm that segment count on the old nodes reaches zero, then power down the old servers:
  ```bash
  curl -X DELETE "http://pinot-controller:9000/instances/Server_10.0.1.24_8098"

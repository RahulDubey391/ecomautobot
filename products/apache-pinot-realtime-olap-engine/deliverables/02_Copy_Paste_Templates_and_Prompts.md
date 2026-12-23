# Module 2: Production Table Configs, Schema Definitions & StarTree Indexes

This deliverable contains battle-tested, copy-paste JSON schema definitions, table configurations, StarTree indexing definitions, advanced inverted/JSON/FST index strategies, and LLM automation prompts for high-throughput, low-latency Apache Pinot deployments.

---

## 1. Enterprise Real-Time Upsert Pipeline

Upsert tables maintain mutable real-time state over streaming data (e.g., order tracking, dynamic inventory, live user status). These configurations enforce primary keys, strict comparison columns to eliminate out-of-order message overwrites, and memory-managed segment snapshots to prevent expensive cold rebuilds.

### 1.1 Full Upsert Schema (`orders_full_upsert_schema.json`)

```json
{
  "schemaName": "orders_full_upsert",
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
      "name": "merchant_id",
      "dataType": "STRING"
    },
    {
      "name": "status",
      "dataType": "STRING"
    },
    {
      "name": "payment_method",
      "dataType": "STRING"
    },
    {
      "name": "country_code",
      "dataType": "STRING"
    }
  ],
  "metricFieldSpecs": [
    {
      "name": "order_total",
      "dataType": "DOUBLE"
    },
    {
      "name": "discount_applied",
      "dataType": "DOUBLE"
    },
    {
      "name": "tax_amount",
      "dataType": "DOUBLE"
    },
    {
      "name": "item_count",
      "dataType": "INT"
    }
  ],
  "dateTimeFieldSpecs": [
    {
      "name": "event_timestamp_ms",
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

### 1.2 Full Upsert Table Configuration (`orders_full_upsert_realtime_table_config.json`)

```json
{
  "tableName": "orders_full_upsert",
  "tableType": "REALTIME",
  "segmentsConfig": {
    "timeColumnName": "event_timestamp_ms",
    "timeType": "MILLISECONDS",
    "retentionTimeUnit": "DAYS",
    "retentionTimeValue": "90",
    "segmentPushType": "APPEND",
    "segmentAssignmentStrategy": "BalanceNumSegmentAssignmentStrategy",
    "schemaName": "orders_full_upsert",
    "replication": "3",
    "replicasPerPartition": "3"
  },
  "tenants": {
    "broker": "DefaultTenant",
    "server": "DefaultTenant"
  },
  "tableIndexConfig": {
    "loadMode": "MMAP",
    "invertedIndexColumns": [
      "status",
      "payment_method",
      "country_code"
    ],
    "bloomFilterColumns": [
      "order_id",
      "customer_id"
    ],
    "nullHandlingEnabled": true
  },
  "upsertConfig": {
    "mode": "FULL",
    "comparisonColumn": "event_timestamp_ms",
    "hashFunction": "MURMUR3",
    "enableSnapshot": true,
    "enablePreload": true,
    "metadataManagerConfigs": {
      "maxNumRecordsPerSegment": "5000000"
    }
  },
  "routing": {
    "instanceSelectorType": "strictReplicaGroup"
  },
  "ingestionConfig": {
    "streamIngestionConfig": {
      "streamConfigMaps": [
        {
          "streamType": "kafka",
          "stream.kafka.topic.name": "production.events.orders.v1",
          "stream.kafka.broker.list": "kafka-broker-1.production.internal:9092,kafka-broker-2.production.internal:9092,kafka-broker-3.production.internal:9092",
          "stream.kafka.consumer.type": "lowlevel",
          "stream.kafka.consumer.prop.auto.offset.reset": "largest",
          "stream.kafka.consumer.factory.class.name": "org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory",
          "stream.kafka.decoder.class.name": "org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder",
          "realtime.segment.flush.threshold.rows": "1000000",
          "realtime.segment.flush.threshold.time": "6h",
          "realtime.segment.flush.threshold.segment.size": "200M"
        }
      ]
    }
  },
  "metadata": {
    "customConfigs": {}
  }
}
```

### 1.3 Partial Upsert Table Configuration (`orders_partial_upsert_realtime_table_config.json`)

Partial upsert enables discrete mutation strategies across incoming events. A status transition event does not overwrite the original discount or purchase metrics; instead, discrete column handlers execute in-place state reconciliation.

```json
{
  "tableName": "orders_partial_upsert",
  "tableType": "REALTIME",
  "segmentsConfig": {
    "timeColumnName": "event_timestamp_ms",
    "timeType": "MILLISECONDS",
    "retentionTimeUnit": "DAYS",
    "retentionTimeValue": "180",
    "segmentPushType": "APPEND",
    "segmentAssignmentStrategy": "BalanceNumSegmentAssignmentStrategy",
    "schemaName": "orders_full_upsert",
    "replication": "3",
    "replicasPerPartition": "3"
  },
  "tenants": {
    "broker": "DefaultTenant",
    "server": "DefaultTenant"
  },
  "tableIndexConfig": {
    "loadMode": "MMAP",
    "bloomFilterColumns": [
      "order_id"
    ],
    "nullHandlingEnabled": true
  },
  "upsertConfig": {
    "mode": "PARTIAL",
    "comparisonColumn": "event_timestamp_ms",
    "hashFunction": "MURMUR3",
    "enableSnapshot": true,
    "defaultPartialUpsertStrategy": "OVERWRITE",
    "partialUpsertStrategies": {
      "item_count": "INCREMENT",
      "order_total": "INCREMENT",
      "discount_applied": "MAX",
      "status": "OVERWRITE",
      "payment_method": "IGNORE"
    }
  },
  "routing": {
    "instanceSelectorType": "strictReplicaGroup"
  },
  "ingestionConfig": {
    "streamIngestionConfig": {
      "streamConfigMaps": [
        {
          "streamType": "kafka",
          "stream.kafka.topic.name": "production.events.orders.delta.v1",
          "stream.kafka.broker.list": "kafka-broker-1.production.internal:9092,kafka-broker-2.production.internal:9092",
          "stream.kafka.consumer.type": "lowlevel",
          "stream.kafka.consumer.prop.auto.offset.reset": "largest",
          "stream.kafka.consumer.factory.class.name": "org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory",
          "stream.kafka.decoder.class.name": "org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder",
          "realtime.segment.flush.threshold.rows": "1000000",
          "realtime.segment.flush.threshold.time": "4h"
        }
      ]
    }
  },
  "metadata": {
    "customConfigs": {}
  }
}
```

---

## 2. Advanced Indexing Suite: JSON, FST, Bloom, Range & Lucene Text

Deploying raw indexes on every column degrades throughput and inflates memory footprint. The configuration below implements optimized index allocations for polymorphic payloads, exact substring queries, range evaluations, and unbounded text search.

### 2.1 Polymorphic Event Schema (`telemetry_events_schema.json`)

```json
{
  "schemaName": "telemetry_events",
  "dimensionFieldSpecs": [
    {
      "name": "event_id",
      "dataType": "STRING"
    },
    {
      "name": "session_id",
      "dataType": "STRING"
    },
    {
      "name": "device_uuid",
      "dataType": "STRING"
    },
    {
      "name": "url_domain",
      "dataType": "STRING"
    },
    {
      "name": "payload_raw",
      "dataType": "JSON"
    },
    {
      "name": "error_stack_trace",
      "dataType": "STRING"
    }
  ],
  "metricFieldSpecs": [
    {
      "name": "latency_ms",
      "dataType": "INT"
    },
    {
      "name": "http_status",
      "dataType": "INT"
    }
  ],
  "dateTimeFieldSpecs": [
    {
      "name": "recorded_at_epoch_ms",
      "dataType": "LONG",
      "format": "1:MILLISECONDS:EPOCH",
      "granularity": "1:MILLISECONDS"
    }
  ]
}
```

### 2.2 Advanced Indexing Table Configuration (`telemetry_events_realtime_table_config.json`)

```json
{
  "tableName": "telemetry_events",
  "tableType": "REALTIME",
  "segmentsConfig": {
    "timeColumnName": "recorded_at_epoch_ms",
    "timeType": "MILLISECONDS",
    "retentionTimeUnit": "DAYS",
    "retentionTimeValue": "30",
    "segmentPushType": "APPEND",
    "schemaName": "telemetry_events",
    "replication": "2"
  },
  "tenants": {
    "broker": "DefaultTenant",
    "server": "DefaultTenant"
  },
  "tableIndexConfig": {
    "loadMode": "MMAP",
    "bloomFilterConfigs": {
      "event_id": {
        "fpp": 0.01,
        "maxSizeInBytes": 1048576,
        "loadOnHeap": false
      },
      "session_id": {
        "fpp": 0.03,
        "maxSizeInBytes": 524288,
        "loadOnHeap": false
      }
    },
    "fstIndexColumns": [
      "url_domain"
    ],
    "rangeIndexColumns": [
      "latency_ms",
      "http_status",
      "recorded_at_epoch_ms"
    ],
    "jsonIndexConfigs": {
      "payload_raw": {
        "maxLevels": 5,
        "excludeArray": false,
        "disableCrossArrayUnnest": true,
        "includePaths": [
          "$.user.id",
          "$.user.tier",
          "$.telemetry.metrics[*].name",
          "$.telemetry.metrics[*].value",
          "$.network.ip"
        ],
        "excludePaths": [
          "$.payload_raw.debug_blobs"
        ]
      }
    }
  },
  "fieldConfigList": [
    {
      "name": "error_stack_trace",
      "encodingType": "RAW",
      "indexTypes": [
        "TEXT"
      ],
      "properties": {
        "textIndexUseCompoundFile": "true",
        "rawIndexWriterVersion": "4",
        "enableQueryCache": "true"
      }
    },
    {
      "name": "device_uuid",
      "encodingType": "DICTIONARY",
      "indexTypes": [
        "INVERTED"
      ]
    }
  ],
  "ingestionConfig": {
    "streamIngestionConfig": {
      "streamConfigMaps": [
        {
          "streamType": "kafka",
          "stream.kafka.topic.name": "telemetry.ingest.production",
          "stream.kafka.broker.list": "kafka-broker-1.production.internal:9092,kafka-broker-2.production.internal:9092",
          "stream.kafka.consumer.type": "lowlevel",
          "stream.kafka.consumer.prop.auto.offset.reset": "largest",
          "stream.kafka.consumer.factory.class.name": "org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory",
          "stream.kafka.decoder.class.name": "org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder",
          "realtime.segment.flush.threshold.rows": "2000000",
          "realtime.segment.flush.threshold.time": "8h"
        }
      ]
    }
  },
  "metadata": {
    "customConfigs": {}
  }
}
```

---

## 3. High-Performance StarTree V2 Indexing Engine

StarTree V2 pre-aggregates dimensions along defined split orders during segment creation. It reduces point-lookup aggregation scan cost from $\mathcal{O}(N)$ down to $\mathcal{O}(\log M)$, solving p99 tail latency spikes on dashboards with billions of records.

```
Incoming Stream
      │
      ▼
┌──────────────┐
│ Raw Segment  │ ── (Scans millions of docs) ──> High CPU / Slow p99 Latency
└──────────────┘
      │
      ▼
┌────────────────────────────────────────────────────────┐
│               StarTree V2 Index Tree                   │
│                                                        │
│                  [Root: All Data]                      │
│                    /          \                        │
│         [Region: US]          [Region: EU]             │
│            /     \                /     \              │
│       [Web]    [Mobile]      [Web]    [Mobile]         │
│         │         │            │         │             │
│     *Agg: SUM  *Agg: SUM    *Agg: SUM  *Agg: SUM       │
│     *HLL: CPC  *HLL: CPC    *HLL: CPC  *HLL: CPC       │
└────────────────────────────────────────────────────────┘
      │
      ▼
Sub-50ms Constant P99 Query Resolution
```

### 3.1 Ad Analytics Table with Embedded StarTree V2 (`ad_analytics_realtime_table_config.json`)

```json
{
  "tableName": "ad_analytics",
  "tableType": "REALTIME",
  "segmentsConfig": {
    "timeColumnName": "impression_time_ms",
    "timeType": "MILLISECONDS",
    "retentionTimeUnit": "DAYS",
    "retentionTimeValue": "365",
    "segmentPushType": "APPEND",
    "schemaName": "ad_analytics",
    "replication": "3"
  },
  "tenants": {
    "broker": "DefaultTenant",
    "server": "DefaultTenant"
  },
  "tableIndexConfig": {
    "loadMode": "MMAP",
    "starTreeIndexConfigs": [
      {
        "dimensionsSplitOrder": [
          "campaign_id",
          "advertiser_id",
          "country_code",
          "device_type",
          "placement_type"
        ],
        "skipStarNodeCreationForDimensions": [
          "placement_type"
        ],
        "functionColumnPairs": [
          "SUM__impressions",
          "SUM__clicks",
          "SUM__cost_micros",
          "SUM__revenue_micros",
          "MAX__bid_price",
          "DISTINCTCOUNTHLL__user_uuid"
        ],
        "maxLeafRecords": 10000
      },
      {
        "dimensionsSplitOrder": [
          "advertiser_id",
          "device_type"
        ],
        "skipStarNodeCreationForDimensions": [],
        "functionColumnPairs": [
          "SUM__clicks",
          "SUM__cost_micros",
          "COUNT__*"
        ],
        "maxLeafRecords": 5000
      }
    ]
  },
  "fieldConfigList": [
    {
      "name": "user_uuid",
      "encodingType": "RAW",
      "indexTypes": [],
      "properties": {}
    }
  ],
  "ingestionConfig": {
    "streamIngestionConfig": {
      "streamConfigMaps": [
        {
          "streamType": "kafka",
          "stream.kafka.topic.name": "production.ads.impressions.v2",
          "stream.kafka.broker.list": "kafka-broker-1.production.internal:9092,kafka-broker-2.production.internal:9092",
          "stream.kafka.consumer.type": "lowlevel",
          "stream.kafka.consumer.prop.auto.offset.reset": "largest",
          "stream.kafka.consumer.factory.class.name": "org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory",
          "stream.kafka.decoder.class.name": "org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder",
          "realtime.segment.flush.threshold.rows": "5000000",
          "realtime.segment.flush.threshold.time": "12h"
        }
      ]
    }
  },
  "metadata": {
    "customConfigs": {}
  }
}
```

### 3.2 Corresponding Ad Analytics Schema (`ad_analytics_schema.json`)

```json
{
  "schemaName": "ad_analytics",
  "dimensionFieldSpecs": [
    {
      "name": "campaign_id",
      "dataType": "STRING"
    },
    {
      "name": "advertiser_id",
      "dataType": "STRING"
    },
    {
      "name": "country_code",
      "dataType": "STRING"
    },
    {
      "name": "device_type",
      "dataType": "STRING"
    },
    {
      "name": "placement_type",
      "dataType": "STRING"
    },
    {
      "name": "user_uuid",
      "dataType": "STRING"
    }
  ],
  "metricFieldSpecs": [
    {
      "name": "impressions",
      "dataType": "LONG"
    },
    {
      "name": "clicks",
      "dataType": "LONG"
    },
    {
      "name": "cost_micros",
      "dataType": "LONG"
    },
    {
      "name": "revenue_micros",
      "dataType": "LONG"
    },
    {
      "name": "bid_price",
      "dataType": "DOUBLE"
    }
  ],
  "dateTimeFieldSpecs": [
    {
      "name": "impression_time_ms",
      "dataType": "LONG",
      "format": "1:MILLISECONDS:EPOCH",
      "granularity": "1:MILLISECONDS"
    }
  ]
}
```

---

## 4. Cold/Warm Hybrid Lakehouse Tiering Configuration

To run cost-effective architectures at petabyte scale, recent segments reside on local NVMe instances (`realtime_tier`), while historical offline segments are dynamically mapped to cloud object storage (`historical_s3_tier`).

```
Real-Time (Past 14 Days)                   Historical (15+ Days)
┌─────────────────────────────┐           ┌─────────────────────────────┐
│ Pinot Server Worker Nodes   │           │ Low-Cost Storage Node Pool  │
│ Local NVMe Instances        │           │ AWS S3 / GCS Cloud Lake     │
│ [pinot-realtime-nvme]       │           │ [pinot-cold-s3]             │
└─────────────────────────────┘           └─────────────────────────────┘
               ▲                                         ▲
               │                                         │
               └─────────────── Table Tiering ───────────┘
```

### 4.1 Hybrid Tiering Table Configuration Fragment (`tiered_lakehouse_table_config.json`)

```json
{
  "tableName": "customer_engagements",
  "tableType": "OFFLINE",
  "segmentsConfig": {
    "timeColumnName": "activity_date_epoch_days",
    "timeType": "DAYS",
    "retentionTimeUnit": "DAYS",
    "retentionTimeValue": "1095",
    "segmentPushType": "APPEND",
    "schemaName": "customer_engagements",
    "replication": "2"
  },
  "tenants": {
    "broker": "DefaultTenant",
    "server": "hot_tenant_nvme"
  },
  "tierConfigs": [
    {
      "name": "historical_s3_tier",
      "segmentSelectorType": "time",
      "segmentAge": "14d",
      "storageType": "pinot_server",
      "serverTag": "cold_tenant_storage"
    }
  ],
  "tableIndexConfig": {
    "loadMode": "MMAP",
    "invertedIndexColumns": [
      "channel_source",
      "account_tier"
    ]
  },
  "metadata": {
    "customConfigs": {}
  }
}
```

---

## 5. Automated Schema & Index Generator System Prompts

Use the following system prompt and user template directly in your LLM pipeline or developer CLI to transform raw JSON records, production query profiles, and SLA targets into verified Pinot configurations.

### 5.1 System Prompt (`pinot_optimizer_llm_system_prompt.txt`)

```text
You are an Principal Apache Pinot Distributed Systems and Storage Architect.
Your task is to take:
1. A raw JSON event payload sample or DDL schema.
2. A list of production analytical SQL queries along with query latency SLAs.
3. Traffic scale parameters (Kafka ingest rows/sec, segment retention requirements).

You must emit STRICT, production-grade Apache Pinot Schema and Table Config JSON files.

Rules for schema and table generation:
- No comments within the JSON output; only raw, valid, parseable JSON code blocks.
- Primary keys must be enforced if mutations/updates are observed in queries.
- Optimize column data types: use LONG for epoch milliseconds, avoid excessive metric types for dimension values.
- Apply INVERTED indexes for low-to-medium cardinality dimensions used in WHERE / GROUP BY clauses.
- Apply BLOOM filters specifically for point-lookup identifiers (e.g., entity_id, user_id, order_id).
- Apply FST indexes for string columns queried with REGEXP_LIKE, wildcard prefixes/suffixes, or LIKE patterns.
- Apply JSON indexes with concrete includePaths / excludePaths to nested objects to prevent leaf explosion.
- Construct StarTree V2 configs ONLY when queries demand aggregates (SUM, COUNT, MAX, DISTINCTCOUNTHLL) over high-dimensional spaces with grouping sets.
- Ensure the dimensionsSplitOrder reflects the true cardinality: highest-cardinality dimension first, down to lowest cardinality.
- For upsert configs, explicitly specify `comparisonColumn`, `hashFunction: "MURMUR3"`, and enforce `enableSnapshot: true`.
- Set realtime segment flush thresholds based on ingestion rate:
  * <10,000 rows/sec: threshold rows = 1,000,000, threshold time = 4h
  * >10,000 rows/sec: threshold rows = 5,000,000, threshold time = 8h, segment size = 500M
```

### 5.2 Few-Shot Prompt Execution Template

```text
[INPUT PAYLOAD SAMPLE]
{
  "transaction_id": "tx-883912048",
  "store_id": "store-east-44",
  "cashier_id": "emp-2094",
  "customer_profile": {
    "loyalty_tier": "PLATINUM",
    "postal_code": "10001"
  },
  "payment": {
    "type": "CREDIT_CARD",
    "processor": "STRIPE",
    "auth_code": "AUTH_9921"
  },
  "subtotal": 142.50,
  "tax": 12.82,
  "total": 155.32,
  "timestamp": 1709294400000
}

[PRODUCTION QUERIES & SLAS]
Query 1 (SLA: < 20ms):
SELECT store_id, SUM(total), COUNT(*) 
FROM retail_transactions 
WHERE timestamp >= 1709251200000 
GROUP BY store_id;

Query 2 (SLA: < 5ms):
SELECT * FROM retail_transactions WHERE transaction_id = 'tx-883912048';

Query 3 (SLA: < 50ms):
SELECT customer_profile.loyalty_tier, payment.type, SUM(total)
FROM retail_transactions
WHERE timestamp >= 1708646400000
GROUP BY customer_profile.loyalty_tier, payment.type;

[INGESTION PROFILE]
Ingest Rate: 15,000 events/second
Kafka Broker: kafka.internal:9092
Topic: production.pos.transactions
Retention: 180 Days

Generate:
1. `retail_transactions_schema.json`
2. `retail_transactions_realtime_table_config.json`
```

---

## 6. Table & Index Comparison Strategy

| Index Type | Typical Memory Footprint | Write / Ingest Cost | Ideal Query Patterns | Anti-Patterns |
| :--- | :--- | :--- | :--- | :--- |
| **Inverted Index** | Moderate (~10–30% of column size) | Low | Multi-predicate filtering (`WHERE status = 'PAID' AND env = 'PROD'`) | Extreme unique cardinality (e.g., UUIDs) |
| **Bloom Filter** | Very Low (~1–2MB per 1M items @ 1% FPP) | Very Low | Point lookups on high cardinality (`WHERE order_id = 'XYZ'`) | Range queries or low-cardinality status columns |
| **JSON Index** | High (Expands leaf nodes to flat keys) | High (Increases CPU during parsing) | Querying arbitrary keys within nested blobs (`JSON_EXTRACT_SCALAR`) | Predictable flat columns; unbounded polymorphic logs |
| **FST Index** | Moderate | Moderate to High | Prefix, suffix, and exact regular expressions (`LIKE '%domain.com'`) | Columns that are strictly filtered via exact equality |
| **StarTree V2** | High (Additional segment storage overhead 20–60%) | High (Computes aggregates during segment build) | Real-time multi-dimensional slice-and-dice (`SUM(x) ... GROUP BY y, z`) | Tables with only point lookups or ad-hoc raw row dumping |
| **Lucene Text** | High | High (Tokenization, posting list creation) | Unstructured free-text search (`TEXT_MATCH(body, 'crash AND kernel')`) | Exact numeric filtering, low-entropy status codes |

---

## 7. Direct Ingestion Deployment & Validation Runbook

Deploy your schemas and table configurations to a live cluster and validate ingestion health using the steps below.

### Step 1: Push Schema to Pinot Controller

```bash
curl -X POST \
  "http://pinot-controller.production.internal:9000/schemas" \
  -H "accept: application/json" \
  -H "Content-Type: application/json" \
  -d @orders_full_upsert_schema.json
```

*Expected Response:*
```json
{"status":"Table orders_full_upsert successfully added"}
```

### Step 2: Push Real-Time Table Configuration

```bash
curl -X POST \
  "http://pinot-controller.production.internal:9000/tables" \
  -H "accept: application/json" \
  -H "Content-Type: application/json" \
  -d @orders_full_upsert_realtime_table_config.json
```

*Expected Response:*
```json
{"status":"Table orders_full_upsert_REALTIME successfully added"}
```

### Step 3: Validate Upsert Metadata and Consumption Status

Query the table consumption status endpoint to ensure partitions are consuming without offset lag or metadata out-of-memory errors:

```bash
curl -X GET \
  "http://pinot-controller.production.internal:9000/tables/orders_full_upsert_REALTIME/consumingSegmentsInfo" \
  -H "accept: application/json"
```

Verify upsert primary-key partition allocation and segment memory consumption:

```bash
curl -X GET \
  "http://pinot-controller.production.internal:9000/tables/orders_full_upsert_REALTIME/metadata" \
  -H "accept: application/json"
```

### Step 4: Validate StarTree Index Utilization

Run a query with `EXPLAIN PLAN FOR` to verify that execution leverages the StarTree index instead of a full segment scan:

```bash
curl -X POST \
  "http://pinot-broker.production.internal:8099/query/sql" \
  -H "Content-Type: application/json" \
  -d '{"sql": "EXPLAIN PLAN FOR SELECT campaign_id, SUM(impressions) FROM ad_analytics WHERE campaign_id = '\''cmp-90

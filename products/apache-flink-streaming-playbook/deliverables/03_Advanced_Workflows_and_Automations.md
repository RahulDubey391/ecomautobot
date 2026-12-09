# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

## 1. Architecture Blueprint 1: End-to-End MySQL CDC to Apache Iceberg

This blueprint establishes an end-to-end Change Data Capture (CDC) pipeline ingesting mutated rows from an operational MySQL database directly into an ACID Apache Iceberg lakehouse using Flink SQL. The architecture bypasses intermediate message brokers (e.g., Apache Kafka) where latency permits, utilizing the Flink MySQL CDC connector with lock-free, parallel snapshot execution, dynamic schema evolution, and Iceberg equality-delete upserts.

```
+-------------------+      Debezium binlog read       +----------------------------+
| MySQL Primary DB  | ------------------------------> | Flink CDC Source Tasks     |
| (Transactional)   |    (Parallel Chunked Snapshot)  | (Lock-free Chunks)         |
+-------------------+                                 +----------------------------+
                                                                    |
                                                      Row-level mutations (INSERT/UPDATE/DELETE)
                                                                    v
+-------------------+      Iceberg REST Catalog       +----------------------------+
| S3 Storage Target | <------------------------------ | Iceberg Stream Sink        |
| (Parquet + Avro)  |     (Equality Deletes & Upsert) | (Commit on Checkpoint)     |
+-------------------+                                 +----------------------------+
```

### 1.1 Complete Flink SQL CDC Ingestion Script

Execute the following continuous SQL script via `sql-client.sh` or submit it through a Flink Application cluster using the `TableEnvironment`. It configures the catalog, registers the MySQL CDC source table, creates the target Iceberg lakehouse table with equality delete columns, and activates streaming upserts.

```sql
-- Configure Flink runtime settings for Iceberg commit alignment
SET 'execution.checkpointing.interval' = '60s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.timeout' = '10min';
SET 'execution.checkpointing.min-pause' = '30s';
SET 'table.exec.sink.upsert-materialize' = 'force';

-- Register the Iceberg REST Catalog pointing to AWS S3
CREATE CATALOG iceberg_catalog WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.rest.RESTCatalog',
  'uri' = 'https://iceberg-rest.production.internal:8181',
  'warehouse' = 's3a://prod-lakehouse-data/warehouse',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'https://s3.us-east-1.amazonaws.com'
);

-- Register the Production MySQL CDC Source
CREATE TABLE default_catalog.default_database.mysql_orders_cdc (
  order_id         BIGINT,
  customer_id      BIGINT,
  order_status     STRING,
  total_amount     DECIMAL(12, 2),
  order_updated_ts TIMESTAMP(3),
  order_created_ts TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'mysql-primary.internal.net',
  'port' = '3306',
  'username' = 'flink_cdc_user',
  'password' = 'SecuredProductionPassword789#',
  'database-name' = 'ecommerce_db',
  'table-name' = 'orders',
  'server-time-zone' = 'UTC',
  'scan.incremental.snapshot.enabled' = 'true',
  'scan.incremental.snapshot.chunk.size.mb' = '128',
  'scan.snapshot.fetch.size' = '2048',
  'scan.startup.mode' = 'initial',
  'heartbeat.interval.ms' = '10000',
  'debezium.snapshot.locking.mode' = 'none',
  'debezium.inconsistent.schema.handling.mode' = 'warn'
);

-- Register the Upsert Iceberg Target Table in Iceberg Catalog
CREATE TABLE iceberg_catalog.sales_lakehouse.fact_orders (
  order_id         BIGINT,
  customer_id      BIGINT,
  order_status     STRING,
  total_amount     DECIMAL(12, 2),
  order_updated_ts TIMESTAMP(3),
  order_created_ts TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED
) PARTITIONED BY (order_status)
WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.parquet.compression-codec' = 'zstd',
  'write.parquet.compression-level' = '7',
  'write.upsert.enabled' = 'true',
  'write.target-file-size-bytes' = '268435456', -- 256MB target files
  'write.iceberg.equality-field-columns' = 'order_id'
);

-- Execute continuous lakehouse synchronization
INSERT INTO iceberg_catalog.sales_lakehouse.fact_orders
SELECT 
  order_id,
  customer_id,
  order_status,
  total_amount,
  order_updated_ts,
  order_created_ts
FROM default_catalog.default_database.mysql_orders_cdc;
```

### 1.2 Compaction & Small-File Management Strategy

Flink Iceberg sinks commit metadata exclusively upon successful checkpoints. With a 60-second checkpoint interval, high-frequency commits generate thousands of small Parquet files and corresponding equality-delete files daily. Small files degrade downstream query engines (Trino/Presto/Spark).

The production architecture implements a decoupled compaction loop utilizing the Apache Iceberg Spark Actions API or Nessie/REST compaction microservice, triggered via a Kubernetes CronJob.

```
+------------------------+
| 60-second Checkpoints  | -> Generates 1 to N 2-5MB files per task
+------------------------+
            |
            v
+------------------------+
| Hourly Compaction Job  | -> Reads snapshot delta; compacts small Parquet files into 256MB blocks
| (Spark/Trino Action)   | -> Rewrites & purges positional / equality-delete files
+------------------------+
            |
            v
+------------------------+
| Metadata Expiration    | -> Runs expire_snapshots (retention = 3 days)
|                        | -> Removes orphan files from S3 bucket
+------------------------+
```

```python
# compaction_runner.py - Executed via automated CronJob every hour
from pyspark.sql import SparkSession
from pyiceberg.catalog import load_catalog

spark = SparkSession.builder \
    .appName("IcebergTableMaintenance") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.iceberg_catalog", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.iceberg_catalog.type", "rest") \
    .config("spark.sql.catalog.iceberg_catalog.uri", "https://iceberg-rest.production.internal:8181") \
    .config("spark.sql.catalog.iceberg_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .getOrCreate()

# 1. Rewrite small files into consolidated 256MB Parquet chunks
spark.sql("""
    CALL iceberg_catalog.system.rewrite_data_files(
        table => 'sales_lakehouse.fact_orders',
        strategy => 'binpack',
        options => map(
            'target-file-size-bytes', '268435456',
            'min-file-size-bytes', '67108864',
            'max-file-size-bytes', '536870912',
            'min-input-files', '10'
        )
    )
""").show()

# 2. Rewrite Equality Deletes to Positional Deletes to accelerate read query vectorization
spark.sql("""
    CALL iceberg_catalog.system.rewrite_position_delete_files(
        table => 'sales_lakehouse.fact_orders',
        options => map('target-file-size-bytes', '67108864')
    )
""").show()

# 3. Expire snapshots older than 3 days to free object storage space
spark.sql("""
    CALL iceberg_catalog.system.expire_snapshots(
        table => 'sales_lakehouse.fact_orders',
        older_than => TIMESTAMP '${DATE_THREE_DAYS_AGO}',
        retain_last => 50
    )
""").show()

spark.stop()
```

---

## 2. Architecture Blueprint 2: Dynamic Fraud Scoring with Dynamic Rule Broadcast & Complex Event Processing (CEP)

This architecture addresses scenarios where business analysts push dynamic rules (e.g., velocity limits, value anomalies) that the streaming job must apply immediately without triggering a state restart, pipeline redeployment, or downtime.

```
                          +-----------------------------+
                          | Kafka Rule Control Topic    |
                          +-----------------------------+
                                         |
                                         v (Broadcast Stream)
+-----------------------+     +-----------------------------+     +-----------------------+
| Kafka Event Stream    | --> | KeyedBroadcastProcessFunc   | --> | Output Fraud Alert    |
| (Financial Txns)      |     | Keyed by: account_id        |     +-----------------------+
+-----------------------+     | State: Rules + Txn History  |                 |
                               +-----------------------------+                 v
                                         |                        +-----------------------+
                                         +----------------------> | Side Output           |
                                           (Allowed Lateness)     | (Dead Letter Queue)   |
                                                                  +-----------------------+
```

### 2.1 Java DataStream Implementation

```java
package com.lakehouse.streaming.fraud;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class AdvancedDynamicFraudEngine {

    public static final OutputTag<TransactionEvent> LATE_TRANSACTIONS_TAG = 
        new OutputTag<TransactionEvent>("late-transactions") {};

    public static final MapStateDescriptor<String, DynamicRule> RULE_STATE_DESCRIPTOR =
        new MapStateDescriptor<>(
            "DynamicRulesBroadcastState",
            BasicTypeInfo.STRING_TYPE_INFO,
            TypeInformation.of(DynamicRule.class)
        );

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(15000); // 15s checkpoints
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000);

        // Source 1: Transaction stream (high throughput)
        KafkaSource<TransactionEvent> txnSource = KafkaSource.<TransactionEvent>builder()
            .setBootstrapServers("kafka-broker-1:9092,kafka-broker-2:9092")
            .setTopics("prod.financial.transactions")
            .setGroupId("flink-fraud-evaluator-v1")
            .setStartingOffsets(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new JsonDeserializationSchema<>(TransactionEvent.class))
            .build();

        // Source 2: Dynamic Rule Control Channel (low throughput)
        KafkaSource<DynamicRule> ruleSource = KafkaSource.<DynamicRule>builder()
            .setBootstrapServers("kafka-broker-1:9092,kafka-broker-2:9092")
            .setTopics("prod.financial.fraud-rules")
            .setGroupId("flink-fraud-evaluator-rules-v1")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new JsonDeserializationSchema<>(DynamicRule.class))
            .build();

        WatermarkStrategy<TransactionEvent> watermarkStrategy = WatermarkStrategy
            .<TransactionEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
            .withTimestampAssigner((event, timestamp) -> event.getTimestamp());

        DataStream<TransactionEvent> transactionStream = env
            .fromSource(txnSource, watermarkStrategy, "Kafka-Txn-Source")
            .name("Kafka-Txn-Source");

        BroadcastStream<DynamicRule> broadcastRuleStream = env
            .fromSource(ruleSource, WatermarkStrategy.noWatermarks(), "Kafka-Rule-Source")
            .name("Kafka-Rule-Source")
            .broadcast(RULE_STATE_DESCRIPTOR);

        SingleOutputStreamOperator<AlertNotification> alertStream = transactionStream
            .keyBy(TransactionEvent::getAccountId)
            .connect(broadcastRuleStream)
            .process(new DynamicFraudScoringFunction())
            .name("Dynamic-Fraud-Evaluator");

        // Late arriving records captured via Side Output
        DataStream<TransactionEvent> lateRecords = alertStream.getSideOutput(LATE_TRANSACTIONS_TAG);
        lateRecords.printToErr().name("DeadLetterQueueLateSink");

        alertStream.print().name("AlertConsoleSink");

        env.execute("Production-Dynamic-Fraud-CEP-Engine");
    }

    public static class DynamicFraudScoringFunction 
        extends KeyedBroadcastProcessFunction<String, TransactionEvent, DynamicRule, AlertNotification> {

        // State to track historical transactions per account within sliding windows
        private transient MapState<Long, BigDecimal> accountHistoricalWindow;

        @Override
        public void open(OpenContext openContext) {
            accountHistoricalWindow = getRuntimeContext().getMapState(
                new MapStateDescriptor<>(
                    "account-window-history",
                    Types.LONG,
                    Types.GENERIC(BigDecimal.class)
                )
            );
        }

        @Override
        public void processElement(
            TransactionEvent txn, 
            ReadOnlyContext ctx, 
            Collector<AlertNotification> out
        ) throws Exception {
            long currentEventTime = txn.getTimestamp();
            long currentWatermark = ctx.currentWatermark();

            // Handle data arriving past allowed lateness
            if (currentEventTime < currentWatermark) {
                ctx.output(LATE_TRANSACTIONS_TAG, txn);
                return;
            }

            // Save transaction to local keyed state
            accountHistoricalWindow.put(currentEventTime, txn.getAmount());

            // Iterate broadcast state rules dynamically
            ReadOnlyBroadcastState<String, DynamicRule> rules = ctx.getBroadcastState(RULE_STATE_DESCRIPTOR);

            for (java.util.Map.Entry<String, DynamicRule> entry : rules.immutableEntries()) {
                DynamicRule rule = entry.getValue();

                if (rule.isActive() && txn.getAmount().compareTo(rule.getSingleTxnThreshold()) > 0) {
                    out.collect(new AlertNotification(
                        txn.getAccountId(), 
                        rule.getRuleId(), 
                        "THRESHOLD_BREACH", 
                        txn.getAmount(), 
                        System.currentTimeMillis()
                    ));
                }

                // Window aggregate evaluation: Sum of amounts over rule-specified sliding window
                long windowStartTime = currentEventTime - rule.getSlidingWindowDurationMs();
                BigDecimal aggregatedWindowTotal = BigDecimal.ZERO;
                List<Long> expiredKeys = new ArrayList<>();

                for (Long eventTs : accountHistoricalWindow.keys()) {
                    if (eventTs < windowStartTime) {
                        expiredKeys.add(eventTs);
                    } else {
                        aggregatedWindowTotal = aggregatedWindowTotal.add(accountHistoricalWindow.get(eventTs));
                    }
                }

                // Purge expired keys out of state
                for (Long expiredKey : expiredKeys) {
                    accountHistoricalWindow.remove(expiredKey);
                }

                if (rule.isActive() && aggregatedWindowTotal.compareTo(rule.getWindowAggregateLimit()) > 0) {
                    out.collect(new AlertNotification(
                        txn.getAccountId(), 
                        rule.getRuleId(), 
                        "AGGREGATE_WINDOW_BREACH", 
                        aggregatedWindowTotal, 
                        System.currentTimeMillis()
                    ));
                }
            }
        }

        @Override
        public void processBroadcastElement(
            DynamicRule rule, 
            Context ctx, 
            Collector<AlertNotification> out
        ) throws Exception {
            BroadcastState<String, DynamicRule> broadcastState = ctx.getBroadcastState(RULE_STATE_DESCRIPTOR);
            if (rule.isDeleteFlag()) {
                broadcastState.remove(rule.getRuleId());
            } else {
                broadcastState.put(rule.getRuleId(), rule);
            }
        }
    }

    // Model Implementations
    public static class TransactionEvent implements Serializable {
        private String transactionId;
        private String accountId;
        private BigDecimal amount;
        private long timestamp;

        public TransactionEvent() {}

        public String getTransactionId() { return transactionId; }
        public void setTransactionId(String id) { this.transactionId = id; }
        public String getAccountId() { return accountId; }
        public void setAccountId(String id) { this.accountId = id; }
        public BigDecimal getAmount() { return amount; }
        public void setAmount(BigDecimal amount) { this.amount = amount; }
        public long getTimestamp() { return timestamp; }
        public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
    }

    public static class DynamicRule implements Serializable {
        private String ruleId;
        private BigDecimal singleTxnThreshold;
        private BigDecimal windowAggregateLimit;
        private long slidingWindowDurationMs;
        private boolean active;
        private boolean deleteFlag;

        public DynamicRule() {}

        public String getRuleId() { return ruleId; }
        public void setRuleId(String id) { this.ruleId = id; }
        public BigDecimal getSingleTxnThreshold() { return singleTxnThreshold; }
        public void setSingleTxnThreshold(BigDecimal singleTxnThreshold) { this.singleTxnThreshold = singleTxnThreshold; }
        public BigDecimal getWindowAggregateLimit() { return windowAggregateLimit; }
        public void setWindowAggregateLimit(BigDecimal windowAggregateLimit) { this.windowAggregateLimit = windowAggregateLimit; }
        public long getSlidingWindowDurationMs() { return slidingWindowDurationMs; }
        public void setSlidingWindowDurationMs(long slidingWindowDurationMs) { this.slidingWindowDurationMs = slidingWindowDurationMs; }
        public boolean isActive() { return active; }
        public void setActive(boolean active) { this.active = active; }
        public boolean isDeleteFlag() { return deleteFlag; }
        public void setDeleteFlag(boolean deleteFlag) { this.deleteFlag = deleteFlag; }
    }

    public static class AlertNotification implements Serializable {
        private String accountId;
        private String ruleId;
        private String reason;
        private BigDecimal metricValue;
        private long alertTimestamp;

        public AlertNotification(String accountId, String ruleId, String reason, BigDecimal metricValue, long alertTimestamp) {
            this.accountId = accountId;
            this.ruleId = ruleId;
            this.reason = reason;
            this.metricValue = metricValue;
            this.alertTimestamp = alertTimestamp;
        }

        @Override
        public String toString() {
            return "AlertNotification{" +
                "accountId='" + accountId + '\'' +
                ", ruleId='" + ruleId + '\'' +
                ", reason='" + reason + '\'' +
                ", metricValue=" + metricValue +
                ", alertTimestamp=" + alertTimestamp +
                '}';
        }
    }
}
```

---

## 3. Production Automation Blueprint: Automated Savepoint Lifecycle & CI/CD Operator Workflow

The modern standard for running mission-critical Apache Flink deployments on cloud environments is the **Apache Flink Kubernetes Operator**. This section covers fully automated state snapshotting, retention policies, and programmatic updates.

### 3.1 Production Kubernetes Operator Custom Resource (CRD)

The following manifest declares a high-availability, auto-savepointing production deployment using RocksDB as the state backend and AWS S3 for distributed checkpoints.

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: dynamic-fraud-engine
  namespace: streaming-prod
spec:
  image: 123456789012.dkr.ecr.us-east-1.amazonaws.com/flink-fraud-engine:v1.4.2
  flinkVersion: v1_19
  flinkConfiguration:
    state.backend: rocksdb
    state.backend.incremental: "true"
    state.checkpoints.dir: s3a://prod-flink-storage/checkpoints/dynamic-fraud-engine
    state.savepoints.dir: s3a://prod-flink-storage/savepoints/dynamic-fraud-engine
    execution.checkpointing.mode: EXACTLY_ONCE
    execution.checkpointing.interval: 30000
    execution.checkpointing.timeout: 120000
    execution.checkpointing.min-pause: 10000
    execution.checkpointing.max-concurrent-checkpoints: "1"
    restart-strategy.type: failure-rate
    restart-strategy.failure-rate.max-failures-per-interval: "3"
    restart-strategy.failure-rate.failure-rate-interval: 5min
    restart-strategy.failure-rate.delay: 10s
    high-availability.type: org.apache.flink.kubernetes.highavailability.KubernetesHaServicesFactory
    high-availability.storageDir: s3a://prod-flink-storage/ha/dynamic-fraud-engine
  serviceAccount: flink-operator-sa
  podTemplate:
    spec:
      containers:
        - name: flink-main-container
          resources:
            requests:
              memory: "8192Mi"
              cpu: "2.0"
            limits:
              memory: "8192Mi"
              cpu: "4.0"
  jobManager:
    resource:
      memory: "4096m"
      cpu: 1.0
    replicas: 2
  taskManager:
    resource:
      memory: "8192m"
      cpu: 2.0
    replicas: 4
  job:
    jarURI: local:///opt/flink/usrlib/dynamic-fraud-engine.jar
    entryClass: com.lakehouse.streaming.fraud.AdvancedDynamicFraudEngine
    parallelism: 8
    upgradeMode: savepoint
    state: running
    savepointTriggerConfiguration:
      savepointCreationInterval: 3600000 # Automated trigger every 1 hour
```

### 3.2 Automated Savepoint Retention & Pruning Script

Because Flink does not automatically delete external savepoints written to cloud storage, storage footprints grow unbounded without an active retention worker. 

The following script, executed as an hourly sidecar or CronJob, reads the operator status, identifies active pointers, and prunes unreferenced savepoints older than 48 hours.

```python
#!/usr/bin/env python3
"""
Savepoint Lifecycle & Pruning Controller
Deletes unreferenced physical savepoint binaries from Amazon S3.
"""

import boto3
import json
import subprocess
import datetime
import sys

NAMESPACE = "streaming-prod"
DEPLOYMENT_NAME = "dynamic-fraud-engine"
S3_BUCKET = "prod-flink-storage"
S3_PREFIX = "savepoints/dynamic-fraud-engine/"
RETENTION_HOURS = 48

def get_active_savepoint():
    cmd = [
        "kubectl", "get", "flinkdeployment", DEPLOYMENT_NAME,
        "-n", NAMESPACE, "-o", "json"
    ]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True)
    status_data = json.loads(result.stdout.decode('utf-8'))
    
    # Retrieve current active savepoint location if available
    try:
        current_savepoint = status_data['status']['jobStatus']['savepointInfo']['lastSavepoint']['location']
        return current_savepoint
    except KeyError:
        return None

def prune_savepoints():
    active_savepoint = get_active_savepoint()
    print(f"Active Savepoint recognized by Operator: {active_savepoint}")

    s3 = boto3.client('s3')
    paginator = s3.get_paginator('list_objects_v2')
    pages = paginator.paginate(Bucket=S3_BUCKET, Prefix=S3_PREFIX, Delimiter='/')

    threshold_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=RETENTION_HOURS)

    for page in pages:
        for prefix in page.get('CommonPrefixes', []):
            dir_path = prefix.get('Prefix') # e.g. savepoints/dynamic-fraud-engine/savepoint-a1b2c3-d4e5f6/
            full_s3_path = f"s3a://{S3_BUCKET}/{dir_path}".rstrip('/')

            # Skip the active savepoint currently registered
            if active_savepoint and full_s3_path in active_savepoint:
                print(f"SKIPPING: Current active savepoint: {full_s3_path}")
                continue

            # Determine directory timestamp by its latest modified object inside
            objects = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=dir_path)
            if 'Contents' not in objects:
                continue

            last_modified = max(obj['LastModified'] for obj in objects['Contents'])

            if last_modified < threshold_date:
                print(f"PRUNING: Deleting expired savepoint: {full_s3_path} (Last Modified: {last_modified})")
                delete_keys = [{'Key': obj['Key']} for obj in objects['Contents']]
                s3.delete_objects(Bucket=S3_BUCKET, Delete={'Objects': delete_keys})

if __name__ == "__main__":
    prune_savepoints()
```

---

## 4. Zero-Downtime Cluster Upgrade & State Migration Protocol

Upgrading production streaming state engines demands determinism. You cannot execute standard rolling updates on stateful stream processors: a mismatch between state schema and processing logic creates `StateMigrationException` crashes or corrupts operator checkpoints.

```
+---------------------------------------------------------------------------------------------+
|                               ZERO-DOWNTIME BLUE/GREEN PIPELINE                              |
+---------------------------------------------------------------------------------------------+

Phase 1: Active Ingestion (Blue)
Kafka Source ---> [ Blue Pipeline: Flink Engine 1.18 ] ---> Primary Sink / Production Iceberg

Phase 2: Shadow Ingestion (Green Deployment)
Kafka Source ---> [ Blue Pipeline: Flink Engine 1.18 ] ---> Primary Sink / Production Iceberg
      |
      +---------> [ Green Pipeline: Flink Engine 1.19 ] --> Shadow Sink (Validation & Replay)

Phase 3: State Verification
[ Run Automated State Invariant Validator: Compare Metrics, Watermarks, Event Latencies ]

Phase 4: Traffic Cutover & Retirement
Kafka Source ---------------------------------------------> Primary Sink / Production Iceberg
                                                            (Green Promoted to Active)
                  [ Blue Pipeline: Drain & Terminate ]
```

### 4.1 In-Place Upgrade Protocol via Native Operator

The fastest, safest method to upgrade existing topologies running on the Flink Kubernetes Operator is via declared stateful transition:

```
[Running App v1] -> [Patch CRD (v2 Image)] -> [Trigger Canonical Savepoint] -> [Stop App v1] -> [Deploy App v2] -> [Restore from Canonical Savepoint]
```

#### Step 1: Pre-Flight State Invariant Verification

Execute before issuing any updates. Ensure checkpoint alignment is healthy and RocksDB has zero open iterators generating out-of-memory faults.

```bash

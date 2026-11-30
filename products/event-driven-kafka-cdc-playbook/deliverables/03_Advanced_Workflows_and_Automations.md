# Module 3: Dead Letter Queues, Schema Evolution & Stream Processing

This module provides end-to-end, production-grade operational pipelines for critical Kafka subsystems. You will implement zero-downtime consumer rebalancing, non-blocking exponential backoff retry topologies, automated schema evolution checks, and stateful stream processing with off-heap RocksDB tuning.

---

## 1. Zero-Downtime Consumer Groups & Rebalance Resilience

Standard Kafka consumer rebalances use an eager protocol that pauses all consumers in a consumer group ("stop-the-world"). In production, this causes latency spikes, consumer lag accumulation, and downstream cascading failures. 

To eliminate stop-the-world pauses, production consumers must use:
1. **Cooperative Sticky Assignor**: Migrates only the partitions being reassigned while unaffected consumers continue processing data.
2. **Static Membership**: Pinpoints pod identities during rolling deployments, preventing partition reallocation entirely if the consumer restarts within `session.timeout.ms`.

### 1.1 Optimized Consumer Configuration Matrix

| Parameter | Value | Technical Justification |
| :--- | :--- | :--- |
| `partition.assignment.strategy` | `org.apache.kafka.clients.consumer.CooperativeStickyAssignor` | Enables Incremental Cooperative Rebalancing. Unassigned partitions remain active. |
| `group.instance.id` | `${HOSTNAME}` or `${POD_NAME}` | Assigns a persistent static ID. Eliminates rebalances during rolling deployments. |
| `session.timeout.ms` | `45000` (45s) | Pod restart grace window. Must exceed Kubernetes container startup probe cycles. |
| `heartbeat.interval.ms` | `10000` (10s) | Set to $\approx \frac{1}{3} \times \text{session.timeout.ms}$ to survive transient network partitions. |
| `max.poll.interval.ms` | `300000` (5m) | Processing threshold. Prevents false-positive liveliness dropouts under burst load. |
| `max.poll.records` | `500` | Limits batch size to ensure processing completes well within `max.poll.interval.ms`. |
| `enable.auto.commit` | `false` | Mandates manual offset commits after explicit, successful record processing. |

### 1.2 Production Java Consumer with Rebalance Listener & Static Identity

```java
package com.eventengine.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;

public class ResilientOrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(ResilientOrderConsumer.class);
    private final KafkaConsumer<String, String> consumer;
    private final Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();

    public ResilientOrderConsumer(String bootstrapServers, String groupId, String podIdentity) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        
        // Static Membership Assignment
        props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, podIdentity);
        
        // Incremental Cooperative Assignment
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, 
                  CooperativeStickyAssignor.class.getName());
        
        // Timing Configurations
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "45000");
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "10000");
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "300000");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        // Deserialization
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        this.consumer = new KafkaConsumer<>(props);
    }

    public void start(List<String> topics) {
        consumer.subscribe(topics, new RebalanceListener());
        try {
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    processBusinessLogic(record);
                    
                    // Track offsets for manual synchronous/asynchronous batch commit
                    currentOffsets.put(
                        new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(record.offset() + 1, null)
                    );
                }
                
                if (!currentOffsets.isEmpty()) {
                    consumer.commitSync(currentOffsets);
                    currentOffsets.clear();
                }
            }
        } catch (Exception e) {
            log.error("Fatal error inside consumer loop", e);
        } finally {
            try {
                consumer.commitSync(currentOffsets);
            } finally {
                consumer.close();
                log.info("Consumer safely closed with offsets flushed.");
            }
        }
    }

    private void processBusinessLogic(ConsumerRecord<String, String> record) {
        log.info("Processing order payload. Partition: {}, Offset: {}, Key: {}", 
                 record.partition(), record.offset(), record.key());
    }

    private class RebalanceListener implements ConsumerRebalanceListener {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            log.warn("Cooperative Rebalance: Partitions revoked: {}. Committing safe offsets.", partitions);
            consumer.commitSync(currentOffsets);
            currentOffsets.keySet().removeAll(partitions);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            log.info("Cooperative Rebalance: Partitions assigned incrementally: {}", partitions);
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            log.error("Partitions lost concurrently: {}. Clearing memory references.", partitions);
            currentOffsets.keySet().removeAll(partitions);
        }
    }
}
```

---

## 2. Non-Blocking Tiered Retry Topics & Dead Letter Queue (DLQ) Architecture

Blocking retries degrade partition processing: if partition `0` encounters a poison-pill or downstream outage at offset `1042`, all subsequent events (`1043` through `N`) are stuck. 

A production retry architecture requires **non-blocking tiered retries**:
1. Failed messages are immediately acknowledged on the primary topic and routed to an exponential sequence of delay topics: `orders-retry-10s`, `orders-retry-60s`, `orders-retry-300s`.
2. Delay consumers pause processing on their partitions if the message age has not reached the target delay threshold, preserving execution order per retry bucket.
3. If max retries are exhausted, the event is routed to `orders-dlq` with failure context injected into the Kafka Record Headers.

```
[ orders-main ] ──(Failure)──► [ orders-retry-10s ] ──(Failure)──► [ orders-retry-60s ] ──(Failure)──► [ orders-dlq ]
       │                               │                                │                              ▲
   (Success)                       (Success)                        (Success)                          │
       ▼                               ▼                                ▼                              │
 [ Commit Offset ]               [ Commit Offset ]                [ Commit Offset ]           [ Non-Retryable Error ]
```

### 2.1 Spring Kafka Non-Blocking Retry Configuration

This configuration isolates fatal deserialization errors directly into the DLQ, schedules retry buckets with increasing backoffs, and appends error metadata into headers.

```java
package com.eventengine.retry;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.retrytopic.BackOffValues;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;
import org.springframework.validation.BindException;

@Configuration
@EnableKafka
public class TieredRetryTopicConfig {

    @Bean
    public RetryTopicConfiguration orderRetryConfiguration(KafkaOperations<String, Object> template) {
        return RetryTopicConfigurationBuilder
                .newInstance()
                .exponentialBackoff(10000L, 2.0, 60000L) // 10s, 20s, 40s capped at 60s
                .maxAttempts(4)
                .includeTopic("orders-main")
                .retryTopicSuffix("-retry")
                .dltSuffix("-dlq")
                .dltHandlerMethod("orderDltProcessor", "handleDltFailure")
                .setTopicSuffixingStrategy(RetryTopicConfigurationBuilder.TopicSuffixingStrategy.SUFFIX_WITH_DELAY_VALUE)
                .dltStrategy(DltStrategy.FAIL_ON_ERROR)
                // Exclude fatal errors from retries; route immediately to DLQ
                .notRetryOn(IllegalArgumentException.class)
                .notRetryOn(NullPointerException.class)
                .notRetryOn(BindException.class)
                .autoCreateTopics(true, 3, (short) 3)
                .create(template);
    }

    @Bean
    public DeadLetterPublishingRecoverer publisherOverrides(KafkaOperations<String, Object> template) {
        return new DeadLetterPublishingRecoverer(template, (record, exception) -> {
            // Force strict routing directly to explicit partitions if needed
            return new TopicPartition(record.topic() + "-dlq", record.partition());
        });
    }
}
```

### 2.2 DLQ Ingestion & Manual Resolution Engine

To consume and debug terminal DLQ events, write an explicit processor that parses error headers added by the `DeadLetterPublishingRecoverer`:

```java
package com.eventengine.retry;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class OrderDltProcessor {

    private static final Logger log = LoggerFactory.getLogger(OrderDltProcessor.class);

    @KafkaListener(topics = "orders-main-dlq", groupId = "order-dlq-monitor-group")
    public void handleDltFailure(ConsumerRecord<String, String> record) {
        String originalTopic = extractHeader(record, "kafka_dlt-original-topic");
        String exceptionMessage = extractHeader(record, "kafka_dlt-exception-message");
        String stackTrace = extractHeader(record, "kafka_dlt-exception-stacktrace");

        log.error("CRITICAL: Message received in DLQ. Key: {}, Partition: {}, Offset: {}", 
                  record.key(), record.partition(), record.offset());
        log.error("DLQ Diagnostic Info -> Origin Topic: {}, Reason: {}, Trace Snippet: {}", 
                  originalTopic, exceptionMessage, stackTrace != null ? stackTrace.substring(0, Math.min(200, stackTrace.length())) : "N/A");

        // Action: Persist to Postgres DLQ repository or push alerting metric to PagerDuty
    }

    private String extractHeader(ConsumerRecord<String, String> record, String key) {
        Header header = record.headers().lastHeader(key);
        return (header != null) ? new String(header.value(), StandardCharsets.UTF_8) : "UNKNOWN";
    }
}
```

### 2.3 Operational Python DLQ Redrive Utility

When an underlying bug is patched, terminal messages in the Dead Letter Topic must be redriven to the entry topic without re-triggering deserialization errors or duplicating processed state.

```python
#!/usr/bin/env python3
"""
Production DLQ Replay Utility.
Safely extracts events from a dead letter topic, scrubs trace headers, 
and re-emits them to the primary processing topic with throttle limits.
"""

import sys
import argparse
from confluent_kafka import Consumer, Producer, KafkaError

def redrive_dlq(bootstrap_servers, dlq_topic, target_topic, max_records=1000):
    consumer_conf = {
        'bootstrap.servers': bootstrap_servers,
        'group.id': f'dlq-replayer-{dlq_topic}',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }

    producer_conf = {
        'bootstrap.servers': bootstrap_servers,
        'acks': 'all',
        'enable.idempotence': True
    }

    consumer = Consumer(consumer_conf)
    producer = Producer(producer_conf)
    consumer.subscribe([dlq_topic])

    processed = 0
    print(f"[*] Beginning redrive from {dlq_topic} to {target_topic}...")

    try:
        while processed < max_records:
            msg = consumer.poll(timeout=2.0)
            if msg is None:
                print("[-] No more records found in DLQ topic. Halting.")
                break
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    break
                else:
                    print(f"[!] Consumer error: {msg.error()}")
                    break

            # Strip dead-letter routing headers to avoid retry loops
            clean_headers = []
            if msg.headers():
                clean_headers = [
                    (k, v) for (k, v) in msg.headers() 
                    if not k.startswith("kafka_dlt")
                ]

            # Re-publish message to origin topic
            producer.produce(
                topic=target_topic,
                key=msg.key(),
                value=msg.value(),
                headers=clean_headers
            )
            producer.poll(0)

            # Synchronously commit offset on successful forward
            consumer.commit(message=msg, asynchronous=False)
            processed += 1

            if processed % 100 == 0:
                print(f"[+] Successfully redriven {processed} records.")

    except KeyboardInterrupt:
        print("[!] Replay interrupted by operator.")
    finally:
        producer.flush()
        consumer.close()
        print(f"[✓] DLQ Redrive completed. Total processed: {processed}")

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="Operational DLQ Redrive Engine")
    parser.add_argument("--brokers", required=True, help="Kafka bootstrap broker list")
    parser.add_argument("--dlq", required=True, help="Source DLQ Topic")
    parser.add_argument("--target", required=True, help="Destination Target Topic")
    parser.add_argument("--limit", type=int, default=500, help="Maximum events to replay")
    
    args = parser.parse_args()
    redrive_dlq(args.brokers, args.dlq, args.target, args.limit)
```

---

## 3. Schema Evolution & Zero-Downtime Migration Engine

In a decoupled event mesh, consumers and producers release independently. Schema evolution must guarantee that producers deploying newer schema versions do not crash legacy downstream consumers, and legacy events can be parsed by new consumers.

### 3.1 Compatibility Level Strategy

| Compatibility Mode | Producer Upgrade Path | Consumer Upgrade Path | Schema Invariant Rules |
| :--- | :--- | :--- | :--- |
| **BACKWARD** | Second | First | Consumers using schema $V_x$ can read data written with schema $V_{x-1}$. Fields can only be deleted, or optional fields added. |
| **FORWARD** | First | Second | Consumers using schema $V_{x-1}$ can read data written with schema $V_x$. New fields can be added; existing fields cannot be removed without defaults. |
| **FULL** *(Production Default)* | Any Order | Any Order | Combines BACKWARD and FORWARD. Fields can only be added or deleted if they have defaults defined. |
| **FULL_TRANSITIVE** | Any Order | Any Order | Guarantees FULL compatibility across all historical registered schema versions, not just $V_x$ and $V_{x-1}$. |

### 3.2 Avro Schema Canonical Example

#### Version 1: `OrderPlaced-v1.avsc`
```json
{
  "type": "record",
  "name": "OrderPlacedEvent",
  "namespace": "com.eventengine.events",
  "doc": "Base event for initial checkout",
  "fields": [
    { "name": "orderId", "type": "string" },
    { "name": "customerId", "type": "string" },
    { "name": "totalCents", "type": "long" },
    { "name": "createdAtEpochMs", "type": "long" }
  ]
}
```

#### Version 2: `OrderPlaced-v2.avsc` (Fully Compatible Evolution)
Rules applied:
- Add a new field (`currencyCode`) with a strict default.
- Add an optional nested struct (`taxBreakdown`) using union with `null` default.
- Deprecate a field by assigning a fallback default before future pruning.

```json
{
  "type": "record",
  "name": "OrderPlacedEvent",
  "namespace": "com.eventengine.events",
  "doc": "Fully backwards/forwards compatible evolution adding currency and tax fields",
  "fields": [
    { "name": "orderId", "type": "string" },
    { "name": "customerId", "type": "string" },
    { "name": "totalCents", "type": "long" },
    { "name": "createdAtEpochMs", "type": "long" },
    {
      "name": "currencyCode",
      "type": "string",
      "default": "USD"
    },
    {
      "name": "taxBreakdown",
      "type": [
        "null",
        {
          "type": "record",
          "name": "TaxDetail",
          "fields": [
            { "name": "stateTaxCents", "type": "long", "default": 0 },
            { "name": "federalTaxCents", "type": "long", "default": 0 }
          ]
        }
      ],
      "default": null
    }
  ]
}
```

### 3.3 CI/CD Schema Validation Pipeline (GitHub Actions + Confluent Schema Registry API)

This script validates compatibility during Pull Requests. If an engineer attempts to register a breaking schema change, the CI job fails immediately with HTTP 409 before code merges to `main`.

```bash
#!/usr/bin/env bash
# ci-schema-compatibility-check.sh
# Verifies schema changes against a remote Confluent-compatible Schema Registry.

set -euo pipefail

REGISTRY_URL="http://schema-registry.internal:8081"
SUBJECT="orders-value"
SCHEMA_FILE="./src/main/avro/OrderPlaced-v2.avsc"

echo "[*] Parsing schema definition from: ${SCHEMA_FILE}"
RAW_SCHEMA=$(jq -c . "${SCHEMA_FILE}")
PAYLOAD=$(jq -n --arg s "$RAW_SCHEMA" '{"schema": $s}')

echo "[*] Testing schema compatibility against subject: ${SUBJECT}"
RESPONSE=$(curl -s -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data "${PAYLOAD}" \
  "${REGISTRY_URL}/compatibility/subjects/${SUBJECT}/versions/latest")

IS_COMPATIBLE=$(echo "${RESPONSE}" | jq -r '.is_compatible // empty')

if [ "${IS_COMPATIBLE}" == "true" ]; then
    echo "[✓] SUCCESS: Schema evolution is verified COMPATIBLE."
    exit 0
elif [ "${IS_COMPATIBLE}" == "false" ]; then
    echo "[x] FAILURE: Schema is INCOMPATIBLE with the current version registered under subject ${SUBJECT}."
    echo "${RESPONSE}" | jq .
    exit 1
else
    echo "[x] UNKNOWN ERROR: Schema registry returned unexpected response payload:"
    echo "${RESPONSE}" | jq .
    exit 2
fi
```

---

## 4. Real-Time Stateful Stream Processing (Kafka Streams CQRS)

In Event-Driven CQRS architectures, command components emit transactional state changes, and query services need denormalized views. Kafka Streams state stores materialize read projections in real time with high availability.

### 4.1 Topology Architecture: Order Stream Joined with Customer KTable

This topology joins a fast-moving stream of `OrderEvents` to a slowly-changing `KTable` of `CustomerProfiles`, materializing a localized, low-latency RocksDB query store.

```
Orders Stream:   ---(O1: C1, $50)--------------------(O2: C2, $120)-------->
                         \                                 \
                          \  [Inner Join: customerId]       \  [Inner Join: customerId]
                           \                                 \
Customer KTable: ===[C1: "Gold", C2: "Platinum"]===========================>
                                  \                                   \
Materialized View:           (O1, Gold, $50)                  (O2, Platinum, $120)
                                  │                                   │
                                  ▼                                   ▼
                           [ RocksDB Store ]                   [ RocksDB Store ]
```

### 4.2 Complete Java Kafka Streams Topology

```java
package com.eventengine.streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.Stores;

import java.time.Duration;
import java.util.Properties;

public class OrderEnrichmentTopology {

    public static final String ORDERS_TOPIC = "orders-stream";
    public static final String CUSTOMERS_TOPIC = "customers-table";
    public static final String ENRICHED_ORDERS_TOPIC = "enriched-orders";
    public static final String ORDER_STORE_NAME = "materialized-enriched-orders";

    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();

        // 1. Consume Customer Updates as a KTable
        KTable<String, String> customerTable = builder.table(
                CUSTOMERS_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()),
                Materialized.as("customer-state-store")
        );

        // 2. Consume Orders as a Stream
        KStream<String, String> orderStream = builder.stream(
                ORDERS_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // 3. Re-key orders by customerId to satisfy co-partitioning invariants
        // Assume order value is JSON formatted: {"orderId":"O1","customerId":"C1","amount":50.0}
        KStream<String, String> rekeyedOrders = orderStream.selectKey((key, value) -> {
            return extractCustomerIdFromJson(value);
        });

        // 4. Perform Stateful Join with the KTable
        ValueJoiner<String, String, String> enricher = (orderJson, customerJson) -> {
            return String.format("{\"order\": %s, \"customer\": %s}", orderJson, customerJson);
        };

        Joined<String, String, String> joinedParams = Joined.with(
                Serdes.String(),
                Serdes.String(),
                Serdes.String()
        );

        KStream<String, String> enrichedStream = rekeyedOrders.join(
                customerTable,
                enricher,
                joinedParams
        );

        // 5. Materialize to a custom RocksDB state store
        KeyValueBytesStoreSupplier storeSupplier = Stores.persistentKeyValueStore(ORDER_STORE_NAME);
        
        enrichedStream.to(
                ENRICHED_ORDERS_TOPIC,
                Produced.with(Serdes.String(), Serdes.String())
        );

        // Materialize internally for Interactive Queries
        enrichedStream.toTable(
                Named.as("enriched-orders-table"),
                Materialized.<String, String>as(storeSupplier)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.String())
        );

        return builder.build();
    }

    private static String extractCustomerIdFromJson(String json) {
        // Production implementation: use Jackson / DSL-json parser
        int idx = json.indexOf("\"customerId\":\"");
        if (idx == -1) return "UNKNOWN";
        int start = idx + 14;
        int end = json.indexOf("\"", start);
        return json.substring(start, end);
    }
}
```

### 4.3 High-Throughput Streams Engine Application Driver

```java
package com.eventengine.streams;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class StreamsApplication {

    public static void main(String[] args) {
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-enrichment-cqrs-pipeline");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka-broker-1:9092,kafka-broker-2:9092");
        config.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        config.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, Runtime.getRuntime().availableProcessors());
        config.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        
        // Custom RocksDB configuration hooks for high-throughput I/O
        config.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, CustomRocksDBConfig.class.getName());

        Topology topology = OrderEnrichmentTopology.buildTopology();
        final KafkaStreams streams = new KafkaStreams(topology, config);

        final CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            latch.countDown();
        }));

        try {
            streams.start();
            latch.await();
        } catch (Throwable e) {
            System.exit(1);
        }
        System.exit(0);
    }
}
```

### 4.4 Off-Heap RocksDB Native Memory Tuning

The default RocksDB instance allocates memory without respecting container bounds. Under heavy stateful joining workloads, this triggers Linux Out-Of-Memory (OOM) Killer crashes. 

The custom setter below tunes off-heap memory allocations by setting explicit bounds on block sizes, cache sizing, and write buffers:

```java
package com.eventengine.streams;

import org.apache.kafka.streams.state.RocksDBConfigSetter;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.CompactionStyle;
import org.rocksdb.CompressionType;
import org.rocksdb.Options;

import java.util.Map;

public class CustomRocksDBConfig implements RocksDBConfigSetter {

    @Override
    public void setConfig(String storeName, Options options, Map<String, Object> configs) {
        // Enforce hard memory limits per individual RocksDB state instance
        org.rocksdb.BlockBasedTableConfig tableConfig = new org.rocksdb.BlockBasedTableConfig();
        
        // 32MB Shared Block Cache (Read Cache)
        tableConfig.setBlockCache(new org.rocksdb.LRUCache(32 * 1024 * 1024L));
        // 4KB Block Size for small point-lookups
        tableConfig.setBlockSize(4 * 1024L);
        // Optimize Bloom filter to minimize disk hits on missing keys
        tableConfig.setFilterPolicy(new org.rocksdb.BloomFilter(10, false));
        tableConfig.setCacheIndexAndFilterBlocks

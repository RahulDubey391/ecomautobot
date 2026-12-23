# Module 1: Pinot Cluster Architecture & Real-Time Ingestion Foundations

## 1. Component Architecture & Physical Topology

Apache Pinot is a distributed, columnar real-time OLAP datastore designed to execute low-latency (sub-100ms), high-throughput (100,000+ QPS) analytical queries directly against streaming event data and historical batch records. Pinot separates computing and metadata state by leveraging Apache Helix layered over Apache ZooKeeper.

```
                                  +-------------------+
                                  |    Client / BI    |
                                  +---------+---------+
                                            |
                                      HTTPS / PQL/SQL
                                            v
                                  +-------------------+
                                  |   Pinot Broker    |
                                  |  (Scatter-Gather) |
                                  +---+-----------+---+
                                      |           |
            +-------------------------+           +-------------------------+
            | Federated Routing                                             | Federated Routing
            v                                                               v
+-----------------------+                                       +-----------------------+
|  Pinot Server (RT)    |                                       | Pinot Server (Offline)|
|  - Consuming Segments |                                       | - Immutable Segments  |
|  - Committed Segments |                                       | - Segment Pruning     |
|  - Local SSD Storage  |                                       | - Local SSD Storage   |
+-----------^-----------+                                       +-----------^-----------+
            |                                                               |
    Direct Stream Read                                            Direct Pull from Deep Store
            |                                                               |
+-----------+-----------+       +-------------------+       +---------------+---------------+
|     Apache Kafka      |       |  Pinot Controller |       |    Cloud Object Store (S3)    |
| (Low-Level Partitions)|       | (Helix Controller)|       |   (Long-Term Immutable Deep   |
+-----------------------+       +---------+---------+       |            Store)             |
                                          |                 +---------------+---------------+
                                          v                                 ^
                                +-------------------+                       |
                                |  Apache ZooKeeper |                       |
                                | (State & Metadata)|                       |
                                +-------------------+                       |
                                          ^                                 |
                                          |                                 |
                                +---------+---------+                       |
                                |   Pinot Minion    |                       |
                                | (Compaction/Merge)+-----------------------+
                                +-------------------+
```

### Component Roles & Responsibilities

1. **Pinot Controller**:
   * Runs the Apache Helix Controller and embedded ZooKeeper client.
   * Manages cluster state, cluster expansion, partition balance, and schema/table life cycles.
   * Coordinates the **Real-Time Segment Completion Protocol** when a consuming segment reaches threshold limits (row count, duration, size).
   * Operates as an Active-Standby model using ZooKeeper leader election. Multiple Controllers can be deployed for High Availability (HA); only the Helix leader drives cluster state mutations.

2. **Pinot Broker**:
   * Accepts incoming SQL queries from applications via HTTP/JDBC.
   * Collects table metadata and instance states from ZooKeeper via Helix watchers.
   * Computes query execution plans: performs partition pruning, identifies segment locations across Pinot Servers, executes the scatter-gather operation, merges partial column results from servers, and returns tabular formats to the caller.
   * Operates completely stateless. Can be scaled horizontally behind a Layer 4 or Layer 7 Load Balancer.

3. **Pinot Server**:
   * **Real-Time Servers**: Ingest live streaming feeds from message buses (Apache Kafka, Apache Pulsar). Hold *Consuming Segments* in volatile RAM (`RealtimeSegmentDataManager`), periodically commit them to disk as *Committed Segments* (immutable columnar format with dictionary encoding and forward/inverted indexes), and notify the Controller.
   * **Offline Servers**: Host immutable, batch-processed segments typically loaded through MapReduce, Spark, or the Minion ingestion/compaction engine.
   * Execute low-level vector scanning, dictionary scanning, projection, and aggregation over segment data files stored on local NVMe storage.

4. **Pinot Minion**:
   * Optional, horizontally scalable background worker nodes for asynchronous operational maintenance.
   * Executes tasks dispatched by the Controller: `MergeRollupTask` (merging many small segments into larger daily blocks), `RealtimeToOfflineSegmentsTask` (moving real-time windows to batch tiers), and `PurgeTask` (GDPR/compliance record elimination).

5. **Apache ZooKeeper**:
   * Source of truth for cluster configuration, instance registries, table definitions, schemas, physical segment allocations, and distributed locks.
   * Direct dependency of Apache Helix; cluster metadata lives under the cluster-specific znode root (e.g., `/PinotCluster`).

---

### Hardware, Resource, and JVM Sizing Matrix

Production deployment baseline designed to handle 50,000 ingest events/sec per real-time partition, 25,000 aggregate query QPS, and 50ms p95 latency.

| Component | Target Instances | CPU Allocation | Memory (RAM) | Storage Specification | JVM Garbage Collection Profile |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Controller** | 3 (HA Active/Standby) | 8 vCPU | 32 GB | 250 GB Local NVMe | `-Xms16g -Xmx16g -XX:+UseG1GC -XX:MaxGCPauseMillis=20` |
| **Broker** | 6+ (Load Balanced) | 16 vCPU | 64 GB | 100 GB Local NVMe (Logs/Temp) | `-Xms32g -Xmx32g -XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=45` |
| **Server (Real-Time)**| 12+ (Tenant-isolated)| 32 vCPU | 128 GB to 256 GB | 2 TB to 4 TB PCIe Gen4 NVMe | `-Xms64g -Xmx64g -XX:MaxDirectMemorySize=64g -XX:+UseG1GC` |
| **Server (Offline)**  | 8+ (Tenant-isolated) | 32 vCPU | 128 GB | 4 TB to 8 TB PCIe Gen4 NVMe | `-Xms64g -Xmx64g -XX:MaxDirectMemorySize=64g -XX:+UseG1GC` |
| **Minion** | 4+ (Task Dependent)  | 16 vCPU | 32 GB | 1 TB Local Scratch SSD | `-Xms16g -Xmx16g -XX:+UseG1GC` |
| **ZooKeeper** | 3 or 5 (Ensemble) | 4 vCPU | 16 GB | 500 GB Dedicated Low-Latency SSD | `-Xms8g -Xmx8g -XX:+UseG1GC` |

---

## 2. ZooKeeper & Apache Helix Coordination Mechanics

Pinot decouples the direct management of routing from its processing code by embedding **Apache Helix**. Helix models the cluster as a state machine where nodes are participants, resources are tables, and partitions map to segments.

```
Helix State Transitions:

Consuming Segment (Low-Level Consumer):
[OFFLINE]  ---> (Helix instructs Server) ---> [CONSUMING]
                                                    |
                                      (Commit Threshold Met)
                                                    v
[ONLINE]   <--- (Controller validates)  <--- [COMMITTING]

Offline Segment:
[OFFLINE]  ---> (Segment Downloaded/MMap) ---> [ONLINE]
```

### Helix State Models

1. **`SegmentOnlineOfflineStateModel`**:
   * Used predominantly for Offline tables and committed segments of Real-Time tables.
   * **OFFLINE $\to$ ONLINE**: Triggered when a segment is assigned to a Server. The Server downloads the segment archive from Deep Store (e.g., S3), unpacks it onto local disk, memory-maps (`mmap`) the columnar index files into process memory, and flags the partition as `ONLINE`.
   * **ONLINE $\to$ OFFLINE**: Drops segment pointers from memory maps, closes file handles, and releases local storage blocks.
   * **DROPPED**: Completely purges physical index files from the server's local directory.

2. **`ConsumingStateModel`**:
   * Specialization designed for Low-Level Consumer (LLC) real-time streaming segments.
   * **OFFLINE $\to$ CONSUMING**: Server constructs an in-memory mutable index structure (`MutableSegmentImpl`), initiates a socket connection directly to the assigned Kafka partition, creates a consumer tracking specific starting offsets, and begins writing incoming event payloads to a dynamic volatile forward index.
   * **CONSUMING $\to$ ONLINE**: When ingestion thresholds hit limits, the server builds columnar indexes, writes the segment to disk, commits offsets, uploads the final immutable segment archive to the Controller/Deep Store, and shifts internal tracking to memory-mapped read paths.

### ZooKeeper Znode Topology

Under the base cluster path (`/pinot-cluster`), the following tree layout governs state synchronization:

```
/pinot-cluster
  ├── CONFIGS
  │   ├── CLUSTER
  │   ├── TABLE
  │   │   ├── orders_REALTIME
  │   │   └── orders_OFFLINE
  │   └── INSTANCE
  ├── INSTANCES
  │   ├── Server_10.0.1.20_8098
  │   │   ├── CURRENTSTATES
  │   │   ├── ERRORS
  │   │   ├── MESSAGES
  │   │   └── STATUS
  │   └── Broker_10.0.1.10_8099
  ├── PROPERTYSTORE
  │   ├── SCHEMAS
  │   │   └── orders
  │   └── SEGMENTS
  │       ├── orders_REALTIME
  │       │   ├── orders__0__0__20260330T1000Z
  │       │   └── orders__1__0__20260330T1000Z
  │       └── orders_OFFLINE
  └── CONTROLLER
      └── LEADER
```

### Failure Modes & Fault Recovery Sequences

#### Real-Time Server Failure During Consumption
* **Detection**: Pinot Server terminates or its ZooKeeper ephemeral session expires (`tickTime=2000`, `syncLimit=5`, default timeout 10,000ms).
* **Isolation**: Helix Controller detects znode deletion under `/pinot-cluster/INSTANCES/Server_X_8098/STATUS`.
* **State Redistribution**: Helix identifies the lost consuming segments that were assigned to the failed server. If replication factor $R > 1$, sibling replicas continue consumption unobstructed. The Broker updates its routing table by pruning the failed server instance, routing in-flight queries exclusively to the operational replica.
* **Auto-healing**: If the down server does not recover within the evacuation timeout window, Helix re-assigns the unassigned replica partition to a healthy server within the same real-time tenant pool. The new server identifies the last committed offset from ZooKeeper property stores and resumes consumer streaming from that offset.

#### Split-Brain Prevention
Pinot avoids partition desynchronization by strictly isolating cluster coordination to Apache Helix:
* Only the active Helix Leader (tracked at `/pinot-cluster/CONTROLLER/LEADER`) processes segment completion.
* If a Controller loses ZooKeeper connectivity, its ephemeral node vanishes. It abdicates write privileges immediately, closing administrative HTTP ports to segment commit requests.
* A standby Pinot Controller claims `/pinot-cluster/CONTROLLER/LEADER` via an atomic ZooKeeper transaction, scans the property store, and assumes processing of the Segment Completion Protocol without data loss.

---

## 3. Real-Time vs. Offline Hybrid Table Topologies

To balance continuous real-time data consumption with cost-effective historical retention, Pinot leverages **Hybrid Tables**. A logical table (e.g., `orders`) is split internally into two distinct physical entities: `orders_REALTIME` and `orders_OFFLINE`.

```
Logical Query: SELECT SUM(order_total) FROM orders WHERE timestamp > (NOW - 30 DAYS)
                                       |
                                       v
                              Pinot Query Broker
                                       |
                 +---------------------+---------------------+
                 | Time Boundary Service Calculation        |
                 v                                           v
    Query: timestamp > TimeBoundary            Query: timestamp <= TimeBoundary
                 |                                           |
                 v                                           v
         orders_REALTIME                             orders_OFFLINE
     [Active Kafka Ingest]                       [Immutable S3 Segments]
```

### Broker Time Boundary Service Mechanics

When a client queries the logical table `orders`, the Pinot Broker executes dynamic query split routing using the internal `TimeBoundaryService`:
1. The Broker reads metadata to determine the offline segment with the latest timestamp: the **Time Boundary** (e.g., `T_boundary = 2026-03-30 08:00:00.000`).
2. The Broker clones the query and alters predicates under the hood:
   * **Real-time Query Fragment**: `SELECT SUM(order_total) FROM orders_REALTIME WHERE timestamp > '2026-03-30 08:00:00.000'`
   * **Offline Query Fragment**: `SELECT SUM(order_total) FROM orders_OFFLINE WHERE timestamp <= '2026-03-30 08:00:00.000'`
3. The fragments dispatch concurrently to their respective server sets.
4. The Broker aggregates the partial sums and returns a single, unified, deduplicated dataset to the client. This pipeline guarantees zero double-counting across the boundary without requiring expensive distributed locking.

### Storage Architecture & Tiering

Pinot enforces a tiered storage paradigm:
* **Real-Time Tier (Local Storage)**: Current segments (0 to 7 days) reside directly on local Server NVMe drives to sustain sub-second aggregations.
* **Cold/Deep Storage Tier**: Segments older than 7 days can be moved to cheaper storage classes (e.g., local multi-terabyte HDD pools or direct-access Cloud Storage like Amazon S3 or Google Cloud Storage) by updating the `tierConfigs` array within the offline table configuration.

```
Real-Time Stream -> Local NVMe (Real-Time Server)
                          |
                   (Rollup/Merge via Minion)
                          v
                    Deep Store (S3 Archive)
                          |
             (Tiering Rule: Age > 90 Days)
                          v
            Offline Cold Servers (Low-Cost Disk)
```

---

## 4. End-to-End Real-Time Ingestion from Apache Kafka

Pinot uses a **Low-Level Consumer (LLC)** design. Each partition of an Apache Kafka topic maps directly to a discrete consuming segment assigned to a specific Pinot Real-Time Server replica. High-Level Consumer (HLC) is fully deprecated because it prevents fine-grained partition offset control, causes non-deterministic segment sizing, and cannot prevent duplicate data on server crashes.

### Segment Completion Protocol Sequence

When a segment hits threshold limits defined by `realtime.segment.flush.threshold.rows` or `realtime.segment.flush.threshold.time`:
1. **Hold & Freeze**: The Server stops pulling from the Kafka partition. It freezes the volatile memory buffer.
2. **Commit Request**: The Server sends a `segmentCommitStart` HTTP request to the Lead Controller, passing its current consumed Kafka offset.
3. **Leader Selection**: If replicas have divergent offsets, the Controller picks the replica with the highest offset that can build the segment, promoting it to the *committer*.
4. **Build & Upload**: The committer packages the immutable columnar segment file, writes it locally, and uploads it via an HTTP POST multipart payload to the Controller.
5. **Deep Store Commit**: The Controller transfers the segment to permanent storage (S3/GCS) and registers segment state as `ONLINE` inside ZooKeeper.
6. **Peer Sync**: Secondary replicas pull the identical finished segment from the Controller/Deep Store or build their own version to match the exact byte offset, shifting local states to `ONLINE`.

```
Server 1 (Replica A)            Pinot Controller (Helix)          Server 2 (Replica B)
       |                                   |                                |
       |-- 1. segmentCommit(Offset 5000) ->|                                |
       |                                   |<- 1. segmentCommit(Offset 5000)|
       |<-- 2. Winner: You are committer --|                                |
       |                                   |-- 2. Wait for committer ------>|
       |-- 3. POST /upload Segment Archive>|                                |
       |    (Controller saves to S3)       |                                |
       |<-- 4. Commit Success -------------|                                |
       |                                   |-- 4. Download and catch up --->|
```

### Production Data Pipeline Setup

The following sections define a complete, end-to-end configuration for an ecommerce event stream, ready for immediate cluster deployment.

#### Step 1: Kafka Cluster Setup & Seed Generation

Execute the following shell commands against your Kafka deployment to provision the `order-events` topic:

```bash
# Create dedicated high-throughput topic with 4 partitions and 3-way replication
kafka-topics.sh --bootstrap-server kafka:9092 \
  --create \
  --topic order-events \
  --partitions 4 \
  --replication-factor 3 \
  --config retention.ms=604800000 \
  --config segment.bytes=1073741824

# Verify topic partition distribution
kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic order-events
```

#### Step 2: Pinot Schema Configuration

Save this content locally as `orders_schema.json`. It maps data types, handles JSON payload storage, explicitly designates ingest timestamps, and uses standard epoch-millisecond configurations.

```json
{
  "schemaName": "orders",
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
      "name": "payment_status",
      "dataType": "STRING"
    },
    {
      "name": "payment_method",
      "dataType": "STRING"
    },
    {
      "name": "merchant_id",
      "dataType": "STRING"
    },
    {
      "name": "device_fingerprint",
      "dataType": "STRING"
    },
    {
      "name": "client_metadata_json",
      "dataType": "JSON"
    }
  ],
  "metricFieldSpecs": [
    {
      "name": "order_amount",
      "dataType": "DOUBLE"
    },
    {
      "name": "tax_amount",
      "dataType": "DOUBLE"
    },
    {
      "name": "discount_amount",
      "dataType": "DOUBLE"
    },
    {
      "name": "item_count",
      "dataType": "INT"
    }
  ],
  "dateTimeFieldSpecs": [
    {
      "name": "order_timestamp",
      "dataType": "TIMESTAMP",
      "format": "1:MILLISECONDS:EPOCH",
      "granularity": "1:MILLISECONDS"
    }
  ]
}
```

#### Step 3: Pinot Real-Time Table Configuration

Save this file locally as `orders_realtime_table_config.json`. It connects directly to Kafka, provisions inverted, Bloom filter, and Range indexes, and establishes precise segment flush thresholds.

```json
{
  "tableName": "orders",
  "tableType": "REALTIME",
  "segmentsConfig": {
    "timeColumnName": "order_timestamp",
    "timeType": "MILLISECONDS",
    "retentionTimeUnit": "DAYS",
    "retentionTimeValue": "30",
    "segmentPushType": "APPEND",
    "segmentAssignmentStrategy": "BalanceNumSegmentAssignmentStrategy",
    "schemaName": "orders",
    "replication": "2",
    "replicasPerPartition": "2"
  },
  "tenants": {
    "broker": "DefaultTenant",
    "server": "DefaultTenant"
  },
  "tableIndexConfig": {
    "loadMode": "MMAP",
    "invertedIndexColumns": [
      "customer_id",
      "merchant_id",
      "payment_status",
      "payment_method"
    ],
    "bloomFilterColumns": [
      "order_id"
    ],
    "rangeIndexColumns": [
      "order_amount",
      "order_timestamp"
    ],
    "jsonIndexColumns": [
      "client_metadata_json"
    ],
    "noDictionaryColumns": [
      "tax_amount",
      "discount_amount"
    ],
    "nullHandlingEnabled": false,
    "streamConfigs": {
      "streamType": "kafka",
      "stream.kafka.topic.name": "order-events",
      "stream.kafka.broker.list": "kafka:9092",
      "stream.kafka.consumer.type": "lowLevel",
      "stream.kafka.consumer.prop.auto.offset.reset": "smallest",
      "stream.kafka.consumer.factory.class.name": "org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory",
      "stream.kafka.decoder.class.name": "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder",
      "realtime.segment.flush.threshold.rows": "500000",
      "realtime.segment.flush.threshold.time": "6h",
      "realtime.segment.flush.threshold.segment.size": "500M"
    }
  },
  "metadata": {
    "customConfigs": {}
  }
}
```

---

## 5. Production Deployment Playbook & Verification Runbook

### Infrastructure Orchestration (Docker Compose Deployment)

Deploy this standard stack (`docker-compose.yml`) containing Zookeeper, Kafka, Pinot Controller, Broker, and Server components with production-like internal network endpoints.

```yaml
version: '3.8'

services:
  zookeeper:
    image: zookeeper:3.9.1
    container_name: pinot-zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOO_MY_ID: 1
      ZOO_PORT: 2181
      ZOO_SERVERS: server.1=zookeeper:2888:3888;2181

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: pinot-kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1

  pinot-controller:
    image: apachepinot/pinot:1.1.0
    container_name: pinot-controller
    command: "StartController -config /opt/pinot/conf/controller.conf"
    restart: unless-stopped
    ports:
      - "9000:9000"
    environment:
      JAVA_OPTS: "-Dplugins.dir=/opt/pinot/plugins -Xms2g -Xmx2g -XX:+UseG1GC"
    entrypoint:
      - bash
      - -c
      - |
        mkdir -p /opt/pinot/conf /tmp/pinot-controller-data
        cat <<EOF > /opt/pinot/conf/controller.conf
        controller.helix.cluster.name=PinotCluster
        controller.port=9000
        controller.data.dir=/tmp/pinot-controller-data
        controller.zk.str=zookeeper:2181
        EOF
        /opt/pinot/bin/pinot-admin.sh StartController -configFileName /opt/pinot/conf/controller.conf
    depends_on:
      - zookeeper

  pinot-broker:
    image: apachepinot/pinot:1.1.0
    container_name: pinot-broker
    restart: unless-stopped
    ports:
      - "8099:8099"
    environment:
      JAVA_OPTS: "-Dplugins.dir=/opt/pinot/plugins -Xms2g -Xmx2g -XX:+UseG1GC"
    entrypoint:
      - bash
      - -c
      - |
        mkdir -p /opt/pinot/conf
        cat <<EOF > /opt/pinot/conf/broker.conf
        pinot.broker.helix.cluster.name=PinotCluster
        pinot.broker.routing.table.builder.factory.default=random
        EOF
        /opt/pinot/bin/pinot-admin.sh StartBroker -zkAddress zookeeper:2181 -configFileName /opt/pinot/conf/broker.conf
    depends_on:
      - pinot-controller

  pinot-server:
    image: apachepinot/pinot:1.1.0
    container_name: pinot-server
    restart: unless-stopped
    ports:
      - "8098:8098"
    environment:
      JAVA_OPTS: "-Dplugins.dir=/opt/pinot/plugins -Xms4g -Xmx4g -XX:MaxDirectMemorySize=4g -XX:+UseG1GC"
    entrypoint:
      - bash
      - -c
      - |
        mkdir -p /opt/pinot/conf /tmp/pinot-server-data /tmp/pinot-server-segment
        cat <<EOF > /opt/pinot/conf/server.conf
        pinot.server.instance.dataDir=/tmp/pinot-server-data
        pinot.server.instance.segmentTarDir=/tmp/pinot-server-segment
        EOF
        /opt/pinot/bin/pinot-admin.sh StartServer -zkAddress zookeeper:2181 -configFileName /opt/pinot/conf/server.conf
    depends_on:
      - pinot-broker
```

### Execution Runbook

Save all steps in a pipeline script or run them manually in your shell.

#### Phase 1: Initialize System Infrastructure
```bash
# Launch the Pinot cluster, ZooKeeper, and Kafka brokers
docker compose -f docker-compose.yml up -d

# Block until the Controller REST API returns HTTP status 200
until curl -s -f -o /dev/null "http://localhost:9000/health"; do
  echo "Awaiting Pinot Controller initialization..."
  sleep 3
done
echo "Pinot Controller is online."
```

#### Phase 2: Create Kafka Topics and Apply Schemas
```bash
# Provision the streaming topic
docker exec -i pinot-kafka kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic order-events \
  --partitions 4 \
  --replication-factor 1

# Register the Pinot Schema
curl -X POST "http://localhost:9000/schemas" \
  -H "Content-Type: application/json" \
  -d @orders_schema.json

# Register the Real-Time Table definition
curl -X POST "http://localhost:9000/tables" \
  -H "Content-Type: application/json" \
  -d @orders_realtime_table_config.json
```

#### Phase 3: Push Ingestion Workload
Run a background stream directly into Kafka to confirm real-time ingestion mechanics:

```bash
docker exec -i pinot-kafka kafka-console-producer.sh \
  --bootstrap-server kafka:9092 \
  --topic order-events << 'EOF'
{"order_id":"ord-001","customer_id":"cust-101","payment_status":"AUTHORIZED","payment_method":"CREDIT_CARD","merchant_id":"merch-500","device_fingerprint":"a8f11c7","client_metadata_json":"{\"ip\":\"192.168.1.1\",\"os\":\"iOS\"}","order_amount":149.99,"tax_amount":12.00,"discount_amount":0.0,"item_count":2,"order_timestamp":1774864800000}
{"order_id":"ord-002","customer_id":"cust-102","payment_status":"SETTLED","payment_method":"PAYPAL","merchant_id":"merch-501","device_fingerprint":"b9e22d8","client_metadata_json":"{\"ip\":\"10.0.0.12\",\"os\":\"Android\"}","order_amount":45.50,"tax_amount":3.64,"discount_amount":5.0,"item_count":1,"order_timestamp":1774864805000}
{"order_id":"ord-003","customer_id":"cust-103","payment_status":"DECLINED","payment_method":"DEBIT_CARD","merchant_id":"merch-500","device_fingerprint":"c0d33e9","client_metadata_json":"{\"ip\":\"172.16.0.45\",\"os\":\"macOS\"}","order_amount":1250.00,"tax_amount":100.00,"discount_amount":50.0,"item_count":5,"order_timestamp":1774864810000}
EOF
```

#### Phase 4: Query Execution & Health Validation
```bash
# Confirm segment assignment and consumption state across the partitions
curl -s "http://localhost:9000/tables/orders/idealstate" | grep -B 2 -A 5 "CONSUMING"

# Query the real-time broker endpoint using ANSI SQL
curl -s -X POST "http://localhost:8099/query/sql" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT payment_status, COUNT(*) as

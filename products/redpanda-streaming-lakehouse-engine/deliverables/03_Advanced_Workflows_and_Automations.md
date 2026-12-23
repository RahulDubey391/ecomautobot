# Module 3: End-to-End Streaming ETL, Iceberg Sinks & Disaster Recovery

## 1. Multi-Node Cluster & Tiered Storage Architecture

This configuration provides a complete three-node Redpanda cluster with Tiered Storage offloading to an S3-compatible object store (MinIO), coupled with Redpanda Console and Prometheus telemetry.

Save this configuration as `docker-compose.yml`:

```yaml
version: "3.8"

networks:
  redpanda-lakehouse-net:
    driver: bridge
    ipam:
      driver: default
      config:
        - subnet: 172.28.0.0/16

volumes:
  redpanda-0-data:
  redpanda-1-data:
  redpanda-2-data:
  minio-data:

services:
  minio:
    image: minio/minio:RELEASE.2024-03-30T09-41-56Z
    container_name: minio-lakehouse-backend
    network_mode: default
    networks:
      redpanda-lakehouse-net:
        ipv4_address: 172.28.0.10
    environment:
      MINIO_ROOT_USER: redpanda_storage_admin
      MINIO_ROOT_PASSWORD: ProductionLakehouseSecretKey2024!
    volumes:
      - minio-data:/data
    command: server /data --console-address ":9001"
    ports:
      - "9000:9000"
      - "9001:9001"
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]
      interval: 3s
      timeout: 2s
      retries: 5

  minio-provision:
    image: minio/mc:RELEASE.2024-03-30T15-29-52Z
    container_name: minio-bucket-init
    depends_on:
      minio:
        condition: service_healthy
    networks:
      redpanda-lakehouse-net:
        ipv4_address: 172.28.0.11
    entrypoint: >
      /bin/sh -c "
      /usr/bin/mc alias set local http://172.28.0.10:9000 redpanda_storage_admin ProductionLakehouseSecretKey2024!;
      /usr/bin/mc mb --ignore-existing local/lakehouse-cold-tier;
      /usr/bin/mc mb --ignore-existing local/iceberg-warehouse;
      exit 0;
      "

  redpanda-0:
    image: docker.redpanda.com/redpandadata/redpanda:v23.3.14
    container_name: redpanda-0
    networks:
      redpanda-lakehouse-net:
        ipv4_address: 172.28.0.20
    volumes:
      - redpanda-0-data:/var/lib/redpanda/data
    ports:
      - "18081:8081"
      - "18082:8082"
      - "19092:19092"
      - "19644:9644"
    command:
      - redpanda
      - start
      - --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:19092
      - --advertise-kafka-addr internal://172.28.0.20:9092,external://localhost:19092
      - --pandaproxy-addr internal://0.0.0.0:8082,external://0.0.0.0:18082
      - --advertise-pandaproxy-addr internal://172.28.0.20:8082,external://localhost:18082
      - --schema-registry-addr internal://0.0.0.0:8081,external://0.0.0.0:18081
      - --rpc-addr 172.28.0.20:33145
      - --advertise-rpc-addr 172.28.0.20:33145
      - --node-id 0
      - --smp 1
      - --memory 1024M
      - --reserve-memory 0M
      - --check=false
      - --set redpanda.auto_create_topics_enabled=false
      - --set redpanda.cloud_storage_enabled=true
      - --set redpanda.cloud_storage_api_endpoint=172.28.0.10
      - --set redpanda.cloud_storage_api_endpoint_port=9000
      - --set redpanda.cloud_storage_access_key=redpanda_storage_admin
      - --set redpanda.cloud_storage_secret_key=ProductionLakehouseSecretKey2024!
      - --set redpanda.cloud_storage_bucket=lakehouse-cold-tier
      - --set redpanda.cloud_storage_disable_tls=true
      - --set redpanda.cloud_storage_region=us-east-1
      - --set redpanda.cloud_storage_segment_max_upload_interval_sec=5
      - --set redpanda.cloud_storage_manifest_max_upload_interval_sec=5
    depends_on:
      minio-provision:
        condition: service_completed_successfully

  redpanda-1:
    image: docker.redpanda.com/redpandadata/redpanda:v23.3.14
    container_name: redpanda-1
    networks:
      redpanda-lakehouse-net:
        ipv4_address: 172.28.0.21
    volumes:
      - redpanda-1-data:/var/lib/redpanda/data
    ports:
      - "28081:8081"
      - "28082:8082"
      - "29092:19092"
      - "29644:9644"
    command:
      - redpanda
      - start
      - --seeds 172.28.0.20:33145
      - --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:29092
      - --advertise-kafka-addr internal://172.28.0.21:9092,external://localhost:29092
      - --pandaproxy-addr internal://0.0.0.0:8082,external://0.0.0.0:28082
      - --advertise-pandaproxy-addr internal://172.28.0.21:8082,external://localhost:28082
      - --schema-registry-addr internal://0.0.0.0:8081,external://0.0.0.0:28081
      - --rpc-addr 172.28.0.21:33145
      - --advertise-rpc-addr 172.28.0.21:33145
      - --node-id 1
      - --smp 1
      - --memory 1024M
      - --reserve-memory 0M
      - --check=false
      - --set redpanda.auto_create_topics_enabled=false
      - --set redpanda.cloud_storage_enabled=true
      - --set redpanda.cloud_storage_api_endpoint=172.28.0.10
      - --set redpanda.cloud_storage_api_endpoint_port=9000
      - --set redpanda.cloud_storage_access_key=redpanda_storage_admin
      - --set redpanda.cloud_storage_secret_key=ProductionLakehouseSecretKey2024!
      - --set redpanda.cloud_storage_bucket=lakehouse-cold-tier
      - --set redpanda.cloud_storage_disable_tls=true
      - --set redpanda.cloud_storage_region=us-east-1
      - --set redpanda.cloud_storage_segment_max_upload_interval_sec=5
      - --set redpanda.cloud_storage_manifest_max_upload_interval_sec=5
    depends_on:
      minio-provision:
        condition: service_completed_successfully

  redpanda-2:
    image: docker.redpanda.com/redpandadata/redpanda:v23.3.14
    container_name: redpanda-2
    networks:
      redpanda-lakehouse-net:
        ipv4_address: 172.28.0.22
    volumes:
      - redpanda-2-data:/var/lib/redpanda/data
    ports:
      - "38081:8081"
      - "38082:8082"
      - "39092:19092"
      - "39644:9644"
    command:
      - redpanda
      - start
      - --seeds 172.28.0.20:33145
      - --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:39092
      - --advertise-kafka-addr internal://172.28.0.22:9092,external://localhost:39092
      - --pandaproxy-addr internal://0.0.0.0:8082,external://0.0.0.0:38082
      - --advertise-pandaproxy-addr internal://172.28.0.22:8082,external://localhost:38082
      - --schema-registry-addr internal://0.0.0.0:8081,external://0.0.0.0:38081
      - --rpc-addr 172.28.0.22:33145
      - --advertise-rpc-addr 172.28.0.22:33145
      - --node-id 2
      - --smp 1
      - --memory 1024M
      - --reserve-memory 0M
      - --check=false
      - --set redpanda.auto_create_topics_enabled=false
      - --set redpanda.cloud_storage_enabled=true
      - --set redpanda.cloud_storage_api_endpoint=172.28.0.10
      - --set redpanda.cloud_storage_api_endpoint_port=9000
      - --set redpanda.cloud_storage_access_key=redpanda_storage_admin
      - --set redpanda.cloud_storage_secret_key=ProductionLakehouseSecretKey2024!
      - --set redpanda.cloud_storage_bucket=lakehouse-cold-tier
      - --set redpanda.cloud_storage_disable_tls=true
      - --set redpanda.cloud_storage_region=us-east-1
      - --set redpanda.cloud_storage_segment_max_upload_interval_sec=5
      - --set redpanda.cloud_storage_manifest_max_upload_interval_sec=5
    depends_on:
      minio-provision:
        condition: service_completed_successfully

  redpanda-console:
    image: docker.redpanda.com/redpandadata/console:v2.5.2
    container_name: redpanda-console
    networks:
      redpanda-lakehouse-net:
        ipv4_address: 172.28.0.30
    ports:
      - "8080:8080"
    environment:
      KAFKA_BROKERS: "172.28.0.20:9092,172.28.0.21:9092,172.28.0.22:9092"
      KAFKA_SCHEMAREGISTRY_ENABLED: "true"
      KAFKA_SCHEMAREGISTRY_URLS: "http://172.28.0.20:8081"
      REDPANDA_ADMINAPI_ENABLED: "true"
      REDPANDA_ADMINAPI_URLS: "http://172.28.0.20:9644"
    depends_on:
      - redpanda-0
      - redpanda-1
      - redpanda-2
```

Bring up the infrastructure and verify the Raft cluster state:

```bash
docker compose up -d
docker compose exec redpanda-0 rpk cluster info
```

The output must show 3 healthy brokers with Node ID 0 as the initial bootstrap seed:

```text
CLUSTER
=======
redpanda.a9ef03e8-5b1b-4d45-98db-fa8b44983df5

BROKERS
=======
ID    HOST         PORT   RACK
0*    172.28.0.20  9092   -
1     172.28.0.21  9092   -
2     172.28.0.22  9092   -
```

Initialize the tiered lakehouse topic with segment-level S3 shadow-indexing:

```bash
docker compose exec redpanda-0 rpk topic create enterprise.orders.raw \
  --partitions 3 \
  --replicas 3 \
  --topic-config redpanda.remote.read=true \
  --topic-config redpanda.remote.write=true \
  --topic-config retention.bytes=104857600 \
  --topic-config segment.bytes=10485760
```

---

## 2. Zero-JVM Streaming ETL to Iceberg via Redpanda Connect

Redpanda Connect (formerly Benthos) transforms ingested streaming events, applies strict Avro schema decoding, computes deterministic temporal partitions, and stages columnar Parquet structures ready for Apache Iceberg metadata registration.

```
┌─────────────────────────────────┐
│ Redpanda Topic:                 │
│ enterprise.orders.raw           │
└────────────────┬────────────────┘
                 │ (Kafka Consumer - Balanced Group)
                 ▼
┌─────────────────────────────────┐
│ Redpanda Connect Pipeline       │
│                                 │
│ 1. Schema Validation (Avro)     │
│ 2. Bloblang Transformation:     │
│    - Cast Datatypes             │
│    - Generate Metadata          │
│    - Compute Temporal Partitions│
│ 3. Batch Aggregation            │
│    - 5000 records / 10 seconds  │
│ 4. Parquet Columnar Encoding    │
└────────────────┬────────────────┘
                 │ (AWS S3 API / MinIO Multipart)
                 ▼
┌─────────────────────────────────┐
│ Iceberg Table Storage:          │
│ s3://iceberg-warehouse/orders/  │
│ year=YYYY/month=MM/day=DD/*.pq  │
└─────────────────────────────────┘
```

### 2.1 Pipeline Configuration

Save this file as `connect-iceberg-sink.yaml`:

```yaml
input:
  kafka_franz:
    seed_brokers:
      - "172.28.0.20:9092"
      - "172.28.0.21:9092"
      - "172.28.0.22:9092"
    topics:
      - "enterprise.orders.raw"
    consumer_group: "iceberg-materializer-v1"
    auto_offset_reset: "earliest"
    commit_period: "1s"

pipeline:
  processors:
    - schema_registry_decode:
        url: "http://172.28.0.20:8081"

    - bloblang: |
        root.order_id = this.order_id.string()
        root.customer_id = this.customer_id.string()
        root.order_amount = this.order_amount.number()
        root.currency = this.currency.string().uppercase()
        root.event_timestamp_ms = this.timestamp_ms.number()
        
        # Iceberg Partitioning Primitives
        let event_time = this.timestamp_ms.number() / 1000
        root.partition_year = $event_time.format_timestamp("2006", "UTC")
        root.partition_month = $event_time.format_timestamp("01", "UTC")
        root.partition_day = $event_time.format_timestamp("02", "UTC")
        
        # Pipeline Auditing Metadata
        root.ingest_timestamp_ms = (now().ts_unix_nano() / 1000000).floor()
        root.source_pipeline = "redpanda-connect-native"

    - parquet_encode:
        schema:
          - name: order_id
            type: UTF8
          - name: customer_id
            type: UTF8
          - name: order_amount
            type: DOUBLE
          - name: currency
            type: UTF8
          - name: event_timestamp_ms
            type: INT64
          - name: partition_year
            type: UTF8
          - name: partition_month
            type: UTF8
          - name: partition_day
            type: UTF8
          - name: ingest_timestamp_ms
            type: INT64
          - name: source_pipeline
            type: UTF8

output:
  aws_s3:
    endpoint: "http://172.28.0.10:9000"
    bucket: "iceberg-warehouse"
    path: 'canonical_orders/year=${! meta("partition_year") }/month=${! meta("partition_month") }/day=${! meta("partition_day") }/${! uuid_v4() }.parquet'
    region: "us-east-1"
    credentials:
      id: "redpanda_storage_admin"
      secret: "ProductionLakehouseSecretKey2024!"
    force_path_style_urls: true
    batching:
      count: 5000
      byte_size: 10485760
      period: 10s
      processors:
        - metadata:
            meta_key: "partition_year"
            bloblang: 'root = this.partition_year'
        - metadata:
            meta_key: "partition_month"
            bloblang: 'root = this.partition_month'
        - metadata:
            meta_key: "partition_day"
            bloblang: 'root = this.partition_day'
```

### 2.2 Execution & Verification Commands

Start the Redpanda Connect stream processing engine directly inside the container infrastructure:

```bash
docker run -d \
  --name redpanda-connect-engine \
  --network redpanda-lakehouse-net \
  -v $(pwd)/connect-iceberg-sink.yaml:/connect.yaml:ro \
  docker.redpanda.com/redpandadata/connect:latest \
  run /connect.yaml
```

Produce test events registered against the local schema registry:

```bash
# Register Avro Schema
curl -s -X POST http://localhost:18081/subjects/enterprise.orders.raw-value/versions \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{
    "schema": "{\"type\":\"record\",\"name\":\"OrderEvent\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"},{\"name\":\"customer_id\",\"type\":\"string\"},{\"name\":\"order_amount\",\"type\":\"double\"},{\"name\":\"currency\",\"type\":\"string\"},{\"name\":\"timestamp_ms\",\"type\":\"long\"}]}"
  }'

# Seed Raw Avro Messages into the Topic using rpk
for i in {1..25}; do
  PAYLOAD="{\"order_id\":\"ord-$i\",\"customer_id\":\"cust-00$i\",\"order_amount\":$((i * 15)).75,\"currency\":\"usd\",\"timestamp_ms\":$(date +%s%3N)}"
  curl -s -X POST "http://localhost:18082/topics/enterprise.orders.raw" \
    -H "Content-Type: application/vnd.kafka.avro.v2+json" \
    -d "{\"value_schema_id\": 1, \"records\": [{\"value\": $PAYLOAD}]}"
done
```

Audit the MinIO target bucket to confirm Parquet offloading:

```bash
docker run --net redpanda-lakehouse-net --rm minio/mc:RELEASE.2024-03-30T15-29-52Z \
  ls --recursive local/iceberg-warehouse/canonical_orders/ \
  --alias set local http://172.28.0.10:9000 redpanda_storage_admin ProductionLakehouseSecretKey2024!
```

---

## 3. Zero-Data-Loss Raft Failover Runbooks

Redpanda implements the Raft consensus algorithm directly at the partition level. The following runbooks execute controlled leadership migration, unplanned broker termination recovery, and dynamic partition rebalancing.

```
Raft Group: Topic 'enterprise.orders.raw', Partition 0
┌──────────────────┐    Raft Heartbeats     ┌──────────────────┐
│ redpanda-0       │ ─────────────────────> │ redpanda-1       │
│ Role: LEADER     │                        │ Role: FOLLOWER   │
└────────┬─────────┘                        └──────────────────┘
         │
         │ Raft ReplicateEntries
         ▼
┌──────────────────┐
│ redpanda-2       │
│ Role: FOLLOWER   │
└──────────────────┘

*Failure Injected: kill -9 redpanda-0*
  1. Election timeout fires on Followers (150-300ms)
  2. Candidate election initiates (Term incremented)
  3. Quorum (2/3 nodes) elects new Leader (redpanda-1)
  4. Ack Level: acks=all guarantees 0 records dropped (RPO=0)
```

### 3.1 Controlled Leader Stepdown Runbook

Used during rolling operating system upgrades, memory hotplugging, or network maintenance.

#### Pre-Flight Inspection
Check which node is the current Raft leader for partition 0:

```bash
docker compose exec redpanda-0 rpk topic describe enterprise.orders.raw
```

Expected status output:
```text
PARTITION  LEADER  EPOCH  REPLICAS  LOG-START-OFFSET  HIGH-WATERMARK
0          0       1      [0,1,2]   0                 25
1          1       1      [1,2,0]   0                 0
2          2       1      [2,0,1]   0                 0
```

#### Stepdown Execution
Force `redpanda-0` to step down from leadership on partition 0 and transfer it cleanly to Node 1:

```bash
docker compose exec redpanda-0 rpk redpanda admin partitions transfer-leadership \
  --namespace kafka \
  --topic enterprise.orders.raw \
  --partition 0 \
  --to 1
```

#### Post-Action Validation
Confirm leadership migrated to node ID 1 and the term/epoch advanced without uncommitted offsets:

```bash
docker compose exec redpanda-0 rpk topic describe enterprise.orders.raw
```

Verify `LEADER` for Partition 0 now shows `1` and `HIGH-WATERMARK` matches the prior log end offset.

---

### 3.2 Unplanned Hard Kill Recovery Runbook (RPO=0 Validation)

This runbook demonstrates that when a leader dies abruptly, the remaining Raft cluster members elect a new leader without dropping acknowledged writes (`acks=-1` / `acks=all`).

#### Step 1: Continuous Producer Execution
Spawn a real-time background producer generating monotonically increasing payloads:

```bash
docker run --network redpanda-lakehouse-net --rm -i \
  docker.redpanda.com/redpandadata/redpanda:v23.3.14 \
  rpk topic produce enterprise.orders.raw \
  --brokers 172.28.0.20:9092,172.28.0.21:9092,172.28.0.22:9092 \
  --acks all <<EOF
{"test_run": "pre-kill", "seq": 1001}
{"test_run": "pre-kill", "seq": 1002}
{"test_run": "pre-kill", "seq": 1003}
EOF
```

#### Step 2: Unplanned Host Termination
Simulate sudden hardware/hypervisor failure by terminating `redpanda-0`:

```bash
docker kill --signal=SIGKILL redpanda-0
```

#### Step 3: Quorum and Election Validation
Query the surviving brokers (`redpanda-1` or `redpanda-2`) for partition consensus status:

```bash
docker compose exec redpanda-1 rpk cluster status
docker compose exec redpanda-1 rpk topic describe enterprise.orders.raw
```

Expected status verifying surviving quorum (2/3 nodes operational):
```text
CLUSTER STATUS
==============
Healthy:                      false
Controller Id:                1
All Nodes:                    [1, 2]
Nodes Down:                   [0]

PARTITIONS
==========
enterprise.orders.raw
  Partition 0: Leader: 1, Epoch: 2, Replicas: [0, 1, 2], Unavailable: []
```

#### Step 4: Write Continuity Verification (Zero Interruption)
Write messages directly to the remaining active cluster to ensure availability remained intact:

```bash
docker run --network redpanda-lakehouse-net --rm -i \
  docker.redpanda.com/redpandadata/redpanda:v23.3.14 \
  rpk topic produce enterprise.orders.raw \
  --brokers 172.28.0.21:9092,172.28.0.22:9092 \
  --acks all <<EOF
{"test_run": "during-failover", "seq": 1004}
{"test_run": "during-failover", "seq": 1005}
EOF
```

#### Step 5: Node Resuscitation & Replica Catch-Up
Bring the failed container back online:

```bash
docker compose start redpanda-0
```

Monitor dynamic follower recovery:

```bash
# Monitor the log until node-0 finishes catching up
docker compose exec redpanda-0 rpk cluster recovery status
docker compose exec redpanda-0 rpk topic describe enterprise.orders.raw
```

Replicas list will once again report all nodes healthy with no under-replicated partitions.

---

### 3.3 Dynamic Partition Rebalancing Runbook

Run this workflow when adding a new broker or rectifying degraded brokers after extended storage maintenance.

```bash
# Verify cluster-wide under-replicated partitions
docker compose exec redpanda-1 rpk cluster health

# Check partition balancer status
docker compose exec redpanda-1 rpk cluster partition-balancer-status
```

If the partition balancer reports violations, execute a manual partition reassignment:

```bash
# Create an explicit reassignment JSON
cat <<EOF > reassignment.json
{
  "version": 1,
  "partitions": [
    {"topic": "enterprise.orders.raw", "partition": 0, "replicas": [1, 2, 0]},
    {"topic": "enterprise.orders.raw", "partition": 1, "replicas": [2, 0, 1]},
    {"topic": "enterprise.orders.raw", "partition": 2, "replicas": [0, 1, 2]}
  ]
}
EOF

# Execute the reassignment via Redpanda Admin API
curl -s -X POST -H "Content-Type: application/json" \
  http://localhost:29644/v1/partitions/kafka/enterprise.orders.raw/0/stage \
  -d '{"replicas": [{"node_id": 1, "core": 0}, {"node_id": 2, "core": 0}, {"node_id": 0, "core": 0}]}'
```

---

## 4. Observability, Metrics & Telemetry Stack

Production deployments require real-time observability over internal Raft state machines, Seastar reactor stall counters, and Tiered Storage upload backpressure.

### 4.1 Prometheus Production Configuration

Save this file as `prometheus.yml`:

```yaml
global:
  scrape_interval: 2s
  evaluation_interval: 2s

scrape_configs:
  - job_name: "redpanda"
    metrics_path: "/public_metrics"
    static_configs:
      - targets:
          - "172.28.0.20:9644"
          - "172.28.0.21:9644"
          - "172.28.0.22:9644"
        labels:
          cluster: "production-lakehouse"

  - job_name: "redpanda-internal-seastar"
    metrics_path: "/metrics"
    static_configs:
      - targets:
          - "172.28.0.20:9644"
          - "172.28.0.21:9644"
          - "172

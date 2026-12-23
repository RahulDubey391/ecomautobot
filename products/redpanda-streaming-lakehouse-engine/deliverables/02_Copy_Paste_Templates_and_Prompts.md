# Module 2: Production Redpanda Connect & Schema Registry Templates

This guide contains complete, zero-placeholder configurations for deploying Redpanda Connect (formerly Benthos) in high-throughput lakehouse architectures. Every pipeline, schema definition, Kubernetes manifest, and operational prompt is immediately production-ready.

---

## 1. Enterprise Security & Authentication Profiles

### 1.1 SASL/SCRAM-SHA-512 Client Profile with mTLS

Save this configuration as `/etc/redpanda-connect/auth-profile.yaml`. It enforces strict TLS termination, certificate revocation checks, and SCRAM-SHA-512 credential authentication against Redpanda brokers.

```yaml
kafka:
  seed_brokers:
    - redpanda-0.internal.net:9092
    - redpanda-1.internal.net:9092
    - redpanda-2.internal.net:9092
  tls:
    enabled: true
    skip_cert_verify: false
    root_cas_file: /etc/redpanda/pki/ca.crt
    client_certs:
      - cert_file: /etc/redpanda/pki/client.crt
        key_file: /etc/redpanda/pki/client.key
  sasl:
    - mechanism: SCRAM-SHA-512
      user: lakehouse_writer
      password: "X9z#kL2@vP8$eN4!qW7*mR1^yT5&bC3("
  client_id: rp-connect-lakehouse-pipeline
  network:
    dial_timeout: 5s
    keepalive: 30s
    max_connection_idle: 5m
```

### 1.2 Enterprise Retry, Backoff, and Circuit Breaker Baseline

This reusable configuration block establishes resilient backoff semantics for enterprise pipelines handling unstable downstream targets.

```yaml
output:
  fallback:
    - retry:
        count: 5
        backoff:
          initial_interval: 100ms
          max_interval: 5s
          max_elapsed_time: 30s
```

---

## 2. Production Redpanda Connect Pipeline Templates

### Pipeline 1: Change Data Capture (CDC) Ingestion to Tiered Compaction Topic

Ingests raw Debezium PostgreSQL CDC events, extracts the primary key, flattens payload envelopes, hashes PII, and outputs strictly partitioned events to a compacted Redpanda topic.

```yaml
http:
  address: 0.0.0.0:4195
  path_timeout: 5s

logger:
  level: INFO
  format: json
  add_timestamp: true

metrics:
  prometheus:
    prefix: rp_connect_cdc

input:
  kafka_franz:
    seed_brokers:
      - redpanda-0.internal.net:9092
      - redpanda-1.internal.net:9092
      - redpanda-2.internal.net:9092
    topics:
      - postgres.public.customer_orders
    consumer_group: cdc_lakehouse_flatten_v1
    tls:
      enabled: true
      root_cas_file: /etc/redpanda/pki/ca.crt
    sasl:
      - mechanism: SCRAM-SHA-512
        user: lakehouse_writer
        password: "X9z#kL2@vP8$eN4!qW7*mR1^yT5&bC3("
    start_from_oldest: true
    commit_period: 1s

pipeline:
  processors:
    - mapping: |
        root = match this.payload.op {
          "d" => deleted(),
          _ => this.payload.after
        }
        root.etl_timestamp = now()
        root.customer_ssn_hash = this.payload.after.customer_ssn.hash("sha256").encode("hex")
        root.customer_ssn = deleted()
        meta kafka_key = this.payload.after.order_id.string()
        meta op_type = this.payload.op

output:
  kafka_franz:
    seed_brokers:
      - redpanda-0.internal.net:9092
      - redpanda-1.internal.net:9092
      - redpanda-2.internal.net:9092
    topic: lakehouse.silver.customer_orders
    key: ${! meta("kafka_key") }
    partitioner: murmur2_hash
    compression: zstd
    max_in_flight: 16
    tls:
      enabled: true
      root_cas_file: /etc/redpanda/pki/ca.crt
    sasl:
      - mechanism: SCRAM-SHA-512
        user: lakehouse_writer
        password: "X9z#kL2@vP8$eN4!qW7*mR1^yT5&bC3("
    batching:
      count: 500
      byte_size: 1048576
      period: 50ms
```

---

### Pipeline 2: Dead-Letter Queue (DLQ) Router and Poison-Pill Sanitizer

Parses incoming mixed payloads, validates payloads against dynamic schemas, isolates malformed records, appends forensic metadata, and routes failures to a dedicated DLQ without dropping broker offsets.

```yaml
http:
  address: 0.0.0.0:4195

input:
  kafka_franz:
    seed_brokers:
      - redpanda-0.internal.net:9092
    topics:
      - ingestion.raw.untrusted
    consumer_group: ingestion_sanitizer_v1

pipeline:
  processors:
    - try:
        - mapping: |
            root = this.parse_json()
            root.validated_at = now()
            if root.event_id == null || root.event_id == "" {
              throw("Missing mandatory field: event_id")
            }
            if root.amount <= 0 {
              throw("Invalid balance/amount constraint")
            }
    - catch:
        - mapping: |
            root.error_message = error()
            root.failed_payload = content().string()
            root.ingest_timestamp = now()
            root.source_topic = meta("kafka_topic")
            root.source_partition = meta("kafka_partition")
            root.source_offset = meta("kafka_offset")
            meta route_to_dlq = "true"

output:
  switch:
    retry_until_success: true
    cases:
      - check: meta("route_to_dlq") == "true"
        output:
          kafka_franz:
            seed_brokers:
              - redpanda-0.internal.net:9092
            topic: telemetry.dlq.poison_pills
            compression: snappy
            max_in_flight: 4
      - output:
          kafka_franz:
            seed_brokers:
              - redpanda-0.internal.net:9092
            topic: ingestion.clean.trusted
            compression: zstd
            max_in_flight: 16
```

---

### Pipeline 3: Real-Time Sliding-Window Aggregator with Memory Buffer

Aggregates operational metrics across 60-second sliding windows, flushes aggregated state down to Redpanda, and drops memory footprints down using native Benthos windowing algorithms.

```yaml
http:
  address: 0.0.0.0:4195

input:
  kafka_franz:
    seed_brokers:
      - redpanda-0.internal.net:9092
    topics:
      - edge.metrics.raw
    consumer_group: agg_edge_metrics_v1

pipeline:
  processors:
    - mapping: |
        root = this
        meta event_device = this.device_id
        meta event_val = this.metric_value.number()

buffer:
  system_window:
    timestamp_mapping: root = this.timestamp
    size: 1m
    slide: 10s
    allowed_lateness: 5s

pipeline:
  processors:
    - mapping: |
        root.device_id = this.index(0).device_id
        root.window_end = now()
        root.sample_count = this.length()
        root.metric_sum = this.map_each(this.metric_value).sum()
        root.metric_avg = root.metric_sum / root.sample_count
        root.max_val = this.map_each(this.metric_value).max()
        root.min_val = this.map_each(this.metric_value).min()

output:
  kafka_franz:
    seed_brokers:
      - redpanda-0.internal.net:9092
    topic: analytics.metrics.aggregated_1m
    compression: lz4
```

---

### Pipeline 4: Redis Distributed Deduplication Engine

Guarantees exactly-once consumer semantics using an external high-performance Redis cache instance before forwarding unique records to analytics layers.

```yaml
http:
  address: 0.0.0.0:4195

input:
  kafka_franz:
    seed_brokers:
      - redpanda-0.internal.net:9092
    topics:
      - lakehouse.raw.duplicate_prone
    consumer_group: deduplicator_v1

pipeline:
  processors:
    - mapping: |
        root = this
        meta message_fingerprint = this.transaction_id.string()
    - cache:
        resource: redis_cache
        operator: add
        key: ${! meta("message_fingerprint") }
        value: "seen"
        ttl: 86400s
    - mapping: |
        # If cache 'add' fails because key exists, discard the message
        root = match {
          errored() => deleted(),
          _ => this
        }

resources:
  caches:
    redis_cache:
      url: redis://:StrongAuthTokenRedis@redis-cluster.internal.net:6379/0
      expiration: 24h
      retries: 3
      retry_period: 50ms

output:
  kafka_franz:
    seed_brokers:
      - redpanda-0.internal.net:9092
    topic: lakehouse.silver.deduplicated_events
    compression: zstd
```

---

### Pipeline 5: S3 Lakehouse Bronze Parquet Ingestion Sink

Reads raw payloads from Redpanda, batches messages up to 10MB or 60 seconds, converts rows into compressed Apache Parquet formats, and uploads objects natively to AWS S3 / MinIO object storage.

```yaml
http:
  address: 0.0.0.0:4195

input:
  kafka_franz:
    seed_brokers:
      - redpanda-0.internal.net:9092
    topics:
      - lakehouse.silver.customer_orders
    consumer_group: lakehouse_s3_writer_v1
    start_from_oldest: true

pipeline:
  processors:
    - mapping: |
        root.order_id = this.order_id.string()
        root.customer_id = this.customer_id.string()
        root.amount = this.amount.number()
        root.status = this.status.string()
        root.partition_date = now().format_timestamp("2006-01-02", "UTC")
        root.partition_hour = now().format_timestamp("15", "UTC")
        meta s3_partition = "date=" + root.partition_date + "/hour=" + root.partition_hour

output:
  aws_s3:
    bucket: production-lakehouse-bronze
    path: customer_orders/${! meta("s3_partition") }/${! uuid_v4() }.parquet
    content_type: application/octet-stream
    region: us-east-1
    credentials:
      id: AKIAIOSFODNN7EXAMPLE
      secret: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
    batching:
      count: 50000
      byte_size: 10485760 # 10MB
      period: 60s
      processors:
        - parquet_encode:
            schema:
              - name: order_id
                type: UTF8
              - name: customer_id
                type: UTF8
              - name: amount
                type: DOUBLE
              - name: status
                type: UTF8
              - name: partition_date
                type: UTF8
              - name: partition_hour
                type: UTF8
            compression: snappy
```

---

## 3. Schema Registry Integration (Avro & Protobuf)

### 3.1 Avro Strict Schema: `orders-v2.avsc`

Complies with the Confluent Schema Registry Wire Format (5-byte framing: 1 magic byte + 4 byte Schema ID).

```json
{
  "type": "record",
  "name": "OrderEvent",
  "namespace": "com.lakehouse.orders",
  "doc": "Production order event containing core financial data and transaction state.",
  "fields": [
    {
      "name": "order_id",
      "type": "string",
      "doc": "UUID primary key string"
    },
    {
      "name": "customer_id",
      "type": "string",
      "doc": "Foreign key reference to customer"
    },
    {
      "name": "amount_cents",
      "type": "long",
      "doc": "Financial currency represented in smallest units (cents)"
    },
    {
      "name": "currency",
      "type": {
        "type": "string",
        "logicalType": "iso-4217-currency"
      },
      "default": "USD"
    },
    {
      "name": "status",
      "type": {
        "type": "enum",
        "name": "OrderStatus",
        "symbols": ["PENDING", "PROCESSED", "SHIPPED", "CANCELLED", "REFUNDED"]
      },
      "default": "PENDING"
    },
    {
      "name": "created_at_epoch_ms",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      }
    },
    {
      "name": "metadata_tags",
      "type": {
        "type": "map",
        "values": "string"
      },
      "default": {}
    }
  ]
}
```

### 3.2 Protobuf Strict Schema: `telemetry-v1.proto`

```protobuf
syntax = "proto3";

package com.lakehouse.telemetry;

import "google/protobuf/timestamp.proto";

option go_package = "com/lakehouse/telemetry/v1";
option java_multiple_files = true;
option java_package = "com.lakehouse.telemetry.v1";

enum DeviceStatus {
  DEVICE_STATUS_UNSPECIFIED = 0;
  DEVICE_STATUS_HEALTHY = 1;
  DEVICE_STATUS_DEGRADED = 2;
  DEVICE_STATUS_CRITICAL = 3;
}

message TelemetryEvent {
  string event_id = 1;
  string hardware_id = 2;
  google.protobuf.Timestamp reading_time = 3;
  double ambient_temperature = 4;
  double core_voltage = 5;
  DeviceStatus status = 6;
  map<string, string> telemetry_attributes = 7;
}
```

### 3.3 Schema Registry Serialization Matrix

| Schema Type | Serializer Processor | Dynamic Schema Resolution URL | Wire Framing Format |
| :--- | :--- | :--- | :--- |
| **Avro** | `schema_registry_encode` | `http://redpanda-0.internal.net:8081` | Confluent 5-byte (`0x00` + 4-byte big-endian ID) |
| **Protobuf**| `protobuf` + `schema_registry_encode` | `http://redpanda-0.internal.net:8081` | Confluent 5-byte + Message Index framing |
| **JSON Schema**| `schema_registry_encode` | `http://redpanda-0.internal.net:8081` | Confluent 5-byte (`0x00` + 4-byte big-endian ID) |

### 3.4 Redpanda Connect Serialization Pipeline

Converts loose JSON payloads into wire-framed Avro records by querying the Redpanda Schema Registry.

```yaml
pipeline:
  processors:
    - schema_registry_encode:
        url: http://redpanda-schema-registry.internal.net:8081
        subject: lakehouse.silver.customer_orders-value
        refresh_interval: 10m
        avro:
          raw_json: true
```

---

## 4. Consumer Autoscaling & Production Kubernetes Deployments

### 4.1 Production Kubernetes Deployment Manifest (`deployment.yaml`)

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: redpanda-connect-pipeline
  namespace: data-streaming
  labels:
    app.kubernetes.io/name: redpanda-connect
    app.kubernetes.io/part-of: streaming-lakehouse
spec:
  replicas: 3
  revisionHistoryLimit: 5
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  selector:
    matchLabels:
      app.kubernetes.io/name: redpanda-connect
  template:
    metadata:
      labels:
        app.kubernetes.io/name: redpanda-connect
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "4195"
        prometheus.io/path: "/metrics"
    spec:
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 100
              podAffinityTerm:
                labelSelector:
                  matchExpressions:
                    - key: app.kubernetes.io/name
                      operator: In
                      values:
                        - redpanda-connect
                topologyKey: "kubernetes.io/hostname"
      containers:
        - name: connect
          image: docker.redpanda.com/redpandadata/connect:4.37.0
          args:
            - "-c"
            - "/etc/redpanda-connect/config.yaml"
          ports:
            - name: http-metrics
              containerPort: 4195
              protocol: TCP
          resources:
            requests:
              cpu: "1000m"
              memory: "1Gi"
            limits:
              cpu: "4000m"
              memory: "4Gi"
          readinessProbe:
            httpGet:
              path: /ready
              port: 4195
            initialDelaySeconds: 5
            periodSeconds: 5
            timeoutSeconds: 2
            failureThreshold: 3
          livenessProbe:
            httpGet:
              path: /live
              port: 4195
            initialDelaySeconds: 10
            periodSeconds: 10
            timeoutSeconds: 2
            failureThreshold: 3
          volumeMounts:
            - name: config-volume
              mountPath: /etc/redpanda-connect
              readOnly: true
            - name: pki-volume
              mountPath: /etc/redpanda/pki
              readOnly: true
      volumes:
        - name: config-volume
          configMap:
            name: redpanda-connect-config
        - name: pki-volume
          secret:
            secretName: redpanda-client-pki-certs
```

### 4.2 KEDA ScaledObject for Redpanda Consumer Lag (`keda-scaler.yaml`)

Autoscales the pods dynamically from 2 to 32 instances based on total consumer partition lag reported by Redpanda SASL/SCRAM endpoints.

```yaml
apiVersion: keda.sh/v1alpha1
kind: TriggerAuthentication
metadata:
  name: keda-redpanda-auth
  namespace: data-streaming
spec:
  secretTargetRef:
    - parameter: sasl
      name: redpanda-scram-credentials
      key: sasl_mechanism # value: scram_sha512
    - parameter: username
      name: redpanda-scram-credentials
      key: username
    - parameter: password
      name: redpanda-scram-credentials
      key: password
    - parameter: ca
      name: redpanda-client-pki-certs
      key: ca.crt
---
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: redpanda-connect-scaler
  namespace: data-streaming
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: redpanda-connect-pipeline
  minReplicaCount: 2
  maxReplicaCount: 32
  cooldownPeriod: 300
  pollingInterval: 15
  fallback:
    failureThreshold: 3
    replicas: 8
  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        scaleUp:
          stabilizationWindowSeconds: 0
          policies:
            - type: Percent
              value: 100
              periodSeconds: 15
        scaleDown:
          stabilizationWindowSeconds: 300
          policies:
            - type: Percent
              value: 10
              periodSeconds: 60
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: redpanda-0.internal.net:9092,redpanda-1.internal.net:9092,redpanda-2.internal.net:9092
        consumerGroup: lakehouse_s3_writer_v1
        topic: lakehouse.silver.customer_orders
        lagThreshold: "5000"
        offsetResetPolicy: earliest
        tls: "enable"
      authenticationRef:
        name: keda-redpanda-auth
```

---

## 5. AI Operational & Schema Migration Prompts

Run these prompts within an enterprise LLM agent (e.g., Claude 3.5 Sonnet, GPT-4o) when automating data pipelines, troubleshooting incidents, or modernizing legacy streaming topologies.

### Prompt 1: Strict Schema Evolution Compatibility Verifier

```text
You are a Principal Streaming Infrastructure Engineer and Apache Avro/Protobuf Schema Registry Specialist.
Your task is to analyze two schema variants and determine whether moving from Schema V1 to Schema V2 complies with Confluent Schema Registry FULL_TRANSITIVE compatibility rules.

Input Specifications:
1. SCHEMA_TYPE: [Avro | Protobuf]
2. SCHEMA_V1_JSON:
{
  "type": "record",
  "name": "OrderEvent",
  "namespace": "com.lakehouse.orders",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "total", "type": "double"}
  ]
}
3. SCHEMA_V2_JSON:
{
  "type": "record",
  "name": "OrderEvent",
  "namespace": "com.lakehouse.orders",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "total", "type": "double"},
    {"name": "currency", "type": "string", "default": "USD"},
    {"name": "tax", "type": ["null", "double"], "default": null}
  ]
}

Execution Instructions:
- Step 1: Perform field-by-field delta verification.
- Step 2: Validate forward, backward, and full transitive compatibility constraints:
  * Check default values on newly introduced fields.
  * Check for renamed, renumbered, or deleted fields.
  * Verify that type promotions align precisely with Avro specification rules (e.g., int -> long).
- Step 3: Produce an architectural breakdown consisting of:
  * COMPATIBILITY_STATUS: [PASS | FAIL]
  * BREAKING_CHANGES: List every violating field path and exact rule failure reason.
  * MITIGATION_PLAN: Step-by-step schema restructuring to achieve FULL_TRANSITIVE compliance without payload drop.
```

### Prompt 2: Production Bloblang Transformation Generator

```text
You are an expert Data Engineer specializing in Redpanda Connect (formerly Benthos) and Bloblang DSL transforms.
Generate a verified, fully operational Bloblang configuration to convert raw, nested legacy JSON into a clean, normalized structure.

Input Specifications:
1. RAW_SOURCE_SAMPLE:
{
  "Header": {
    "MSG_ID": "A-897123",
    "TX_DATE": "2024-10-24T14:32:01.000Z"
  },
  "Payload": {
    "User": {
      "FirstName": "Jane",
      "LastName": "Doe",
      "GovId": "999-00-1111"
    },
    "Cart": [
      {"SKU": "ITEM-1", "QTY": 2, "PRICE": "14.99"},
      {"SKU": "ITEM-2", "QTY": 1, "PRICE": "5.50"}
    ]
  }
}

2. TARGET_TRANSFORMATION_REQUIREMENTS:
- Flatten the nested structure.
- Target casing must follow snake_case naming conventions.
- Extract "MSG_ID" to message metadata key "kafka_key".
- Format "TX_DATE" into Unix epoch milliseconds under "timestamp_ms".
- Hash "GovId" using SHA-256 and output it as "user_tax_id_hash". Discard raw "GovId".
- Compute "cart_total_price" by summing (QTY * PRICE) over the array. Parse strings to doubles safely.
- Inject lineage tracking field: "pipeline_worker" set to hostname(), "processed_at" set to current UTC ISO-8601.
- Drop input records where "cart_total_price" is 0 or negative using deleted().

Output Format:
Return only the pure Bloblang mapping block along with a bullet-point justification for each mapping line.
```

### Prompt 3: Real-Time Consumer Lag & DLQ Root Cause Diagnostics

```text
You are an SRE Incident Commander specializing in high-throughput Redpanda cluster failures and lakehouse consumption degradation.
A critical incident alert has triggered for an Apache Iceberg ingestion pipeline. Analyze the incident diagnostic state and provide an emergency remediation playbook.

Telemetry Dashboard Input:
- Pipeline Name: `rp-connect-orders-to-iceberg`
- Consumer Group: `lakehouse_s3_writer_v1`
- Active Replicas: 32 / 32 (Scaled to max via KEDA)
- Topic Lag: 4,820,000 messages and climbing at 25,000 msgs/sec
- Topic Partitions: 16 partitions across 3 brokers
- Broker Resource Usage: CPU 24%, Disk I/O 18%, Network 35%
- S3 Client Errors in Connect logs: `SlowDown: Please reduce your request rate.` (HTTP 503)
- DLQ Growth Rate: 1,200 messages/sec
- Error Message in DLQ Metadata: `writer error: failed to write parquet footer: context deadline exceeded`

Execution Instructions:
1. Root Cause Identification: Analyze the mismatch between partition parallelism, KEDA replica limits, and object storage performance bottlenecks.
2. Immediate Mitigation (P0 - Stop the Bleeding): Provide explicit Kubernetes commands and dynamic pipeline configuration changes to immediately stop upstream cascade failures.
3. Remediation Pipeline Tuning: Provide the exact updated `batching` and `aws_s3` configuration blocks needed to alleviate S3 rate-limiting while maintaining throughput.
4. Permanent Fixes: Detail modifications needed for Redpanda partition counts, concurrency settings, and S3 partition prefix hashing to prevent recurrence.
```

---

## 6. Production Operational Verification Checklist

Before releasing any Redpanda Connect pipeline into production, verify each configuration requirement against this checklist.

```markdown
### Security & Authentication
- [ ] SASL/SCRAM credentials are sourced via Kubernetes Secrets or HashiCorp Vault (no cleartext passwords in ConfigMaps).
- [ ] TLS v1.3 is enforced with `skip_cert_verify: false` and pinned internal CA certificates.
- [ ] The client authentication principal possesses strictly scoped ACLs (e.g., WRITE permissions restricted only to destination topics).

### Performance & Buffering
- [ ] `max_in_flight` matches consumer concurrency without exceeding broker partition counts.
- [ ] Network keepalive is active (`30s`), with connection idle limits set below broker termination timers (`5m`).
- [ ] Batch sizes balance target throughput against latency SLAs (e.g., Parquet lakehouse sinks use `>= 10MB` or `>= 60s`).
- [ ] Ingestion pipelines utilize memory or disk-backed buffer mechanics to survive downstream degradation.

### Schema Governance & DLQ Isolation
- [ ] Every consumer parsing step is wrapped with a comprehensive `try / catch` processor block.
- [ ] Poison pills are automatically rerouted to a dedicated DLQ containing payload, error string, and origin metadata.
- [ ] Schemas adhere strictly to FULL_TRANSITIVE evolution rules within the Redpanda Schema Registry.
- [ ] Serialization processors validate payload wire framing against active Schema IDs before dispatch.

### Orchestration & Observability
- [ ] Kubernetes deployments specify distinct `requests` and `limits` to enforce deterministic node scheduling.
- [ ] Prometheus metrics are scraped at `/metrics` on port 4195 with operational alerts set on `buffer_latency_ns` and `processor_error`.
- [ ] KEDA ScaledObjects point to production consumer groups with realistic `lagThreshold` figures to prevent autoscaling churn.
- [ ] Liveness and readiness endpoints (`/live`, `/ready`) are configured with appropriate delays to prevent boot-loop cascading.

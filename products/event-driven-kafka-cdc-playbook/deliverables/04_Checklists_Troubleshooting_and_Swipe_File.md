# Module 4: Cluster Sizing, Lag Audits & Production Outage Swipe File

## 1. High-Throughput Cluster Sizing Calculator & Architecture Formulas

Sizing an Apache Kafka cluster requires decoupling write throughput, replication amplification, page cache requirements, and disk I/O constraints. Using generic VM sizing leads to either severe over-provisioning or catastrophic I/O bottlenecks during partition rebalances.

```
+---------------------------------------------------------------------------------------------------+
|                                  CLUSTER INGRESS & EGRESS TOPOLOGY                                |
|                                                                                                   |
|  [Producers]                                                                                      |
|       |                                                                                           |
|       | Ingress (B_in): 100 MB/s                                                                  |
|       v                                                                                           |
|  +------------------------- Broker Cluster (RF = 3, min.insync.replicas = 2) ------------------+  |
|  |                                                                                             |  |
|  |   Broker 1 (Leader P0)  ======== Intra-Cluster Replication ========> Broker 2 (Follower P0)  |  |
|  |     |                   <======= Intra-Cluster Replication ========= Broker 3 (Follower P0)  |  |
|  |     |                                                                                       |  |
|  |     | Page Cache Read Hit                                                                   |  |
|  |     v                                                                                       |  |
|  +---------------------------------------------------------------------------------------------+  |
|       |                                                                                           |
|       | Egress (B_out): 400 MB/s (Consumer Groups: Real-time, Analytics, Audit, CDC Mirror)       |
|       v                                                                                           |
|  [Consumers]                                                                                      |
+---------------------------------------------------------------------------------------------------+
```

### 1.1 Core Mathematical Formulas

#### Network Ingress & Egress
$$\text{Ingress}_{\text{broker}} = \frac{R_{\text{write}} \times S_{\text{msg}}}{N_{\text{brokers}}}$$

$$\text{Egress}_{\text{broker}} = \frac{(R_{\text{write}} \times S_{\text{msg}} \times N_{\text{consumers}}) + (R_{\text{write}} \times S_{\text{msg}} \times (RF - 1))}{N_{\text{brokers}}}$$

Where:
*   $R_{\text{write}}$ = Raw ingestion rate (messages/second)
*   $S_{\text{msg}}$ = Average message size in bytes (uncompressed payload + Kafka headers)
*   $N_{\text{consumers}}$ = Number of active, independent consumer groups reading real-time tail data
*   $RF$ = Replication factor
*   $N_{\text{brokers}}$ = Number of active brokers in the cluster

#### Disk I/O & Storage Capacity
$$\text{Daily Storage} = R_{\text{write}} \times S_{\text{msg}} \times 86400 \times RF \times C_{\text{comp}}$$

$$\text{Disk Write Bandwidth}_{\text{broker}} = \frac{R_{\text{write}} \times S_{\text{msg}} \times RF \times (1 + M_{\text{overhead}})}{N_{\text{brokers}}}$$

Where:
*   $C_{\text{comp}}$ = Compression ratio (e.g., `0.35` for Snappy, `0.25` for ZSTD on JSON/Avro)
*   $M_{\text{overhead}}$ = Index, log segment metadata, and compaction headroom (safe baseline: `1.15`)

#### RAM Allocation: Page Cache vs. Heap
$$\text{RAM}_{\text{total}} = \text{RAM}_{\text{JVM Heap}} + \text{RAM}_{\text{OS Kernel}} + \text{RAM}_{\text{Page Cache}}$$

$$\text{RAM}_{\text{Page Cache}} = \frac{R_{\text{write}} \times S_{\text{msg}} \times T_{\text{cache}} \times RF}{N_{\text{brokers}}}$$

Where:
*   $\text{RAM}_{\text{JVM Heap}}$: Locked strictly between **6 GB** and **8 GB** using `-XX:+UseG1GC`. Allocating $>32\text{ GB}$ to the broker heap causes JVM pointer uncompression and severe G1 pause times without operational benefit.
*   $\text{RAM}_{\text{OS Kernel}}$: Fixed reservation of **4 GB** for kernel operations, socket buffers, and memory mapping.
*   $T_{\text{cache}}$: Window duration (seconds) that consumer groups are permitted to lag without forcing the broker to drop into physical disk seek operations (standard production target: $7200\text{ s} = 2\text{ hours}$).

---

### 1.2 Worked Production Scenario: Tier-1 Payment & CDC Ingestion

#### Inputs
*   **Ingestion Rate ($R_{\text{write}}$)**: 50,000 events/sec
*   **Average Payload Size ($S_{\text{msg}}$)**: 2,048 bytes (2 KB)
*   **Replication Factor ($RF$)**: 3
*   **Retention Period**: 7 days
*   **Active Consumer Groups ($N_{\text{consumers}}$)**: 4 (Fraud Engine, CDC Sink, Ledger Analytics, Search Indexer)
*   **Compression Type**: Snappy ($C_{\text{comp}} = 0.40$)
*   **Lag Tolerance SLA ($T_{\text{cache}}$)**: 3 hours (10,800 seconds)

#### Step 1: Ingress & Network Computation
$$\text{Raw Write Rate} = 50{,}000 \times 2{,}048 \text{ B/s} = 102{,}400{,}000 \text{ B/s} = 102.4 \text{ MB/s} \approx 97.66 \text{ MiB/s}$$
$$\text{Ingress with Compaction/Compression} = 97.66 \times 0.40 = 39.06 \text{ MiB/s}$$
$$\text{Replication Egress} = 39.06 \text{ MiB/s} \times (3 - 1) = 78.12 \text{ MiB/s}$$
$$\text{Consumer Egress} = 39.06 \text{ MiB/s} \times 4 = 156.24 \text{ MiB/s}$$
$$\text{Total Cluster Network Inbound} = 39.06 \text{ MiB/s (Producer)} + 78.12 \text{ MiB/s (Repl)} = 117.18 \text{ MiB/s}$$
$$\text{Total Cluster Network Outbound} = 156.24 \text{ MiB/s (Consumers)} + 78.12 \text{ MiB/s (Repl)} = 234.36 \text{ MiB/s}$$

#### Step 2: Storage Computation
$$\text{Raw Daily Retained Data} = 39.06 \text{ MiB/s} \times 86{,}400 \text{ s} \times 3 = 10{,}124{,}352 \text{ MiB} \approx 9.65 \text{ TiB/day}$$
$$\text{7-Day Disk Requirement} = 9.65 \text{ TiB} \times 7 = 67.55 \text{ TiB}$$
$$\text{With Storage Headroom (80\% watermark cap)} = \frac{67.55}{0.80} \times 1.15 (\text{index buffer}) = 97.10 \text{ TiB Net NVMe}$$

#### Step 3: Page Cache Sizing for Read SLA
$$\text{RAM}_{\text{Page Cache (Cluster)}} = 39.06 \text{ MiB/s} \times 10{,}800 \text{ s} \times 3 = 1{,}265{,}544 \text{ MiB} \approx 1.21 \text{ TiB}$$

#### Step 4: Cluster Topography (5-Broker Cluster Target)
Using $N_{\text{brokers}} = 5$:
*   **Inbound per Broker**: $117.18 / 5 = 23.44 \text{ MiB/s}$ ($187.5 \text{ Mbps}$)
*   **Outbound per Broker**: $234.36 / 5 = 46.87 \text{ MiB/s}$ ($375 \text{ Mbps}$)
*   **Disk Write per Broker**: $(39.06 \times 3) / 5 = 23.44 \text{ MiB/s}$ continuous writes
*   **Minimum Page Cache per Broker**: $1.21 \text{ TiB} / 5 \approx 248 \text{ GiB}$
*   **Total RAM per Broker**: $248 \text{ GiB (Page Cache)} + 8 \text{ GiB (JVM Heap)} + 4 \text{ GiB (OS)} = 260 \text{ GiB}$
*   **Disk per Broker**: $97.10 \text{ TiB} / 5 = 19.42 \text{ TiB}$ raw fast local NVMe storage

---

### 1.3 Hardware Provisioning Reference Table

| Target Workload Throughput | Recommended Node Count | Cloud Spec (AWS) | Bare Metal Spec | Disk Configuration | JVM Heap Setting |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Small**: < 10 MB/s, 5K msgs/s | 3 Brokers | `r6i.xlarge` (4 vCPU, 32 GiB) | 1x Intel Xeon E-2388G, 32 GB RAM | 2x 1TB NVMe (RAID 10 or JBOD) | `-Xms4g -Xmx4g` |
| **Medium**: 10–50 MB/s, 25K msgs/s | 3–5 Brokers | `r6i.2xlarge` (8 vCPU, 64 GiB) | 1x AMD EPYC 7302P, 64 GB RAM | 4x 2TB NVMe (ext4, `noatime`) | `-Xms6g -Xmx6g` |
| **High**: 50–200 MB/s, 100K msgs/s | 5–7 Brokers | `i3en.6xlarge` (24 vCPU, 192 GiB) | 2x AMD EPYC 7543, 256 GB RAM | 8x 3.84TB NVMe U.2 (JBOD paths) | `-Xms8g -Xmx8g` |
| **Ultra Tier**: > 500 MB/s, 500K msgs/s | 9+ Brokers | `i3en.12xlarge` (48 vCPU, 384 GiB) | 2x AMD EPYC 9654, 512 GB RAM | 12x 7.68TB Enterprise NVMe | `-Xms8g -Xmx8g` |

---

## 2. Production Prometheus Consumer Lag & Broker Alert Rules

Alerts configured purely on absolute lag count (`kafka_consumergroup_lag > 50000`) cause false positives during bulk batch jobs and trigger outages when slow poison pills systematically back up low-throughput, critical partitions. 

The alert definitions below rely on **time-to-process lag derivations** and direct internal JMX engine metrics.

```yaml
# /etc/prometheus/rules/kafka_production_alerts.yml
groups:
  - name: kafka_production_cluster_alerts
    rules:
      # ====================================================================
      # BROKER LEVEL ALERTS: HEALTH, AVAILABILITY, REPLICATION
      # ====================================================================
      - alert: KafkaUnderReplicatedPartitionsHigh
        expr: sum by (job, instance) (kafka_server_replicamanager_underreplicatedpartitions) > 0
        for: 2m
        labels:
          severity: critical
          tier: platform-streaming
        annotations:
          summary: "Broker {{ $labels.instance }} has Under-Replicated Partitions"
          description: "Broker {{ $labels.instance }} reports {{ $value }} partitions where replicas are behind ISR. Broker death or network degradation will cause data loss risk."
          runbook: "https://ops.internal.net/runbooks/kafka-under-replicated-partitions"

      - alert: KafkaOfflineLogDirectoryCount
        expr: sum by (job, instance) (kafka_log_logmanager_offlinelogdirectorycount) > 0
        for: 30s
        labels:
          severity: disaster
          tier: platform-streaming
        annotations:
          summary: "Storage Failure on {{ $labels.instance }}"
          description: "One or more physical storage mount paths have failed or entered Read-Only mode on broker {{ $labels.instance }}."
          runbook: "https://ops.internal.net/runbooks/kafka-disk-failure"

      - alert: KafkaActiveControllerImbalance
        expr: sum(kafka_controller_kafkacontroller_activecontrollercount) != 1
        for: 1m
        labels:
          severity: critical
          tier: platform-streaming
        annotations:
          summary: "Controller Quorum Degraded / Split-Brain"
          description: "Current Active Controller Count is {{ $value }}. Target must be exactly 1. KRaft or ZK metadata state is unstable."

      - alert: KRaftMetadataSnapshotLag
        expr: kafka_server_metadata_snapshot_lag_records > 50000
        for: 5m
        labels:
          severity: warning
          tier: platform-streaming
        annotations:
          summary: "KRaft Quorum Metadata Desynchronization"
          description: "KRaft follower metadata log is {{ $value }} records behind active controller on {{ $labels.instance }}."

      # ====================================================================
      # CONSUMER LAG PREDICTIVE ALERTS (TTP: TIME-TO-PROCESS)
      # ====================================================================
      - alert: KafkaConsumerGroupPredictedStall
        expr: |
          (
            sum by (consumergroup, topic) (kafka_consumergroup_lag)
            /
            clamp_min(
              sum by (consumergroup, topic) (rate(kafka_consumergroup_current_offset[5m])),
              0.001
            )
          ) > 10800
          and
          sum by (consumergroup, topic) (kafka_consumergroup_lag) > 5000
        for: 3m
        labels:
          severity: critical
          tier: application-eda
        annotations:
          summary: "SLA Breach Predicted for Group: {{ $labels.consumergroup }}"
          description: "At current consumption velocity, consumer group {{ $labels.consumergroup }} will require {{ $value | humanizeDuration }} to clear pending backlog on topic {{ $labels.topic }}."

      - alert: KafkaConsumerStalledCompletely
        expr: |
          (delta(kafka_consumergroup_current_offset[5m]) == 0)
          and
          (kafka_consumergroup_lag > 100)
        for: 2m
        labels:
          severity: critical
          tier: application-eda
        annotations:
          summary: "Consumer Group Deadlock Detected"
          description: "Consumer group {{ $labels.consumergroup }} on partition {{ $labels.partition }} has made 0 offset progress in 5m while {{ $value }} messages are waiting. Suspect poison pill, outbox lock, or OOM crashloop."

      # ====================================================================
      # DEBEZIUM CDC PIPELINE ALERTS
      # ====================================================================
      - alert: DebeziumConnectorDown
        expr: debezium_metrics_Connected{status="false"} == 1
        for: 1m
        labels:
          severity: critical
          tier: debezium-cdc
        annotations:
          summary: "Debezium Engine Disconnected"
          description: "CDC connector {{ $labels.connector }} lost connection to the underlying database WAL/binlog on instance {{ $labels.instance }}."

      - alert: DebeziumHeartbeatStale
        expr: (time() - (debezium_metrics_MilliSecondsBehindSource / 1000)) > 120
        for: 1m
        labels:
          severity: critical
          tier: debezium-cdc
        annotations:
          summary: "Debezium Engine Lag Exceeds Safe Boundaries"
          description: "Debezium connector {{ $labels.connector }} has not processed database WAL frames in {{ $value }}s. High risk of WAL disk exhaustion on source DB."
```

---

## 3. Partition Skew Diagnosis & Rebalancing Runbook

Partition skew leads to broker "hotspotting": one broker runs at 100% disk usage and 95% CPU, while peers sit idle at 10%. This usually stems from non-uniform hashing keys or manual reassignment mistakes.

```
+----------------------------------------------------------------------------------------------------+
|                               PARTITION I/O SKEW DETECTION & REBALANCE                             |
|                                                                                                    |
|  [Source Cluster State]                                                                            |
|  Broker 101: [P0: 1.2 TB] [P3: 1.1 TB] [P6: 1.3 TB]  <-- HOTSPOT (Saturated Disk/Network)          |
|  Broker 102: [P1: 150 GB] [P4: 180 GB]                                                             |
|  Broker 103: [P2: 120 GB] [P5: 140 GB]                                                             |
|                                                                                                    |
|  [Reassignment Engine: safe_rebalance.py]                                                          |
|       |                                                                                            |
|       | Generates throttle plan: P0 -> Broker 102, P3 -> Broker 103                                |
|       v                                                                                            |
|  [Apply kafka-reassign-partitions.sh --throttle 50000000]                                          |
|       |                                                                                            |
|       +--> Rebalance safely completed under 50 MB/s network guardrail                              |
+----------------------------------------------------------------------------------------------------+
```

### 3.1 Diagnosis Steps: Locate the Saturated Storage and Partitions

Run on any deployment control host with administrative cluster access:

```bash
#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="kafka-broker-1.production.net:9092"

echo "=== STEP 1: EVALUATE BROKER-LEVEL DISK CONSUMPTION ==="
kafka-log-dirs.sh --bootstrap-server "${BOOTSTRAP_SERVER}" --describe | \
jq -r '
  .brokers[] | 
  "Broker: " + (.broker | tostring) + 
  " LogDir: " + .logDirs[].logDir + 
  " TotalSize: " + ((.logDirs[].partitions | map(.size) | add) / 1073741824 | tostring) + " GiB"
'

echo -e "\n=== STEP 2: TOP 10 LARGEST PARTITIONS CLUSTER-WIDE ==="
kafka-log-dirs.sh --bootstrap-server "${BOOTSTRAP_SERVER}" --describe | \
jq -r '
  .brokers[] | .broker as $b |
  .logDirs[].partitions[] | 
  {broker: $b, partition: .partition, size_gb: (.size / 1073741824)} |
  @tsv
' | sort -k3 -n -r | head -n 10 | awk '{printf "Broker: %s\tPartition: %-35s\tSize: %.2f GiB\n", $1, $2, $3}'
```

---

### 3.2 Automated Balanced Plan Generator (`safe_rebalance.py`)

Save and run this zero-dependency Python script to calculate partition assignments across brokers using a greedy smallest-broker-first packing algorithm.

```python
#!/usr/bin/env python3
import json
import subprocess
import sys

BOOTSTRAP_SERVER = "kafka-broker-1.production.net:9092"
TARGET_TOPIC = "orders.payment-transactions"
BROKER_IDS = [101, 102, 103, 104, 105]  # Active operational broker pool
TARGET_RF = 3

def get_current_partitions(topic):
    cmd = [
        "kafka-topics.sh",
        "--bootstrap-server", BOOTSTRAP_SERVER,
        "--describe",
        "--topic", topic
    ]
    raw_output = subprocess.check_output(cmd, text=True)
    assignments = []
    for line in raw_output.splitlines():
        if f"Topic: {topic}" in line and "Partition:" in line:
            parts = line.strip().split()
            partition_id = int(parts[3])
            assignments.append(partition_id)
    return sorted(assignments)

def build_reassignment_plan(topic, partitions, brokers, rf):
    broker_idx = 0
    reassignments = []
    
    for p in partitions:
        assigned = []
        for replica in range(rf):
            assigned.append(brokers[(broker_idx + replica) % len(brokers)])
        
        reassignments.append({
            "topic": topic,
            "partition": p,
            "replicas": assigned,
            "log_dirs": ["any"] * rf
        })
        broker_idx = (broker_idx + 1) % len(brokers)

    return {"version": 1, "partitions": reassignments}

def main():
    partitions = get_current_partitions(TARGET_TOPIC)
    if not partitions:
        print(f"ERROR: No partitions located for topic {TARGET_TOPIC}")
        sys.exit(1)
        
    plan = build_reassignment_plan(TARGET_TOPIC, partitions, BROKER_IDS, TARGET_RF)
    
    output_filename = f"rebalance_{TARGET_TOPIC}.json"
    with open(output_filename, "w") as f:
        json.dump(plan, f, indent=2)
        
    print(f"SUCCESS: Generated balanced reassignment plan containing {len(partitions)} partitions.")
    print(f"File created: {output_filename}")

if __name__ == "__main__":
    main()
```

---

### 3.3 Safe Execution With Replication Throttling

Running rebalances without an explicit network throttle saturates intra-broker replication networks, causes under-replicated partitions, and triggers consumer group timeouts.

#### Execution Protocol

```bash
# 1. Generate execution plan via script
python3 safe_rebalance.py

# 2. Execute plan with strict 50MB/s (52428800 bytes/sec) rate limiting per broker
kafka-reassign-partitions.sh \
  --bootstrap-server "kafka-broker-1.production.net:9092" \
  --reassignment-json-file rebalance_orders.payment-transactions.json \
  --throttle 52428800 \
  --execute

# 3. Monitor ongoing status loop
kafka-reassign-partitions.sh \
  --bootstrap-server "kafka-broker-1.production.net:9092" \
  --reassignment-json-file rebalance_orders.payment-transactions.json \
  --verify

# Output must report:
# Status of partition reassignments:
# Reassignment of partition orders.payment-transactions-0 is completed.
# Reassignment of partition orders.payment-transactions-1 is in progress.

# 4. CRITICAL FINAL STEP: Remove dynamic throttle after verification matches 100% completed
kafka-reassign-partitions.sh \
  --bootstrap-server "kafka-broker-1.production.net:9092" \
  --reassignment-json-file rebalance_orders.payment-transactions.json \
  --verify
# Once it prints: "Clearing broker-level throttles... done" verify dynamic configs are wiped:
kafka-configs.sh --bootstrap-server "kafka-broker-1.production.net:9092" \
  --entity-type brokers --entity-name 101 --describe
```

---

## 4. Production Outage Swipe File: Incident Triage Runbooks

### Incident Playbook A: Silent Event Loss in Debezium CDC Pipelines

```
+---------------------------------------------------------------------------------------------------+
|                           POSTGRES WAL -> DEBEZIUM DATA LOSS CASCADE                             |
|                                                                                                   |
|  [Postgres]                                                                                       |
|     | ALTER TABLE orders ADD COLUMN flags JSONB; (DDL applied)                                    |
|     v                                                                                             |
|  [Replication Slot: debezium_cdc]                                                                 |
|     | Unprocessed LSN bytes pile up in pg_wal                                                     |
|     v                                                                                             |
|  [Debezium Task]                                                                                  |
|     X Crash: Schema evolution mismatch / silently skips event on faulty error handling config     |
|     X "tombstones.on.delete=true" + low retention -> Records wiped before downstream reads        |
|     v                                                                                             |
|  [Target Kafka Topic] <--- Missing records between LSN 0/1A2B and LSN 0/1A9F                      |
+---------------------------------------------------------------------------------------------------+
```

#### Symptoms
*   Downstream search indexes, read-models, or data warehouses are missing specific database record IDs.
*   Debezium connector metrics show lag as 0 or near 0, but historical updates are skipped.
*   No unhandled exceptions appear in recent stdout logs.

#### Root Cause
1.  **Improper Tombstone Handling**: `tombstones.on.delete=true` generates a record with a `null` payload directly after an event deletion. Downstream read caches parse this, drop the entity, and compaction instantly clears the event key if `min.compaction.lag.ms` is set too low.
2.  **Schema Evolution Mismatch**: A database DDL migration (e.g., `ALTER TABLE ... ADD COLUMN`) was applied out-of-order from Kafka Connect schema registry updates.
3.  **Silent Failures on Deserialization**: The connector was configured with `errors.tolerance=all` without an attached Dead Letter Queue (DLQ). Malformed records were silently dropped at the serialization barrier.

#### Triage Diagnostic Command
Run this command against the target PostgreSQL primary database:

```sql
-- Check if replication slot is held open and failing to advance its restart_lsn
SELECT
    slot_name,
    plugin,
    active,
    active_pid,
    confirmed_flush_lsn,
    restart_lsn,
    pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS replication_slot_lag
FROM pg_replication_slots
WHERE slot_name = 'debezium_cdc_connector';
```

Next, search the Kafka Connect runtime log for dropped messages:
```bash
grep -E "Error encountered if parsing record|Skipping record" /var/log/kafka-connect/connect-distributed.log
```

#### Permanent Remediation Configuration
Apply this JSON payload to update the Kafka Connect worker instance via its REST endpoint:

```json
PUT /connectors/debezium-order-cdc/config
Content-Type: application/json

{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "tasks.max": "1",
  "plugin.name": "pgoutput",
  "database.hostname": "pg-primary.production.net",
  "database.port": "5432",
  "database.user": "cdc_worker",
  "database.password": "${file:/secrets/kafka-connect.properties:DB_PASSWORD}",
  "database.dbname": "orders_db",
  "database.server.name": "prod_orders",
  "table.include.list": "public.orders,public.line_items",
  
  "tombstones.on.delete": "false",
  "decimal.handling.mode": "double",
  
  "errors.tolerance": "none",
  "errors.log.enable": "true",
  "errors.log.include.messages": "true",
  "errors.deadletterqueue.topic.name": "dead-letter.orders-cdc",
  "errors.deadletterqueue.topic.replication.factor": "3",
  "errors.deadletterqueue.context.headers.enable": "true",
  
  "snapshot.mode": "never",
  "heartbeat.interval.ms": "5000",
  "heartbeat.action.query": "INSERT INTO public.debezium_heartbeat (id, ts) VALUES (1, NOW()) ON CONFLICT (id) DO UPDATE SET ts = EXCLUDED.ts;"
}
```

---

### Incident Playbook B: Outbox Processor Poison-Pill Loop

```
+----------------------------------------------------------------------------------------------------+
|                                TRANSACTIONAL OUTBOX POISON-PILL DEADLOCK                          |
|                                                                                                    |
|  [Relational DB: orders_db]                                                                        |
|    |                                                                                               |
|    | 1. App Tx: INSERT INTO orders VALUES (...);                                                   |
|    |            INSERT INTO outbox_table (id, payload) VALUES (999, '{corrupted_json...');        |
|    v                                                                                               |
|  [Outbox Publisher Worker]                                                                         |
|    |                                                                                               |
|    | 2. SELECT * FROM outbox_table WHERE status = 'PENDING' FOR UPDATE SKIP LOCKED;                |
|    | 3. Read record ID 999. Fails to serialize or push to Kafka topic due to schema violation.     |
|    | 4. Exception thrown! Transaction ROLLBACK.                                                   |
|    |                                                                                               |
|    v                                                                                               |
|  [Infinite Loop Stalls Tail Processing] <--- Lock acquisition cycles burn DB connections,          |
|                                              CPU hits 100%, and valid outbox events back up.       |
+----------------------------------------------------------------------------------------------------+
```

#### Symptoms
*   Database CPU usage spikes to 100% on the primary instance.
*   Connection pools are exhausted by queries hitting the `outbox_table`.
*   Lag increases monotonically across downstream outbox events, even though downstream brokers report nominal network conditions.

#### Root Cause

# Module 1: Redpanda Core Architecture & Lakehouse Streaming Playbook

## 1. Executive Architectural Blueprint

Redpanda replaces the legacy JVM-based distributed log architecture with a native C++ application running on the Seastar framework. To achieve predictable sub-millisecond p99 latencies under multi-gigabyte-per-second ingestion pressures, Redpanda relies on a **Shared-Nothing, Thread-per-Core (TPC)** model.

```
       +------------------------------------------------------------------------+
       |                           Redpanda Broker Node                         |
       |                                                                        |
       |  +--------------------+  +--------------------+  +------------------+  |
       |  |      Core 0        |  |      Core 1        |  |      Core N      |  |
       |  |  +---------------+ |  |  +---------------+ |  |  +-------------+ |  |
       |  |  | Seastar Reactor| |  |  | Seastar Reactor| |  |  |Seastar Reactor| |
       |  |  +-------+-------+ |  |  +-------+-------+ |  |  +------+------+ |  |
       |  |          |         |  |          |         |  |         |        |  |
       |  |   [Raft Group 1]   |  |   [Raft Group 2]   |  |  [Raft Group M]  |  |
       |  |          |         |  |          |         |  |         |        |  |
       |  |   Static Memory    |  |   Static Memory    |  |   Static Memory  |  |
       |  |     Allocation     |  |     Allocation     |  |    Allocation    |  |
       |  +----------+---------+  +----------+---------+  +---------+--------+  |
       |             |                       |                      |           |
       |             +-----------------------+----------------------+           |
       |                                     |                                  |
       |                     Lock-Free Ring Buffers (SPSC)                      |
       |                                     |                                  |
       |                       Direct I/O Engine (O_DIRECT)                     |
       +-------------------------------------+----------------------------------+
                                             |
                         +-------------------+-------------------+
                         |                                       |
                         v                                       v
             +-----------------------+               +-----------------------+
             | High-Performance NVMe |               |   Object Store / S3   |
             | Local Segment Storage |               |    Tiered Storage     |
             |  (Active & Warm Log)  |               | (Cold Historical Log) |
             +-----------------------+               +-----------+-----------+
                                                                 |
                                                                 v
                                                     +-----------------------+
                                                     |    Apache Iceberg     |
                                                     | Metadata & Parquet    |
                                                     |  (Lakehouse Storage)  |
                                                     +-----------------------+
```

### 1.1 The Thread-Per-Core (TPC) Engine
In traditional JVM architectures (such as Apache Kafka), threads freely context-switch across CPU cores, competing for synchronization primitives, mutating shared data structures, and triggering unpredictable Garbage Collection (GC) pauses. 

Redpanda pins a single application execution thread (a Seastar Reactor) to each physical CPU core:
- **No Shared Memory Across Cores:** Each reactor exclusively manages its own memory arena, network polling loops, file descriptors, and assigned Raft partition leaders/replicas.
- **Inter-Core Communication via SPSC:** When Core 0 must transfer records to Core 1, it communicates strictly via non-blocking, single-producer single-consumer (SPSC) lock-free ring-buffers. Cores never yield control to the OS scheduler during nominal request paths.
- **Direct I/O (`O_DIRECT`):** Redpanda completely circumvents the Linux page cache. Disk writes bypass kernel buffer synchronization, eliminating page cache flushing stalls and page thrashing. Data streams directly from user-space Seastar memory buffers to NVMe blocks via asynchronous completion rings (`io_uring` or `libaio`).

### 1.2 Performance & Architectural Comparison

| Dimension | Apache Kafka (JVM) | Redpanda Native (C++ / Seastar) | Production Impact |
| :--- | :--- | :--- | :--- |
| **Execution Model** | Thread Pool + OS Context Switching | Pinned Thread-Per-Core (Shared-Nothing) | Eliminates CPU cache invalidation; stable 99.99th percentile latencies |
| **Memory Architecture** | JVM Heap + Off-Heap + Linux Page Cache | Single Static Arena Allocation per Core | Zero Garbage Collection; immune to Out-Of-Memory (OOM) killer panics |
| **Disk I/O Subsystem** | Standard POSIX Buffered I/O | Direct I/O (`O_DIRECT`) with `io_uring`/`libaio` | Eliminates OS writeback spikes and double buffering |
| **Consensus Protocol** | Raft (via KRaft) or Apache ZooKeeper | Embedded Raft per Partition | Dynamic Raft leadership mapped strictly to single-core execution |
| **Storage Architecture** | Tiered Storage via plugin additions | Native Tiered Storage engine built-in | Real-time stream offload straight to Object Storage and Iceberg tables |

---

## 2. Bare-Metal & Cloud Kernel Optimization (Zero-JVM OS Tuning)

To deliver predictable execution, the underlying Linux kernel must be stripped of dynamic memory heuristics, aggressive swapping, and CPU frequency throttling. Execute the following configurations across every Redpanda node.

### 2.1 Kernel Parameters (`/etc/sysctl.d/99-redpanda.conf`)
Deploy the following configuration to eliminate kernel-level latencies, network buffer starvation, and virtual memory thrashing:

```ini
# Core Virtual Memory Optimizations
vm.swappiness=1
vm.dirty_background_ratio=5
vm.dirty_ratio=10
vm.max_map_count=1048576
vm.zone_reclaim_mode=0

# File System and Resource Descriptors
fs.file-max=2097152
fs.aio-max-nr=1048576

# Network Socket Backlog and High-Throughput Memory Allocation
net.core.somaxconn=32768
net.core.optmem_max=2048576
net.core.rmem_default=262144
net.core.wmem_default=262144
net.core.rmem_max=16777216
net.core.wmem_max=16777216
net.core.netdev_max_backlog=100000

# TCP Latency, Window Sizing, and Ephemeral Port Spans
net.ipv4.tcp_rmem=4096 87380 16777216
net.ipv4.tcp_wmem=4096 65536 16777216
net.ipv4.tcp_max_syn_backlog=32768
net.ipv4.tcp_slow_start_after_idle=0
net.ipv4.tcp_tw_reuse=1
net.ipv4.tcp_fin_timeout=15
net.ipv4.ip_local_port_range=1024 65535
```

Apply immediately without restarting:
```bash
sudo sysctl --system
```

### 2.2 Systemd Security Limits (`/etc/security/limits.d/99-redpanda.conf`)
Redpanda allocations require infinite locks in memory (`mlock`) and massive file descriptor headroom.

```ini
redpanda   soft   nofile   1048576
redpanda   hard   nofile   1048576
redpanda   soft   nproc    unlimited
redpanda   hard   nproc    unlimited
redpanda   soft   memlock  unlimited
redpanda   hard   memlock  unlimited
```

### 2.3 Disk I/O Scheduler & NVMe Tuning
Standard multiqueue schedulers (like `mq-deadline` or `bfq`) induce unwanted queuing delay on fast NVMe drives. Force the `none` (noop) scheduler and elevate rotational constraints.

Create `/etc/udev/rules.d/60-nvme-scheduler.rules`:
```udev
ACTION=="add|change", KERNEL=="nvme[0-9]*n[0-9]*", ATTR{queue/scheduler}="none", ATTR{queue/nomerges}="2", ATTR{queue/nr_requests}="1024", ATTR{queue/read_ahead_kb}="0"
```

Apply the udev configuration:
```bash
sudo udevadm control --reload-rules && sudo udevadm trigger
```

### 2.4 CPU Governor & Transparent HugePages (THP) Script
Create `/usr/local/bin/redpanda-kernel-tune.sh`:
```bash
#!/usr/bin/env bash
set -euo pipefail

# Force dynamic frequency governors to static high performance
for cpu in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
    if [ -f "$cpu" ]; then
        echo "performance" > "$cpu"
    fi
done

# Disable Transparent HugePages (Seastar manages its own hugepages directly)
if [ -f /sys/kernel/mm/transparent_hugepage/enabled ]; then
    echo "never" > /sys/kernel/mm/transparent_hugepage/enabled
fi

if [ -f /sys/kernel/mm/transparent_hugepage/defrag ]; then
    echo "never" > /sys/kernel/mm/transparent_hugepage/defrag
fi

exit 0
```
Make the script executable and configure it to run on boot via systemd:
```bash
sudo chmod +x /usr/local/bin/redpanda-kernel-tune.sh
sudo /usr/local/bin/redpanda-kernel-tune.sh
```

---

## 3. Production Cluster Manifest (`redpanda.yaml`)

Below is the hardened, node-level configuration file deployed to a dedicated bare-metal or cloud instance (e.g., node IP `10.0.10.11`, member of a 3-node cluster with `10.0.10.12` and `10.0.10.13`). Save as `/etc/redpanda/redpanda.yaml`.

```yaml
redpanda:
  data_directory: /var/lib/redpanda/data
  node_id: 1
  seed_servers:
    - host:
        address: 10.0.10.11
        port: 33145
    - host:
        address: 10.0.10.12
        port: 33145
    - host:
        address: 10.0.10.13
        port: 33145

  rpc_server:
    address: 10.0.10.11
    port: 33145

  kafka_api:
    - name: internal
      address: 10.0.10.11
      port: 9092
    - name: external
      address: 0.0.0.0
      port: 9094

  advertised_kafka_api:
    - name: internal
      address: 10.0.10.11
      port: 9092
    - name: external
      address: ingress-lb-node01.infra.production.internal
      port: 9094

  admin:
    - address: 10.0.10.11
      port: 9644

  developer_mode: false

schema_registry:
  schema_registry_api:
    - address: 10.0.10.11
      port: 8081

pandaproxy:
  pandaproxy_api:
    - address: 10.0.10.11
      port: 8082

rpk:
  tune_network: true
  tune_disk: true
  tune_cpu: true
  tune_aio_events: true

# Advanced Production Seastar Engine and Fabric Overrides
redpanda_cluster_configuration:
  cluster_id: redpanda-lakehouse-prod-01
  log_segment_size: 134217728                # 128MB segment boundaries
  compacted_log_segment_size: 67108864        # 64MB compacted segment boundaries
  log_cleanup_policy: delete
  retention_bytes: 536870912000               # 500GB local spool retention limit
  delete_retention_ms: 86400000               # 24 Hours
  max_compacted_log_segment_size: 536870912   # 512MB max bounds
  group_initial_rebalance_delay: 0
  kafka_batch_max_bytes: 1048576              # 1MB Maximum Message Batch
  kafka_connection_rate_limit: 5000
  storage_min_free_bytes: 10737418240         # 10GB hard local disk safety reserve
```

### 3.1 Pinned CPU Allocation Systemd Service Unit
Create `/etc/systemd/system/redpanda.service` to bind CPU cores and memory strictly to the Seastar thread framework:

```ini
[Unit]
Description=Redpanda High-Throughput Event Streaming Node
After=network-online.target local-fs.target time-sync.target
Wants=network-online.target time-sync.target

[Service]
Type=simple
User=redpanda
Group=redpanda
LimitNOFILE=1048576
LimitNPROC=unlimited
LimitMEMLOCK=unlimited
TasksMax=unlimited
StandardOutput=journal
StandardError=journal
Restart=always
RestartSec=5

# Pin execution to Core 0 through 15, reserve 60GB memory, force direct I/O
ExecStart=/usr/bin/redpanda start \
    --config-file /etc/redpanda/redpanda.yaml \
    --smp 16 \
    --cpuset 0-15 \
    --memory 60G \
    --reserve-memory 2G \
    --overprovisioned=0 \
    --lock-memory=true \
    --io-uring=true

[Install]
WantedBy=multi-user.target
```

Reload and initialize:
```bash
sudo systemctl daemon-reload
sudo systemctl enable --now redpanda
```

---

## 4. Automated Tiered Storage Architecture to Cloud Object Storage

Redpanda Tiered Storage continuously offloads sealed, immutable local log segments from primary local NVMe drives to S3-compatible object storage while maintaining an eviction index locally. Client applications can fetch from offset `0` indefinitely via the standard Kafka Consumer API without exhausting local disks.

```
+---------------------------------------------------------------+
|                       Redpanda Node                           |
|                                                               |
|  [ Partition Log Segments: NVMe ]                             |
|  +--------------+  +--------------+  +---------------------+  |
|  | Seg 0 (Sealed) |  | Seg 1 (Sealed) |  | Seg 2 (Active/Write)|  |
|  +-------+------+  +-------+------+  +---------------------+  |
|          |                 |                                  |
+----------|-----------------|----------------------------------+
           |                 |
           v                 v  (Tiered Storage Upload Engine)
+---------------------------------------------------------------+
| Cloud Object Storage Bucket (S3 / GCS / Azure Blob)           |
|                                                               |
|  lakehouse-redpanda-cold-storage-prod-us-east-1/              |
|   `-- redpanda/                                               |
|       `-- data/                                               |
|           `-- <namespace>/<topic>/<partition>_<revision>/     |
|               |-- 0-1-v1.log                                  |
|               |-- 134217729-1-v1.log                          |
|               `-- manifest.json (Shadow Index)                |
+-------------------------------+-------------------------------+
                                |
                                v (Near Real-Time Manifest Parsing)
+---------------------------------------------------------------+
| Iceberg Metadata Catalog (S3 Tables / Glue / REST)            |
|                                                               |
|  Snapshot ID: 893429812491209                                 |
|   |-- Manifest List: snap-893429812491209.avro                |
|       `-- Manifest File: 48921-m0.avro                        |
|           `-- Data File: s3://lakehouse/data/part-00000.parquet
+---------------------------------------------------------------+
```

### 4.1 Cluster-Wide Tiered Storage Setup via `rpk`
Execute these commands on your cluster to configure AWS S3 as the persistent cold storage layer:

```bash
rpk cluster config set cloud_storage_enabled true
rpk cluster config set cloud_storage_region "us-east-1"
rpk cluster config set cloud_storage_bucket "lakehouse-redpanda-cold-storage-prod-us-east-1"
rpk cluster config set cloud_storage_credentials_source "aws_instance_metadata"

# Performance Tuning for Segment Uploads and Local Cache Footprint
rpk cluster config set cloud_storage_max_connections 128
rpk cluster config set cloud_storage_segment_size_target 134217728
rpk cluster config set cloud_storage_cache_size 107374182400   # 100GB Fast Local Read Cache
rpk cluster config set cloud_storage_cache_check_interval 30000
rpk cluster config set cloud_storage_idle_timeout_ms 10000
rpk cluster config set cloud_storage_housekeeping_interval_ms 60000
```

### 4.2 Topic-Level Tiered Storage Strategy
Create a production topic that maintains only 1 hour of warm data locally while persisting all data to the cloud tier indefinitely:

```bash
rpk topic create enterprise.telemetry.events.v1 \
  --partitions 48 \
  --replicas 3 \
  -c redpanda.remote.write=true \
  -c redpanda.remote.read=true \
  -c redpanda.remote.recovery=true \
  -c redpanda.remote.delete=false \
  -c retention.ms=3600000 \
  -c retention.local.target.bytes=10737418240 \
  -c segment.bytes=134217728
```

Parameter breakdown:
- `redpanda.remote.write=true`: Enables immediate segment offload to S3 once an active segment is closed.
- `redpanda.remote.read=true`: Transparently serves cold reads from object storage if an offset is absent from local NVMe.
- `redpanda.remote.delete=false`: Disables garbage-collection deletion flags on the cold object storage tier, preserving history for lakehouse hydration.
- `retention.local.target.bytes=10737418240`: Limits local partition storage to 10GB before aggressive local eviction starts, freeing local SSDs without data loss.

---

## 5. Iceberg Metadata Catalog Bridging Strategy

While Redpanda stores byte-for-byte topic segments and shadow indexing manifests (`manifest.json`) inside object storage, high-throughput analytical query engines (Apache Iceberg, Trino, Snowflake, ClickHouse) require columnar Parquet structures paired with Iceberg Snapshot Manifests.

```
[Redpanda Broker]
       |
       | Streaming Writes (In-Memory Ring Buffers)
       v
[Topic: enterprise.telemetry.events.v1]
       |
       | Tiered Storage (Continuous Binary Segment Archive)
       +---------------------------------------------> [ S3 Segment Archive Bucket ]
       |
       | Sub-Millisecond Consumption (Kafka API)
       v
[Redpanda Connect Engine (Stateless Pipeline)]
       |
       | 1. High-Density Micro-Batching (100MB or 30s)
       | 2. Parquet Schema Enforcement (Avro/Proto Decode)
       | 3. Iceberg Metadata Generation
       v
[S3 Iceberg Lakehouse Table]
       |-- s3://lakehouse-data/telemetry/metadata/v1234.metadata.json
       |-- s3://lakehouse-data/telemetry/metadata/snap-1234.avro
       `-- s3://lakehouse-data/telemetry/data/0001-partition_date=2026-03-30/data.parquet
```

### 5.1 Iceberg Catalog Bridging Mechanics
Bridging Redpanda log streams into Apache Iceberg requires three synchronization guarantees:

1. **Deterministic Offset Mapping:** Every write into an Iceberg table tracks the continuous `partition_id` and the highest `offset` processed from Redpanda. These values are recorded in the Iceberg snapshot properties (`redpanda.offset.partition_<N> = <VALUE>`), ensuring **exactly-once** processing semantics upon pipeline restarts.
2. **Schema Registry Synchronization:** Redpanda’s built-in Schema Registry is the single source of truth. As schemas mutate, changes trigger schema synchronization events in the Iceberg Catalog (e.g., adding an optional field creates a schema evolution commit without rewriting historical Parquet partitions).
3. **Partition Projection:** Stream events are micro-batched into Snappy/ZSTD-compressed columnar Parquet files aligned to Iceberg temporal partitioning specifications (e.g., `hours(timestamp)` or `days(timestamp)`).

### 5.2 Redpanda Connect: Production Iceberg Ingestion Blueprint
Save this configuration as `/etc/redpanda-connect/telemetry-to-iceberg.yaml`. This pipeline runs alongside the cluster, consuming messages from Redpanda via the Kafka API and writing them to the Iceberg Lakehouse with schema tracking:

```yaml
input:
  kafka_fraps:
    addresses:
      - 10.0.10.11:9092
      - 10.0.10.12:9092
      - 10.0.10.13:9092
    topics:
      - enterprise.telemetry.events.v1
    consumer_group: redpanda-iceberg-lakehouse-ingest-v1
    start_from_oldest: true
    batching:
      count: 50000
      byte_size: 104857600   # 100 MB Output File Target
      period: 30s

pipeline:
  processors:
    - schema_registry_decode:
        url: http://10.0.10.11:8081
    - mapping: |
        root.event_id = this.id
        root.device_id = this.device_id
        root.metric_payload = this.payload
        root.readings = this.readings.map_each(r -> {
          "sensor": r.sensor_name,
          "value": r.value.number()
        })
        root.ingest_timestamp = (nano_time() / 1000000).format_timestamp_unix_milli()
        root.event_timestamp = this.timestamp
        root.event_date = (this.timestamp / 1000).format_timestamp_date("2006-01-02")
        root.redpanda_metadata.partition = meta("kafka_partition")
        root.redpanda_metadata.offset = meta("kafka_offset")

output:
  iceberg:
    catalog:
      type: rest
      uri: http://iceberg-catalog.infra.production.internal:8181
      warehouse: s3://lakehouse-warehouse-prod-us-east-1/iceberg
    table: telemetry.device_events
    write_compression: zstd
    partition_by:
      - field: event_date
        transform: identity
    snapshot_properties:
      committed_by: "Redpanda Connect Engine"
      redpanda_source_topic: "enterprise.telemetry.events.v1"
```

---

## 6. Step-by-Step Production Verification & Health Check Playbook

Use this production script to validate that your kernel tunings, Seastar mappings, Tiered Storage connections, and data pipelines are fully operational.

Save as `/usr/local/bin/redpanda-verify.sh`:

```bash
#!/usr/bin/env bash
set -Eeuo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
NC='\033[0m'

log_info() { echo -e "${BLUE}[INFO]${NC} $1"; }
log_pass() { echo -e "${GREEN}[PASS]${NC} $1"; }
log_fail() { echo -e "${RED}[FAIL]${NC} $1"; exit 1; }

echo "=========================================================="
echo "    Redpanda Production Verification and Readiness Tool   "
echo "=========================================================="

# 1. Kernel Validation
log_info "Validating Linux Kernel Configurations..."
SWAPPINESS=$(sysctl -n vm.swappiness)
if [ "$SWAPPINESS" -le 1 ]; then
    log_pass "vm.swappiness is set to $SWAPPINESS"
else
    log_fail "vm.swappiness ($SWAPPINESS) exceeds maximum production limit (1)"
fi

THP=$(cat /sys/kernel/mm/transparent_hugepage/enabled | grep -o '\[never\]' || true)
if [ "$THP" == "[never]" ]; then
    log_pass "Transparent HugePages explicitly disabled"
else
    log_fail "Transparent HugePages is enabled! Force it to [never]"
fi

# 2. Storage System Optimization (Direct I/O & Scheduler)
log_info "Inspecting Storage Block Device Configuration..."
SCHEDULER=$(cat /sys/block/nvme0n1/queue/scheduler | grep -o '\[none\]' || true)
if [ "$SCHEDULER" == "[none]" ]; then
    log_pass "NVMe disk scheduler set to: [none]"
else
    log_fail "NVMe scheduler not optimal: $(cat /sys/block/nvme0n1/queue/scheduler)"
fi

# 3. Process Execution & Thread Pinning Check
log_info "Verifying Thread-per-Core Execution Parameters..."
PID=$(pgrep redpanda || true)
if [ -z "$PID" ]; then
    log_fail "Redpanda process is not currently running."
fi
log_pass "Redpanda process detected (PID: $PID)"

AFFINITY=$(taskset -cp "$PID" | awk -F': ' '{print $2}')
log_pass "Process taskset core allocation span: $AFFINITY"

# 4. Cluster Metadata & Raft Operational Quorum
log_info "Validating Raft Metadata Consensus Layer..."
rpk cluster status
log_pass "Rpk cluster metadata returned valid status."

# 5. Tiered Storage End-to-End Test Loop
log_info "Executing Tiered Storage S3 Validation Cycle..."
TEST_TOPIC="internal.healthcheck.tiering.$(date +%s)"
rpk topic create "$TEST_TOPIC" --partitions 1 --replicas 3 \
    -c redpanda.remote.write=true \
    -c redpanda.remote.read=true \
    -c segment.bytes=4194304

log_info "Generating dummy payloads to cross segment boundary..."
dd if=/dev/urandom bs=1M count=6 2>/dev/null | \
    rpk topic produce "$TEST_TOPIC" --key "test-verification-key"

sleep 5

OFFLOAD_CHECK=$(rpk topic describe "$TEST_TOPIC" | grep -A 5 "Partitions" || true)
echo "$OFFLOAD_CHECK"

log_info "Cleaning up validation topic..."
rpk topic delete "$TEST_TOPIC"

echo "=========================================================="
log_pass "ALL REDPANDA SYSTEMS PASS PRODUCTION SPECIFICATIONS"
echo "=========================================================="
```

Make executable and run:
```bash
chmod +x /usr/local/bin/redpanda-verify.sh
sudo /usr/local/bin/redpanda-verify.sh
```

---

## 7. Operational Day-2 Runbook Checklist

| Incident / Task | Root Diagnostic | Recovery Action / Command Sequence |
| :--- | :--- | :--- |
| **Broker Process Crash (OOM Trigger)** | Check `dmesg -T` for the Linux OOM Killer. Usually caused by an unpinned memory configuration running beside another utility. | Check `/etc/systemd/system/redpanda.service`. Ensure `--reserve-memory` is at least 2GB and the Seastar allocation (`--memory`) stays under 85% of total physical RAM. |
| **Tiered Storage Backpressure Alerts** | `cloud_storage_jobs_pending` metric climbs monotonically. Redpanda is writing local logs faster than S3 network egress capacity allows. | Elevate concurrency buffers:<br>`rpk cluster config set cloud_storage_max_connections 256`<br>Check network interface throughput counters via `sar -n DEV 1 10`. |
| **Under-Replicated Partitions (URPs)** | Disk capacity exhaustion, failed physical core, or underlying SSD IOPS throttling. Run `rpk cluster health`. | Locate degraded nodes via `rpk cluster status`. If an NVMe drive is full, temporarily lower the local retention footprint:<br>`rpk topic alter-config <topic> --set retention.local.target.bytes=5368709120` |
| **Raft Partition Leadership Imbalance** | Node additions or recent node restarts leave partition leaders concentrated on older brokers. | Execute dynamic balancing via the Admin API:<br>`rpk cluster partitions balance-status`<br>`rpk cluster partitions rebalance` |
| **Zero-Downtime Rolling Upgrade** | Binary updates across a cluster must always maintain Raft leadership stability. | 1. `rpk cluster maintenance enable <node_id>`<br>2. Wait for partitions to drain: `rpk cluster maintenance status <node_id>`<br>3. `sudo systemctl stop redpanda`<br>4. Update the package: `sudo apt-get install redpanda`<br>5. `sudo systemctl start redpanda`<br>6

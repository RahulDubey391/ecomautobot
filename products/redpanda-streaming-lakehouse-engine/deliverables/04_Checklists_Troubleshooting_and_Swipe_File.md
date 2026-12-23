# Module 4: Production Runbooks, Performance Benchmarks & Audit Rubrics

This module provides the production runbooks, operating checklists, performance tuning matrices, and capacity planning engines required to operate Redpanda and Redpanda Connect at scale. 

---

## 1. Hardened Pre-Flight Deployment Readiness Audit Rubric

Every production Redpanda node must be audited against this rubric before joining a live cluster. Score each item as **PASS** or **FAIL**. Any single failure blocks cluster promotion.

```
+---------------------------------------------------------------------------------------------------+
| PRE-FLIGHT AUDIT SPECIFICATION MATRIX                                                             |
+----------------------+------------------------------------+--------------------------+------------+
| Category             | Audit Target                       | Production Hardened Spec | Validation |
+----------------------+------------------------------------+--------------------------+------------+
| OS / Kernel          | sysctl: vm.max_map_count           | 262144 (minimum)         | PASS / FAIL|
| OS / Kernel          | sysctl: fs.file-max                | 2097152                  | PASS / FAIL|
| OS / Kernel          | sysctl: vm.swappiness              | 1                        | PASS / FAIL|
| OS / Kernel          | Transparent Huge Pages (THP)       | madvise or never         | PASS / FAIL|
| OS / Kernel          | CPU Governor                       | performance              | PASS / FAIL|
| Storage Engine       | Filesystem Type                    | XFS (Mandatory)          | PASS / FAIL|
| Storage Engine       | Mount Options                      | noatime,nodiratime,      | PASS / FAIL|
|                      |                                    | logbufs=8,logbsize=256k  |            |
| Storage Engine       | Block I/O Scheduler                | none (NVMe) / mq-deadline| PASS / FAIL|
| Redpanda Engine      | Seastar Thread-per-Core Pinning    | Enabled (rpk redpanda    | PASS / FAIL|
|                      |                                    | mode production)         |            |
| Redpanda Engine      | Developer Mode Status              | developer_mode: false    | PASS / FAIL|
| Network Layer        | NIC Multi-Queue (RSS) Binding      | Bound across all vCPUs   | PASS / FAIL|
| Network Layer        | sysctl: net.core.somaxconn         | 4096                     | PASS / FAIL|
| Schema Registry      | Compatibility Mode                 | BACKWARD or FULL         | PASS / FAIL|
| Tiered Storage (S3)  | Bucket Versioning                  | Disabled or Suspended    | PASS / FAIL|
| Tiered Storage (S3)  | IAM PutObject/GetObject/Delete     | Scoped, Zero KMS Lag     | PASS / FAIL|
+----------------------+------------------------------------+--------------------------+------------+
```

### Automated Pre-Flight Kernel & Hardware Audit Script

Run this verification script via an orchestrator (Ansible, Puppet, or SSM) across all prospective broker hosts:

```bash
#!/usr/bin/env bash
set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

echo "============================================================"
echo "Starting Redpanda Production Pre-Flight Kernel & Disk Audit"
echo "============================================================"

check_sysctl() {
    local param="$1"
    local expected="$2"
    local actual
    actual=$(sysctl -n "$param" 2>/dev/null || echo "MISSING")
    if [ "$actual" -eq "$expected" ] 2>/dev/null || [ "$actual" == "$expected" ]; then
        echo -e "[ ${GREEN}PASS${NC} ] sysctl $param is $actual"
    else
        echo -e "[ ${RED}FAIL${NC} ] sysctl $param is $actual (Expected: $expected)"
        exit 1
    fi
}

# 1. Sysctl Validations
check_sysctl "vm.max_map_count" 262144
check_sysctl "vm.swappiness" 1
check_sysctl "fs.file-max" 2097152
check_sysctl "net.core.somaxconn" 4096
check_sysctl "net.ipv4.tcp_max_syn_backlog" 4096

# 2. Transparent Hugepages Check
THP=$(cat /sys/kernel/mm/transparent_hugepage/enabled | grep -o '\[.*\]' | tr -d '[]')
if [[ "$THP" == "never" || "$THP" == "madvise" ]]; then
    echo -e "[ ${GREEN}PASS${NC} ] Transparent Huge Pages: $THP"
else
    echo -e "[ ${RED}FAIL${NC} ] Transparent Huge Pages is set to $THP (Expected: never or madvise)"
    exit 1
fi

# 3. CPU Governor Check
for cpu in /sys/devices/system/cpu/cpu[0-9]*/cpufreq/scaling_governor; do
    if [ -f "$cpu" ]; then
        gov=$(cat "$cpu")
        if [ "$gov" != "performance" ]; then
            echo -e "[ ${RED}FAIL${NC} ] CPU Governor for $cpu is $gov (Expected: performance)"
            exit 1
        fi
    fi
done
echo -e "[ ${GREEN}PASS${NC} ] CPU Governor set to performance across all cores"

# 4. Storage Engine Validation (Checks /var/lib/redpanda/data mount point)
DATA_DIR="/var/lib/redpanda/data"
if [ ! -d "$DATA_DIR" ]; then
    mkdir -p "$DATA_DIR"
fi

FS_TYPE=$(df -PT "$DATA_DIR" | tail -n 1 | awk '{print $2}')
if [ "$FS_TYPE" == "xfs" ]; then
    echo -e "[ ${GREEN}PASS${NC} ] Filesystem type for $DATA_DIR is XFS"
else
    echo -e "[ ${RED}FAIL${NC} ] Filesystem type for $DATA_DIR is $FS_TYPE (Must be XFS)"
    exit 1
fi

DISK_DEV=$(df -P "$DATA_DIR" | tail -n 1 | awk '{print $1}')
SCHED_PATH="/sys/class/block/$(basename "$DISK_DEV")/queue/scheduler"
if [ -f "$SCHED_PATH" ]; then
    SCHED=$(grep -o '\[.*\]' "$SCHED_PATH" | tr -d '[]')
    if [[ "$SCHED" == "none" || "$SCHED" == "mq-deadline" ]]; then
        echo -e "[ ${GREEN}PASS${NC} ] Disk I/O scheduler is $SCHED"
    else
        echo -e "[ ${RED}FAIL${NC} ] Disk I/O scheduler is $SCHED (Expected: none or mq-deadline)"
        exit 1
    fi
fi

echo "============================================================"
echo "Result: SYSTEM MEETS PRODUCTION LATENCY BASELINE REQUIREMENTS"
echo "============================================================"
```

---

## 2. Sub-Millisecond p99 Latency Optimization Matrix

Achieving sub-millisecond p99 latencies requires coordinating Linux kernel settings, Seastar asynchronous primitives, Redpanda core engine parameters, and Redpanda Connect pipeline buffering.

```
+----------------------------------------------------------------------------------------------------+
| P99 LATENCY CONFIGURATION MATRIX                                                                   |
+-------------------+-----------------------------------+---------------+----------------------------+
| Component         | Parameter                         | Target Value  | Performance Impact         |
+-------------------+-----------------------------------+---------------+----------------------------+
| Seastar Engine    | --smp                             | Auto (1/core) | Eliminates thread context  |
|                   |                                   |               | switching completely       |
| Seastar Engine    | --memory                          | 85% Host RAM  | Prevents OS swapping while |
|                   |                                   |               | locking DMA ring-buffers   |
| Seastar Engine    | --reserve-memory                  | 15% Host RAM  | Keeps kernel network stack |
|                   |                                   |               | free from starvation       |
| Redpanda Cluster  | append_threads                    | 2             | Bypasses Seastar polling   |
|                   |                                   |               | loop contention for IO     |
| Redpanda Cluster  | log_segment_size                  | 134217728     | 128MB: Decreases frequency |
|                   |                                   | (128 MiB)     | of file descriptor churn   |
| Redpanda Cluster  | cloud_storage_segment_size_target | 67108864      | 64MB: Optimizes parallel   |
|                   |                                   | (64 MiB)      | tiered uploads to object   |
|                   |                                   |               | storage without write stall|
| Redpanda Cluster  | rpc_server_listen_backlog         | 1024          | Prevents SYN drop spikes   |
| Redpanda Connect  | batching.count                    | 0             | Instantaneous push to      |
| (Stream Consumer) |                                   |               | broker, relies on window   |
| Redpanda Connect  | batching.period                   | 1ms           | Caps latency ceiling to 1ms|
| Producer Engine   | linger.ms                         | 0             | Direct flush to TCP buffer |
| Producer Engine   | acks                              | all           | Ensures zero message loss  |
| Producer Engine   | max.in.flight.requests.per.conn   | 5             | Keeps pipelining saturating|
|                   |                                   |               | the network without stalls |
+-------------------+-----------------------------------+---------------+----------------------------+
```

### Production Node Configuration: `/etc/redpanda/redpanda.yaml`

Deploy this production-tuned configuration to eliminate dynamic allocation overhead and pin your storage engine to direct I/O:

```yaml
redpanda:
  data_directory: /var/lib/redpanda/data
  node_id: 0
  rack: "us-east-1a"
  seed_servers:
    - host: { address: "10.0.1.10", port: 33145 }
    - host: { address: "10.0.1.11", port: 33145 }
    - host: { address: "10.0.1.12", port: 33145 }
  rpc_server:
    address: 0.0.0.0
    port: 33145
  kafka_api:
    - address: 0.0.0.0
      port: 9092
      name: internal
    - address: 0.0.0.0
      port: 9094
      name: external
  admin:
    - address: 0.0.0.0
      port: 9644
  
  # Latency & Hardware Optimization Directives
  developer_mode: false
  empty_seed_starts_cluster: false
  auto_create_topics_enabled: false
  enable_pid_file: true
  
  # Seastar Thread-Per-Core Resource Anchoring
  append_threads: 2
  log_segment_size: 134217728             # 128 MiB
  compacted_log_segment_size: 67108864    # 64 MiB
  max_compacted_log_segment_size: 536870912
  
  # Direct I/O and Flush Controls (Zero Linux Page Cache Interference)
  log_segment_size_min: 16777216          # 16 MiB
  cloud_storage_enable_segment_merging: true
  cloud_storage_segment_size_target: 67108864

  # Tiered Storage Configuration (Iceberg-Ready S3 Engine)
  cloud_storage_enabled: true
  cloud_storage_credentials_source: "aws_instance_metadata"
  cloud_storage_region: "us-east-1"
  cloud_storage_bucket: "lakehouse-redpanda-cold-storage"
  cloud_storage_max_connections: 50
  cloud_storage_segment_max_upload_interval_sec: 1800 # Force flush every 30m
  cloud_storage_housekeeping_interval_ms: 60000

schema_registry:
  schema_registry_api:
    - address: 0.0.0.0
      port: 8081

rpk:
  coredump_dir: /var/lib/redpanda/coredump
  enable_metrics_reporting: false
  tune_network: true
  tune_disk: true
  tune_cpu: true
  tune_aio_events: true
```

### High-Throughput / Ultra-Low-Latency Redpanda Connect Pipeline Configuration

Deploy this `redpanda-connect.yaml` configuration to balance sub-millisecond micro-batching with Apache Iceberg Parquet offloading:

```yaml
input:
  kafka_franz:
    seed_brokers: ["10.0.1.10:9092", "10.0.1.11:9092", "10.0.1.12:9092"]
    topics: ["telemetry.events.raw"]
    consumer_group: "lakehouse-ingest-group"
    client_id: "rp-connect-in-01"
    commit_period: 1s
    start_from_oldest: false

pipeline:
  threads: -1 # Matches processing threads to host CPU core count
  processors:
    - mapping: |
        root = this
        root.lakehouse_ingested_at = now()
        root.source_partition = meta("kafka_partition")
        root.source_offset = meta("kafka_offset")

output:
  broker:
    pattern: fan_out
    outputs:
      # Branch A: Sub-Millisecond Forwarding to Downstream Low-Latency Stream
      - kafka_franz:
          seed_brokers: ["10.0.1.10:9092", "10.0.1.11:9092", "10.0.1.12:9092"]
          topic: "telemetry.events.curated"
          max_in_flight: 10
          batching:
            count: 0
            period: 1ms # Strict 1ms latency ceiling
            
      # Branch B: Micro-batched Parquet generation staging for Iceberg Loader
      - aws_s3:
          bucket: "lakehouse-redpanda-staging"
          path: 'iceberg/raw/${! timestamp_format(now(), "2006/01/02/15") }/${! uuid_v4() }.json'
          compression: "gzip"
          batching:
            count: 50000
            byte_size: 33554432 # 32 MiB buffers
            period: 30s
            check: ""
```

---

## 3. Production Runbooks & Partition Troubleshooting Guides

### Runbook A: Raft Quorum Loss and Leadership Deadlock

#### 1. Severity: SEV-1
**Trigger**: Metric `redpanda_raft_leader_for_partitions` drops significantly below expected partition distribution, or client reports `LEADER_NOT_AVAILABLE` across multiple metadata refreshes.

#### 2. Root Cause Determination
Run the following operational inspection commands:

```bash
# Verify broker cluster membership and Raft health
rpk cluster status

# Locate unled partitions across all topics
rpk cluster partitions list --undetermined

# Check specific metadata status for a degraded topic
rpk redpanda admin partitions view telemetry.events.raw 0
```

#### 3. Mitigation & Recovery Procedure
If a node drops completely out of the quorum, Seastar cannot elect a new Raft leader without a simple majority ($N/2 + 1$).

*Step 1: Check if the broker daemon crashed or failed health endpoints:*
```bash
systemctl status redpanda
journalctl --unit=redpanda.service -n 100 --no-pager
```

*Step 2: If the dead node's disk is intact, restart the service:*
```bash
systemctl restart redpanda
# Tail Seastar system logs for consensus convergence
tail -f /var/log/redpanda/redpanda.log | grep -E "raft|consensus"
```

*Step 3: If the node suffers total hardware failure (unrecoverable loss), force cancel leadership tracking and prune dead node from consensus:*
```bash
# Identify dead broker node ID (e.g., node 2)
DEAD_NODE_ID=2

# Force remove the dead broker from the cluster state
rpk cluster member remove $DEAD_NODE_ID

# Inspect recovery partition-balancer reassignment
rpk cluster partitions show-rebalancer-status
```

*Step 4: Verify recovery:*
```bash
# Verify all partition leaders are successfully established
rpk cluster partitions list --under-replicated
```

---

### Runbook B: Partition Imbalance & Asymmetric Core Saturation

#### 1. Severity: SEV-2
**Trigger**: Metric `redpanda_cpu_busy_seconds_total` shows one Seastar core sustained at $>95\%$ utilization while sibling cores remain at $<30\%$.

#### 2. Root Cause Determination
Hot partition hash keys routing excessive write amplification to a single shard on a single broker.

```bash
# Check per-broker network write throughput
rpk cluster health

# Identify high-watermark disk usage disparity
rpk cluster partitions list --sort-by-size | head -n 25
```

#### 3. Mitigation & Shard Migration
Redpanda incorporates continuous partition rebalancing. If automatic balancer mode is disabled or throttled, trigger an intentional rebalance.

*Step 1: Reconfigure and trigger the continuous balancer:*
```bash
# Set continuous balancer mode to active
rpk cluster config set partition_autobalancing_mode "continuous"

# Lower balancer tick interval to initiate movement immediately
rpk cluster config set partition_autobalancing_tick_interval_ms 5000

# Cap max concurrent movements to prevent network saturation
rpk cluster config set partition_autobalancing_concurrent_moves 4
```

*Step 2: Monitor real-time partition movement progress:*
```bash
rpk cluster partitions show-rebalancer-status
```
*Expected Output:*
```json
{
  "rebalancer_status": "in_progress",
  "partitions_pending_movement": 12,
  "partitions_in_movement": 4,
  "bytes_moved_total": 42949672960
}
```

*Step 3: If a single partition has a hot key, re-shard the topic upstream by modifying client partition strategies, and horizontally rescale the partition count:*
```bash
# Expand topic partitions (e.g., increasing from 32 to 64)
rpk topic set-partitions telemetry.events.raw --num 64
```

---

### Runbook C: Stuck Consumer Group Partition Rebalances

#### 1. Severity: SEV-2
**Trigger**: Metric `redpanda_kafka_consumer_group_state` stays stuck in `PreparingRebalance` or `CompletingRebalance` for $>30$ seconds; consumer group lag escalates rapidly.

#### 2. Root Cause Determination
Misconfigured consumer heartbeat parameters, stop-the-world garbage collection in JVM-based consumers, or unhandled exceptions in consumer workers that fail to send `LeaveGroup` requests.

```bash
# Describe stuck consumer group
rpk group describe lakehouse-ingest-group

# Locate which member client ID holds an active lock without progress
rpk group describe lakehouse-ingest-group --members
```

#### 3. Mitigation & Resolution

*Step 1: Terminate the misbehaving client using the Client ID and Host identified:*
```bash
# If client host is unresponsive, force remove the member instance from consumer group
rpk group delete --group lakehouse-ingest-group
```
*(Note: If group is active, this fails; resolve by executing an instance ejection via Redpanda Admin API)*:

```bash
# Query the Admin API to pinpoint coordinating broker for this group
GROUP_COORDINATOR=$(curl -s http://127.0.0.1:9644/v1/cluster/kafka/consumer_groups/lakehouse-ingest-group | jq .coordinator)
echo "Coordinator Broker: $GROUP_COORDINATOR"

# Force trigger coordinator reassignment
curl -s -X POST "http://127.0.0.1:9644/v1/cluster/kafka/consumer_groups/lakehouse-ingest-group/rebalance"
```

*Step 2: Enforce client configuration changes on the consumer applications:*
```properties
# Upstream Client Properties Update
session.timeout.ms=45000
heartbeat.interval.ms=5000
max.poll.interval.ms=300000
max.poll.records=500
```

---

### Runbook D: Disk Watermark Breach (Local NVMe Storage Exhaustion)

#### 1. Severity: SEV-1
**Trigger**: Metric `redpanda_storage_disk_free_bytes` drops below 10% on any individual broker. Writes reject with `DISK_FULL` or `KAFKA_STORAGE_ERROR`.

```
Disk Utilization State Machine:
[Normal: < 80%] --> [Warning: 80%] --> [Local Retention Eviction: 85%] --> [Write Rejection: 95%]
```

#### 2. Immediate Emergency Mitigation Steps

*Step 1: Verify tiered storage offloading is current:*
```bash
# Ensure Tiered Storage uploads are running without error
rpk cluster status
tail -n 50 /var/log/redpanda/redpanda.log | grep cloud_storage
```

*Step 2: Dynamically force lower local retention to purge data already offloaded to S3:*
```bash
# Reduce local log retention to 2 hours globally
rpk cluster config set retention_local_target_ms_default 7200000

# Alternatively, configure topic-specific local retention targets:
rpk topic alter-config telemetry.events.raw \
  --set redpanda.local.retention.bytes=10737418240 \
  --set redpanda.local.retention.ms=7200000
```

*Step 3: Dynamically lower the disk reservation cutoff to release read-only lockdown:*
```bash
# Emergency reduction of disk space alert threshold to allow writes during purge
rpk cluster config set storage_min_free_bytes 5368709120 # 5 GiB
```

*Step 4: Check if uncompacted core dumps or old audit logs are filling root/data disks:*
```bash
find /var/lib/redpanda/coredump -type f -mtime +1 -delete
find /var/log/redpanda/ -type f -name "*.log.*" -mtime +2 -delete
```

---

## 4. Enterprise Sizing & Capacity Planning Calculation Engine

Calculate compute, storage, networking, and memory allocations using these deterministic production formulas.

```
+----------------------------------------------------------------------------------------------------+
| CAPACITY SIZING ENGINE FORMULARY                                                                   |
+--------------------------+-------------------------------------------------------------------------+
| Sizing Dimension         | Exact Operational Formula                                               |
+--------------------------+-------------------------------------------------------------------------+
| Network Ingress (MB/s)   | Ingress = DataRate_Peak * (1 + SafetyMargin)                            |
| Network Egress (MB/s)    | Egress = Ingress * (ReplicationFactor - 1) + (Ingress * NumConsumers)   |
| Core Allocation (Cores)  | Cores = Ceil( (Ingress + Egress) / PerCoreThroughputLimit_NVMe )        |
| NVMe Cache Capacity (GB) | Local_Storage = (Ingress * Retention_Local_Seconds * RF) / 1024         |
| Seastar Memory (GB)      | Host_RAM = (Cores * 2 GB) / 0.85                                        |
| Object Storage (Iceberg) | Cold_Storage_Monthly = Ingress * 86400 * 30 * CompressionFactor         |
+--------------------------+-------------------------------------------------------------------------+
```

### Reference Constants for Sizing

*   `PerCoreThroughputLimit_NVMe`: $100\text{ MB/s}$ combined throughput per physical Seastar core (conservative bound incorporating TLS + CRC checks).
*   `CompressionFactor`: $0.25$ when compressing JSON payload to Parquet via Redpanda Connect / Apache Iceberg; $0.40$ if using native zstd log segments.
*   `SafetyMargin`: Minimum $0.30$ ($30\%$ headroom over peak).

---

### Worked Production Architecture Example

#### Input Workload Profile
*   **Target Peak Write Ingestion**: $250\text{ MB/s}$ raw events.
*   **Total Independent Consumer Groups**: $3$ active consumers.
*   **Replication Factor (RF)**: $3$.
*   **Local High-Performance NVMe SLA**: $4\text{ hours}$ buffer.
*   **Lakehouse Tiered Retention SLA**: $365\text{ days}$ in Apache Iceberg on Amazon S3.

#### 1. Network Sizing Calculation
$$\text{Ingress} = 250\text{ MB/s} \times 1.30 = 325\text{ MB/s}$$

$$\text{Egress} = [325\text{ MB/s} \times (3 - 1)] + (325\text{ MB/s} \times 3) = 650 + 975 = 1,625\text{ MB/s}$$

$$\text{Total Node Network I/O Bandwidth} = \text{Ingress} + \text{Egress} = 1,950\text{ MB/s} \approx 15.6\text{ Gbps}$$

*Recommendation:* Nodes must be provisioned with **25 Gbps (SR-IOV / ENA)** network interfaces.

#### 2. Compute (Seastar Shard/Core) Sizing
$$\text{Total Cores across Cluster} = \left\lceil \frac{1,950\text{ MB/s}}{100\text{ MB/s per core}} \right\rceil = 20\text{ Physical Cores}$$

Split over a minimum fault-tolerant, high-availability baseline of $3$ brokers:
$$\text{Cores per Broker} = \left\lceil \frac{20}{3} \right\rceil = 7 \longrightarrow \text{Select next standard tier: } 8\text{ physical cores (16 vCPUs)}$$

#### 3. RAM Engine Allocation
Using the Seastar formula ($2\text{ GB}$ per physical core allocated to Seastar, with total host sizing leaving $15\%$ headroom for Linux OS and kernel slab caches):
$$\text{RAM}_{\text{Seastar}} = 8 \text{ cores} \times 2\text{ GB/core} = 16\text{ GB}$$
$$\text{Host RAM} = \frac{16\text{ GB}}{0.85} = 18.82\text{ GB} \longrightarrow \text{Select } 32\text{ GB Standard Profile}$$

#### 4. Storage Architecture (Two-Tier Model)

**Tier 1: Local High-Performance NVMe (Broker-Mounted XFS):**
$$\text{Local Storage} = 325\text{ MB/s} \times (4\text{ hours} \times 3,600\text{ seconds}) \times 3\text{ (RF)} = 14,040,000\text{ MB} \approx 14.04\text{ TB}$$
$$\text{Storage per Broker} = \frac{14.04\text{ TB}}{3} = 4.68\text{ TB (Usable NVMe)}$$
Adding a $20\%$ unallocated margin for local compaction and metadata operations:
$$\text{Target NVMe per Broker} = 4.68\text{ TB} \times 1.20 = 5.61\text{ TB} \longrightarrow \text{Provision } 2 \times 3.84\text{ TB NVMe in RAID-0 (Striped)}$$

**Tier 2: Cold Cloud Lakehouse Storage (Iceberg Tiered S3):**
$$\text{Daily Raw Ingestion} = 325\text{ MB/s} \times 86,400\text{ seconds} = 28,080,000\text{ MB} \approx 28.08\text{ TB/

# Module 4: Cluster Sizing Rubrics, GC Tuning & Production Troubleshooting

---

## 1. Capacity Planning Calculator & Hardware Sizing Rubric

Apache Pinot decouples query execution (Broker) from segment storage and active consumption (Server). Correctly sizing a production cluster requires calculating three distinct profiles: storage volume with index amplification, memory layout across Heap versus Off-Heap (MMAP), and processing capacity (vCPU) for both streaming ingestion and real-time scatter-gather query merging.

### 1.1 Mathematical Storage Sizing Formula

To determine total physical NVMe disk capacity ($S_{total}$) required across the Pinot Server tier:

$$S_{total} = \left[ \sum_{i=1}^{T} \left( D_{daily\_raw}^{(i)} \times (1 - C_{comp}^{(i)}) \times (1 + I_{overhead}^{(i)}) \times R^{(i)} \times H_{days}^{(i)} \right) \right] \times (1 + B_{headroom})$$

Where:
*   $D_{daily\_raw}^{(i)}$: Raw uncompressed daily input data volume (GB/day) for table $i$.
*   $C_{comp}^{(i)}$: Columnar compression efficiency ratio (typically $0.65$ to $0.80$, meaning data shrinks by $65\text{--}80\%$).
*   $I_{overhead}^{(i)}$: Index amplification factor (Forward Index, Inverted Index, Range, Null Vector, Bloom Filter, Star-Tree). Typically $0.30$ to $0.60$ ($30\text{--}60\%$ added storage).
*   $R^{(i)}$: Table replication factor (Production standard: $R \ge 3$).
*   $H_{days}^{(i)}$: Retention period in days for the real-time or hybrid tier.
*   $B_{headroom}$: Disk failure buffer, OS paging space, and immutability swap cushion (Hard requirement: $0.30$, i.e., $30\%$).

#### Star-Tree Index Amplification Calculation
When defining Star-Tree indexes, account for additional space per pre-aggregated cube:

$$I_{star\_tree} = S_{base\_segment} \times \left( \prod_{d=1}^{M} \frac{|U_d|}{\kappa_d} \right) \times A_{metrics}$$

Where $|U_d|$ is unique dimension cardinality, $\kappa_d$ is the bucketing factor, and $A_{metrics}$ is the aggregation function storage footprint ($8\text{ bytes per metric for SUM/MAX/MIN}$, variable for HyperLogLog / Theta Sketches). Bound star-tree amplification by setting `maxLeafRecords` between $10,000$ and $100,000$.

---

### 1.2 Pinot Server Sizing Matrix (Storage & Ingestion Tier)

The following matrix assumes an average event size of $1\text{ KB}$, standard production indexing (Inverted on Filter Columns, Bloom filter on primary ID, Range on timestamp), and replication factor $R=3$.

| Streaming Ingestion Rate | Daily Uncompressed Volume | Retention Window | Usable Segment Footprint ($R=3$) | Total NVMe Required ($30\%$ Headroom) | Pinot Server Cluster Blueprint | Off-Heap vs. Heap Allocation |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **$10,000\text{ msgs/sec}$** | $864\text{ GB/day}$ | $7\text{ Days}$ | $3.62\text{ TB}$ | **$5.18\text{ TB}$** | $4\times\text{ Nodes}$<br>$(16\text{ vCPU}, 64\text{ GB RAM})$ | Heap: $16\text{ GB}$<br>Off-Heap: $40\text{ GB}$<br>OS/Buffer: $8\text{ GB}$ |
| **$50,000\text{ msgs/sec}$** | $4.32\text{ TB/day}$ | $14\text{ Days}$ | $36.28\text{ TB}$ | **$51.84\text{ TB}$** | $8\times\text{ Nodes}$<br>$(32\text{ vCPU}, 128\text{ GB RAM})$ | Heap: $32\text{ GB}$<br>Off-Heap: $80\text{ GB}$<br>OS/Buffer: $16\text{ GB}$ |
| **$100,000\text{ msgs/sec}$**| $8.64\text{ TB/day}$ | $30\text{ Days}$ | $155.52\text{ TB}$| **$222.17\text{ TB}$**| $16\times\text{ Nodes}$<br>$(64\text{ vCPU}, 256\text{ GB RAM})$ | Heap: $32\text{ GB}$<br>Off-Heap: $192\text{ GB}$<br>OS/Buffer: $32\text{ GB}$ |
| **$250,000\text{ msgs/sec}$**| $21.60\text{ TB/day}$| $30\text{ Days}$ | $388.80\text{ TB}$| **$555.42\text{ TB}$**| $32\times\text{ Nodes}$<br>$(64\text{ vCPU}, 256\text{ GB RAM})$ | Heap: $48\text{ GB}$<br>Off-Heap: $176\text{ GB}$<br>OS/Buffer: $32\text{ GB}$ |
| **$500,000\text{ msgs/sec}$**| $43.20\text{ TB/day}$| $60\text{ Days}$ | $1,555.2\text{ TB}$| **$2.22\text{ PB}$** | $64\times\text{ Nodes}$<br>$(64\text{ vCPU}, 512\text{ GB RAM})$ | Heap: $64\text{ GB}$<br>Off-Heap: $384\text{ GB}$<br>OS/Buffer: $64\text{ GB}$ |

---

### 1.3 Pinot Broker Sizing Matrix (Query Scatter-Gather Tier)

Pinot Brokers maintain segment routing tables, fan out queries to Servers, and perform final merging, sorting, and limit operations.

$$Broker_{vCPU} = \left\lceil \frac{QPS_{peak} \times \left(T_{scatter\_gather} + (N_{servers} \times C_{network\_overhead})\right)}{1000} \right\rceil \times 1.5$$

$$Broker_{Heap} = \left[ QPS_{concurrency} \times Limit_{avg} \times RowSize_{bytes} \times 2.5 \right] + MetadataFootprint$$

| Sustained Query Load (QPS) | 99th Latency Target | Server Cluster Size | Minimum Broker Instances | Broker Machine Specifications | Recommended Broker Heap |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **$\le 100\text{ QPS}$** | $< 50\text{ ms}$ | $4\text{ to }8\text{ Nodes}$ | $2\times\text{ Brokers}$ (HA) | $8\text{ vCPU}, 32\text{ GB RAM}$ | $16\text{ GB Heap}$ |
| **$100\text{ to }500\text{ QPS}$** | $< 100\text{ ms}$ | $8\text{ to }16\text{ Nodes}$ | $4\times\text{ Brokers}$ | $16\text{ vCPU}, 64\text{ GB RAM}$ | $32\text{ GB Heap}$ |
| **$500\text{ to }2,000\text{ QPS}$** | $< 150\text{ ms}$ | $16\text{ to }32\text{ Nodes}$| $8\times\text{ Brokers}$ | $32\text{ vCPU}, 64\text{ GB RAM}$ | $40\text{ GB Heap}$ |
| **$> 2,000\text{ QPS}$** | $< 250\text{ ms}$ | $32+\text{ Nodes}$ | $16+\times\text{ Brokers}$ (Behind NLB) | $32\text{ vCPU}, 128\text{ GB RAM}$ | $64\text{ GB Heap}$ |

---

### 1.4 Controller and Minion Sizing Guidelines

*   **Pinot Controller (Metadata & Helix Cluster Management):**
    *   Deploy 3 nodes in an active-standby quorum using Apache Helix and Zookeeper.
    *   *Standard Spec:* $8\text{ vCPU}, 32\text{ GB RAM}$, with $16\text{ GB Heap}$.
    *   *Disk Requirement:* Controllers write segment metadata and manage table definitions. Standard $200\text{ GB}$ root SSD is sufficient. If controller-based segment validation tasks run frequently, ensure $500\text{ GB}$ NVMe scratch disk.
*   **Pinot Minion (Offline Aggregation, Compaction & Purges):**
    *   Minions execute segment merging, rollups, real-time-to-offline validation tasks, and primary key deduplication passes.
    *   *Worker Size:* $16\text{ vCPU}, 64\text{ GB RAM}$, ephemeral NVMe storage equal to $3\times$ the largest single table partition size (e.g., $1\text{ TB}$ NVMe).

---

## 2. Off-Heap Memory Allocation Matrix & OS Tuning

Pinot uses Memory-Mapped Files (`mmap`) extensively for segment operations. Forward indexes, inverted indexes, and dictionary files are loaded into off-heap memory through virtual memory mapping. If the OS memory configuration or the JVM's direct memory limits are configured incorrectly, the process will crash with `SIGSEGV`, `Out of Memory Error: Direct buffer memory`, or system-wide memory thrashing.

```
+-------------------------------------------------------------------------+
|                        TOTAL PHYSICAL SYSTEM RAM                        |
+------------------------------------+------------------------------------+
|            JVM PROCESS             |           PAGE CACHE / OS          |
|  +-------------------------------+ |  +-------------------------------+ |
|  |     MANAGED JVM HEAP          | |  |       OS KERNEL & BUFFERS     | |
|  |  - Active Ingestion Buffers   | |  |  - Kernel TCP Buffers         | |
|  |  - Real-time Consuming Segs   | |  |  - Slab Allocations           | |
|  |  - Intermediate Query State   | |  |                               | |
|  +-------------------------------+ |  +-------------------------------+ |
|  |       OFF-HEAP DIRECT         | |  |      MMAP SEGMENT CACHE       | |
|  |  - FST / Text Indices         | |  |  - Immutable Segment Files    | |
|  |  - Netty ByteBuf Pools        | |  |  - Forward / Inverted Indices | |
|  |  - Star-Tree Cube Aggregates  | |  |  - Dictionary Encodings       | |
|  +-------------------------------+ |  +-------------------------------+ |
+------------------------------------+------------------------------------+
```

### 2.1 Complete Linux Kernel `/etc/sysctl.conf` Configuration

Paste these kernel directives onto every Pinot Server and Broker node to avoid MMAP mapping limits and ensure low-latency network I/O:

```ini
# /etc/sysctl.conf - Apache Pinot Production Tuning

# Maximum open memory map areas per process (Pinot maps thousands of segment index files)
vm.max_map_count = 10485760

# Reduce aggressive swapping; favor memory preservation for mmap page caches
vm.swappiness = 1

# Dirty memory ratios: Flush early and continuously to NVMe to avoid large write stalls
vm.dirty_background_ratio = 5
vm.dirty_ratio = 10

# Disable Transparent Huge Pages (THP) compaction disruptions
# Add "transparent_hugepage=never" to kernel bootline or runtime disable:
# echo never > /sys/kernel/mm/transparent_hugepage/enabled
# echo never > /sys/kernel/mm/transparent_hugepage/defrag

# Max open file descriptors across the OS
fs.file-max = 2097152

# Network socket buffer max allocation for high-throughput Kafka ingestion & broker fan-out
net.core.rmem_max = 67108864
net.core.wmem_max = 67108864
net.core.rmem_default = 33554432
net.core.wmem_default = 33554432
net.core.somaxconn = 32768
net.core.netdev_max_backlog = 10000

# TCP window sizing and keepalive
net.ipv4.tcp_rmem = 4096 87380 33554432
net.ipv4.tcp_wmem = 4096 65536 33554432
net.ipv4.tcp_tw_reuse = 1
net.ipv4.tcp_fin_timeout = 15
net.ipv4.tcp_max_syn_backlog = 16384

# Enable ephemeral port capacity for heavy broker-to-server fanouts
net.ipv4.ip_local_port_range = 1024 65535
```

Apply immediately:
```bash
sudo sysctl -p
```

### 2.2 System Limits `/etc/security/limits.d/99-pinot.conf`

```text
pinot   soft   nofile    1048576
pinot   hard   nofile    1048576
pinot   soft   nproc     524288
pinot   hard   nproc     524288
pinot   soft   memlock   unlimited
pinot   hard   memlock   unlimited
pinot   soft   core      unlimited
pinot   hard   core      unlimited
```

---

### 2.3 Off-Heap Calculation Matrix Formula

For a node with physical memory $M_{physical}$:

1.  **OS & Page Cache Reservation ($M_{OS}$):**
    $$M_{OS} = \max(8\text{ GB}, M_{physical} \times 0.10)$$
2.  **Heap Allocation ($M_{Heap}$):**
    *   *Broker:* $M_{Heap} = \min(64\text{ GB}, M_{physical} \times 0.50)$
    *   *Server:* $M_{Heap} = \min(48\text{ GB}, M_{physical} \times 0.25)$
    *(Real-time consuming segments buffer rows in heap before flushing. Allocate $1\text{ GB}$ of heap per $1\text{ million}$ consuming records across concurrent partitions).*
3.  **JVM Direct Memory (`-XX:MaxDirectMemorySize`):**
    $$M_{Direct} = M_{physical} - M_{Heap} - M_{OS}$$
    This direct memory region accommodates Netty frame pooling, off-heap dictionaries, and custom aggregation scratch buffers.

---

## 3. JVM G1GC Production Configuration Swipe File

Pinot real-time engines experience continuous small allocations (deserializing Kafka JSON/Avro records) paired with transient allocations (large aggregation arrays for user queries). Standard parallel collectors trigger latency-killing Stop-The-World (STW) pauses. Use the **Garbage-First (G1) Garbage Collector** configured to prevent full heap fragmentation and manage humongous object allocations.

### 3.1 Pinot Server JVM Configuration (JDK 17 / JDK 21)

Place these environment options in `/etc/default/pinot-server` or within your Docker container entrypoint:

```bash
export JAVA_HOME="/usr/lib/jvm/java-17-openjdk-amd64"
export PINOT_SERVER_OPTS=" \
  -server \
  -Xms32g \
  -Xmx32g \
  -XX:MaxDirectMemorySize=80g \
  -XX:+UseG1GC \
  -XX:G1HeapRegionSize=32m \
  -XX:MaxGCPauseMillis=50 \
  -XX:InitiatingHeapOccupancyPercent=45 \
  -XX:G1ReservePercent=15 \
  -XX:G1PeriodicGCInterval=0 \
  -XX:G1MixedGCCountTarget=8 \
  -XX:G1OldCSetRegionThresholdPercent=10 \
  -XX:SurvivorRatio=8 \
  -XX:MaxTenuringThreshold=15 \
  -XX:ParallelGCThreads=32 \
  -XX:ConcGCThreads=8 \
  -XX:+ParallelRefProcEnabled \
  -XX:+AlwaysPreTouch \
  -XX:+UseNUMA \
  -Dpinot.server.instance.realtime.alloc.offheap=true \
  -XX:+UnlockDiagnosticVMOptions \
  -XX:GuaranteedSafepointInterval=0 \
  -XX:+HeapDumpOnOutOfMemoryError \
  -XX:HeapDumpPath=/var/log/pinot/pinot_server_oom.hprof \
  -Xlog:gc*,gc+phases=debug,gc+safepoint=info:file=/var/log/pinot/pinot_gc.log:time,uptime,pid:filecount=10,filesize=100M"
```

### 3.2 Pinot Broker JVM Configuration (JDK 17 / JDK 21)

Brokers manage high-concurrency request/response buffers and do not host segment columnar files. Configure for rapid collection of short-lived query result objects:

```bash
export JAVA_HOME="/usr/lib/jvm/java-17-openjdk-amd64"
export PINOT_BROKER_OPTS=" \
  -server \
  -Xms32g \
  -Xmx32g \
  -XX:MaxDirectMemorySize=24g \
  -XX:+UseG1GC \
  -XX:G1HeapRegionSize=16m \
  -XX:MaxGCPauseMillis=30 \
  -XX:InitiatingHeapOccupancyPercent=40 \
  -XX:G1ReservePercent=20 \
  -XX:ParallelGCThreads=16 \
  -XX:ConcGCThreads=4 \
  -XX:+ParallelRefProcEnabled \
  -XX:+AlwaysPreTouch \
  -XX:+UseNUMA \
  -XX:+HeapDumpOnOutOfMemoryError \
  -XX:HeapDumpPath=/var/log/pinot/pinot_broker_oom.hprof \
  -Xlog:gc*,gc+phases=debug:file=/var/log/pinot/pinot_broker_gc.log:time,uptime,pid:filecount=5,filesize=100M"
```

### 3.3 Flag Explanations & Operational Rationale

*   `-XX:G1HeapRegionSize=32m`: Increases region size to the maximum allowed. This stops incoming streaming record batches ($2\text{ to }10\text{ MB}$) from being tagged as "Humongous Objects," which are allocated directly into the old generation, bypass eden spaces, and trigger premature concurrent marking cycles.
*   `-XX:MaxGCPauseMillis=50`: Informs the G1GC heuristic engine to size young generation dynamically to target less than $50\text{ ms}$ pause duration.
*   `-XX:InitiatingHeapOccupancyPercent=45`: Lowers the threshold (default is $45$, often drifting higher in newer JVMs) to trigger background GC cycles earlier, preventing Old Generation exhaust under bursty query volume.
*   `-XX:G1ReservePercent=15`: Raises false-floor buffer from $10\%$ to $15\%$ to absorb unexpected spikes during large segment merges without falling back to a Stop-The-World Full GC.
*   `-XX:+AlwaysPreTouch`: Zeroes all allocated memory pages during process startup. Prevents page fault overhead during runtime execution under peak load.

---

## 4. Segment Balancing & Storage Health Audit SQL/API Swipes

### 4.1 Production Cluster Health Validation Script

Run this executable shell script on the management bastion host to identify unbalanced nodes, offline partitions, and mismatched Helix IdealStates.

```bash
#!/usr/bin/env bash
set -euo pipefail

PINOT_CONTROLLER_URL="http://pinot-controller.internal.net:9000"
TABLE_NAME="user_click_events_REALTIME"

echo "=== [1] AUDITING TABLE STATE & SEGMENT BALANCE ==="
curl -s -X GET "${PINOT_CONTROLLER_URL}/tables/${TABLE_NAME}/idealstate" \
  | jq -r '.records[] | to_entries[] | "\(.key) -> Instances: \(.value | keys | join(","))"' \
  | head -n 20

echo "=== [2] CHECKING SEGMENT STATUS DISCREPANCIES (EXTERNALVIEW vs IDEALSTATE) ==="
OFFLINE_SEGMENTS=$(curl -s -X GET "${PINOT_CONTROLLER_URL}/tables/${TABLE_NAME}/leadertoken" || true)

curl -s -X GET "${PINOT_CONTROLLER_URL}/debug/tables/${TABLE_NAME}" | jq '{
  tableName: .tableName,
  segmentCount: .segmentNumbers,
  unassignedSegments: [.segmentDebugInfos[] | select(.segmentState == "OFFLINE" or .segmentState == "ERROR") | {segmentName, segmentState}]
}'

echo "=== [3] CALCULATION OF SEGMENT DISTRIBUTION ACROSS SERVERS ==="
curl -s -X GET "${PINOT_CONTROLLER_URL}/tables/${TABLE_NAME}/externalview" \
  | jq -r '.records[] | to_entries[] | .value | to_entries[] | .key' \
  | sort \
  | uniq -c \
  | awk '{printf "Server: %-35s Segments: %d\n", $2, $1}'

echo "=== [4] IDENTIFYING CONSUMPTION EXCEPTIONS ACROSS PARTITIONS ==="
curl -s -X GET "${PINOT_CONTROLLER_URL}/tables/${TABLE_NAME}/pauseStatus" | jq .
```

---

### 4.2 Segment Rebalance Trigger & Status Verification

When node imbalances occur after adding new Pinot Servers, invoke the Table Rebalance API:

```bash
# Execute a dry-run rebalance first to calculate segment movement topology
curl -s -X POST "${PINOT_CONTROLLER_URL}/tables/user_click_events_REALTIME/rebalance?dryRun=true&reassignInstances=true&includeConsuming=false&downtime=false" \
  -H "accept: application/json" | jq '{
    status: .status,
    totalSegmentsToBeMoved: .totalSegmentsToBeMoved,
    instanceAssignment: .instanceAssignment
  }'

# Trigger the non-blocking execution rebalance across the cluster
curl -s -X POST "${PINOT_CONTROLLER_URL}/tables/user_click_events_REALTIME/rebalance?dryRun=false&reassignInstances=true&includeConsuming=false&downtime=false" \
  -H "accept: application/json" | jq .
```

---

### 4.3 Pinot SQL Segment Audit Queries

Run via the Pinot Broker query console (`http://pinot-broker.internal.net:8099/query`) or curl:

```sql
-- 1. Identify segments containing out-of-order timestamps or skewed row distributions
SELECT 
    $segmentName,
    count(*) AS total_rows,
    min(event_timestamp) AS min_ts,
    max(event_timestamp) AS max_ts,
    (max(event_timestamp) - min(event_timestamp)) / 1000 / 60 AS window_duration_minutes
FROM user_click_events_REALTIME
GROUP BY $segmentName
ORDER BY total_rows ASC
LIMIT 50;

-- 2. Audit primary key deduplication efficiency (for Upsert tables)
SELECT 
    $segmentName,
    count(*) as total_records,
    distinctcount(user_uuid) as unique_users,
    (count(*) - distinctcount(user_uuid)) as overwritten_rows
FROM customer_profiles_REALTIME
GROUP BY $segmentName
ORDER BY overwritten_rows DESC
LIMIT 20;
```

---

## 5. Real-Time Consumption Lag Monitoring & Alert Playbooks

### 5.1 Prometheus Real-Time Alerting Rules (`pinot_alerts.yml`)

Save the following rule definitions directly into your Prometheus / Alertmanager configuration:

```yaml
groups:
  - name: pinot_production_alerts
    rules:
      - alert: PinotRealtimeConsumptionLagCritical
        expr: pinot_server_realtime_offsetLag{table=~".*_REALTIME"} > 500000
        for: 5m
        labels:
          severity: critical
          tier: storage-realtime
        annotations:
          summary: "Pinot Real-time Table Consumer Lagging Severely"
          description: "Server {{ $labels.instance }} table {{ $labels.table }} partition {{ $labels.partition }} consumption lag has exceeded 500k messages for > 5m. Current value: {{ $value }}."

      - alert: PinotSegmentBuildingFailed
        expr: rate(pinot_server_segmentBuildExceptions_Total[5m]) > 0
        for: 2m
        labels:
          severity: critical
          tier: storage-realtime
        annotations:
          summary: "Pinot Segment Committal / Build Exception"
          description: "Server {{ $labels.instance }} is failing to convert in-memory consuming segments to immutable segments on disk for table {{ $labels.table }}."

      - alert: PinotBrokerQueryLatencyP99High
        expr: histogram_quantile(0.99, sum(rate(pinot_broker_queryLatencyMs_bucket[5m])) by (le, table)) > 1500
        for: 3m
        labels:
          severity: warning
          tier: broker
        annotations:
          summary: "Pinot Broker P99 Query Latency Exceeds SLA"
          description: "Table {{ $labels.table }} P99 query latency is currently {{ $value }} ms (Threshold: 1500ms)."

      - alert: PinotControllerLeaderMissing
        expr: sum(pinot_controller_isLeader) < 1
        for: 1m
        labels:
          severity: page
          tier: controller
        annotations:
          summary: "Pinot Cluster has no active Controller Leader"
          description: "Helix active controller master is missing. Cluster state transitions, segment validations, and ingestion commits are halted."

      - alert: PinotServerDirectMemoryThrashing
        expr: jvm_buffer_total_capacity_bytes{pool="direct"} / jvm_buffer_memory_used_bytes{pool="direct"} < 1.15
        for: 5m
        labels:
          severity: warning
          tier: storage-realtime
        annotations:
          summary: "Pinot Server Approaching MaxDirectMemory Allocation"
          description: "Instance {{ $labels.instance }} is within 15% of crashing due to Direct Memory exhaustion."
```

---

### 5.2 Real-Time Consumption Lag Incident Playbook

#### Triage Flowchart
```
[Consumption Lag Alert Triggered]
                │
                ▼
  Are other partitions lagging?
     ├── NO  ──► [Examine Partition Imbalance / Single Slow Consumer / Host Hardware]
     └── YES ──► Check Streaming Broker (Kafka/Kinesis)
                     │
         Kafka Ingestion Healthy?
             ├── NO  ──► Check Upstream Network/Broker Congestion
             └── YES ──► Check Pinot Server Host Metrics
                             │
            CPU / GC Thrashing?
                 ├── YES ──► Increase CPU / Mitigate G1GC Long Pauses
                 └── NO  ──► Check Segment Commit Blockades
```

#### Step-by-Step Production Resolution

##### Step 1: Isolate the Fault Domain
Query Prometheus or Controller endpoints to determine if all partitions or a single partition is lagging:

```bash
curl -s -X GET "http://pinot-controller.internal.net:9000/tables/user_click_events_REALTIME/consumingSegmentsInfo" | jq '{
  segmentName: ._segmentName,
  consumerState: ._consumerState,
  lastConsumedTimestamp: ._lastConsumedTimestamp,
  partitionOffsetMap: ._partitionToOffsetMap
}'
```

##### Step 2: Handle `SegmentBuildExceptions` (Disk Full or Bad Schema)
If the server's local NVMe disk is above $90\%$ utilization, the segment committer fails when attempting to create dictionary and column indices:
1. Inspect the local server log:
   ```bash
   grep -Ei "(Exception|Error|Failed to build segment)" /var/log/pinot/pinot-server.log | tail -n 20
   ```
2. If disk is full, immediately expand volume or temporarily trigger segment retention purge:
   ```bash
   curl -X POST "http://pinot-controller.internal.net:9000/tables/user_click_events_REALTIME/purgeSegments"
   ```

##### Step 3: Clear Frozen/Deadlocked Consuming Segment
If a partition consumer enters an unrecoverable state due to corrupted Kafka payload schemas or an unreachable offset:
1. Identify the stuck consuming segment:
   ```bash
   curl -s "http://pinot-controller.internal.net:9000/tables/user_click_events_REALTIME/consumingSegmentsInfo" \
     | jq -r '.[] | select(._consumerState == "ERROR

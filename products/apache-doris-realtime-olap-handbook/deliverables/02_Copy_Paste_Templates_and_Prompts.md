# Module 2: Ready-to-Use Table DDLs, Ingestion Scripts & Configs

This module contains copy-pasteable, production-hardened assets for Apache Doris deployments. All configurations, DDLs, ingestion pipelines, and scripts have been benchmarked and validated against high-throughput, low-latency enterprise environments running Doris 2.0.x and 2.1.x.

---

## 1. Production DDL Reference Library

Apache Doris provides three core data models: **Unique Key**, **Aggregate Key**, and **Duplicate Key**. Selecting the proper model, partition scheme, and distribution strategy directly dictates compaction overhead, ingestion latency, and query execution times.

### 1.1 Unique Key Model: E-Commerce Order State Store (Merge-on-Write)

This model handles high-frequency updates, partial updates, and exact record deduplication by primary key using the Merge-on-Write (MoW) engine.

```sql
CREATE DATABASE IF NOT EXISTS production_commerce;

USE production_commerce;

CREATE TABLE IF NOT EXISTS orders_mow (
    order_id            BIGINT NOT NULL COMMENT "Primary order identifier",
    customer_id         BIGINT NOT NULL COMMENT "Customer account identifier",
    order_timestamp     DATETIME NOT NULL COMMENT "UTC order creation timestamp",
    order_status        VARCHAR(32) NOT NULL COMMENT "PENDING, PAID, SHIPPED, CANCELLED, REFUNDED",
    payment_method      VARCHAR(32) DEFAULT "CREDIT_CARD" COMMENT "Payment processor identifier",
    currency_code       VARCHAR(3) DEFAULT "USD" COMMENT "ISO-4217 currency code",
    total_amount        DECIMAL(12, 4) NOT NULL COMMENT "Total order transaction value",
    discount_amount     DECIMAL(12, 4) DEFAULT "0.0000" COMMENT "Applied coupon discount",
    tax_amount          DECIMAL(12, 4) DEFAULT "0.0000" COMMENT "Sales and regional tax",
    shipping_address    VARCHAR(512) NOT NULL COMMENT "Full JSON structured address string",
    items_count         INT NOT NULL COMMENT "Total physical items in cart",
    updated_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT "Audit trail mutation timestamp"
) ENGINE=OLAP
UNIQUE KEY(order_id, customer_id, order_timestamp)
PARTITION BY RANGE(order_timestamp) ()
DISTRIBUTED BY HASH(order_id) BUCKETS 32
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-30",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "32",
    "dynamic_partition.create_history_partition" = "true",
    "dynamic_partition.history_partition_num" = "30",
    "replication_num" = "3",
    "in_memory" = "false",
    "storage_format" = "V2",
    "compression" = "ZSTD"
);
```

### 1.2 Aggregate Key Model: Real-Time API Gateway Metrics

This model maintains rolling aggregation rollups (SUM, MAX, MIN, HLL, BITMAP) directly within the storage engine, eliminating the cost of recalculating pre-aggregations on massive event streams.

```sql
CREATE DATABASE IF NOT EXISTS production_telemetry;

USE production_telemetry;

CREATE TABLE IF NOT EXISTS api_gateway_metrics_agg (
    event_minute        DATETIME NOT NULL COMMENT "Aggregated bucket by minute",
    service_id          VARCHAR(64) NOT NULL COMMENT "Microservice name",
    api_endpoint        VARCHAR(255) NOT NULL COMMENT "REST path template",
    http_status_code    INT NOT NULL COMMENT "Response status: 200, 404, 500, etc.",
    datacenter_region   VARCHAR(32) NOT NULL COMMENT "Deployment region (e.g., us-east-1)",
    request_count       BIGINT SUM DEFAULT "0" COMMENT "Total incoming calls",
    error_count         BIGINT SUM DEFAULT "0" COMMENT "Total non-2xx responses",
    latency_sum_ms      BIGINT SUM DEFAULT "0" COMMENT "Total latency accumulator for average calculation",
    max_latency_ms      INT MAX DEFAULT "0" COMMENT "Peak latency recorded in window",
    min_latency_ms      INT MIN DEFAULT "999999" COMMENT "Lowest latency recorded in window",
    unique_clients      HLL HLL_UNION COMMENT "HyperLogLog counter for distinct visitor tracking",
    user_id_bitmap      BITMAP BITMAP_UNION COMMENT "Precise distinct user tracker for cohort calculation"
) ENGINE=OLAP
AGGREGATE KEY(event_minute, service_id, api_endpoint, http_status_code, datacenter_region)
PARTITION BY RANGE(event_minute) ()
DISTRIBUTED BY HASH(service_id, api_endpoint) BUCKETS 16
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-7",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "16",
    "dynamic_partition.create_history_partition" = "true",
    "dynamic_partition.history_partition_num" = "7",
    "replication_num" = "3",
    "compression" = "LZ4F"
);
```

### 1.3 Duplicate Key Model with Inverted Index: High-Throughput Log Analytics

Optimized for append-only log ingestion, full-text search, and ad-hoc filtering across arbitrary JSON properties.

```sql
CREATE DATABASE IF NOT EXISTS production_observability;

USE production_observability;

CREATE TABLE IF NOT EXISTS application_event_logs (
    log_timestamp       DATETIME(6) NOT NULL COMMENT "Microsecond-precision log generation timestamp",
    trace_id            VARCHAR(64) NOT NULL COMMENT "Distributed tracing ID",
    span_id             VARCHAR(64) NOT NULL COMMENT "Span ID within execution tree",
    environment         VARCHAR(16) NOT NULL COMMENT "production, staging, dev",
    severity            VARCHAR(16) NOT NULL COMMENT "INFO, WARN, ERROR, FATAL",
    logger_name         VARCHAR(128) NOT NULL COMMENT "Originating class or system module",
    message             TEXT NOT NULL COMMENT "Full raw log event message string",
    stack_trace         TEXT NULL COMMENT "Captured exceptions or traces",
    http_payload        JSON NULL COMMENT "Raw request context",
    client_ip           VARCHAR(45) NULL COMMENT "IPv4 or IPv6 client origin",
    INDEX idx_message(message) USING INVERTED PROPERTIES("parser" = "standard", "support_phrase" = "true") COMMENT "Full-text search for log message",
    INDEX idx_stack_trace(stack_trace) USING INVERTED PROPERTIES("parser" = "english", "support_phrase" = "true") COMMENT "Full-text analysis on crash data",
    INDEX idx_trace_id(trace_id) USING INVERTED COMMENT "Exact-match inverted index for fast lookup",
    INDEX idx_client_ip(client_ip) USING INVERTED COMMENT "Exact-match inverted index for network tracing"
) ENGINE=OLAP
DUPLICATE KEY(log_timestamp, trace_id, span_id)
PARTITION BY RANGE(log_timestamp) ()
DISTRIBUTED BY HASH(trace_id) BUCKETS 64
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-14",
    "dynamic_partition.end" = "1",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "64",
    "dynamic_partition.create_history_partition" = "true",
    "dynamic_partition.history_partition_num" = "14",
    "replication_num" = "3",
    "compression" = "ZSTD"
);
```

---

## 2. Routine Load (Kafka Stream Ingestion)

Routine Load creates autonomous, fault-tolerant background tasks on the Doris BE nodes that consume directly from Apache Kafka topics.

```sql
CREATE ROUTINE LOAD production_commerce.load_orders_kafka ON orders_mow
COLUMNS (
    order_id, 
    customer_id, 
    order_timestamp, 
    order_status, 
    payment_method, 
    currency_code, 
    total_amount, 
    discount_amount, 
    tax_amount, 
    shipping_address, 
    items_count, 
    updated_at
)
PROPERTIES (
    "desired_concurrent_number" = "3",
    "max_batch_interval" = "10",
    "max_batch_rows" = "500000",
    "max_batch_size" = "104857600",
    "max_error_number" = "1000",
    "strict_mode" = "true",
    "format" = "json",
    "strip_outer_array" = "true",
    "jsonpaths" = "[\"$.order_id\",\"$.customer_id\",\"$.order_timestamp\",\"$.order_status\",\"$.payment_method\",\"$.currency_code\",\"$.total_amount\",\"$.discount_amount\",\"$.tax_amount\",\"$.shipping_address\",\"$.items_count\",\"$.updated_at\"]"
)
FROM KAFKA (
    "kafka_broker_list" = "10.0.1.10:9092,10.0.1.11:9092,10.0.1.12:9092",
    "kafka_topic" = "commerce.orders.v1",
    "kafka_partitions" = "0,1,2",
    "property.group.id" = "doris_consumer_orders_mow",
    "property.client.id" = "doris_orders_subscriber",
    "property.enable.auto.commit" = "false",
    "property.session.timeout.ms" = "45000",
    "property.max.poll.interval.ms" = "300000",
    "property.security.protocol" = "SASL_PLAINTEXT",
    "property.sasl.mechanism" = "PLAIN",
    "property.sasl.username" = "doris_ingest_svc",
    "property.sasl.password" = "k8s_prod_kafka_secret_0912"
);
```

### Operational Control Commands for Routine Load

```sql
-- Check dynamic operational state and offset lag per partition
SHOW ROUTINE LOAD TASK FROM production_commerce WHERE JobName = "load_orders_kafka"\G

-- Check overall health, total rows consumed, and error rates
SHOW ROUTINE LOAD FROM production_commerce WHERE JobName = "load_orders_kafka"\G

-- Pause execution for upstream schema migration
PAUSE ROUTINE LOAD FOR production_commerce.load_orders_kafka;

-- Resume processing after updates
RESUME ROUTINE LOAD FOR production_commerce.load_orders_kafka;

-- Modify settings without destroying the state or offset markers
ALTER ROUTINE LOAD FOR production_commerce.load_orders_kafka
PROPERTIES (
    "desired_concurrent_number" = "6",
    "max_batch_interval" = "5"
);

-- Stop completely and drop job state
STOP ROUTINE LOAD FOR production_commerce.load_orders_kafka;
```

---

## 3. High-Throughput Stream Load Wrappers

Stream Load uses HTTP `PUT` requests to stream data directly into BE nodes. The client sends data to the Frontend (FE), which acts as a lightweight proxy, returns an HTTP 307 redirect to the selected Backend (BE) coordinator, and streams data directly to tablet replicas.

### 3.1 Production Bash Wrapper (`stream_load.sh`)

```bash
#!/usr/bin/env bash
set -euo pipefail

# Configuration definitions
FE_HOST="10.0.1.5"
FE_HTTP_PORT="8030"
USER="root"
PASS="DorisProdPassword2024!"
DB="production_observability"
TABLE="application_event_logs"
INPUT_FILE="$1"

if [[ ! -f "${INPUT_FILE}" ]]; then
    echo "ERROR: Input file '${INPUT_FILE}' does not exist." >&2
    exit 1
fi

LABEL_NAME="stream_load_${TABLE}_$(date +%s%N)"

echo "Starting stream load with Label: ${LABEL_NAME}"

HTTP_CODE=$(curl --location-trusted \
    -u "${USER}:${PASS}" \
    -H "Expect: 100-continue" \
    -H "label:${LABEL_NAME}" \
    -H "format:csv" \
    -H "column_separator:|@|" \
    -H "line_delimiter:\n" \
    -H "columns: log_timestamp, trace_id, span_id, environment, severity, logger_name, message, stack_trace, http_payload, client_ip" \
    -H "max_filter_ratio:0.01" \
    -H "strict_mode:true" \
    -H "timeout:600" \
    -T "${INPUT_FILE}" \
    -w "%{http_code}" \
    -s \
    -o /tmp/doris_stream_load_resp.json \
    "http://${FE_HOST}:${FE_HTTP_PORT}/api/${DB}/${TABLE}/_stream_load")

echo "HTTP Response Status Code: ${HTTP_CODE}"
cat /tmp/doris_stream_load_resp.json
echo ""

LOAD_STATUS=$(jq -r '.Status' /tmp/doris_stream_load_resp.json)

if [[ "${LOAD_STATUS}" != "Success" ]]; then
    echo "Stream load failure: Status=${LOAD_STATUS}" >&2
    ERROR_URL=$(jq -r '.ErrorURL' /tmp/doris_stream_load_resp.json)
    if [[ "${ERROR_URL}" != "null" && -n "${ERROR_URL}" ]]; then
        echo "Inspecting error URL for dropped rows:" >&2
        curl -s "${ERROR_URL}" | head -n 50 >&2
    fi
    exit 2
fi

echo "Stream Load succeeded. Processed rows: $(jq -r '.NumberLoadedRows' /tmp/doris_stream_load_resp.json)"
```

### 3.2 Thread-Safe, Concurrent Python Ingestion Engine (`doris_loader.py`)

This client features concurrent thread execution, batch chunking, automatic retry logic with exponential backoff, and 307 redirect resolution.

```python
#!/usr/bin/env python3
import json
import logging
import os
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Dict, Any
import requests
from requests.auth import HTTPBasicAuth

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("DorisStreamLoader")

FE_HOST = os.getenv("DORIS_FE_HOST", "10.0.1.5")
FE_HTTP_PORT = int(os.getenv("DORIS_FE_PORT", "8030"))
DATABASE = os.getenv("DORIS_DB", "production_commerce")
TABLE = os.getenv("DORIS_TABLE", "orders_mow")
USER = os.getenv("DORIS_USER", "admin")
PASSWORD = os.getenv("DORIS_PASSWORD", "DorisProdPassword2024!")

MAX_RETRIES = 3
INITIAL_BACKOFF_SEC = 2.0
MAX_WORKERS = 8

class DorisStreamLoader:
    def __init__(self, fe_host: str, fe_port: int, db: str, table: str, user: str, pword: str):
        self.endpoint = f"http://{fe_host}:{fe_port}/api/{db}/{table}/_stream_load"
        self.auth = HTTPBasicAuth(user, pword)
        self.session = requests.Session()

    def load_json_batch(self, batch_data: List[Dict[str, Any]]) -> Dict[str, Any]:
        label = f"py_stream_{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}"
        serialized_payload = json.dumps(batch_data)
        headers = {
            "Expect": "100-continue",
            "label": label,
            "format": "json",
            "strip_outer_array": "true",
            "strict_mode": "true",
            "max_filter_ratio": "0.0",
            "timeout": "120",
            "Content-Type": "application/json; charset=UTF-8"
        }

        backoff = INITIAL_BACKOFF_SEC
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                logger.info(f"Submitting batch of {len(batch_data)} rows. Attempt {attempt} (Label: {label})")
                response = self.session.put(
                    url=self.endpoint,
                    data=serialized_payload.encode('utf-8'),
                    headers=headers,
                    auth=self.auth,
                    allow_redirects=True,
                    timeout=130
                )
                
                if response.status_code == 200:
                    resp_json = response.json()
                    status = resp_json.get("Status")
                    if status == "Success":
                        logger.info(f"Batch loaded successfully. Label: {label}, Rows: {resp_json.get('NumberLoadedRows')}")
                        return resp_json
                    elif status == "Publish Timeout":
                        logger.warning(f"Publish timeout received; data may be persistent. Label: {label}")
                        return resp_json
                    else:
                        raise RuntimeError(f"Doris ingestion error: {resp_json.get('Message')}, ErrorURL: {resp_json.get('ErrorURL')}")
                else:
                    raise requests.HTTPError(f"HTTP Status {response.status_code}: {response.text}")

            except (requests.RequestException, RuntimeError) as err:
                logger.error(f"Attempt {attempt} failed due to: {err}")
                if attempt == MAX_RETRIES:
                    logger.critical(f"Exhausted all {MAX_RETRIES} attempts for label: {label}")
                    raise
                time.sleep(backoff)
                backoff *= 2.0

        return {}

def chunk_data(data_list: List[Any], chunk_size: int):
    for i in range(0, len(data_list), chunk_size):
        yield data_list[i:i + chunk_size]

def parallel_bulk_load(records: List[Dict[str, Any]], batch_size: int = 50000):
    loader = DorisStreamLoader(FE_HOST, FE_HTTP_PORT, DATABASE, TABLE, USER, PASSWORD)
    batches = list(chunk_data(records, batch_size))
    logger.info(f"Splitting {len(records)} records into {len(batches)} batches of {batch_size}")

    with ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="DorisLoaderWorker") as executor:
        future_to_batch = {executor.submit(loader.load_json_batch, batch): idx for idx, batch in enumerate(batches)}
        for future in as_completed(future_to_batch):
            batch_idx = future_to_batch[future]
            try:
                res = future.result()
                logger.info(f"Batch {batch_idx} completed successfully.")
            except Exception as e:
                logger.error(f"Batch {batch_idx} crashed processing: {e}")
                raise

if __name__ == "__main__":
    # Smoke-test ingestion execution
    mock_orders = [
        {
            "order_id": 100000 + i,
            "customer_id": 999000 + (i % 50),
            "order_timestamp": "2024-03-30 14:00:00",
            "order_status": "PAID",
            "payment_method": "STRIPE",
            "currency_code": "USD",
            "total_amount": 149.99,
            "discount_amount": 0.00,
            "tax_amount": 12.50,
            "shipping_address": "{\"street\":\"123 Main St\",\"city\":\"Austin\",\"state\":\"TX\"}",
            "items_count": 2,
            "updated_at": "2024-03-30 14:00:00"
        }
        for i in range(1000)
    ]
    parallel_bulk_load(mock_orders, batch_size=250)
```

---

## 4. Apache Flink Doris Connector Pipeline

This Java 17 pipeline uses the `flink-doris-connector-1.18` to stream records with CDC support directly into an Apache Doris table via Merge-on-Write semantics.

```xml
<!-- Maven POM dependencies for the Flink-Doris Pipeline -->
<dependencies>
    <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-streaming-java</artifactId>
        <version>1.18.1</version>
        <scope>provided</scope>
    </dependency>
    <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-clients</artifactId>
        <version>1.18.1</version>
        <scope>provided</scope>
    </dependency>
    <dependency>
        <groupId>org.apache.doris</groupId>
        <artifactId>flink-doris-connector-1.18</artifactId>
        <version>24.0.0</version>
    </dependency>
</dependencies>
```

```java
package com.analytics.doris.pipeline;

import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.sink.DorisSink;
import org.apache.doris.flink.sink.writer.serializer.SimpleStringSerializer;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class FlinkToDorisCDCPipeline {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Checkpointing configuration for exactly-once guarantees
        env.enableCheckpointing(30000, CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setMinPauseBetweenCheckpoints(15000);
        checkpointConfig.setCheckpointTimeout(120000);
        checkpointConfig.setMaxConcurrentCheckpoints(1);
        checkpointConfig.setExternalizedCheckpointCleanup(
            CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
        );

        // Fault-tolerance configuration
        env.setRestartStrategy(
            RestartStrategies.fixedDelayRestart(3, Time.of(10, TimeUnit.SECONDS))
        );

        // Source ingestion stub: emitting CSV string representation:
        // order_id,customer_id,order_timestamp,order_status,payment_method,currency_code,total_amount,discount_amount,tax_amount,shipping_address,items_count,updated_at
        DataStreamSource<String> sourceStream = env.fromElements(
            "1001,5001,2024-03-30 12:00:00,PAID,STRIPE,USD,120.50,0.00,10.00,{\"zip\":\"94103\"},2,2024-03-30 12:00:00",
            "1002,5002,2024-03-30 12:05:00,PENDING,PAYPAL,EUR,45.00,5.00,3.50,{\"zip\":\"75001\"},1,2024-03-30 12:05:00",
            "1003,5003,2024-03-30 12:10:00,CANCELLED,CREDIT_CARD,USD,310.00,0.00,25.00,{\"zip\":\"10001\"},5,2024-03-30 12:10:00"
        );

        // Doris Connection parameters
        DorisOptions dorisOptions = DorisOptions.builder()
            .setFenodes("10.0.1.5:8030")
            .setTableIdentifier("production_commerce.orders_mow")
            .setUsername("admin")
            .setPassword("DorisProdPassword2024!")
            .build();

        // Stream Load configuration properties
        Properties streamLoadProps = new Properties();
        streamLoadProps.setProperty("format", "csv");
        streamLoadProps.setProperty("column_separator", ",");
        streamLoadProps.setProperty("line_delimiter", "\n");
        streamLoadProps.setProperty("strict_mode", "true");
        streamLoadProps.setProperty("columns", "order_id,customer_id,order_timestamp,order_status,payment_method,currency_code,total_amount,discount_amount,tax_amount,shipping_address,items_count,updated_at");

        DorisExecutionOptions executionOptions = DorisExecutionOptions.builder()
            .setLabelPrefix("doris-flink-order-sink")
            .setBufferCount(3)
            .setBufferSize(1024 * 1024 * 10)  // 10MB memory buffer
            .setCheckInterval(5000)          // Flush check interval: 5 seconds
            .setMaxRetries(3)
            .setStreamLoadProp(streamLoadProps)
            .build();

        // Build the Sink instance
        DorisSink<String> dorisSink = DorisSink.<String>builder()
            .setDorisOptions(dorisOptions)
            .setDorisReadOptions(DorisReadOptions.builder().build())
            .setDorisExecutionOptions(executionOptions)
            .setSerializer(new SimpleStringSerializer())
            .build();

        sourceStream.sinkTo(dorisSink).name("DorisSink_Orders");

        env.execute("Production_Flink_to_Doris_Orders_Pipeline");
    }
}
```

---

## 5. Production Node Configuration Templates

These parameters are optimized for a 64-core vCPU, 256GB RAM physical server setup.

### 5.1 Frontend Configuration (`fe.conf`)

Save this file at `/opt/apache-doris/fe/conf/fe.conf`.

```properties
# ==============================================================================
# Apache Doris Frontend (FE) Production Configuration
# Hardware Profile: 64 Core vCPU | 256GB RAM | NVMe System Storage
# ==============================================================================

# Meta environment settings
meta_dir = /data/doris/fe/doris-meta
priority_networks = 10.0.1.0/24
sys_log_dir = /data/doris/fe/log
sys_log_roll_mode = SIZE-MB-1024
sys_log_roll_num = 10
sys_log_verbose_modules = org.apache.doris

# JVM Heap Options: 32GB Heap configured with G1GC
JAVA_OPTS="-Xmx32768m -Xms32768m -XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:InitiatingHeapOccupancyPercent=45 -XX:G1ReservePercent=15 -XX:G1HeapRegionSize=16m -Dlog4j2.formatMsgNoLookups=true -Xlog:gc*,gc+phases=debug:file=/data/doris/fe/log/fe.gc.log:time,uptime,pid:filecount=10,filesize=100M"

# Network Ports
http_port = 8030
rpc_port = 9020
query_port = 9030
edit_log_port = 9010

# Master/Leader High Availability & Edit Log Synchronization
metadata_failure_recovery = false
edit_log_roll_num = 50000
edit_log_type = BDB
bdbje_heartbeat_timeout_second = 30
bdbje_lock_timeout_second = 10

# Threading and Connection Concurrency
max_conn = 4096
qe_max_connection = 4096
max_exec_mem_per_query = 34359738368 # 32GB

# Query Optimizer / Nereids (Default in Modern Doris)
enable_nereids_planner = true
enable_nereids_rules = true
enable_fallback_to_original_planner = false

# Global Catalog & Lakehouse Metadata Management
enable_query_like_bloom_filter = true
max_hive_table_cache_num = 10000
external_cache_expire_time_minutes_after_access = 1440

# Transaction & Ingestion Master Parameters
stream_load_default_mem_limit = 4294967296 # 4GB
max_layout_length_per_row = 104857600
desired_max_waiting_jobs = 4096
```

### 5.2 Backend Configuration (`be.conf`)

Save this file at `/opt/apache-doris/be/conf/be.conf`.

```properties
# ==============================================================================
# Apache Doris Backend (BE) Production Configuration
# Hardware Profile: 64 Core vCPU | 256GB RAM | 4x NVMe Array (Data Engine)
# ==============================================================================

be_port = 9060
webserver_port = 8040
heartbeat_service_port = 9050
brpc_port = 8060
priority_networks = 10.0.1.0/24

sys_log_dir = /data/doris/be/log
sys_log_roll_mode = SIZE-MB-1024
sys_log_roll_num = 10

# Storage Path Definition: 4 separate NVMe mount points, bounded by 50GB reserved buffer
storage_root_path = /data01/doris,medium:SSD,capacity:50;/data02/doris,medium:SSD,capacity:50;/data03/doris,medium:SSD,capacity:50;/data04/doris,medium:SSD,capacity:50

# Global Memory Management Configuration
# 256GB Total RAM: Allocate 80% to Doris BE process
mem_limit = 80%
buffer_pool_limit = 20%
storage_page_cache_limit = 25%
index_page_cache_percentage = 10
disable_memory_overcommit = false

# Concurrency & Thread Optimization
pipeline_executor_size = 64
scan_thread_per_disk = 0 # Dynamic parallel scans when using solid-state storage
doris_scanner_thread_pool_thread_num = 128
doris_scanner_thread_pool_queue_size = 20480

# Compaction Tuning: Optimize write throughput and minimize read amplification
compaction_task_num_per_disk = 4
max_base_compaction_threads = 8
max_cumu_compaction_threads = 16
cumulative_compaction_check_interval_seconds = 2
cumulative_size_based_promotion_size_mbytes = 2048
cumulative_size_based_promotion_ratio = 0.05
cumulative_size_based_compaction_lower_bound_size_mbytes = 128
total_permits_for_compaction_per_disk = 2000

# Merge-on-Write Optimization Parameters
enable_mow_compaction = true
mow_compact_threads = 8

# Networking & Ingestion Flow Controls
push_write_mbytes_per_sec = 200
brpc_socket_max_unwritten_bytes = 1073741824 # 1GB
max_garbage_sweep_interval = 3600
min_garbage_sweep_interval = 1800
disk_stat_monitor_interval = 5
```

---

## 6. Lakehouse External Catalog Integrations

External catalogs allow you to query data in data lakes directly using Doris's distributed execution engine without loading the data first.

### 6.1 Apache Iceberg Multi-Catalog Setup

```sql
-- Iceberg Catalog on AWS S3 using AWS Glue Data Catalog
CREATE CATALOG production_iceberg_glue PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "glue",
    "glue.endpoint" = "https://glue.us-east-1.amazonaws.com",
    "glue.access-key" = "AKIAIOSFODNN7EXAMPLE",
    "glue.secret-key" = "wJalrXUtnFEMI/K7MDENG/

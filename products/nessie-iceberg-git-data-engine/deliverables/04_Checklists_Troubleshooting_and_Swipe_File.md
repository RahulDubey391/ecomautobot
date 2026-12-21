# Module 4: Nessie Lakehouse Runbooks, Concurrency Audits & Swipe Files

This production deliverable provides operational runbooks, automated maintenance scripts, disaster recovery configurations, and swipe files for operating Apache Iceberg on Project Nessie at scale.

---

## 1. Merge Conflict Resolution Matrix & Runbook

Nessie tracks Iceberg tables as `ICEBERG_TABLE` content keys containing an absolute metadata pointer (`s3://.../metadata/0000X-uuid.metadata.json`). When two independent branches commit against the same table or namespace concurrently, fast-forward merges fail with a `ReferenceConflictException`.

### Merge Conflict Matrix

| Conflict Scenario | Underlying Cause | Automatic Resolution Strategy | Manual Intervention Required |
| :--- | :--- | :--- | :--- |
| **Clean Schema Divergence** | Branch A added a nullable column; Branch B added an independent nullable column. | **Rebase & Transcribe**: Rebase feature branch onto `main`. Nessie cannot auto-reconcile distinct Iceberg schema tree nodes. | Yes. Re-run schema migration on a fresh branch cut from target head. |
| **Concurrent Append-Only** | Branch A appended partition `P1`; Branch B appended partition `P2`. | **Cherry-Pick / Fast-Forward Append**: Iceberg snapshot merge via Spark metadata rewrite or commit cherry-pick. | Yes. Read Branch A delta; replay commits directly onto Branch B (or target `main`). |
| **Overlapping Partition Overwrite** | Branch A overwrote `dt=2024-01-01`; Branch B overwrote `dt=2024-01-01`. | **Hard Rejection**: Violates serializability. Last-write-wins is prohibited in audited financial datasets. | Yes. Reject the second merge. Audit delta, determine canonical source, and re-write. |
| **Target Moved Ahead (Linear Divergence)** | Branch A modified Table 1; target branch `main` accepted unrelated commit on Table 2. | **Nessie Merge with Squashing**: If Table 1 was untouched on `main`, Nessie resolves commits transparently. | No. Automatic via `nessie.merge(mergeMode=NORMAL)`. |
| **Metadata File Deletion / Stale Root** | Metadata JSON on target branch was purged or pointer was modified by manual vacuum. | **Abort**: Catalog state points to non-existent storage URI. | Yes. Verify object store retention; reconstruct table state via Nessie commit history. |

---

### Step-by-Step Conflict Resolution Script

When Nessie throws a `ReferenceConflictException` during a merge into `main`, execute the following automated rebase script:

```bash
#!/usr/bin/env bash
set -euo pipefail

NESSIE_URI="http://nessie.lakehouse.internal:19120/api/v2"
NESSIE_CLI="/usr/local/bin/nessie"
SOURCE_BRANCH="$1"
TARGET_BRANCH="${2:-main}"
REBASE_BRANCH="rebase/${SOURCE_BRANCH}-$(date +%s)"

echo "[*] Initializing automated rebase for: ${SOURCE_BRANCH} -> ${TARGET_BRANCH}"

# 1. Fetch current hash coordinates
TARGET_HASH=$(${NESSIE_CLI} --uri "${NESSIE_URI}" branch "${TARGET_BRANCH}" | awk '{print $2}')
SOURCE_HASH=$(${NESSIE_CLI} --uri "${NESSIE_URI}" branch "${SOURCE_BRANCH}" | awk '{print $2}')

echo "[+] Target Head (${TARGET_BRANCH}): ${TARGET_HASH}"
echo "[+] Source Head (${SOURCE_BRANCH}): ${SOURCE_HASH}"

# 2. Determine merge base
MERGE_BASE=$(${NESSIE_CLI} --uri "${NESSIE_URI}" diff "${TARGET_BRANCH}" "${SOURCE_BRANCH}" | grep "Common Ancestor" | awk '{print $3}' || true)

if [ -z "${MERGE_BASE}" ]; then
  # Fallback: Query REST API directly for common ancestor
  MERGE_BASE=$(curl -s "${NESSIE_URI}/trees/diff/${TARGET_BRANCH}...${SOURCE_BRANCH}" | jq -r '.commonAncestorHash')
fi

echo "[+] Merge Base identified: ${MERGE_BASE}"

# 3. Create fresh rebase candidate branch rooted at target branch head
echo "[*] Forking rebase staging branch: ${REBASE_BRANCH}"
${NESSIE_CLI} --uri "${NESSIE_URI}" branch create "${REBASE_BRANCH}" "${TARGET_BRANCH}"

# 4. Extract commit list from source branch since merge-base
COMMITS=$(curl -s "${NESSIE_URI}/trees/tree/${SOURCE_BRANCH}/log?startHash=${SOURCE_HASH}&endHash=${MERGE_BASE}" | jq -r '.logEntries[].commitMeta.hash' | tac)

# 5. Attempt Sequential Transposition
for COMMIT in ${COMMITS}; do
  if [ "${COMMIT}" == "${MERGE_BASE}" ]; then
    continue
  fi

  echo "[*] Evaluating commit ${COMMIT} for replay..."
  
  # Inspect content keys modified in this commit
  KEYS_MODIFIED=$(curl -s "${NESSIE_URI}/trees/tree/${COMMIT}/commit" | jq -r '.commitOperations[].key.elements | join(".")')

  for KEY in ${KEYS_MODIFIED}; do
    # Check if target branch touched this key since common ancestor
    CONFLICTS=$(curl -s "${NESSIE_URI}/trees/diff/${TARGET_BRANCH}@${TARGET_HASH}...${TARGET_BRANCH}@${MERGE_BASE}" | jq --arg KEY "${KEY}" '.diffs[] | select(.key.elements | join(".") == $KEY)')
    
    if [ -n "${CONFLICTS}" ]; then
      echo "[ERROR] Hard Structural Collision on key: ${KEY}"
      echo "[ERROR] Conflicting change found on ${TARGET_BRANCH} between ${MERGE_BASE} and ${TARGET_HASH}"
      echo "[!] Cleaning up temporary branch: ${REBASE_BRANCH}"
      ${NESSIE_CLI} --uri "${NESSIE_URI}" branch delete "${REBASE_BRANCH}"
      exit 2
    fi
  done

  # Safe to Cherry-Pick commit to staging branch
  echo "[+] Transposing commit ${COMMIT} to ${REBASE_BRANCH}"
  ${NESSIE_CLI} --uri "${NESSIE_URI}" cherry-pick "${COMMIT}" --onto "${REBASE_BRANCH}"
done

echo "[SUCCESS] Source commits cleanly ported. Performing Fast-Forward Merge..."
${NESSIE_CLI} --uri "${NESSIE_URI}" merge "${REBASE_BRANCH}" "${TARGET_BRANCH}" --force

echo "[*] Cleaning up temporary branches"
${NESSIE_CLI} --uri "${NESSIE_URI}" branch delete "${REBASE_BRANCH}"
echo "[*] Complete. Target branch '${TARGET_BRANCH}' advanced successfully."
```

---

## 2. Nessie-Iceberg Garbage Collection & Dangling Snapshot Purge

Running standard Apache Iceberg `expire_snapshots` procedures against an individual branch can corrupt snapshot dependencies required by other live branches or tags in Nessie.

Project Nessie mandates a two-stage garbage collection architecture:
1. **Catalog Cut-Off Resolution (Nessie-GC):** Evaluates all branches, tags, and commits to identify active vs. unreferenced metadata trees.
2. **Object Store Sweeping:** Physically walks dead manifest lists, manifests, and data files on S3/GCS to purge unreferenced objects without causing data loss across concurrent branches.

```
Nessie Commit Log (All Branches & Tags)
         │
         ▼
[Step 1: nessie-gc Mark Phase] ──► Produces Hashed Bloom Filter / Identification Log
         │
         ▼
[Step 2: Table Metadata Walk]  ──► Reconciles Live Snapshots with S3 Storage Layout
         │
         ▼
[Step 3: Sweep Execution Engine] ──► S3 Object Deletions (Batch Delete Mode)
```

### Complete Nessie GC Configuration (`nessie-gc-config.yaml`)

```yaml
version: 2
gc:
  defaultCutoff: "P14D" # Retain 14 days of history globally
  branchCutoffs:
    - branch: "main"
      cutoff: "P30D" # Retain 30 days of commits for production main
    - branch: "staging"
      cutoff: "P7D"
    - branch: "etl-temp-.*"
      cutoff: "PT1H" # Purge scratch/ephemeral branches older than 1 hour
  tableCutoffs:
    - table: "finance.gl_transactions"
      cutoff: "P90D" # Override for strict financial compliance
  deadBranchCutoff: "PT24H" # Purge dropped references after 24 hours
```

### Automated Nessie GC Mark-and-Sweep Engine

The following Spark-based Python script integrates the Nessie GC identification module with PyIceberg/PySpark file sweeping.

```python
import sys
import logging
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("NessieGCEngine")

def run_nessie_gc(spark: SparkSession, nessie_uri: str, warehouse_path: str):
    logger.info("Initializing Nessie GC Pipeline")

    # Step 1: Run Nessie Mark Phase via Spark-Extension or Command Line Tool
    # Generates the transient live manifest list containing all active snapshot IDs across all references
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie_gc_internal")
    
    logger.info("Identifying Live Commits across all branches and tags...")
    spark.sql(f"""
        CALL nessie.system.identify_gc_candidates(
            branch_cutoff_policy => 'main=P30D;staging=P7D;default=P14D',
            dead_reference_cutoff_policy => 'PT24H',
            output_table => 'nessie_gc_internal.live_candidates'
        )
    """).show(truncate=False)

    # Step 2: Fetch table keys managed by Nessie
    tables_to_sweep = spark.sql("""
        SELECT DISTINCT table_name 
        FROM nessie_gc_internal.live_candidates 
        WHERE action = 'SWEEP'
    """).collect()

    logger.info(f"Identified {len(tables_to_sweep)} candidate tables requiring physical file sweep.")

    catalog = load_catalog(
        "nessie",
        **{
            "uri": nessie_uri,
            "warehouse": warehouse_path,
            "py-catalog-impl": "pyiceberg.nessie.NessieCatalog"
        }
    )

    # Step 3: Sweep Expired Snapshots for each Table
    for row in tables_to_sweep:
        full_table_name = row["table_name"]
        logger.info(f"Executing deep sweep on: {full_table_name}")
        
        try:
            iceberg_table = catalog.load_table(full_table_name)
            
            # Fetch globally active snapshots for this specific table from our GC run
            active_snapshots_df = spark.sql(f"""
                SELECT snapshot_id 
                FROM nessie_gc_internal.live_candidates 
                WHERE table_name = '{full_table_name}' AND is_live = true
            """)
            active_snapshot_ids = [r["snapshot_id"] for r in active_snapshots_df.collect()]

            # Determine expired snapshots
            all_snapshots = [s.snapshot_id for s in iceberg_table.metadata.snapshots]
            dead_snapshots = list(set(all_snapshots) - set(active_snapshot_ids))

            logger.info(f"Table {full_table_name}: Total Snapshots = {len(all_snapshots)}, Retained = {len(active_snapshot_ids)}, Expiring = {len(dead_snapshots)}")

            if dead_snapshots:
                # Issue programmatic expiration bypassing standard single-branch expiration rules
                expire_proc = spark.sql(f"""
                    CALL nessie.system.expire_table_snapshots(
                        table => '{full_table_name}',
                        retain_snapshots => array({','.join(map(str, active_snapshot_ids))}),
                        clean_orphan_files => true,
                        orphan_file_retention_period => '1d'
                    )
                """)
                expire_proc.show(truncate=False)

        except NoSuchTableError:
            logger.warning(f"Table {full_table_name} was dropped while GC was running. Scheduling full path deletion.")
            spark.sql(f"CALL nessie.system.purge_dangling_files(path_uri => '{warehouse_path}/{full_table_name.replace('.', '/')}')")
        except Exception as e:
            logger.error(f"Failed to sweep table {full_table_name}: {str(e)}", exc_info=True)
            continue

    logger.info("Dropping temporary GC identification state...")
    spark.sql("DROP TABLE IF EXISTS nessie_gc_internal.live_candidates")
    logger.info("Nessie Garbage Collection successfully concluded.")

if __name__ == "__main__":
    spark_session = (
        SparkSession.builder
        .appName("Nessie-GC-Engine")
        .config("spark.sql.extensions", "org.projectnessie.spark.extensions.NessieSparkSessionExtensions")
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", "http://nessie.lakehouse.internal:19120/api/v2")
        .config("spark.sql.catalog.nessie.ref", "main")
        .config("spark.sql.catalog.nessie.warehouse", "s3a://prod-lakehouse-warehouse/")
        .getOrCreate()
    )

    run_nessie_gc(
        spark=spark_session,
        nessie_uri="http://nessie.lakehouse.internal:19120/api/v2",
        warehouse_path="s3a://prod-lakehouse-warehouse/"
    )
```

---

## 3. Catalog Performance Benchmark & Concurrency Audit Protocol

To ensure high-throughput execution under extreme concurrency (such as hundreds of parallel ingestion pipelines triggering Write-Audit-Publish patterns), deploy this load-testing suite to benchmark reference updates, merge operations, and commit latencies against the Nessie backend.

### Concurrency Benchmark Harness (`nessie_load_audit.py`)

```python
import time
import uuid
import statistics
import concurrent.futures
import requests

NESSIE_API_BASE = "http://nessie.lakehouse.internal:19120/api/v2"
NUM_WORKERS = 32
OPERATIONS_PER_WORKER = 25

session = requests.Session()
adapter = requests.adapters.HTTPAdapter(pool_connections=100, pool_maxsize=100)
session.mount("http://", adapter)

def get_main_hash():
    r = session.get(f"{NESSIE_API_BASE}/trees/main")
    r.raise_for_status()
    return r.json()["reference"]["hash"]

def execute_wap_cycle(worker_id: int, iteration: int):
    timings = {}
    
    # 1. Branch Creation Latency
    branch_name = f"bench-worker-{worker_id}-{iteration}-{uuid.uuid4().hex[:6]}"
    start = time.perf_counter()
    main_hash = get_main_hash()
    r = session.post(
        f"{NESSIE_API_BASE}/trees/branch",
        json={"name": branch_name, "type": "BRANCH", "hash": main_hash}
    )
    if r.status_code != 200:
        return {"error": f"Branch create failed: {r.status_code} - {r.text}"}
    timings["branch_create_s"] = time.perf_counter() - start
    branch_hash = r.json()["hash"]

    # 2. Commit Latency (Simulating Mock Iceberg Table Pointer Transition)
    target_key = {"elements": ["benchmarks", f"table_{worker_id}"]}
    start = time.perf_counter()
    commit_payload = {
        "commitMeta": {
            "message": f"Worker {worker_id} Iteration {iteration} ingest",
            "properties": {"engine": "audit_engine_v1"}
        },
        "operations": [
            {
                "type": "PUT",
                "key": target_key,
                "content": {
                    "type": "ICEBERG_TABLE",
                    "id": f"content-{worker_id}-{iteration}",
                    "metadataLocation": f"s3://lakehouse-bench/metadata/{uuid.uuid4()}.metadata.json",
                    "schemaId": 1,
                    "snapshotId": int(time.time() * 1000)
                }
            }
        ]
    }
    r = session.post(
        f"{NESSIE_API_BASE}/trees/branch/{branch_name}@{branch_hash}/commit",
        json=commit_payload
    )
    if r.status_code != 200:
        # Cleanup before exit
        session.delete(f"{NESSIE_API_BASE}/trees/branch/{branch_name}@{branch_hash}")
        return {"error": f"Commit failed: {r.status_code} - {r.text}"}
    timings["commit_s"] = time.perf_counter() - start
    committed_hash = r.json()["targetBranch"]["hash"]

    # 3. Merge Latency
    start = time.perf_counter()
    merge_payload = {
        "fromRefName": branch_name,
        "fromHash": committed_hash
    }
    current_main_hash = get_main_hash()
    r = session.post(
        f"{NESSIE_API_BASE}/trees/main@{current_main_hash}/merge",
        json=merge_payload
    )
    merge_status = r.status_code
    timings["merge_s"] = time.perf_counter() - start

    # 4. Clean up worker branch
    session.delete(f"{NESSIE_API_BASE}/trees/branch/{branch_name}@{committed_hash}")

    if merge_status not in [200, 204]:
        timings["conflict"] = True
    else:
        timings["conflict"] = False

    return timings

def main():
    print(f"[*] Starting Nessie Catalog Benchmark: {NUM_WORKERS} Threads, {OPERATIONS_PER_WORKER} Iterations/Thread")
    total_runs = NUM_WORKERS * OPERATIONS_PER_WORKER
    start_total = time.perf_counter()
    
    branch_times = []
    commit_times = []
    merge_times = []
    conflicts = 0
    errors = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=NUM_WORKERS) as executor:
        futures = [
            executor.submit(execute_wap_cycle, w_id, i)
            for w_id in range(NUM_WORKERS)
            for i in range(OPERATIONS_PER_WORKER)
        ]
        
        for future in concurrent.futures.as_completed(futures):
            res = future.result()
            if "error" in res:
                errors += 1
            else:
                branch_times.append(res["branch_create_s"])
                commit_times.append(res["commit_s"])
                merge_times.append(res["merge_s"])
                if res["conflict"]:
                    conflicts += 1

    duration = time.perf_counter() - start_total
    
    print("\n========== AUDIT BENCHMARK RESULTS ==========")
    print(f"Total Requests Processed: {total_runs} WAP Cycles in {duration:.2f}s ({total_runs/duration:.2f} cycles/sec)")
    print(f"Failures / Infrastructure Errors: {errors}")
    print(f"Optimistic Locking Conflicts Caught: {conflicts} ({(conflicts/total_runs)*100:.2f}%)")
    
    def print_metric(name, values):
        if not values:
            return
        values.sort()
        p50 = statistics.median(values) * 1000
        p95 = values[int(len(values) * 0.95)] * 1000
        p99 = values[int(len(values) * 0.99)] * 1000
        print(f"{name:20}: p50={p50:6.1f}ms | p95={p95:6.1f}ms | p99={p99:6.1f}ms")

    print_metric("Branch Create Latency", branch_times)
    print_metric("Commit Latency", commit_times)
    print_metric("Merge Latency", merge_times)
    print("=============================================\n")

if __name__ == "__main__":
    main()
```

### Performance Standards & Production Sizing

| Metric | Target SLA | Degraded Threshold | Remediation Vector |
| :--- | :--- | :--- | :--- |
| **Branch Creation (p95)** | `< 50ms` | `> 250ms` | Check PostgreSQL IOPS; increase connection pool min-idle sizing. |
| **Commit Latency (p95)** | `< 120ms` | `> 500ms` | Check backend lock contention; configure PostgreSQL table partitioning for Nessie store. |
| **FF Merge Latency (p95)** | `< 80ms` | `> 400ms` | Scale Nessie application pods horizontally; tune HikariCP limits. |
| **Contention Error Rate** | `< 5.0%` | `> 15.0%` | Namespace isolation: Ensure distinct ETL processes write to discrete content namespaces. |

#### Backend Database Connection Pool Tuning (PostgreSQL Quarkus Configuration)

Add these environment variables to the Nessie container definition to optimize under extreme concurrency:

```ini
# Java Virtual Machine GC and Heap Allocation
JAVA_OPTS=-Xms8g -Xmx8g -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=45

# HikariCP Pool Sizing for High Concurrency Merges
QUARKUS_DATASOURCE_JDBC_ACQUISITION_TIMEOUT=PT10S
QUARKUS_DATASOURCE_JDBC_MAX_SIZE=128
QUARKUS_DATASOURCE_JDBC_MIN_SIZE=32
QUARKUS_DATASOURCE_JDBC_IDLE_REMOVAL_INTERVAL=PT5M

# Nessie Version Store Caching
NESSIE_VERSION_STORE_PERSIST_CACHE_CAPACITY_MB=2048
NESSIE_VERSION_STORE_PERSIST_CACHE_EXPIRATION=PT15M
```

---

## 4. Enterprise Disaster Recovery & Split-Brain Runbooks

### Runbook A: Accidental `main` Branch Truncation or Erroneous Force Update

**Trigger:** A rogue batch job force-merged an empty state or advanced the `main` branch HEAD to an invalid commit hash.

```bash
#!/usr/bin/env bash
set -euo pipefail

NESSIE_URI="http://nessie.lakehouse.internal:19120/api/v2"
NESSIE_CLI="/usr/local/bin/nessie"
BRANCH="main"
DISASTER_TIME_UTC="$1" # e.g. "2024-05-10T14:30:00Z"

echo "[!] EMERGENCY ALERT: Rolling back ${BRANCH} to pre-disaster state prior to: ${DISASTER_TIME_UTC}"

# 1. Identify the last clean commit hash before disaster event
echo "[*] Querying commit history..."
LAST_CLEAN_HASH=$(curl -s "${NESSIE_URI}/trees/tree/${BRANCH}/log" | \
  jq -r --arg TIME "${DISASTER_TIME_UTC}" '
    .logEntries[] | 
    select(.commitMeta.commitTime < $TIME) | 
    .commitMeta.hash' | head -n 1)

if [ -z "${LAST_CLEAN_HASH}" ]; then
  echo "[CRITICAL] Could not locate a valid commit preceding ${DISASTER_TIME_UTC}"
  exit 1
fi

echo "[+] Recovered target commit: ${LAST_CLEAN_HASH}"

# 2. Snapshot current corrupted HEAD for forensic audit
CURRENT_CORRUPT_HASH=$(${NESSIE_CLI} --uri "${NESSIE_URI}" branch "${BRANCH}" | awk '{print $2}')
FORENSIC_REF="forensics/corrupt-main-${CURRENT_CORRUPT_HASH:0:8}"
echo "[*] Preserving current corrupt state as: ${FORENSIC_REF}"
${NESSIE_CLI} --uri "${NESSIE_URI}" branch create "${FORENSIC_REF}" "${BRANCH}"

# 3. Force-reassign main to the last clean hash
echo "[!] EXECUTING IMMUTABLE REFERENCE RESET: Overwriting ${BRANCH} HEAD..."
${NESSIE_CLI} --uri "${NESSIE_URI}" branch force-assign "${BRANCH}" "${LAST_CLEAN_HASH}"

# 4. Verify integrity
CONFIRMED_HASH=$(${NESSIE_CLI} --uri "${NESSIE_URI}" branch "${BRANCH}" | awk '{print $2}')
if [ "${CONFIRMED_HASH}" == "${LAST_CLEAN_HASH}" ]; then
  echo "[SUCCESS] Recovery complete. ${BRANCH} has been pinned to ${CONFIRMED_HASH}."
else
  echo "[FATAL] Recovery failed. ${BRANCH} is at ${CONFIRMED_HASH}"
  exit 1
fi
```

---

### Runbook B: Split-Brain / Catalog Metadata Divergence Diagnostics

**Trigger:** Nessie points to metadata `00045-uuid.metadata.json`, but object store contains `00048-uuid.metadata.json`, or the storage file is missing (HTTP 404 / NoSuchKey).

```
Divergence Scenario:
===================
Nessie Commit Log:  ──► [Commit C42] ──► points to: .../metadata/00045-a1b2.metadata.json
                                                              │
                                                        S3 Bucket: [MISSING!] (404 NoSuchKey)
                                                        Available: .../metadata/00048-c3d4.metadata.json
```

Execute this forensic reconciliation protocol:

```python
import sys
import json
import boto3
import requests
from urllib.parse import urlparse

NESSIE_URI = "http://nessie.lakehouse.internal:19120/api/v2"
TABLE_KEY = sys.argv[1] # e.g. "finance.accounts"
BRANCH = "main"

s3 = boto3.client("s3")

def diagnose_and_repair():
    print(f"[*] Diagnosing table entry for: {TABLE_KEY} on {BRANCH}")
    
    # 1. Fetch current content entity from Nessie
    r = requests.get(f"{NESSIE_URI}/trees/tree/{BRANCH}/entries?filter=entry.name=='{TABLE_KEY}'")
    r.raise_for_status()
    entries = r.json().get("entries", [])
    
    if not entries:
        print(f"[!] No content record found for {TABLE_KEY}")
        return

    content_id = entries[0]["contentId"]
    r_val = requests.get(f"{NESSIE_URI}/trees/tree/{BRANCH}/contents/{TABLE_KEY}")
    current_meta_location = r_val.json()["metadataLocation"]
    print(f"[+] Nessie metadata pointer : {current_meta_location}")

    # 2. Inspect Object Store
    parsed_s3 = urlparse(current_meta_location)
    bucket = parsed_s3.netloc
    key = parsed_s3.path.lstrip("/")

    meta_exists = False
    try:
        s3.head_object(Bucket=bucket, Key=key)
        meta_exists = True
        print("[+] Direct validation passed: S3 metadata pointer is intact.")
    except Exception:
        print("[ALERT] CRITICAL: S3 Metadata object is unreadable or missing.")

    if not meta_exists:
        print("[*] Performing Storage Discovery to identify most recent valid metadata JSON...")
        base_prefix = "/".join(key.split("/")[:-1])
        resp = s3.list_objects_v2(Bucket=bucket, Prefix=base_prefix)
        
        candidates = [
            obj["Key"] for obj in resp.get("Contents", []) 
            if obj["Key"].endswith(".metadata.json")
        ]
        candidates.sort(reverse=True)

        if not candidates:
            print("[FATAL] Zero metadata JSON files located in base directory.")
            sys.exit(1)

        latest_key = candidates[0]
        reconstructed_s3_uri = f"s3://{bucket}/{latest_key}"
        print(f"[+] Discovered latest candidate pointer: {reconstructed_s3_uri}")

        # Validate that the candidate metadata file has valid Iceberg syntax
        obj = s3.get_object(Bucket=bucket, Key=latest_key)
        parsed_json = json.loads(obj["Body"].read().decode("utf-8"))
        snapshot_id = parsed_json.get("current-snapshot-id")
        schema_id = parsed_json.get("current-schema-id")
        print(f"[+] Verified valid Iceberg root. Current Snapshot ID: {snapshot_id}")

        # 3. Patch Nessie with the reconstructed pointer
        print("[*] Submitting commit to update Nessie pointer...")
        branch_ref = requests.get(f"{NESSIE_URI}/trees/{BRANCH}").json()
        current_branch_hash = branch_ref["reference"]["hash"]

        patch_payload = {
            "commitMeta": {
                "message": f"Disaster Recovery: Pointer sync

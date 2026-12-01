# Module 3: Advanced Workflows, Real-World Case Studies & Blueprints

## 1. Production Table Maintenance Engine

Iceberg tables degrade in performance without regular storage optimization. Frequent streaming appends and transactional updates generate small files, dead snapshots, unreferenced manifests, and dangling deletion vectors. 

The production maintenance engine below unifies four core operations into an automated, fault-tolerant orchestration script:
1. **Compaction:** Dynamic Bin-Pack and Z-Order Sort compaction via `rewrite_data_files`.
2. **Manifest Optimization:** Manifest tree defragmentation via `rewrite_manifests`.
3. **Snapshot Lifecycle Expiration:** Truncating metadata histories and reclaiming base storage.
4. **Orphan File Eviction:** Purging unreferenced physical objects past safety retention windows.

```
Lakehouse Optimization Pipeline
┌────────────────────────────────────────────────────────┐
│ Target: production.ecommerce.orders                    │
├────────────────────────────────────────────────────────┤
│                                                        │
│ 1. Rewrite Data Files                                  │
│    ├── Bin-Pack Strategy (Unsorted / Low-churn)        │
│    └── Sort / Z-Order (High-cardinality search)        │
│                                                        │
│ 2. Rewrite Manifests                                   │
│    └── Optimize Manifest Tree & Partition Indices      │
│                                                        │
│ 3. Expire Snapshots                                    │
│    └── Prune older than retention threshold (e.g. 7d)  │
│                                                        │
│ 4. Remove Orphan Files                                 │
│    └── Purge storage blobs outside metadata tree (>3d) │
│                                                        │
└────────────────────────────────────────────────────────┘
```

### 1.1 Complete Maintenance Script (`table_maintenance_engine.py`)

```python
#!/usr/bin/env python3
"""
Production Iceberg Table Maintenance Engine.
Executes multi-phase maintenance: bin-pack/sort compaction, manifest rewrite,
snapshot expiration, and orphan cleanup.
"""

import sys
import logging
from datetime import datetime, timezone, timedelta
from typing import Optional, List, Dict, Any
from dataclasses import dataclass
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s]: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("IcebergMaintenanceEngine")


@dataclass(frozen=True)
class MaintenanceConfig:
    table_identifier: str
    compaction_strategy: str  # "binpack" or "sort"
    sort_columns: Optional[List[str]] = None
    target_file_size_bytes: int = 536870912  # 512 MB
    min_file_size_bytes: int = 104857600     # 100 MB
    max_file_size_bytes: int = 805306368     # 768 MB
    min_input_files: int = 5
    max_concurrent_file_groups: int = 10
    snapshot_retention_days: int = 7
    snapshot_min_to_keep: int = 10
    orphan_retention_days: int = 3
    orphan_location: Optional[str] = None


class IcebergMaintenancePipeline:
    def __init__(self, spark: SparkSession, config: MaintenanceConfig):
        self.spark = spark
        self.config = config

    def execute_compaction(self) -> None:
        logger.info(f"Starting compaction on {self.config.table_identifier} using strategy: {self.config.compaction_strategy}")
        
        base_options = [
            f"'target-file-size-bytes'='{self.config.target_file_size_bytes}'",
            f"'min-file-size-bytes'='{self.config.min_file_size_bytes}'",
            f"'max-file-size-bytes'='{self.config.max_file_size_bytes}'",
            f"'min-input-files'='{self.config.min_input_files}'",
            f"'max-concurrent-file-group-rewrites'='{self.config.max_concurrent_file_groups}'",
            "'partial-progress.enabled'='true'",
            "'partial-progress.max-commits'='10'"
        ]

        if self.config.compaction_strategy.lower() == "sort":
            if not self.config.sort_columns:
                raise ValueError("Sort strategy selected, but no sort columns were configured.")
            sort_order_str = ", ".join(self.config.sort_columns)
            base_options.append(f"'strategy'='sort'")
            base_options.append(f"'sort-order'='{sort_order_str}'")
        else:
            base_options.append(f"'strategy'='binpack'")

        options_clause = ", ".join(base_options)
        sql_statement = f"""
            CALL system.rewrite_data_files(
                table => '{self.config.table_identifier}',
                options => map({options_clause})
            )
        """
        logger.info(f"Executing SQL: {sql_statement}")
        result_df = self.spark.sql(sql_statement)
        summary = result_df.collect()[0]
        logger.info(
            f"Compaction Complete -> Rewritten Data Files: {summary['rewritten_data_files_count']}, "
            f"Added Data Files: {summary['added_data_files_count']}, "
            f"Rewritten Bytes: {summary['rewritten_bytes_count']}"
        )

    def execute_manifest_optimization(self) -> None:
        logger.info(f"Optimizing manifest tree for: {self.config.table_identifier}")
        sql_statement = f"""
            CALL system.rewrite_manifests(
                table => '{self.config.table_identifier}',
                use_caching => true
            )
        """
        result_df = self.spark.sql(sql_statement)
        summary = result_df.collect()[0]
        logger.info(
            f"Manifest Rewrite Complete -> Rewritten Manifests: {summary['rewritten_manifests_count']}, "
            f"Added Manifests: {summary['added_manifests_count']}"
        )

    def execute_snapshot_expiration(self) -> None:
        cutoff_timestamp = datetime.now(timezone.utc) - timedelta(days=self.config.snapshot_retention_days)
        cutoff_str = cutoff_timestamp.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        
        logger.info(
            f"Expiring snapshots for {self.config.table_identifier} older than {cutoff_str} "
            f"(Retaining minimum {self.config.snapshot_min_to_keep})"
        )
        
        sql_statement = f"""
            CALL system.expire_snapshots(
                table => '{self.config.table_identifier}',
                older_than => TIMESTAMP '{cutoff_str}',
                retain_last => {self.config.snapshot_min_to_keep}
            )
        """
        result_df = self.spark.sql(sql_statement)
        summary = result_df.collect()[0]
        logger.info(
            f"Snapshot Expiration Complete -> Deleted Data Files: {summary['deleted_data_files_count']}, "
            f"Deleted Position Delete Files: {summary['deleted_position_delete_files_count']}, "
            f"Deleted Equality Delete Files: {summary['deleted_equality_delete_files_count']}, "
            f"Deleted Manifests: {summary['deleted_manifest_lists_count']}"
        )

    def execute_orphan_file_removal(self) -> None:
        cutoff_timestamp = datetime.now(timezone.utc) - timedelta(days=self.config.orphan_retention_days)
        cutoff_str = cutoff_timestamp.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        
        logger.info(f"Scanning for orphan files older than {cutoff_str} on: {self.config.table_identifier}")
        
        location_clause = f", location => '{self.config.orphan_location}'" if self.config.orphan_location else ""
        sql_statement = f"""
            CALL system.remove_orphan_files(
                table => '{self.config.table_identifier}',
                older_than => TIMESTAMP '{cutoff_str}'
                {location_clause}
            )
        """
        result_df = self.spark.sql(sql_statement)
        orphans = [row["orphan_file_location"] for row in result_df.collect()]
        logger.info(f"Orphan Cleanup Complete -> Removed {len(orphans)} unreferenced physical files.")

    def run_all(self) -> None:
        start_time = datetime.now(timezone.utc)
        logger.info(f"=== Starting Scheduled Maintenance for {self.config.table_identifier} ===")
        try:
            self.execute_compaction()
            self.execute_manifest_optimization()
            self.execute_snapshot_expiration()
            self.execute_orphan_file_removal()
            elapsed = datetime.now(timezone.utc) - start_time
            logger.info(f"=== Maintenance Pipeline Finished Successfully in {elapsed} ===")
        except Exception as e:
            logger.error(f"Maintenance Pipeline Failed: {str(e)}", exc_info=True)
            raise


if __name__ == "__main__":
    spark_session = (
        SparkSession.builder
        .appName("Production-Iceberg-Maintenance-Engine")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v1")
        .config("spark.sql.catalog.nessie.ref", "main")
        .config("spark.sql.catalog.nessie.warehouse", "s3a://production-lakehouse-warehouse/")
        .config("spark.sql.defaultCatalog", "nessie")
        .getOrCreate()
    )

    pipeline_config = MaintenanceConfig(
        table_identifier="nessie.ecommerce.order_events",
        compaction_strategy="sort",
        sort_columns=["event_date", "merchant_id", "order_id"],
        target_file_size_bytes=536870912,  # 512 MB
        min_file_size_bytes=104857600,     # 100 MB
        max_file_size_bytes=805306368,     # 768 MB
        min_input_files=5,
        max_concurrent_file_groups=8,
        snapshot_retention_days=7,
        snapshot_min_to_keep=14,
        orphan_retention_days=3
    )

    pipeline = IcebergMaintenancePipeline(spark=spark_session, config=pipeline_config)
    pipeline.run_all()
```

### 1.2 Maintenance Tuning Reference

| Configuration Parameter | Default Value | Recommended Production Setting | Failure Mode / Consequence of Misconfiguration |
| :--- | :--- | :--- | :--- |
| `target-file-size-bytes` | 536870912 (512MB) | 536870912 (512MB) to 1073741824 (1GB) | If set too low (<64MB): Small file explosion remains. If set too high (>2GB): Spark tasks spill to disk, driving read skew and out-of-memory errors during scans. |
| `min-file-size-bytes` | 375809638 (0.75 * target) | 0.75 * `target-file-size-bytes` | If set too close to `target-file-size-bytes`: Compaction rewrites files unnecessarily, burning S3 write costs and compute credits. |
| `max-file-size-bytes` | 966367641 (1.8 * target) | 1.8 * `target-file-size-bytes` | If set lower than target size: Files split too aggressively, causing split-amplification during join operations. |
| `min-input-files` | 5 | 5 - 10 | If set to 1: Bin-pack packs single files into themselves, generating duplicate commits and burning I/O for zero storage gain. |
| `max-concurrent-file-group-rewrites` | 5 | Scaled to: `Total Cluster Cores / 8` | If set too high: Exhausts executor memory, throwing `OutOfMemoryError` and failing the commit. If set too low: Maintenance jobs take too long, drifting past pipeline SLAs. |
| `partial-progress.enabled` | false | `true` | If `false`: A single failed partition or network timeout aborts the entire multi-terabyte compaction, discarding all rewritten files. |
| `older_than` (Expire Snapshots) | None | System timestamp - 7 days | If set too short (<1 day): Aborts concurrent long-running analytics queries with `ValidationException` or missing data file errors. |
| `older_than` (Orphan Files) | None | System timestamp - 3 days | If set to 0 or immediately: Permanently deletes data files belonging to actively writing concurrent transactions. |

---

## 2. The Write-Audit-Publish (WAP) Engine

The Write-Audit-Publish pattern prevents corrupted, unvalidated, or schema-drifted data from reaching the production branch. This engine implements WAP using native Iceberg branching within Project Nessie/Spark catalogs.

```
Write-Audit-Publish Flow
┌──────────────────┐
│ Ingestion Batch  │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│ Write to Branch  │  ──> spark.wap.branch = 'wap_audit_20241024'
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│  Audit Engine    │
│  ├── Row Variance│
│  ├── Null Limits │
│  └── Duplicates  │
└────────┬─────────┘
         │
     [Passes?]
     ├── YES ──> Fast-Forward Commit: wap_audit_20241024 ──> main
     └── NO  ──> Hard Drop Branch (Zero Blast Radius on main)
```

### 2.1 Complete Production Implementation (`wap_orchestrator.py`)

```python
#!/usr/bin/env python3
"""
Write-Audit-Publish (WAP) Pipeline Engine.
Leverages Iceberg Branching and Nessie Catalog references to isolate,
audit, and atomically promote incoming data.
"""

import sys
import uuid
import logging
from typing import List, Dict, Any
from dataclasses import dataclass
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s]: %(message)s")
logger = logging.getLogger("WAPEngine")


@dataclass(frozen=True)
class TableQualityContract:
    row_count_min: int
    row_count_max_variance_ratio: float  # e.g., 0.50 means current batch cannot drift >50% lower than historical average
    critical_not_null_fields: List[str]
    unique_key_fields: List[str]
    allowed_categorical_values: Dict[str, List[str]]


class WAPEngineException(Exception):
    """Raised when an audit check fails, triggering isolated branch eviction."""
    pass


class IcebergWAPOrchestrator:
    def __init__(
        self,
        spark: SparkSession,
        catalog_name: str,
        database: str,
        table_name: str,
        contract: TableQualityContract
    ):
        self.spark = spark
        self.catalog = catalog_name
        self.database = database
        self.table_name = table_name
        self.contract = contract
        self.full_table_name = f"{self.catalog}.{self.database}.{self.table_name}"
        self.branch_name = f"wap_{uuid.uuid4().hex[:8]}"

    def create_isolated_branch(self) -> None:
        logger.info(f"Creating isolated branch '{self.branch_name}' on table {self.full_table_name}")
        self.spark.sql(f"""
            ALTER TABLE {self.full_table_name} 
            CREATE BRANCH `{self.branch_name}`
        """)

    def write_payload_to_branch(self, staged_df: Any) -> None:
        logger.info(f"Writing staged DataFrame to branch '{self.branch_name}' of {self.full_table_name}")
        (
            staged_df.write
            .format("iceberg")
            .option("branch", self.branch_name)
            .mode("append")
            .save(self.full_table_name)
        )

    def execute_audit_suite(self) -> None:
        logger.info(f"Starting audit checks on branch '{self.branch_name}'")
        
        # Load from branch
        branch_df = (
            self.spark.read
            .format("iceberg")
            .option("branch", self.branch_name)
            .load(self.full_table_name)
        )
        
        # Isolate the exact delta written on this branch (excluding parent main data)
        main_df = (
            self.spark.read
            .format("iceberg")
            .load(self.full_table_name)
        )
        
        # Calculate distinct appended rows using Iceberg table metadata metrics
        total_branch_count = branch_df.count()
        baseline_main_count = main_df.count()
        appended_row_count = total_branch_count - baseline_main_count
        
        logger.info(f"Branch row total: {total_branch_count}, Baseline: {baseline_main_count}, Appended: {appended_row_count}")

        # Check 1: Minimum records written
        if appended_row_count < self.contract.row_count_min:
            raise WAPEngineException(
                f"Audit Failure: Appended rows ({appended_row_count}) is below minimum allowed threshold ({self.contract.row_count_min})"
            )

        # Check 2: Null validation on critical fields (evaluated across branch appended data)
        audit_view_name = f"branch_delta_{self.branch_name}"
        branch_df.createOrReplaceTempView(audit_view_name)
        
        for field in self.contract.critical_not_null_fields:
            null_count = self.spark.sql(f"SELECT COUNT(*) as cnt FROM {audit_view_name} WHERE {field} IS NULL").collect()[0]["cnt"]
            if null_count > 0:
                raise WAPEngineException(
                    f"Audit Failure: Found {null_count} nulls in required non-null field '{field}' on branch '{self.branch_name}'"
                )

        # Check 3: Primary key uniqueness
        pk_expr = ", ".join(self.contract.unique_key_fields)
        duplicate_count = self.spark.sql(f"""
            SELECT {pk_expr}, COUNT(*) 
            FROM {audit_view_name} 
            GROUP BY {pk_expr} 
            HAVING COUNT(*) > 1
        """).count()
        
        if duplicate_count > 0:
            raise WAPEngineException(
                f"Audit Failure: Found {duplicate_count} duplicate primary key occurrences for fields [{pk_expr}] on branch '{self.branch_name}'"
            )

        # Check 4: Value bounds / categorical white-lists
        for column_name, allowed_values in self.contract.allowed_categorical_values.items():
            formatted_allowed = ", ".join([f"'{val}'" for val in allowed_values])
            invalid_domain_count = self.spark.sql(f"""
                SELECT COUNT(*) as cnt 
                FROM {audit_view_name} 
                WHERE {column_name} NOT IN ({formatted_allowed})
            """).collect()[0]["cnt"]
            
            if invalid_domain_count > 0:
                raise WAPEngineException(
                    f"Audit Failure: Found {invalid_domain_count} records violating allowed domain on field '{column_name}'"
                )

        logger.info("All WAP Audit checks passed successfully.")

    def publish(self) -> None:
        logger.info(f"Publishing changes: Fast-forwarding main branch to '{self.branch_name}'")
        try:
            self.spark.sql(f"""
                CALL {self.catalog}.system.fast_forward(
                    table => '{self.full_table_name}',
                    branch => 'main',
                    to => '{self.branch_name}'
                )
            """)
            logger.info("Fast-forward successful. Branch published to main.")
        finally:
            self.drop_branch()

    def drop_branch(self) -> None:
        logger.info(f"Dropping lifecycle branch '{self.branch_name}'")
        try:
            self.spark.sql(f"""
                ALTER TABLE {self.full_table_name} 
                DROP BRANCH IF EXISTS `{self.branch_name}`
            """)
        except Exception as e:
            logger.warning(f"Branch clean-up encountered warning: {str(e)}")

    def run_pipeline(self, staged_df: Any) -> None:
        self.create_isolated_branch()
        try:
            self.write_payload_to_branch(staged_df)
            self.execute_audit_suite()
            self.publish()
        except WAPEngineException as audit_err:
            logger.error(f"WAP AUDIT REJECTED BATCH: {str(audit_err)}")
            self.drop_branch()
            raise
        except Exception as system_err:
            logger.error(f"System failure during WAP processing: {str(system_err)}")
            self.drop_branch()
            raise


if __name__ == "__main__":
    spark_session = (
        SparkSession.builder
        .appName("Production-WAP-Pipeline")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v1")
        .config("spark.sql.catalog.nessie.ref", "main")
        .config("spark.sql.catalog.nessie.warehouse", "s3a://production-lakehouse-warehouse/")
        .config("spark.sql.defaultCatalog", "nessie")
        .getOrCreate()
    )

    # Table setup for validation test
    spark_session.sql("""
        CREATE TABLE IF NOT EXISTS nessie.ecommerce.order_summary (
            order_id STRING,
            customer_id STRING,
            order_status STRING,
            total_amount DOUBLE,
            order_date DATE
        )
        USING iceberg
        PARTITIONED BY (order_date)
    """)

    validation_contract = TableQualityContract(
        row_count_min=1,
        row_count_max_variance_ratio=0.30,
        critical_not_null_fields=["order_id", "customer_id", "order_status"],
        unique_key_fields=["order_id"],
        allowed_categorical_values={"order_status": ["PENDING", "COMPLETED", "CANCELLED", "REFUNDED"]}
    )

    # Ingestion Batch payload
    incoming_data = [
        ("ord_101", "cust_901", "COMPLETED", 129.50, "2024-10-24"),
        ("ord_102", "cust_902", "PENDING", 45.20, "2024-10-24"),
        ("ord_103", "cust_903", "REFUNDED", 89.99, "2024-10-24")
    ]
    columns = ["order_id", "customer_id", "order_status", "total_amount", "order_date"]
    incoming_df = spark_session.createDataFrame(incoming_data, columns).withColumn("order_date", F.to_date("order_date"))

    orchestrator = IcebergWAPOrchestrator(
        spark=spark_session,
        catalog_name="nessie",
        database="ecommerce",
        table_name="order_summary",
        contract=validation_contract
    )

    orchestrator.run_pipeline(incoming_df)
```

---

## 3. GDPR/CCPA Erasure & Mutation Engine

The General Data Protection Regulation (GDPR) and California Consumer Privacy Act (CCPA) mandate that personal data be completely expunged upon request ("Right to be Forgotten"). 

In modern Lakehouses, simple logical `DELETE` operations only generate positional delete or equality delete files (under Merge-on-Read) or new data files containing remaining rows (under Copy-on-Write). **The deleted records continue to persist in uncompacted historical data files and earlier table snapshots.**

```
Physical Erasure Lifecycle
┌────────────────────────┐
│ 1. Merge-on-Read Delete│  ──> Records masked via Delete Vectors (.pdel)
└───────────┬────────────┘
            │
            ▼
┌────────────────────────┐
│ 2. Forced Rewrite      │  ──> Scans .parquet + .pdel, writes pristine .parquet;
│    (Data Compaction)   │      Deletes tombstone references
└───────────┬────────────┘
            │
            ▼
┌────────────────────────┐
│ 3. Snapshot Expiration │  ──> Snapshot referencing original PII data file dropped
│    (retain_last = 1)   │      from metadata list
└───────────┬────────────┘
            │
            ▼
┌────────────────────────┐
│ 4. Orphan File Eviction│  ──> Physical S3/GCS/Azure blob permanently purged;
│    (older_than = now)  │      Data cannot be read via point-in-time travel
└────────────────────────┘
```

To achieve physical, audit-compliant data erasure, you must:
1. Issue row-level delete statements to mask target keys.
2. Force compaction (`rewrite_data_files`) on affected partitions to merge deletion vectors into pristine data files.
3. Expire historical snapshots referencing deleted data.
4. Execute `remove_orphan_files` to purge original files containing PII from physical object storage.

### 3.1 GDPR/CCPA Production Purge Script (`gdpr_erasure_engine.py`)

```python
#!/usr/bin/env python3
"""
GDPR / CCPA Cryptographic & Physical Erasure Automation Engine for Apache Iceberg.
Executes logical deletion, forced hard-compaction, aggressive metadata snapshot expiration,
and orphan storage reclamation to physically expunge PII.
"""

import sys
import logging
from datetime import datetime, timezone, timedelta
from typing import List
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s]: %(message)s")
logger = logging.getLogger("GDPRErasureEngine")


class IcebergGDPRErasureManager:
    def __init__(
        self,
        spark: SparkSession,
        catalog_name: str,
        database: str,
        target_table: str,
        identity_column: str
    ):
        self.spark = spark
        self.catalog = catalog_name
        self.database = database
        self.target_table = target_table
        self.identity_column = identity_column
        self.full_table_name = f"{self.catalog}.{self.database}.{self.target_table}"

    def stage_erasure_requests(self, erasure_keys: List[str]) -> str:
        temp_view_name = "erasure_requests_stage"
        key_schema = [self.identity_column]
        row_data = [(k,) for k in erasure_keys]
        df = self.spark.createDataFrame(row_data, key_schema)
        df.createOrReplaceTempView(temp_view_name)
        logger.info(f"Staged {len(erasure_keys)} erasure keys into temporary view: {temp_view_name}")
        return temp_view_name

    def execute_row_level_delete(self, erasure_view: str) -> None:
        logger.info(f"Executing row-level DELETE on target {self.full_table_name}")
        delete_sql = f"""
            DELETE FROM {self.full_table_name} target
            WHERE EXISTS (
                SELECT 1 FROM {erasure_view} req
                WHERE target.{self.identity_column} = req.{self.identity_column}
            )
        """
        logger.info(f"Executing Query: {delete_sql}")
        self.spark.sql(delete_sql)
        logger.info("Logical row-level deletion completed.")

    def force_physical_compaction(self) -> None:
        logger.info(f"Executing forced compaction on {self.full_table_name} to collapse delete vectors into new Parquet files")
        
        # We explicitly configure min-input-files=1 to force rewrite of ANY file

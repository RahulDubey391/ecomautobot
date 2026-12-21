# Module 2: Runnable Docker Lab, PySpark Workflows & Catalog Configs

## 1. Complete Production-Grade Docker Compose Lab Stack

This stack deploys a fully integrated Git-for-Data lakehouse sandbox locally: Project Nessie as the versioned catalog, MinIO as S3-compatible object storage, PySpark 3.5 configured with Iceberg and Nessie extensions, and Trino for cross-engine SQL queries across Git branches.

Save the configuration below as `docker-compose.yml`.

```yaml
version: '3.8'

networks:
  lakehouse-net:
    driver: bridge
    name: lakehouse-net

volumes:
  minio-data:
    name: minio-data
  nessie-data:
    name: nessie-data

services:
  minio:
    image: minio/minio:RELEASE.2024-03-05T04-48-44Z
    container_name: lakehouse-minio
    environment:
      MINIO_ROOT_USER: admin
      MINIO_ROOT_PASSWORD: password123
    ports:
      - "9000:9000"
      - "9001:9001"
    volumes:
      - minio-data:/data
    networks:
      - lakehouse-net
    command: server /data --console-address ":9001"
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]
      interval: 5s
      timeout: 5s
      retries: 5

  minio-init:
    image: minio/mc:RELEASE.2024-03-05T05-03-34Z
    container_name: lakehouse-minio-init
    depends_on:
      minio:
        condition: service_healthy
    networks:
      - lakehouse-net
    entrypoint: >
      /bin/sh -c "
      /usr/bin/mc alias set local http://minio:9000 admin password123;
      /usr/bin/mc mb --ignore-existing local/warehouse;
      /usr/bin/mc anonymous set public local/warehouse;
      exit 0;
      "

  nessie:
    image: projectnessie/nessie:0.82.0
    container_name: lakehouse-nessie
    environment:
      - QUARKUS_HTTP_PORT=19120
      - NESSIE_VERSION_STORE_TYPE=IN_MEMORY
    ports:
      - "19120:19120"
    networks:
      - lakehouse-net
    healthcheck:
      test: ["CMD-SHELL", "curl -f http://localhost:19120/api/v2/config || exit 1"]
      interval: 5s
      timeout: 5s
      retries: 5

  spark-iceberg:
    image: tabulario/spark-iceberg:3.5.0_1.4.3
    container_name: lakehouse-spark
    depends_on:
      nessie:
        condition: service_healthy
      minio:
        condition: service_healthy
    environment:
      - SPARK_HOME=/opt/spark
      - AWS_ACCESS_KEY_ID=admin
      - AWS_SECRET_ACCESS_KEY=password123
      - AWS_REGION=us-east-1
    ports:
      - "8888:8888"
      - "8080:8080"
      - "4040:4040"
    volumes:
      - ./work:/home/iceberg/work
    networks:
      - lakehouse-net

  trino:
    image: trinodb/trino:438
    container_name: lakehouse-trino
    depends_on:
      nessie:
        condition: service_healthy
      minio:
        condition: service_healthy
    ports:
      - "8085:8080"
    volumes:
      - ./trino/etc:/etc/trino
    networks:
      - lakehouse-net
```

---

## 2. Spark Session Configuration Templates

Below are the production configurations for initializing PySpark with Apache Iceberg and Project Nessie.

### 2.1 Local Docker / MinIO Configuration

Save as `spark_nessie_local.py`:

```python
import os
from pyspark.sql import SparkSession

def get_nessie_spark_session(app_name: str = "NessieIcebergLocal") -> SparkSession:
    """
    Initializes a PySpark session configured for Project Nessie,
    Apache Iceberg, and MinIO S3 object storage.
    """
    # Required dependencies: Iceberg Spark runtime, Nessie Spark Extensions, and AWS bundle
    packages = [
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3",
        "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.82.0",
        "software.amazon.awssdk:bundle:2.20.18",
        "software.amazon.awssdk:url-connection-client:2.20.18"
    ]
    
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", ",".join(packages))
        
        # Enable Iceberg SQL and Nessie CLI syntax extensions
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
        )
        
        # Configure the 'nessie' catalog as an Iceberg REST Catalog
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v2")
        .config("spark.sql.catalog.nessie.ref", "main")
        .config("spark.sql.catalog.nessie.warehouse", "s3://warehouse/")
        
        # S3/MinIO FileIO Configuration
        .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.nessie.s3.endpoint", "http://minio:9000")
        .config("spark.sql.catalog.nessie.s3.path-style-access", "true")
        .config("spark.sql.catalog.nessie.s3.access-key-id", "admin")
        .config("spark.sql.catalog.nessie.s3.secret-access-key", "password123")
        
        # Configure Default Catalog and Hadoop S3A (fallback compatibility)
        .config("spark.sql.defaultCatalog", "nessie")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    
    # Silence excessive execution logging
    spark.sparkContext.setLogLevel("ERROR")
    return spark

if __name__ == "__main__":
    spark = get_nessie_spark_session()
    print("Testing Catalog Connection...")
    spark.sql("LIST REFERENCES IN nessie").show(truncate=False)
    spark.stop()
```

### 2.2 Enterprise AWS EMR / EKS Production Configuration

Save as `spark_nessie_aws.py`:

```python
from pyspark.sql import SparkSession

def get_aws_nessie_spark_session(
    nessie_uri: str,
    s3_bucket_warehouse: str,
    app_name: str = "NessieIcebergProductionAWS"
) -> SparkSession:
    """
    Initializes a production-hardened SparkSession connecting to AWS EMR/EKS,
    AWS STS / IAM Roles for S3 authentication, and Project Nessie.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        
        # Iceberg and Nessie Extensions
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
        )
        
        # Nessie Catalog Setup via v2 REST API
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", nessie_uri)
        .config("spark.sql.catalog.nessie.ref", "main")
        .config("spark.sql.catalog.nessie.warehouse", f"s3://{s3_bucket_warehouse}/")
        
        # Native AWS SDK S3FileIO using IAM Credentials Chain (No static keys)
        .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.nessie.s3.path-style-access", "false")
        
        # Performance tuning for production Iceberg
        .config("spark.sql.catalog.nessie.cache-enabled", "false")  # Mandatory for multi-engine correctness
        .config("spark.sql.iceberg.check-nullability", "true")
        .config("spark.sql.sources.v2.bucketing.enabled", "true")
        .config("spark.sql.defaultCatalog", "nessie")
        .getOrCreate()
    )
```

---

## 3. Nessie REST API Automation Script

This script manages references, commits, tags, and merges using Nessie's v2 REST API directly from Python. It has no dependency on Java or Spark.

Save as `nessie_client_automation.py`:

```python
#!/usr/bin/env python3
import json
import logging
from typing import Dict, Any, Optional
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("NessieClient")

class NessieRestClient:
    def __init__(self, base_url: str = "http://localhost:19120"):
        self.api_url = f"{base_url.rstrip('/')}/api/v2"
        self.session = requests.Session()
        self.session.headers.update({
            "Content-Type": "application/json",
            "Accept": "application/json"
        })

    def get_reference_by_name(self, name: str) -> Dict[str, Any]:
        """Fetch metadata and current commit hash for a branch or tag."""
        url = f"{self.api_url}/trees/{name}"
        response = self.session.get(url)
        if response.status_code == 404:
            raise ValueError(f"Reference '{name}' does not exist.")
        response.raise_for_status()
        return response.json()

    def create_branch(self, branch_name: str, source_ref: str = "main") -> Dict[str, Any]:
        """Create a new branch from a source reference."""
        source_data = self.get_reference_by_name(source_ref)
        source_hash = source_data["reference"]["hash"]

        payload = {
            "name": branch_name,
            "type": "BRANCH",
            "hash": source_hash
        }
        
        url = f"{self.api_url}/trees"
        response = self.session.post(url, json=payload)
        
        if response.status_code == 409:
            logger.warning("Branch '%s' already exists.", branch_name)
            return self.get_reference_by_name(branch_name)
            
        response.raise_for_status()
        logger.info("Successfully created branch '%s' from '%s' at hash %s", branch_name, source_ref, source_hash)
        return response.json()

    def merge_branch(self, source_branch: str, target_branch: str = "main") -> None:
        """
        Merges source_branch into target_branch.
        Target branch must point to the expected hash to prevent concurrency drift.
        """
        source_meta = self.get_reference_by_name(source_branch)
        target_meta = self.get_reference_by_name(target_branch)

        source_hash = source_meta["reference"]["hash"]
        target_hash = target_meta["reference"]["hash"]

        url = f"{self.api_url}/trees/{target_branch}/history/merge"
        payload = {
            "fromRefName": source_branch,
            "fromHash": source_hash
        }

        # Nessie API requires the current target hash in the URI or query to validate atomic state
        response = self.session.post(f"{url}?expectedHash={target_hash}", json=payload)
        response.raise_for_status()
        logger.info("Successfully merged '%s' (hash: %s) into '%s'", source_branch, source_hash, target_branch)

    def delete_branch(self, branch_name: str) -> None:
        """Atomically delete a branch."""
        ref_data = self.get_reference_by_name(branch_name)
        ref_hash = ref_data["reference"]["hash"]
        
        url = f"{self.api_url}/trees/{branch_name}?expectedHash={ref_hash}"
        response = self.session.delete(url)
        response.raise_for_status()
        logger.info("Deleted branch '%s' (last hash: %s)", branch_name, ref_hash)

if __name__ == "__main__":
    client = NessieRestClient("http://localhost:19120")
    
    # 1. Inspect main branch
    main_ref = client.get_reference_by_name("main")
    print("Main Branch Metadata:", json.dumps(main_ref, indent=2))
    
    # 2. Create feature branch
    test_branch = "feature-pipeline-test"
    client.create_branch(test_branch, source_ref="main")
    
    # 3. Clean up test branch
    client.delete_branch(test_branch)
```

---

## 4. Parameter-Driven Branch Lifecycle & WAP Automation Class

This single Python module implements the Write-Audit-Publish (WAP) pattern. It builds an isolated branch, commits experimental data via Spark, executes audit rules, and merges back to `main` without data downtime.

Save as `nessie_wap_engine.py`:

```python
#!/usr/bin/env python3
import sys
import logging
from typing import List, Callable, Dict, Any
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("WAPEngine")

class NessieIcebergWAPEngine:
    def __init__(self, spark: SparkSession, catalog_name: str = "nessie"):
        self.spark = spark
        self.catalog = catalog_name

    def set_reference(self, ref_name: str) -> None:
        """Sets the working reference for Spark SQL."""
        logger.info("Switching context to branch: '%s'", ref_name)
        self.spark.sql(f"USE REFERENCE {ref_name} IN {self.catalog}")

    def create_isolated_branch(self, branch_name: str, parent_branch: str = "main") -> None:
        """Creates a zero-copy isolated branch for writes."""
        logger.info("Creating branch '%s' from '%s'", branch_name, parent_branch)
        self.spark.sql(f"CREATE BRANCH IF NOT EXISTS {branch_name} IN {self.catalog} FROM {parent_branch}")

    def drop_branch(self, branch_name: str) -> None:
        """Drops an isolated branch safely."""
        logger.info("Dropping branch '%s'", branch_name)
        self.spark.sql(f"DROP BRANCH IF EXISTS {branch_name} IN {self.catalog}")

    def execute_audit(self, audit_queries: List[Dict[str, Any]]) -> bool:
        """
        Executes audit rules on the isolated branch.
        Each rule contains a SQL expression and an assertion function.
        """
        for rule in audit_queries:
            query = rule["query"]
            validation_fn = rule["assertion"]
            desc = rule.get("description", query)
            
            logger.info("Executing Audit: %s", desc)
            df = self.spark.sql(query)
            passed = validation_fn(df)
            
            if not passed:
                logger.error("Audit FAILED: %s", desc)
                return False
            logger.info("Audit PASSED: %s", desc)
            
        return True

    def merge_to_target(self, source_branch: str, target_branch: str = "main") -> None:
        """Atomically merges changes into the target production branch."""
        logger.info("Merging branch '%s' into '%s'", source_branch, target_branch)
        self.spark.sql(f"MERGE BRANCH {source_branch} INTO {target_branch} IN {self.catalog}")

    def run_wap_pipeline(
        self,
        branch_name: str,
        target_branch: str,
        write_operations_fn: Callable[[], None],
        audit_definitions: List[Dict[str, Any]]
    ) -> bool:
        """
        Full lifecycle:
        1. Create isolation branch.
        2. Set active branch context.
        3. Execute writes.
        4. Run assertions.
        5. Atomically publish (merge) or drop branch on failure.
        """
        try:
            self.create_isolated_branch(branch_name, parent_branch=target_branch)
            self.set_reference(branch_name)

            logger.info("Executing staging write operations...")
            write_operations_fn()

            logger.info("Running branch data audits...")
            all_audits_passed = self.execute_audit(audit_definitions)

            if not all_audits_passed:
                raise ValueError("Audits failed! Aborting publish.")

            logger.info("Audits verified. Merging into production...")
            self.merge_to_target(source_branch=branch_name, target_branch=target_branch)
            logger.info("Publish successful.")
            return True

        except Exception as e:
            logger.critical("Pipeline aborted due to error: %s", str(e), exc_info=True)
            return False
            
        finally:
            logger.info("Resetting reference context to '%s'", target_branch)
            self.set_reference(target_branch)
            logger.info("Cleaning up branch '%s'", branch_name)
            self.drop_branch(branch_name)


# ---------------------------------------------------------
# Demonstration of WAP Engine Execution
# ---------------------------------------------------------
if __name__ == "__main__":
    from spark_nessie_local import get_nessie_spark_session

    spark_session = get_nessie_spark_session("Nessie-WAP-Execution")
    wap = NessieIcebergWAPEngine(spark_session)

    # 1. Initialize Base Table on main
    wap.set_reference("main")
    spark_session.sql("""
        CREATE TABLE IF NOT EXISTS nessie.db.customer_orders (
            order_id STRING,
            customer_id STRING,
            amount DOUBLE,
            created_at TIMESTAMP
        ) USING iceberg;
    """)

    # 2. Define Writes for Staging
    def write_payload():
        spark_session.sql("""
            INSERT INTO nessie.db.customer_orders VALUES 
            ('ORD_001', 'CUST_A', 150.25, current_timestamp()),
            ('ORD_002', 'CUST_B', 89.99, current_timestamp()),
            ('ORD_003', 'CUST_C', 450.00, current_timestamp())
        """)

    # 3. Define Quality Audit Checks
    audits = [
        {
            "description": "Ensure zero NULL values in critical IDs",
            "query": "SELECT COUNT(*) as cnt FROM nessie.db.customer_orders WHERE order_id IS NULL OR customer_id IS NULL",
            "assertion": lambda df: df.collect()[0]["cnt"] == 0
        },
        {
            "description": "Verify amount is strictly positive",
            "query": "SELECT COUNT(*) as cnt FROM nessie.db.customer_orders WHERE amount <= 0",
            "assertion": lambda df: df.collect()[0]["cnt"] == 0
        },
        {
            "description": "Row count must be greater than zero",
            "query": "SELECT COUNT(*) as cnt FROM nessie.db.customer_orders",
            "assertion": lambda df: df.collect()[0]["cnt"] > 0
        }
    ]

    # 4. Trigger WAP Lifecycle Execution
    success = wap.run_wap_pipeline(
        branch_name="etl-batch-run-001",
        target_branch="main",
        write_operations_fn=write_payload,
        audit_definitions=audits
    )

    if success:
        logger.info("Final Verification on 'main':")
        spark_session.sql("SELECT * FROM nessie.db.customer_orders").show()
        spark_session.stop()
        sys.exit(0)
    else:
        logger.error("WAP Pipeline Failed.")
        spark_session.stop()
        sys.exit(1)
```

---

## 5. Trino Nessie Catalog Configuration

Configure Trino to read and write directly to Apache Iceberg tables registered in Project Nessie.

### 5.1 Configuration Files

Create directory `trino/etc` and place these files in it:

**File: `trino/etc/node.properties`**
```properties
node.environment=docker-lakehouse
node.id=ffffffff-ffff-ffff-ffff-ffffffffffff
node.data-dir=/var/trino/data
```

**File: `trino/etc/jvm.config`**
```text
-server
-Xmx2G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+UseGCOverheadLimit
-XX:+ExplicitGCInvokesConcurrent
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/var/trino/data
-Djdk.attach.allowAttachSelf=true
```

**File: `trino/etc/config.properties`**
```properties
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
query.max-memory=1GB
query.max-memory-per-node=512MB
discovery.uri=http://localhost:8080
```

**File: `trino/etc/catalog/nessie.properties`**
```properties
connector.name=iceberg
iceberg.catalog.type=nessie
iceberg.nessie-catalog.uri=http://nessie:19120/api/v2
iceberg.nessie-catalog.default-ref=main

# S3 / MinIO Configuration
fs.native-s3.enabled=true
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.aws-access-key=admin
s3.aws-secret-key=password123
s3.region=us-east-1
```

---

## 6. End-to-End Validation: Cross-Engine Git-for-Data Lifecycle

Follow these steps to spin up the local lab, write to an isolated branch with Spark, verify data isolation with Trino, merge the branch, and query the published dataset across engines.

### Step 1: Initialize the Environment

Run in the root directory where `docker-compose.yml` is stored:

```bash
# 1. Create required config directories
mkdir -p trino/etc/catalog work

# 2. Start all services in the background
docker compose up -d

# 3. Check container health status
docker compose ps
```

Verify that all services (`minio`, `nessie`, `spark-iceberg`, and `trino`) are in a healthy state.

---

### Step 2: Create a Table and Populate the `main` Branch

Run an interactive PySpark shell on the Spark container:

```bash
docker exec -it lakehouse-spark pyspark \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.82.0,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions \
  --conf spark.sql.catalog.nessie=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.nessie.catalog-impl=org.apache.iceberg.nessie.NessieCatalog \
  --conf spark.sql.catalog.nessie.uri=http://nessie:19120/api/v2 \
  --conf spark.sql.catalog.nessie.ref=main \
  --conf spark.sql.catalog.nessie.warehouse=s3://warehouse/ \
  --conf spark.sql.catalog.nessie.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.nessie.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.nessie.s3.path-style-access=true \
  --conf spark.sql.catalog.nessie.s3.access-key-id=admin \
  --conf spark.sql.catalog.nessie.s3.secret-access-key=password123
```

Execute these PySpark SQL commands to seed baseline production data:

```python
# Create database and table on 'main'
spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.finance")

spark.sql("""
CREATE TABLE IF NOT EXISTS nessie.finance.transactions (
    txn_id STRING,
    user_id STRING,
    amount DOUBLE,
    status STRING
) USING iceberg
""")

# Insert baseline records
spark.sql("""
INSERT INTO nessie.finance.transactions VALUES 
('TX_001', 'USR_101', 500.00, 'APPROVED'),
('TX_002', 'USR_102', 1200.50, 'APPROVED')
""")

# Verify contents
spark.sql("SELECT * FROM nessie.finance.transactions").show()
```

Output:
```text
+------+-------+-------+--------+
|txn_id|user_id| amount|  status|
+------+-------+-------+--------+
|TX_001|USR_1

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit

# Include config module
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.hudi_config import get_hudi_mor_options

def create_spark_session(app_name: str = "HudiLakehouseEngine") -> SparkSession:
    """
    Initializes Spark session with Apache Hudi bundle and SQL extensions.
    """
    hudi_spark_package = "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.14.0"
    
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[4]")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.jars.packages", hudi_spark_package)
        .getOrCreate()
    )

def main():
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    input_cdc_dir = os.path.join(base_dir, "data", "cdc_stream")
    lakehouse_path = os.path.join(base_dir, "data", "hudi_lakehouse_mor")
    table_name = "orders_mor_lakehouse"

    if not os.path.exists(input_cdc_dir) or not os.listdir(input_cdc_dir):
        print(f"[!] No input CDC data found at {input_cdc_dir}. Run src/cdc_generator.py first.")
        sys.exit(1)

    print("[*] Initializing Spark Session with Apache Hudi Extensions...")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Read Raw CDC Data Stream
    print(f"[*] Reading CDC event stream from: {input_cdc_dir}")
    cdc_raw_df = spark.read.json(f"{input_cdc_dir}/*.json")
    
    print("[*] Schema of Ingested CDC Stream:")
    cdc_raw_df.printSchema()

    # 2. Map CDC operations to Hudi delete markers
    # Hudi requires boolean `_hoodie_is_deleted` = True to execute hard record deletion
    processed_cdc_df = cdc_raw_df.withColumn(
        "_hoodie_is_deleted",
        when(col("op") == "D", lit(True)).otherwise(lit(False))
    )

    print("[*] Executing Hudi MOR Upsert...")
    hudi_options = get_hudi_mor_options(table_name=table_name, target_base_path=lakehouse_path)

    processed_cdc_df.write \
        .format("hudi") \
        .options(**hudi_options) \
        .mode("append") \
        .save(lakehouse_path)

    print(f"[+] Upsert successful! Table saved at {lakehouse_path}")

    # 3. Query Real-Time (Snapshot) View
    print("\n--- Querying Snapshot View (Merged Base + Log Delta) ---")
    snapshot_df = spark.read.format("hudi").load(lakehouse_path)
    snapshot_df.select(
        "_hoodie_commit_time",
        "_hoodie_record_key",
        "order_id",
        "customer_id",
        "region",
        "amount",
        "status",
        "updated_at"
    ).show(10, truncate=False)

    total_records = snapshot_df.count()
    print(f"[+] Total Active Records in Real-time View: {total_records}")

    # 4. Incremental Querying Example
    print("\n--- Demonstrating Hudi Incremental Query ---")
    commits = [row._hoodie_commit_time for row in snapshot_df.select("_hoodie_commit_time").distinct().collect()]
    commits.sort()
    
    if len(commits) > 0:
        earliest_commit = commits[0]
        print(f"[*] Reading incremental changes since earliest commit: {earliest_commit}")
        incremental_df = spark.read.format("hudi") \
            .option("hoodie.datasource.query.type", "incremental") \
            .option("hoodie.datasource.read.begin.instanttime", earliest_commit) \
            .load(lakehouse_path)
        
        incremental_df.select("_hoodie_commit_time", "order_id", "amount", "status").show(5, truncate=False)

    spark.stop()
    print("[*] Pipeline run finished successfully.")

if __name__ == "__main__":
    main()

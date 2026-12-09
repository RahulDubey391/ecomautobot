import os
import shutil
from datetime import datetime
from pyspark.sql.functions import col, current_timestamp, to_date
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
)
from delta.tables import DeltaTable
from delta_lake_engine import load_config, build_spark_session, run_table_maintenance


def run_pipeline():
    config = load_config()
    spark = build_spark_session(config)
    spark.sparkContext.setLogLevel("ERROR")

    wh = config["warehouse"]
    # Reset local warehouse directory for clean execution
    if os.path.exists(wh["base_path"]):
        shutil.rmtree(wh["base_path"])

    print("===========================================================")
    print("Starting Enterprise Medallion Delta Lake Pipeline Simulation")
    print("===========================================================")

    # 1. BRONZE LAYER (Append-Only Raw Ingestion)
    print("\n--- 1. INGESTING BRONZE LAYER ---")
    raw_schema = StructType([
        StructField("event_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("region", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("event_timestamp", TimestampType(), True),
    ])

    raw_batch = [
        ("e101", "c1", "EMEA", 150.00, "COMPLETED", datetime(2025, 1, 15, 10, 0)),
        ("e102", "c2", "APAC", 80.50, "PENDING", datetime(2025, 1, 15, 10, 5)),
        ("e103", "c1", "EMEA", 45.00, "COMPLETED", datetime(2025, 1, 15, 10, 10)),
        ("e104", "c3", "AMER", -20.00, "FAILED", datetime(2025, 1, 15, 10, 15)),  # Corrupt amount
        ("e105", "c2", "APAC", 95.00, "COMPLETED", datetime(2025, 1, 15, 10, 20)),
    ]

    bronze_df = (
        spark.createDataFrame(raw_batch, schema=raw_schema)
        .withColumn("_ingested_at", current_timestamp())
    )

    bronze_df.write.format("delta").mode("append").save(wh["bronze_path"])
    print(f"Bronze write completed. Total events: {bronze_df.count()}")

    # 2. SILVER LAYER (Data Quality Expectations + Liquid Clustering + ACID CDC Upsert)
    print("\n--- 2. TRANSFORMING & MERGING TO SILVER (With Liquid Clustering) ---")
    # Expectation: amount > 0 and customer_id is not null
    raw_delta = spark.read.format("delta").load(wh["bronze_path"])
    valid_silver_input = raw_delta.filter(
        (col("amount") > 0.0) & (col("customer_id").isNotNull())
    ).withColumn("effective_date", to_date(col("event_timestamp")))

    dropped_count = raw_delta.count() - valid_silver_input.count()
    print(f"[DLT Expectation] Dropped {dropped_count} record(s) violating constraints.")

    # Liquid Clustering creation via Spark SQL DDL
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS delta.`{wh['silver_path']}` (
            customer_id STRING,
            region STRING,
            lifetime_spend DOUBLE,
            last_event_id STRING,
            updated_at TIMESTAMP
        )
        USING DELTA
        CLUSTER BY (region, customer_id)
    """)

    # Aggregate current batch for CDC Merge
    incoming_updates = valid_silver_input.groupBy("customer_id", "region").agg(
        {"amount": "sum", "event_id": "max"}
    ).withColumnRenamed("sum(amount)", "batch_spend") \
     .withColumnRenamed("max(event_id)", "last_event_id")

    silver_table = DeltaTable.forPath(spark, wh["silver_path"])

    # Enterprise MERGE INTO (Upsert Pattern)
    (
        silver_table.alias("target")
        .merge(
            incoming_updates.alias("source"),
            "target.customer_id = source.customer_id AND target.region = source.region",
        )
        .whenMatchedUpdate(
            set={
                "lifetime_spend": col("target.lifetime_spend") + col("source.batch_spend"),
                "last_event_id": col("source.last_event_id"),
                "updated_at": current_timestamp(),
            }
        )
        .whenNotMatchedInsert(
            values={
                "customer_id": col("source.customer_id"),
                "region": col("source.region"),
                "lifetime_spend": col("source.batch_spend"),
                "last_event_id": col("source.last_event_id"),
                "updated_at": current_timestamp(),
            }
        )
        .execute()
    )

    print("Silver table snapshot post-merge:")
    silver_table.toDF().show(truncate=False)

    # 3. GOLD LAYER (Curated Aggregations)
    print("\n--- 3. AGGREGATING GOLD LAYER ---")
    gold_df = (
        silver_table.toDF()
        .groupBy("region")
        .agg(
            {"lifetime_spend": "sum", "customer_id": "count"}
        )
        .withColumnRenamed("sum(lifetime_spend)", "total_regional_revenue")
        .withColumnRenamed("count(customer_id)", "active_customers")
        .withColumn("metric_date", current_timestamp())
    )

    gold_df.write.format("delta").mode("overwrite").save(wh["gold_path"])
    print("Gold regional metrics snapshot:")
    spark.read.format("delta").load(wh["gold_path"]).show(truncate=False)

    # 4. MAINTENANCE & CLUSTERING OPTIMIZATION
    print("\n--- 4. MAINTENANCE & LIQUID CLUSTERING OPTIMIZATION ---")
    run_table_maintenance(spark, wh["silver_path"])

    # 5. AUDIT & TIME TRAVEL HISTORY
    print("\n--- 5. DELTA TABLE AUDIT HISTORY (Time Travel Log) ---")
    history_df = silver_table.history()
    history_df.select(
        "version", "timestamp", "operation", "operationMetrics"
    ).show(truncate=False)

    print("\nPipeline execution finished successfully.")
    spark.stop()


if __name__ == "__main__":
    run_pipeline()

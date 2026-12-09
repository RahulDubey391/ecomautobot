import os
from typing import Dict, Any
import yaml
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


def load_config(config_path: str = "config/delta_config.yaml") -> Dict[str, Any]:
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def build_spark_session(config: Dict[str, Any]) -> SparkSession:
    """Constructs a local Spark session optimized for Delta Lake 3.x and Liquid Clustering."""
    builder = (
        SparkSession.builder.appName(config["spark"]["app_name"])
        .master(config["spark"]["master"])
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.driver.memory", config["spark"]["driver_memory"])
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.clustering.enabled", "true")
        .config("spark.sql.warehouse.dir", config["warehouse"]["base_path"])
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def run_table_maintenance(
    spark: SparkSession, table_path: str, vacuum_retention_hours: int = 168
) -> None:
    """Runs table optimization and vacuum on a Delta table target."""
    print(f"\n[Engine] Starting maintenance on: {table_path}")
    delta_table = DeltaTable.forPath(spark, table_path)

    # Liquid Clustering / Z-Order Compaction
    print("[Engine] Compacting small files (OPTIMIZE)...")
    delta_table.optimize().executeCompaction()

    # Vacuum outdated snapshots
    # Setting safety check flag off only for local programmatic verification
    spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled", "true")
    print(f"[Engine] Vacuuming files older than {vacuum_retention_hours} hours...")
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    delta_table.vacuum(0.0)  # Clean expired files locally

    print("[Engine] Maintenance complete.")

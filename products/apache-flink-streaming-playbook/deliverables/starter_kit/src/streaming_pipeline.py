import os
from pyflink.table import EnvironmentSettings, TableEnvironment

def run_pipeline():
    # 1. Initialize Streaming Table Environment
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # 2. Configure Checkpointing and Object Store Path Styles
    t_env.get_config().set("execution.checkpointing.interval", "10000")
    t_env.get_config().set("execution.checkpointing.mode", "EXACTLY_ONCE")
    t_env.get_config().set("table.exec.sink.upsert-materialize", "NONE")

    # 3. Register Kafka Streaming Source
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    topic = os.getenv("KAFKA_TOPIC", "financial_transactions")

    t_env.execute_sql(f"""
        CREATE TABLE source_transactions (
            transaction_id STRING,
            user_id STRING,
            merchant_id STRING,
            currency STRING,
            amount DOUBLE,
            status STRING,
            event_timestamp STRING,
            ts AS TO_TIMESTAMP(event_timestamp, 'yyyy-MM-dd HH:mm:ss.SSS'),
            WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{topic}',
            'properties.bootstrap.servers' = '{kafka_servers}',
            'properties.group.id' = 'flink-iceberg-sink-group',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    # 4. Register Iceberg REST Catalog
    t_env.execute_sql("""
        CREATE CATALOG iceberg_catalog WITH (
            'type' = 'iceberg',
            'catalog-type' = 'rest',
            'uri' = 'http://iceberg-rest:8181',
            'warehouse' = 's3a://warehouse/',
            's3.endpoint' = 'http://minio:9000',
            's3.path-style-access' = 'true',
            's3.access-key-id' = 'admin',
            's3.secret-access-key' = 'password123'
        )
    """)

    # 5. Create Target Lakehouse Database & Table partitioned by hour and status
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS iceberg_catalog.lakehouse")

    t_env.execute_sql("""
        CREATE TABLE IF NOT EXISTS iceberg_catalog.lakehouse.transactions_sink (
            transaction_id STRING,
            user_id STRING,
            merchant_id STRING,
            currency STRING,
            amount DOUBLE,
            status STRING,
            window_start TIMESTAMP(3),
            event_hour STRING,
            PRIMARY KEY (transaction_id, event_hour) NOT ENFORCED
        ) PARTITIONED BY (status, event_hour) WITH (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.upsert.enabled' = 'true',
            'commit.manifest-merge.enabled' = 'true'
        )
    """)

    # 6. Stream Transform: Filter, derive partition key, and sink to Iceberg
    sink_statement = """
        INSERT INTO iceberg_catalog.lakehouse.transactions_sink
        SELECT
            transaction_id,
            user_id,
            merchant_id,
            currency,
            amount,
            status,
            TUMBLE_START(ts, INTERVAL '1' MINUTE) as window_start,
            DATE_FORMAT(ts, 'yyyy-MM-dd-HH') as event_hour
        FROM source_transactions
        GROUP BY
            transaction_id,
            user_id,
            merchant_id,
            currency,
            amount,
            status,
            TUMBLE(ts, INTERVAL '1' MINUTE),
            DATE_FORMAT(ts, 'yyyy-MM-dd-HH')
    """

    print("[Flink] Submitting streaming pipeline to Flink cluster...")
    table_result = t_env.execute_sql(sink_statement)
    print(f"[Flink] Job submitted with ID: {table_result.get_job_client().get_job_id()}")


if __name__ == "__main__":
    run_pipeline()

import time
import psycopg2
import trino
from rich.console import Console

console = Console()

PG_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "oltp_core",
    "user": "trino_user",
    "password": "trino_password",
}

TRINO_CONFIG = {
    "host": "localhost",
    "port": 8080,
    "user": "admin",
}


def seed_postgres():
    console.log("[bold green]Seeding PostgreSQL OLTP store...[/bold green]")
    conn = psycopg2.connect(**PG_CONFIG)
    cursor = conn.cursor()

    cursor.execute("DROP TABLE IF EXISTS accounts CASCADE;")
    cursor.execute(
        """
        CREATE TABLE accounts (
            account_id VARCHAR(36) PRIMARY KEY,
            company_name VARCHAR(100) NOT NULL,
            region VARCHAR(20) NOT NULL,
            subscription_tier VARCHAR(20) NOT NULL,
            created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
        );
        """
    )

    accounts_data = [
        ("acc-001", "Fintech Frontier Ltd", "US-EAST", "ENTERPRISE"),
        ("acc-002", "HyperScale Cloud Corp", "EU-WEST", "ENTERPRISE"),
        ("acc-003", "Apex Analytics Lab", "US-WEST", "GROWTH"),
        ("acc-004", "Boutique Retailers Inc", "AP-SOUTH", "STARTER"),
        ("acc-005", "Quantum Distributed AI", "US-EAST", "ENTERPRISE"),
    ]

    cursor.executemany(
        """
        INSERT INTO accounts (account_id, company_name, region, subscription_tier)
        VALUES (%s, %s, %s, %s);
        """,
        accounts_data,
    )
    conn.commit()
    cursor.close()
    conn.close()
    console.log("[green]✓ PostgreSQL seeded successfully.[/green]")


def wait_for_trino():
    console.log("[bold yellow]Waiting for Trino coordinator readiness...[/bold yellow]")
    for _ in range(30):
        try:
            conn = trino.dbapi.connect(**TRINO_CONFIG)
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetchone()
            console.log("[green]✓ Trino is online.[/green]")
            return conn
        except Exception:
            time.sleep(2)
    raise TimeoutError("Trino cluster took too long to become healthy.")


def seed_trino_lakehouse(conn):
    console.log("[bold cyan]Creating Lakehouse tables in memory & memory-backed Iceberg...[/bold cyan]")
    cur = conn.cursor()

    # Setup memory catalog schema to act as high-speed analytical lake tier
    cur.execute("CREATE SCHEMA IF NOT EXISTS memory.telemetry")
    cur.execute("DROP TABLE IF EXISTS memory.telemetry.event_logs")
    cur.execute(
        """
        CREATE TABLE memory.telemetry.event_logs (
            event_id VARCHAR,
            account_id VARCHAR,
            endpoint VARCHAR,
            latency_ms DOUBLE,
            status_code INTEGER,
            event_date DATE
        )
        WITH (
            partitioned_by = ARRAY['event_date']
        )
        """
    )

    # Generate 15,000 synthetic transaction records for cross-store joins
    cur.execute(
        """
        INSERT INTO memory.telemetry.event_logs
        SELECT
            CAST(uuid() AS VARCHAR) AS event_id,
            CASE (x % 5)
                WHEN 0 THEN 'acc-001'
                WHEN 1 THEN 'acc-002'
                WHEN 2 THEN 'acc-003'
                WHEN 3 THEN 'acc-004'
                ELSE 'acc-005'
            END AS account_id,
            CASE (x % 3)
                WHEN 0 THEN '/api/v1/checkout'
                WHEN 1 THEN '/api/v1/auth/token'
                ELSE '/api/v1/billing/export'
            END AS endpoint,
            ROUND(10.0 + (random() * 250.0), 2) AS latency_ms,
            CASE WHEN random() > 0.05 THEN 200 ELSE 500 END AS status_code,
            CURRENT_DATE - CAST((x % 7) AS INTERVAL DAY) AS event_date
        FROM UNNEST(sequence(1, 15000)) AS t(x)
        """
    )
    console.log("[green]✓ Inserted 15,000 analytical events into federated partition table.[/green]")


def main():
    seed_postgres()
    trino_conn = wait_for_trino()
    seed_trino_lakehouse(trino_conn)
    console.log("[bold green]Federation engine environment bootstrap complete![/bold green]")


if __name__ == "__main__":
    main()

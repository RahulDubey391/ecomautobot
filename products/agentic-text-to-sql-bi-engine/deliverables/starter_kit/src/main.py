import sqlite3
import json
from src.agent import TextToSQLAgent


def seed_database() -> sqlite3.Connection:
    """Initializes an in-memory SQLite database populated with e-commerce retail data."""
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()

    cur.executescript("""
        CREATE TABLE customers (
            customer_id INTEGER PRIMARY KEY,
            customer_name TEXT NOT NULL,
            region TEXT NOT NULL
        );

        CREATE TABLE products (
            product_id INTEGER PRIMARY KEY,
            product_name TEXT NOT NULL,
            category TEXT NOT NULL,
            unit_price REAL NOT NULL
        );

        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            customer_id INTEGER NOT NULL,
            product_id INTEGER NOT NULL,
            quantity INTEGER NOT NULL,
            total_amount REAL NOT NULL,
            order_date TEXT NOT NULL,
            FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
            FOREIGN KEY (product_id) REFERENCES products(product_id)
        );

        INSERT INTO customers VALUES 
            (1, 'Alice Corp', 'North America'),
            (2, 'Beta Ltd', 'Europe'),
            (3, 'Gamma GmbH', 'Europe');

        INSERT INTO products VALUES 
            (101, 'Cloud Data Lakehouse', 'Software', 1200.0),
            (102, 'Edge AI Gateway', 'Hardware', 850.0),
            (103, 'BI Dashboard Pro', 'Software', 400.0);

        INSERT INTO orders VALUES 
            (1001, 1, 101, 2, 2400.0, '2024-01-15'),
            (1002, 1, 103, 1, 400.0, '2024-02-01'),
            (1003, 2, 102, 3, 2550.0, '2024-02-14'),
            (1004, 3, 103, 4, 1600.0, '2024-03-01');
    """)
    conn.commit()
    return conn


def main():
    print("===============================================================")
    print("  Enterprise Agentic Text-to-SQL & Conversational BI Engine   ")
    print("===============================================================\n")

    conn = seed_database()

    full_schema = {
        "customers": {"customer_id": "INTEGER", "customer_name": "TEXT", "region": "TEXT"},
        "products": {"product_id": "INTEGER", "product_name": "TEXT", "category": "TEXT", "unit_price": "REAL"},
        "orders": {
            "order_id": "INTEGER",
            "customer_id": "INTEGER",
            "product_id": "INTEGER",
            "quantity": "INTEGER",
            "total_amount": "REAL",
            "order_date": "TEXT",
        },
    }

    few_shot_exemplars = [
        {
            "question": "What is the total revenue across all sales?",
            "sql": "SELECT SUM(total_amount) AS total_revenue FROM orders;",
        },
        {
            "question": "List top customer spending amounts.",
            "sql": "SELECT customer_id, SUM(total_amount) AS spent FROM orders GROUP BY customer_id ORDER BY spent DESC;",
        },
    ]

    agent = TextToSQLAgent(conn, full_schema, few_shot_exemplars, max_attempts=3)

    test_queries = [
        "Who is our top spending customer and how much did they spend?",
        "What is the average order value by category?",
        "Give me the overall order summary",
    ]

    for query in test_queries:
        print(f"[*] User Question: '{query}'")
        result = agent.execute_conversational_bi(query)

        if result["status"] == "SUCCESS":
            print(f"  [+] Resolved in {result['attempts']} attempt(s)")
            if result["history"]:
                print("  [!] Self-Healing Recovery Events:")
                for hist in result["history"]:
                    print(f"      - Attempt {hist['attempt']} Error: {hist['error']}")
            print(f"  [+] Validated SQL:\n    {result['sql'].replace(chr(10), ' ')}")
            print(f"  [+] Query Results (Columns: {result['columns']}):")
            for row in result["data"]:
                print(f"      {row}")
        else:
            print(f"  [-] Failed after {result['attempts']} attempts: {result['error']}")

        print("-" * 63 + "\n")


if __name__ == "__main__":
    main()

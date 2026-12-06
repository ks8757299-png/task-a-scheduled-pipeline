import csv
import os
import sys
from datetime import date
from pathlib import Path

import psycopg2
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config.db_config import DB_CONFIG


def export_tables(batch_date):
    project_dir = Path(__file__).resolve().parent.parent
    raw_dir = project_dir / "data" / "raw"

    connection = psycopg2.connect(**DB_CONFIG)
    cursor = connection.cursor()

    try:
        # Export customers
        tables = {
            "customers": """
                SELECT customer_id, customer_name, city
                FROM customers
                ORDER BY customer_id
            """,
            "products": """
                SELECT product_id, product_name, category, price
                FROM products
                ORDER BY product_id
            """,
            "transactions": """
                SELECT transaction_id, customer_id, product_id,
                       quantity, amount, transaction_date
                FROM transactions
                WHERE transaction_date = %s
                ORDER BY transaction_id
            """
        }

        for table_name, query in tables.items():

            output_dir = (
                raw_dir / table_name /
                f"batch_date={batch_date}"
            )

            output_dir.mkdir(parents=True, exist_ok=True)

            output_file = output_dir / "data.csv"

            if table_name == "transactions":
                cursor.execute(query, (batch_date,))
            else:
                cursor.execute(query)

            rows = cursor.fetchall()
            columns = [description[0] for description in cursor.description]

            with open(output_file, "w", newline="") as csv_file:
                writer = csv.writer(csv_file)
                writer.writerow(columns)
                writer.writerows(rows)

            print(
                f"Exported {len(rows)} rows from {table_name} "
                f"to {output_file}"
            )

        print("All tables exported successfully!")

    finally:
        cursor.close()
        connection.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python scripts/export_tables.py YYYY-MM-DD")
        sys.exit(1)

    batch_date = date.fromisoformat(sys.argv[1])
    export_tables(batch_date)

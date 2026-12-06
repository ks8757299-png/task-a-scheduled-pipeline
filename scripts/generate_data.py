import random
from datetime import date, timedelta
from decimal import Decimal

import psycopg2

from config.db_config import DB_CONFIG


def generate_data():
    random.seed(42)

    connection = psycopg2.connect(**DB_CONFIG)
    cursor = connection.cursor()

    try:
        # Clear old data so every run starts cleanly
        cursor.execute(
            "TRUNCATE TABLE transactions, products, customers CASCADE"
        )

        # Generate 100 customers
        cities = ["Delhi", "Mumbai", "Pune", "Jaipur", "Bengaluru"]

        customers = [
            (i, f"Customer_{i}", random.choice(cities))
            for i in range(1, 101)
        ]

        cursor.executemany(
            """
            INSERT INTO customers
            (customer_id, customer_name, city)
            VALUES (%s, %s, %s)
            """,
            customers
        )

        # Generate 20 products
        categories = ["Electronics", "Clothing", "Books", "Home", "Sports"]

        products = [
            (
                i,
                f"Product_{i}",
                random.choice(categories),
                Decimal(str(random.randint(100, 5000)))
            )
            for i in range(1, 21)
        ]

        cursor.executemany(
            """
            INSERT INTO products
            (product_id, product_name, category, price)
            VALUES (%s, %s, %s, %s)
            """,
            products
        )

        # Generate 10,000 transactions
        today = date.today()
        transactions = []

        for i in range(1, 10001):
            customer_id = random.randint(1, 100)
            product_id = random.randint(1, 20)
            quantity = random.randint(1, 5)

            price = products[product_id - 1][3]
            amount = price * quantity

            transaction_date = today - timedelta(
                days=random.randint(0, 29)
            )

            transactions.append(
                (
                    i,
                    customer_id,
                    product_id,
                    quantity,
                    amount,
                    transaction_date
                )
            )

        cursor.executemany(
            """
            INSERT INTO transactions
            (
                transaction_id,
                customer_id,
                product_id,
                quantity,
                amount,
                transaction_date
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            transactions
        )

        connection.commit()

        print("Data generation completed successfully!")
        print("Customers inserted:", len(customers))
        print("Products inserted:", len(products))
        print("Transactions inserted:", len(transactions))

    except Exception:
        connection.rollback()
        raise

    finally:
        cursor.close()
        connection.close()


if __name__ == "__main__":
    generate_data()

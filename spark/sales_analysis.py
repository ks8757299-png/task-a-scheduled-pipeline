import sys
import time
import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    sum as spark_sum,
    count,
    round as spark_round
)


def main(batch_date, hold_seconds=0):
    project_dir = Path(__file__).resolve().parent.parent
    raw_dir = project_dir / "data" / "raw"
    output_dir = project_dir / "data" / "processed"

    spark = None

    try:
        spark = (
            SparkSession.builder
            .appName("DailySalesAnalysis")
            .master("local[2]")
            .getOrCreate()
        )

        customers_path = raw_dir / "customers" / f"batch_date={batch_date}" / "data.csv"
        products_path = raw_dir / "products" / f"batch_date={batch_date}" / "data.csv"
        transactions_path = raw_dir / "transactions" / f"batch_date={batch_date}" / "data.csv"

        customers = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(customers_path))
        )

        products = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(products_path))
        )

        transactions = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(transactions_path))
        )

        joined_data = (
            transactions
            .join(customers, "customer_id")
            .join(products, "product_id")
        )

        result = (
            joined_data
            .groupBy("city", "category")
            .agg(
                count("transaction_id").alias("total_transactions"),
                spark_sum("quantity").alias("total_quantity"),
                spark_round(spark_sum("amount"), 2).alias("total_sales")
            )
            .orderBy("city", "category")
        )

        print("========== INPUT RECORD COUNTS ==========")
        print("Customers:", customers.count())
        print("Products:", products.count())
        print("Transactions:", transactions.count())

        print("========== SALES ANALYSIS RESULT ==========")
        result.show(100, truncate=False)

        final_output = output_dir / f"batch_date={batch_date}"

        (
            result.write
            .mode("overwrite")
            .parquet(str(final_output))
        )

        print("Parquet output saved to:", final_output)

        if hold_seconds > 0:
            print(f"Process tracing hold: {hold_seconds} seconds")
            time.sleep(hold_seconds)

    finally:
        if spark is not None:
            spark.stop()
            print("Spark session stopped successfully.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Daily sales analysis using PySpark"
    )

    parser.add_argument("batch_date", help="Batch date in YYYY-MM-DD format")
    parser.add_argument(
        "--hold-seconds",
        type=int,
        default=0,
        help="Keep Spark job alive for process tracing"
    )

    args = parser.parse_args()

    try:
        batch_date = date.fromisoformat(args.batch_date)
    except ValueError:
        parser.error("batch_date must be a valid YYYY-MM-DD date")

    if args.hold_seconds < 0:
        parser.error("--hold-seconds cannot be negative")

    main(batch_date.isoformat(), args.hold_seconds)

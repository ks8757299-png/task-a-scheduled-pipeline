import argparse
from pathlib import Path
from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description="Verify daily Parquet output")
    parser.add_argument("batch_date", help="Batch date in YYYY-MM-DD format")
    args = parser.parse_args()

    output_path = (
        Path(__file__).resolve().parents[1]
        / "data" / "processed"
        / f"batch_date={args.batch_date}"
    )

    spark = (
        SparkSession.builder
        .appName("VerifyParquet")
        .master("local[2]")
        .getOrCreate()
    )

    try:
        df = spark.read.parquet(str(output_path))
        print("========== PARQUET SCHEMA ==========")
        df.printSchema()
        print("========== PARQUET DATA ==========")
        df.show(100, truncate=False)
        print("Total output rows:", df.count())
    finally:
        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()

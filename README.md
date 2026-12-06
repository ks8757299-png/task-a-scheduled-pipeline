# Task A - Scheduled Data Pipeline

## Objective
Daily data pipeline using Apache Airflow, PostgreSQL and PySpark.

## Architecture
Airflow DAG -> PostgreSQL export -> CSV -> spark-submit -> PySpark -> Parquet.

## Technologies
- Apache Airflow 3.4.0
- PostgreSQL 16
- PySpark 3.5.8 (local[2])
- Python and Bash

## Local Environment
- Airflow Compose project: ~/airflow-cluster
- Task A worker mount: /opt/task-a-scheduled-pipeline
- PostgreSQL container: task-a-postgres
- PostgreSQL host port: 5433
- Airflow UI: http://localhost:8081

Database password TASK_A_DB_PASSWORD environment variable se read hota hai.
Real password sirf ~/airflow-cluster/.env mein rakhein.
.env ya credentials GitHub par upload na karein.

## Synthetic Data
Generator creates 100 customers, 20 products and 10,000 transactions.
WARNING: generate_data.py truncates existing tables before inserting data.
Run it only when intentionally resetting the synthetic database.

## Schedule
DAG ID: daily_sales_pipeline
Schedule: Daily at 02:00 Asia/Kolkata
Retries: 2
Maximum active runs: 1
Task timeout: 20 minutes

## Start Airflow
Run docker compose up -d from ~/airflow-cluster.

## Trigger Pipeline
Run: docker exec airflow-cluster-airflow-apiserver-1 airflow dags trigger daily_sales_pipeline

## Data Output
Raw CSV: data/raw/<table>/batch_date=YYYY-MM-DD/
Parquet: data/processed/batch_date=YYYY-MM-DD/

## Verify Parquet
Run inside the Airflow worker:
docker exec airflow-cluster-airflow-worker-2 /home/airflow/.local/bin/python /opt/task-a-scheduled-pipeline/scripts/verify_parquet.py YYYY-MM-DD

## Error Handling
- DAG tasks use retries and execution timeouts.
- Subprocess failures propagate through check=True.
- Shell script validates arguments and returns non-zero on failure.
- Database connections are closed during cleanup.
- Spark session is stopped in a finally block.

## Process Tree
See docs/process-tree.md for process hierarchy and explanation.

## Required Screenshots
1. 01_TaskA_End_to_End_Run_Success.png
2. 02_TaskA_Spark_Process_Tree.png
3. 03_TaskA_Second_Run_Success.png
4. 04_TaskA_Final_Parquet_Verification.png

Generated data, virtual environments and credentials must not be committed.

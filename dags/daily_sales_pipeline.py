import os
import sys
import subprocess
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task, get_current_context


PROJECT_DIR = Path("/opt/task-a-scheduled-pipeline")


@dag(
    dag_id="daily_sales_pipeline",
    description="Daily database export and PySpark sales analysis",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 12, 4, tz="Asia/Kolkata"),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={
        "owner": "data_engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["task-a", "pyspark", "daily"],
)
def daily_sales_pipeline():

    @task
    def calculate_batch_date():
        context = get_current_context()
        dag_run = context["dag_run"]

        run_timestamp = context.get("logical_date")
        if run_timestamp is None:
            run_timestamp = dag_run.run_after

        batch_date = pendulum.instance(run_timestamp).in_timezone(
            "Asia/Kolkata"
        ).to_date_string()
        print(f"Batch date: {batch_date}")
        return batch_date

    @task(execution_timeout=timedelta(minutes=20))
    def export_database_tables(batch_date):
        python_path = Path(sys.executable)
        export_script = PROJECT_DIR / "scripts" / "export_tables.py"

        subprocess.run(
            [str(python_path), str(export_script), batch_date],
            cwd=PROJECT_DIR,
            check=True,
        )

    @task(execution_timeout=timedelta(minutes=20))
    def run_spark_analysis(batch_date):
        spark_shell = PROJECT_DIR / "scripts" / "run_spark.sh"

        if not spark_shell.is_file():
            raise FileNotFoundError(
                f"Spark shell script not found: {spark_shell}"
            )

        env = os.environ.copy()
        env["PYSPARK_PYTHON"] = sys.executable
        env["PYSPARK_DRIVER_PYTHON"] = sys.executable

        context = get_current_context()
        hold_seconds = int(
            (context["dag_run"].conf or {}).get("hold_seconds", 0)
        )

        subprocess.run(
            [str(spark_shell), batch_date, str(hold_seconds)],
            cwd=PROJECT_DIR,
            env=env,
            check=True,
        )

    batch_date = calculate_batch_date()
    export_task = export_database_tables(batch_date)
    spark_task = run_spark_analysis(batch_date)

    batch_date >> export_task >> spark_task


daily_sales_pipeline()

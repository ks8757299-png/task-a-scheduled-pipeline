# Task A - Spark Process Tree

## Captured Process Hierarchy
Docker init (dumb-init)
  -> Celery worker main process
    -> Airflow task supervisor
      -> Airflow task runner
        -> Java Spark driver JVM
          -> Python PySpark application (sales_analysis.py)

## Process Roles
1. Docker init supervises processes inside the worker container.
2. Celery worker receives and executes Airflow tasks.
3. Airflow supervisor and task runner execute the DAG task.
4. Java Spark driver JVM coordinates the Spark application.
5. Python PySpark application defines DataFrame operations.

## Python and Java Communication
PySpark communicates with the Java Spark driver through Py4J. The JVM coordinates Spark execution.

## Shell Wrapper
run_spark.sh uses exec to launch spark-submit, replacing the shell process.

## Screenshot Evidence
screenshots/02_TaskA_Spark_Process_Tree.png

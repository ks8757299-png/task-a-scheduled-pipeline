import os

DB_CONFIG = {
    "host": os.getenv("TASK_A_DB_HOST", "localhost"),
    "port": int(os.getenv("TASK_A_DB_PORT", "5433")),
    "database": "task_a_db",
    "user": "taskuser",
    "password": os.environ["TASK_A_DB_PASSWORD"]
}

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
SPARK_SCRIPT="$PROJECT_DIR/spark/sales_analysis.py"

if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo "Usage: $0 <YYYY-MM-DD> [hold_seconds]" >&2
    exit 1
fi

BATCH_DATE="$1"
HOLD_SECONDS="${2:-0}"

if ! [[ "$BATCH_DATE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] ||
   [[ "$(date -d "$BATCH_DATE" +%F 2>/dev/null || true)" != "$BATCH_DATE" ]]; then
    echo "ERROR: Invalid batch date: $BATCH_DATE" >&2
    exit 1
fi

if ! [[ "$HOLD_SECONDS" =~ ^[0-9]+$ ]]; then
    echo "ERROR: hold_seconds must be a non-negative integer" >&2
    exit 1
fi

SPARK_SUBMIT="$(command -v spark-submit || true)"
if [[ -z "$SPARK_SUBMIT" ]]; then
    echo "ERROR: spark-submit not found in PATH" >&2
    exit 1
fi

if [[ ! -f "$SPARK_SCRIPT" ]]; then
    echo "ERROR: PySpark script not found: $SPARK_SCRIPT" >&2
    exit 1
fi

export PYSPARK_PYTHON="${PYSPARK_PYTHON:-$(command -v python)}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-$PYSPARK_PYTHON}"

echo "Batch date: $BATCH_DATE"
echo "Project directory: $PROJECT_DIR"
echo "Spark submit: $SPARK_SUBMIT"
echo "PySpark script: $SPARK_SCRIPT"
echo "Master: local[2]"
echo "Hold seconds: $HOLD_SECONDS"

exec "$SPARK_SUBMIT" \
    --master "local[2]" \
    "$SPARK_SCRIPT" \
    "$BATCH_DATE" \
    --hold-seconds "$HOLD_SECONDS"

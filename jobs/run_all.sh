#!/bin/bash
set -e
cd "$(dirname "$0")"
run_py() {
  echo "================ $1 ================"
  if [ -n "$SPARK_MASTER" ]; then spark-submit --master "$SPARK_MASTER" "$1"; else python3 "$1"; fi
}
run_py 00_generate_data.py
run_py 01_bronze.py
run_py 02_quality_audit.py
bash run_silver.sh
run_py 04_gold.py
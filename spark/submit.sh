#!/bin/bash
set -euo pipefail
echo "[spark] starting streaming job..."
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --total-executor-cores 4 \
  --executor-memory 1g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.1 \
  /opt/spark-app/app.py

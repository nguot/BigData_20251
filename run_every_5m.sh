#!/usr/bin/env bash
set -euo pipefail

export KAFKA_BROKERS="${KAFKA_BROKERS:-kafka1:19092,kafka2:19093,kafka3:19094}"
export STOCK_SYMBOLS="${STOCK_SYMBOLS:-AAPL,TSLA,MSFT}"
export STOCK_PRICE_KAFKA_TOPIC="${STOCK_PRICE_KAFKA_TOPIC:-real-time-stock-prices}"

# Spark submit options (tùy cluster mày)
SPARK_MASTER_URL="${SPARK_MASTER_URL:-spark://spark-master:7077}"

# Mongo Spark connector (mày đang dùng bản 5.1.4)
MONGO_PKG="${MONGO_PKG:-org.mongodb.spark:mongo-spark-connector_2.12:10.2.2}"

while true; do
  echo "===== [$(date -Iseconds)] Run Spark batch ====="

  # chạy job
  /opt/spark/bin/spark-submit \
    --master "$SPARK_MASTER_URL" \
    --deploy-mode client \
    --packages "$MONGO_PKG" \
    /app/consumer/batch_processing.py || echo "Spark job failed, will retry next cycle"

  echo "===== [$(date -Iseconds)] Sleep 300s ====="
  sleep 60
done

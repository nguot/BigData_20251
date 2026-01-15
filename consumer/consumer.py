import sys, json, os
from pathlib import Path

# Make imports stable inside docker/spark-submit
THIS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(THIS_DIR))          # so local hdfs.py can be imported
sys.path.insert(0, str(THIS_DIR.parent))   # so InfluxDBWriter.py can be imported if placed at /app
sys.path.append("/app")

import findspark
findspark.init()

from dotenv import load_dotenv
load_dotenv()

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, coalesce
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, from_json, to_timestamp, coalesce, regexp_replace

import hdfs
from InfluxDBWriter import InfluxDBWriter

# Prefer docker-compose env; fallback to defaults
KAFKA_TOPIC_NAME = os.getenv("STOCK_PRICE_KAFKA_TOPIC", "real-time-stock-prices")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BROKERS", "kafka1:19092,kafka2:19093,kafka3:19094")

INFLUX_BUCKET = os.getenv("INFLUXDB_BUCKET")
INFLUX_MEASUREMENT = os.getenv("INFLUXDB_MEASUREMENT", "stock-price-v1")

if __name__ == "__main__":
    # IMPORTANT: do NOT set spark.jars.packages here (docker-compose spark-submit already sets --packages)
    spark = (
        SparkSession.builder.appName("KafkaInfluxDBStreaming")
        .master("spark://spark-master:7077")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    rawKafkaDf = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC_NAME)
        .option("startingOffsets", "latest")
        .load()
    )

    jsonDf = rawKafkaDf.select(col("value").cast("string").alias("data"))

    # Parse date as STRING first, then convert to timestamp with a couple common formats
    stock_price_schema = StructType([
        StructField("stock", StringType(), True),
        StructField("date", StringType(), True),
        StructField("open", DoubleType(), True),
        StructField("high", DoubleType(), True),
        StructField("low", DoubleType(), True),
        StructField("close", DoubleType(), True),
        StructField("volume", DoubleType(), True),
    ])

    parsedDf = jsonDf.select(from_json(col("data"), stock_price_schema).alias("stock_price"))

    expandedDf = (
        parsedDf.select("stock_price.*")
        .withColumn(
            "date_str",
            regexp_replace(col("date"), r"\+00:00$", "Z")
        )
        .withColumn(
            "date",
            coalesce(
                # ISO8601 with timezone (Z or +00)
                to_timestamp(col("date_str"), "yyyy-MM-dd'T'HH:mm:ssX"),
                to_timestamp(col("date_str"), "yyyy-MM-dd'T'HH:mm:ss.SSSX"),

                # No timezone
                to_timestamp(col("date_str"), "yyyy-MM-dd'T'HH:mm:ss"),
                to_timestamp(col("date_str"), "yyyy-MM-dd'T'HH:mm:ss.SSS")
            )
        )
        .drop("date_str")
   )

    # Init influx writer using env from docker-compose
    if not INFLUX_BUCKET:
        raise RuntimeError("Missing INFLUXDB_BUCKET env. Check docker-compose environment for spark-submit.")
    influxdb_writer = InfluxDBWriter(INFLUX_BUCKET, INFLUX_MEASUREMENT)
    print("InfluxDB_Init Done")

    def process_batch(batch_df, batch_id: int):
        batch_df = batch_df.filter(col("stock").isNotNull() & col("date").isNotNull())
        rows = batch_df.collect()
        ok = 0
        for r in rows:
            if r["stock"] is None or r["date"] is None:
                # Bad/unknown payload -> skip to avoid crash
                continue

            timestamp = r["date"]  # pyspark Timestamp
            tags = {"stock": r["stock"]}
            fields = {
                "open": r["open"],
                "high": r["high"],
                "low": r["low"],
                "close": r["close"],
                "volume": r["volume"],
            }

            # Write to Influx
            influxdb_writer.process(timestamp, tags, fields)

            # Write to HDFS as JSON line
            row_dict = r.asDict()
            row_dict["date"] = row_dict["date"].isoformat()
            json_string = json.dumps(row_dict, ensure_ascii=False)
            print(json_string)
            hdfs.write_to_hdfs(json_string)
            ok += 1

        print(f"Batch {batch_id} processed: {ok}/{len(rows)} rows")

    query = (
        expandedDf.writeStream
        .foreachBatch(process_batch)
        .outputMode("append")
        .start()
    )

    query.awaitTermination()

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.window import Window
from pyspark.sql import functions as F

# =========================
# Config
# =========================
MONGO_URI = "mongodb://root:admin@mongodb:27017/bigdata.stock2024?authSource=admin"
HDFS_INPUT_GLOB = "hdfs://namenode:8020/data/*"   # folder data trên HDFS

# =========================
# Spark Session
# =========================
spark = (
    SparkSession.builder
    .appName("Stock Analysis")
    .config("spark.mongodb.read.connection.uri", MONGO_URI)
    .config("spark.mongodb.write.connection.uri", MONGO_URI)
    # partitions control
    .config("spark.sql.shuffle.partitions", "64")
    .config("spark.default.parallelism", "64")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =========================
# Schema 
# =========================
schema = StructType([
    StructField("stock", StringType(), True),
    StructField("date", StringType(), True),      # đọc dạng string trước
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("volume", DoubleType(), True),
])

# =========================
# Read HDFS by Spark (NO pyhdfs, NO union)
# =========================
df = (
    spark.read
    .schema(schema)
    .option("multiLine", "true")     # mỗi file = 1 JSON object (1 record/file). Nếu JSON lines thì bỏ dòng này.
    .json(HDFS_INPUT_GLOB)
)

# Nếu folder rỗng
if df.rdd.isEmpty():
    print("No data found in HDFS /data")
    spark.stop()
    raise SystemExit(0)

# =========================
# Parse timestamp safely (+00:00 / Z / millis)
# =========================
# Ví dụ input: 2026-01-14T19:11:00+00:00  => replace +00:00 -> Z rồi parse với X
df = df.withColumn(
    "date",
    F.coalesce(
        F.to_timestamp(F.regexp_replace("date", r"\+00:00$", "Z"), "yyyy-MM-dd'T'HH:mm:ssX"),
        F.to_timestamp(F.regexp_replace("date", r"\+00:00$", "Z"), "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
        F.to_timestamp("date")  # fallback
    )
)

# Drop rows lỗi parse date / thiếu stock
df = df.filter(F.col("stock").isNotNull() & F.col("date").isNotNull())

# Giảm partitions để khỏi nổ tasks do nhiều file nhỏ
df = df.coalesce(64)

# =========================
# Remove duplicates + sort
# =========================
df = df.dropDuplicates(["stock", "date", "open", "high", "low", "close", "volume"])
df = df.orderBy("stock", "date") 


# =========================
# Basic Statistics per stock
# =========================
df2 = (
    df
    .withColumn("day", F.to_date("date"))
    .withColumn("minute_ts", F.date_trunc("minute", F.col("date")))  # timestamp đã cắt phút
)

basic_stats = df2.groupBy("stock", "day").agg(
    F.mean("open").alias("avg_open"),
    F.mean("high").alias("avg_high"),
    F.mean("low").alias("avg_low"),
    F.mean("close").alias("avg_close"),
    F.mean("volume").alias("avg_volume"),
    F.stddev("close").alias("std_dev_close"),
    F.max("high").alias("historical_high"),
    F.min("low").alias("historical_low"),

    # lấy min/max phút dưới dạng timestamp trước
    F.min("minute_ts").alias("_from_minute_ts"),
    F.max("minute_ts").alias("_to_minute_ts"),

)

# convert timestamp -> "HH:mm"
basic_stats = (
    basic_stats
    .withColumn("from_minute", F.date_format(F.col("_from_minute_ts"), "HH:mm"))
    .withColumn("to_minute", F.date_format(F.col("_to_minute_ts"), "HH:mm"))
    .drop("_from_minute_ts", "_to_minute_ts")
)



# =========================
# Daily return + moving avg
# =========================
daily_window_spec = Window.partitionBy("stock").orderBy("date")

df = df.withColumn("prev_day_close", F.lag("close").over(daily_window_spec))
df = df.withColumn(
    "daily_return",
    (F.col("close") - F.col("prev_day_close")) / F.col("prev_day_close")
)
df = df.withColumn(
    "moving_avg_1d",
    F.avg("close").over(daily_window_spec.rowsBetween(0, 0))
)

# =========================
# Daily change stats
# =========================
df = df.withColumn("date_only", F.to_date("date"))

daily_prices = df.groupBy("stock", "date_only").agg(
    F.first("open").alias("daily_open"),
    F.last("close").alias("daily_close")
)

daily_prices = daily_prices.withColumn(
    "daily_change",
    F.when(F.col("daily_close") > F.col("daily_open"), 1)
     .when(F.col("daily_close") < F.col("daily_open"), -1)
     .otherwise(0)
)

daily_change_stats = daily_prices.groupBy("date_only").agg(
    F.sum(F.when(F.col("daily_change") == 1, 1).otherwise(0)).alias("num_stocks_increased"),
    F.sum(F.when(F.col("daily_change") == -1, 1).otherwise(0)).alias("num_stocks_decreased"),
    F.sum(F.when(F.col("daily_change") == 0, 1).otherwise(0)).alias("num_stocks_unchanged"),
)

# =========================
# Debug show (optional)
# =========================
basic_stats.show(50, truncate=False)
df.select("stock", "date", "daily_return", "moving_avg_1d").show(50, truncate=False)
daily_change_stats.show(50, truncate=False)

# =========================
# Write to MongoDB (Spark Mongo connector must exist in spark-submit --packages)
# =========================
basic_stats.write \
    .format("mongodb") \
    .mode("append") \
    .option("collection", "basic_stats") \
    .save()

daily_change_stats.write \
    .format("mongodb") \
    .mode("append") \
    .option("collection", "daily_change_stats") \
    .save()

# =========================
# KMeans clustering
# =========================
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.clustering import KMeans

vec_assembler = VectorAssembler(
    inputCols=["avg_open", "avg_high", "avg_low", "avg_close", "avg_volume"],
    outputCol="features"
)
df_kmeans = vec_assembler.transform(basic_stats).na.drop(subset=["features"])

kmeans = KMeans(k=3, seed=1, featuresCol="features")
model = kmeans.fit(df_kmeans)

predictions = model.transform(df_kmeans)
predictions.select("stock", "prediction").show(200, truncate=False)

spark.stop()

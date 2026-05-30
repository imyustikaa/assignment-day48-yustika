from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (from_json, col, current_timestamp, when, window, expr, count,)
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType, TimestampType)

# initialize SparkSession
spark = (
    SparkSession.builder.appName("Transactions Streaming Pipeline")
    .config("spark.streaming.stopGracefullyOnShutdown", True)
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,"
        "org.apache.spark:spark-streaming-kafka-0-10-assembly_2.12:3.3.0",
    )
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2.1a - create kafka_df to read from Kafka
kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "transactions")
    .option("startingOffsets", "earliest")
    .load()
)

# define schema for JSON data
schema = StructType([
        StructField("user_id", StringType(), True),
        StructField("amount", IntegerType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("source", StringType(), True),
    ])

# 2.1b - deserialize JSON
value_df = kafka_df.select(from_json(col("value").cast("string"), schema).alias("value")).select("value.*")

# 2.2 - validate data and add is_valid & error_reason columns
validated_df = value_df.withColumn(
    "is_valid",
    when(
        col("user_id").isNotNull()
        & col("amount").isNotNull()
        & col("timestamp").isNotNull()
        & col("amount").between(1, 10000000)
        & col("source").isin("mobile", "web", "pos"),
        True,
    ).otherwise(False),
).withColumn(
    "error_reason",
    when(
        col("user_id").isNull() | col("amount").isNull() | col("timestamp").isNull(),
        "Missing mandatory fields",
    )
    .when(~col("amount").between(1, 10000000), "Amount out of range")
    .when(~col("source").isin("mobile", "web", "pos"), "Invalid source")
    .otherwise(None),
)

# 2.2e - dupicate detection (user_id + timestamp) & 3 - watermark
duplicate_df = validated_df \
    .withWatermark("timestamp", "3 minutes") \
    .dropDuplicates(["user_id", "timestamp"])

# 3 - routing output
df_to_kafka = duplicate_df.selectExpr(
    "CAST(is_valid AS STRING) AS key",
    "to_json(struct(*)) AS value"
)

# 2.3a - route valid data
valid_output = (
    df_to_kafka.filter(col("key") == "true")
    .select("value")
    .writeStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("topic", "transactions_valid")
    .option("checkpointLocation", "/tmp/checkpoint/valid")
    .start()
)

# 2.3b - route invalid data
invalid_output = (
    df_to_kafka.filter(col("key") == "false")
    .select("value")
    .writeStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("topic", "transactions_dlq")
    .option("checkpointLocation", "/tmp/checkpoint/invalid")
    .start()
)

# 4 - tumbling window (monitoring)
valid_only = duplicate_df.filter(col("is_valid"))

window_monitor = (
    valid_only.withWatermark("timestamp", "3 minutes")
    .groupBy(window(col("timestamp"), "1 minute"))
    .agg(count("*").alias("transaction_count"))
)

window_query = (
    window_monitor
    .writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", False)
    .queryName("window_monitor")
    .start()
)

# 5 - running_total output
running_total_df = (
    valid_only.agg(count("*").alias("running_total"))
    .withColumn("timestamp", current_timestamp())
    .select("timestamp", "running_total")
)

running_total_query = (
    running_total_df
    .writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", False)
    .queryName("running_total_monitor")
    .start()
)

spark.streams.awaitAnyTermination()
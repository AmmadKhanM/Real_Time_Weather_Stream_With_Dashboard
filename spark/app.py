import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, window, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "weather_stream")

# PostgreSQL configuration
POSTGRES_URL = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:{os.getenv('POSTGRES_PORT', '5432')}/{os.getenv('POSTGRES_DB', 'weatherdb')}"
POSTGRES_USER = os.getenv("POSTGRES_USER", "admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin")
POSTGRES_TABLE = "weather_agg"

spark = SparkSession.builder.appName("WeatherStream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("sensor_id", IntegerType()),
    StructField("temp", FloatType()),
    StructField("humidity", IntegerType()),
    StructField("wind_speed", FloatType()),
    StructField("timestamp", StringType())
])

df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")).select("data.*") \
    .withColumn("event_time", to_timestamp(col("timestamp"))) \
    .withWatermark("event_time", "30 seconds")

agg = parsed.groupBy(window(col("event_time"), "10 seconds", "5 seconds")) \
    .agg(avg("temp").alias("avg_temp"), avg("humidity").alias("avg_humidity")) \
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("avg_temp"),
        col("avg_humidity")
    )

def write_to_sinks(batch_df, batch_id):
    if batch_df.count() > 0:
        # Write to PostgreSQL
        batch_df.write \
            .format("jdbc") \
            .option("url", POSTGRES_URL) \
            .option("dbtable", POSTGRES_TABLE) \
            .option("user", POSTGRES_USER) \
            .option("password", POSTGRES_PASSWORD) \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()

        # Write to CSV
        csv_path = f"/opt/spark-app/out/batch_{batch_id}"
        batch_df.write \
            .format("csv") \
            .option("header", "true") \
            .mode("overwrite") \
            .save(csv_path)

        print(f"Batch {batch_id}: Written {batch_df.count()} records to PostgreSQL and CSV")

query = agg.writeStream.outputMode("append") \
    .foreachBatch(write_to_sinks) \
    .option("checkpointLocation", "/tmp/spark-checkpoint") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()

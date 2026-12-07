import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

KAFKA_BOOTSTRAP = "kafka:29092"
LAKEHOUSE_BASE = "s3a://lakehouse"

STREAMS = [
    ("ops.public.orders", "orders"),
    ("ops.public.shipments", "shipments"),
    ("customer-feedback", "customer_feedback"),
]


def build_spark():
    spark = (
        SparkSession.builder.appName("CXGapBronzeIngestion")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def start_bronze_stream(spark, topic, table_name):
    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze_df = raw_df.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_payload"),
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingested_at"),
    )

    output_path = f"{LAKEHOUSE_BASE}/bronze/{table_name}"
    checkpoint_path = f"{LAKEHOUSE_BASE}/checkpoints/bronze/{table_name}"

    query = (
        bronze_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="10 seconds")
        .start(output_path)
    )
    print(f"[BRONZE] Streaming '{topic}' -> {output_path}")
    return query


def main():
    spark = build_spark()
    queries = [start_bronze_stream(spark, topic, name) for topic, name in STREAMS]
    print("All 3 Bronze streams running (press Ctrl+C to stop)...")

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping Bronze streams...")
        for q in queries:
            q.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
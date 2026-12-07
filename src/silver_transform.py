import os
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    from_json,
    lower,
    row_number,
    to_timestamp,
    when,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

LAKEHOUSE_BASE = "s3a://lakehouse"

ORDER_ROW_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_category", StringType()),
    StructField("order_value", DoubleType()),
    StructField("order_status", StringType()),
    StructField("created_at", LongType()),
    StructField("updated_at", LongType()),
])

ORDER_CDC_SCHEMA = StructType([
    StructField("before", ORDER_ROW_SCHEMA),
    StructField("after", ORDER_ROW_SCHEMA),
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
])

SHIPMENT_ROW_SCHEMA = StructType([
    StructField("shipment_id", StringType()),
    StructField("order_id", StringType()),
    StructField("warehouse_id", StringType()),
    StructField("carrier", StringType()),
    StructField("promised_delivery_ts", LongType()),
    StructField("actual_delivery_ts", LongType()),
    StructField("delivery_status", StringType()),
    StructField("updated_at", LongType()),
])

SHIPMENT_CDC_SCHEMA = StructType([
    StructField("before", SHIPMENT_ROW_SCHEMA),
    StructField("after", SHIPMENT_ROW_SCHEMA),
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
])

FEEDBACK_SCHEMA = StructType([
    StructField("feedback_id", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("channel", StringType()),
    StructField("rating", IntegerType()),
    StructField("comment_text", StringType()),
    StructField("event_ts", StringType()),
])


def build_spark():
    spark = (
        SparkSession.builder.appName("CXGapSilverTransform")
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


def make_cdc_upsert_fn(spark, target_path, pk_col):
    def upsert_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        # Keep only the latest CDC event per primary key within this micro-batch
        win = Window.partitionBy(pk_col).orderBy(
            col("cdc_ts_ms").desc(), col("kafka_offset").desc()
        )
        deduped = (
            batch_df.withColumn("rn", row_number().over(win))
            .filter(col("rn") == 1)
            .drop("rn", "kafka_offset")
        )

        if DeltaTable.isDeltaTable(spark, target_path):
            target = DeltaTable.forPath(spark, target_path)
            (
                target.alias("t")
                .merge(deduped.alias("s"), f"t.{pk_col} = s.{pk_col}")
                .whenMatchedDelete(condition="s.cdc_op = 'd'")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll(condition="s.cdc_op != 'd'")
                .execute()
            )
        else:
            deduped.filter(col("cdc_op") != "d").write.format("delta").mode(
                "overwrite"
            ).save(target_path)

    return upsert_batch


def process_orders(spark):
    bronze_path = f"{LAKEHOUSE_BASE}/bronze/orders"
    silver_path = f"{LAKEHOUSE_BASE}/silver/orders"
    checkpoint = f"{LAKEHOUSE_BASE}/checkpoints/silver/orders"

    df = (
        spark.readStream.format("delta")
        .load(bronze_path)
        .withColumn("p", from_json(col("raw_payload"), ORDER_CDC_SCHEMA))
        .select(
            coalesce(col("p.after.order_id"), col("p.before.order_id")).alias("order_id"),
            col("p.after.customer_id").alias("customer_id"),
            col("p.after.product_category").alias("product_category"),
            col("p.after.order_value").alias("order_value"),
            col("p.after.order_status").alias("order_status"),
            (col("p.after.created_at") / 1000).cast("timestamp").alias("created_at"),
            (col("p.after.updated_at") / 1000).cast("timestamp").alias("updated_at"),
            col("p.op").alias("cdc_op"),
            col("p.ts_ms").alias("cdc_ts_ms"),
            col("kafka_offset"),
            current_timestamp().alias("silver_updated_at"),
        )
        .filter(col("order_id").isNotNull())
    )

    (
        df.writeStream.foreachBatch(make_cdc_upsert_fn(spark, silver_path, "order_id"))
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )
    print(f"[SILVER] Updated {silver_path}")


def process_shipments(spark):
    bronze_path = f"{LAKEHOUSE_BASE}/bronze/shipments"
    silver_path = f"{LAKEHOUSE_BASE}/silver/shipments"
    checkpoint = f"{LAKEHOUSE_BASE}/checkpoints/silver/shipments"

    df = (
        spark.readStream.format("delta")
        .load(bronze_path)
        .withColumn("p", from_json(col("raw_payload"), SHIPMENT_CDC_SCHEMA))
        .select(
            coalesce(col("p.after.shipment_id"), col("p.before.shipment_id")).alias("shipment_id"),
            col("p.after.order_id").alias("order_id"),
            col("p.after.warehouse_id").alias("warehouse_id"),
            col("p.after.carrier").alias("carrier"),
            (col("p.after.promised_delivery_ts") / 1000).cast("timestamp").alias("promised_delivery_ts"),
            (col("p.after.actual_delivery_ts") / 1000).cast("timestamp").alias("actual_delivery_ts"),
            col("p.after.delivery_status").alias("delivery_status"),
            (col("p.after.updated_at") / 1000).cast("timestamp").alias("updated_at"),
            col("p.op").alias("cdc_op"),
            col("p.ts_ms").alias("cdc_ts_ms"),
            col("kafka_offset"),
            current_timestamp().alias("silver_updated_at"),
        )
        .filter(col("shipment_id").isNotNull())
    )

    (
        df.writeStream.foreachBatch(make_cdc_upsert_fn(spark, silver_path, "shipment_id"))
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )
    print(f"[SILVER] Updated {silver_path}")


def process_feedback(spark):
    bronze_path = f"{LAKEHOUSE_BASE}/bronze/customer_feedback"
    silver_path = f"{LAKEHOUSE_BASE}/silver/customer_feedback"
    checkpoint = f"{LAKEHOUSE_BASE}/checkpoints/silver/customer_feedback"

    parsed = (
        spark.readStream.format("delta")
        .load(bronze_path)
        .withColumn("p", from_json(col("raw_payload"), FEEDBACK_SCHEMA))
        .select(
            col("p.feedback_id").alias("feedback_id"),
            col("p.order_id").alias("order_id"),
            col("p.customer_id").alias("customer_id"),
            col("p.channel").alias("channel"),
            col("p.rating").alias("rating"),
            col("p.comment_text").alias("comment_text"),
            to_timestamp(col("p.event_ts")).alias("event_ts"),
            col("kafka_offset"),
        )
        .filter(col("feedback_id").isNotNull())
    )

    comment_lc = lower(coalesce(col("comment_text"), col("channel")))

    enriched = (
        parsed.withColumn(
            "sentiment",
            when(col("rating") <= 2, "NEGATIVE")
            .when(col("rating") == 3, "NEUTRAL")
            .otherwise("POSITIVE"),
        )
        .withColumn(
            "issue_topic",
            when(
                comment_lc.rlike("damaged|cracked|crushed|defective|dent|missing|torn|power on"),
                "damaged_item",
            )
            .when(
                comment_lc.rlike("delay|late|slow|stuck in transit|promised delivery"),
                "shipping_delay",
            )
            .when(
                comment_lc.rlike("cancel|refund"),
                "cancellation_refund",
            )
            .when(col("rating") >= 4, "positive_experience")
            .otherwise("other"),
        )
        .withColumn("silver_updated_at", current_timestamp())
    )

    def upsert_feedback(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        win = Window.partitionBy("feedback_id").orderBy(col("kafka_offset").desc())
        deduped = (
            batch_df.withColumn("rn", row_number().over(win))
            .filter(col("rn") == 1)
            .drop("rn", "kafka_offset")
        )

        if DeltaTable.isDeltaTable(spark, silver_path):
            target = DeltaTable.forPath(spark, silver_path)
            (
                target.alias("t")
                .merge(deduped.alias("s"), "t.feedback_id = s.feedback_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            deduped.write.format("delta").mode("overwrite").save(silver_path)

    (
        enriched.writeStream.foreachBatch(upsert_feedback)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )
    print(f"[SILVER] Updated {silver_path}")


def preview_silver_gaps(spark):
    orders = spark.read.format("delta").load(f"{LAKEHOUSE_BASE}/silver/orders")
    shipments = spark.read.format("delta").load(f"{LAKEHOUSE_BASE}/silver/shipments")
    feedback = spark.read.format("delta").load(f"{LAKEHOUSE_BASE}/silver/customer_feedback")

    print("\n--- Silver Table Counts ---")
    print(f"orders:            {orders.count()}")
    print(f"shipments:         {shipments.count()}")
    print(f"customer_feedback: {feedback.count()}")

    print("\n--- Sample SLA-vs-Sentiment Mismatches (On-Time Delivery + Negative Feedback) ---")
    (
        orders.alias("o")
        .join(shipments.alias("s"), "order_id", "inner")
        .join(feedback.alias("f"), "order_id", "inner")
        .filter(
            (col("s.delivery_status") == "DELIVERED_ON_TIME")
            & (col("f.sentiment") == "NEGATIVE")
        )
        .select(
            "o.order_id",
            "o.product_category",
            "s.warehouse_id",
            "s.delivery_status",
            "f.rating",
            "f.issue_topic",
        )
        .show(10, truncate=False)
    )


def main():
    spark = build_spark()
    try:
        process_orders(spark)
        process_shipments(spark)
        process_feedback(spark)
        preview_silver_gaps(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
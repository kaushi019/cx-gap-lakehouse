import os
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    round as spark_round,
    sum as spark_sum,
    when,
)

LAKEHOUSE_BASE = "s3a://lakehouse"


def build_spark():
    spark = (
        SparkSession.builder.appName("CXGapGoldAggregations")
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


def build_order_cx_enriched(spark):
    orders = spark.read.format("delta").load(f"{LAKEHOUSE_BASE}/silver/orders")
    shipments = spark.read.format("delta").load(f"{LAKEHOUSE_BASE}/silver/shipments")
    feedback = spark.read.format("delta").load(
        f"{LAKEHOUSE_BASE}/silver/customer_feedback"
    )

    # Evaluate only finalized orders so IN_TRANSIT orders aren't flagged as silent churn
    completed_shipments = shipments.filter(
        col("delivery_status").isin(
            "DELIVERED_ON_TIME", "DELIVERED_LATE", "CANCELLED"
        )
    )

    joined = (
        orders.alias("o")
        .join(completed_shipments.alias("s"), on="order_id", how="inner")
        .join(feedback.alias("f"), on="order_id", how="left")
        .select(
            col("o.order_id"),
            col("o.customer_id"),
            col("o.product_category"),
            col("o.order_value"),
            col("o.order_status"),
            col("o.created_at").alias("order_created_at"),
            col("s.shipment_id"),
            col("s.warehouse_id"),
            col("s.carrier"),
            col("s.promised_delivery_ts"),
            col("s.actual_delivery_ts"),
            col("s.delivery_status"),
            col("f.feedback_id"),
            col("f.channel").alias("feedback_channel"),
            col("f.rating"),
            col("f.sentiment"),
            col("f.issue_topic"),
            col("f.comment_text"),
            col("f.event_ts").alias("feedback_ts"),
        )
    )

    enriched = (
        joined.withColumn(
            "delay_hours",
            when(
                col("actual_delivery_ts").isNotNull(),
                spark_round(
                    (
                        col("actual_delivery_ts").cast("long")
                        - col("promised_delivery_ts").cast("long")
                    )
                    / 3600.0,
                    1,
                ),
            ),
        )
        .withColumn(
            "cx_gap_type",
            when(
                col("delivery_status").isin("DELIVERED_LATE", "CANCELLED")
                & col("feedback_id").isNull(),
                "SILENT_DISSATISFACTION",
            )
            .when(
                (col("delivery_status") == "DELIVERED_ON_TIME")
                & (col("sentiment") == "NEGATIVE"),
                "SLA_SENTIMENT_MISMATCH",
            )
            .when(
                col("delivery_status").isin("DELIVERED_LATE", "CANCELLED")
                & (col("sentiment") == "NEGATIVE"),
                "VOCAL_OPS_FAILURE",
            )
            .otherwise("HEALTHY_EXPERIENCE"),
        )
        .withColumn(
            "revenue_at_risk",
            when(
                col("cx_gap_type") != "HEALTHY_EXPERIENCE", col("order_value")
            ).otherwise(0.0),
        )
        .withColumn("gold_updated_at", current_timestamp())
    )

    output_path = f"{LAKEHOUSE_BASE}/gold/order_cx_enriched"
    enriched.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(output_path)
    print(f"[GOLD] Built {output_path}")
    return spark.read.format("delta").load(output_path)


def build_cx_gap_summary(enriched_df):
    summary = (
        enriched_df.groupBy("cx_gap_type", "product_category")
        .agg(
            count("order_id").alias("order_count"),
            spark_round(spark_sum("order_value"), 2).alias("total_order_value"),
            spark_round(spark_sum("revenue_at_risk"), 2).alias("revenue_at_risk"),
            spark_round(avg("rating"), 2).alias("avg_rating"),
        )
        .withColumn("gold_updated_at", current_timestamp())
        .orderBy(col("revenue_at_risk").desc(), col("order_count").desc())
    )

    output_path = f"{LAKEHOUSE_BASE}/gold/cx_gap_summary"
    summary.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(output_path)
    print(f"[GOLD] Built {output_path}")
    return summary


def build_warehouse_carrier_hotspots(enriched_df):
    hotspots = (
        enriched_df.groupBy("warehouse_id", "carrier")
        .agg(
            count("order_id").alias("total_orders"),
            spark_sum(
                when(col("delivery_status") == "DELIVERED_ON_TIME", 1).otherwise(0)
            ).alias("on_time_orders"),
            spark_sum(
                when(
                    col("delivery_status").isin("DELIVERED_LATE", "CANCELLED"), 1
                ).otherwise(0)
            ).alias("failed_sla_orders"),
            spark_sum(
                when(col("cx_gap_type") == "SILENT_DISSATISFACTION", 1).otherwise(0)
            ).alias("silent_dissatisfaction_cnt"),
            spark_sum(
                when(col("cx_gap_type") == "SLA_SENTIMENT_MISMATCH", 1).otherwise(0)
            ).alias("sla_mismatch_cnt"),
            spark_round(avg("rating"), 2).alias("avg_csat_rating"),
            spark_round(spark_sum("revenue_at_risk"), 2).alias("revenue_at_risk"),
        )
        .withColumn(
            "sla_failure_rate_pct",
            spark_round((col("failed_sla_orders") * 100.0) / col("total_orders"), 1),
        )
        .withColumn("gold_updated_at", current_timestamp())
        .orderBy(col("sla_failure_rate_pct").desc(), col("revenue_at_risk").desc())
    )

    output_path = f"{LAKEHOUSE_BASE}/gold/warehouse_carrier_hotspots"
    hotspots.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(output_path)
    print(f"[GOLD] Built {output_path}")
    return hotspots


def compact_lakehouse_tables(spark):
    tables = [
        f"{LAKEHOUSE_BASE}/silver/orders",
        f"{LAKEHOUSE_BASE}/silver/shipments",
        f"{LAKEHOUSE_BASE}/silver/customer_feedback",
        f"{LAKEHOUSE_BASE}/gold/order_cx_enriched",
        f"{LAKEHOUSE_BASE}/gold/cx_gap_summary",
        f"{LAKEHOUSE_BASE}/gold/warehouse_carrier_hotspots",
    ]
    print("\n--- Running Delta OPTIMIZE Compaction ---")
    for path in tables:
        if DeltaTable.isDeltaTable(spark, path):
            DeltaTable.forPath(spark, path).optimize().executeCompaction()
            print(f"[OPTIMIZE] Compacted {path}")


def main():
    spark = build_spark()
    try:
        enriched_df = build_order_cx_enriched(spark)
        summary_df = build_cx_gap_summary(enriched_df)
        hotspots_df = build_warehouse_carrier_hotspots(enriched_df)

        print("\n--- Gold: CX Gap Breakdown (All Categories Combined) ---")
        (
            enriched_df.groupBy("cx_gap_type")
            .agg(
                count("order_id").alias("orders"),
                spark_round(spark_sum("revenue_at_risk"), 2).alias("revenue_at_risk"),
                spark_round(avg("rating"), 2).alias("avg_rating"),
            )
            .orderBy(col("revenue_at_risk").desc())
            .show(truncate=False)
        )

        print("\n--- Gold: Warehouse & Carrier Root-Cause Hotspots ---")
        hotspots_df.select(
            "warehouse_id",
            "carrier",
            "total_orders",
            "sla_failure_rate_pct",
            "silent_dissatisfaction_cnt",
            "sla_mismatch_cnt",
            "avg_csat_rating",
            "revenue_at_risk",
        ).show(15, truncate=False)

        compact_lakehouse_tables(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
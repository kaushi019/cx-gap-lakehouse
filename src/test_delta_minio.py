import os
from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder.appName("DeltaMinIOSmokeTest")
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

    test_path = "s3a://lakehouse/test_delta"
    sample_data = [
        ("ORD-TEST-1", "Laptops", 1299.99, "DELIVERED_ON_TIME"),
        ("ORD-TEST-2", "Mobiles", 799.50, "DELIVERED_LATE"),
    ]
    columns = ["order_id", "product_category", "order_value", "delivery_status"]

    print(f"Writing Delta table to {test_path} ...")
    df = spark.createDataFrame(sample_data, columns)
    df.write.format("delta").mode("overwrite").save(test_path)

    print(f"Reading Delta table back from {test_path} ...")
    read_df = spark.read.format("delta").load(test_path)
    read_df.show(truncate=False)

    spark.stop()
    print("Smoke test passed.")


if __name__ == "__main__":
    main() 
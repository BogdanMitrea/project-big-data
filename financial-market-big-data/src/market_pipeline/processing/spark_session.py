"""SparkSession factory (S3A/MinIO wired from environment; Kafka connector jars are baked into the image)."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

from market_pipeline.config.settings import Settings


def get_spark(app_name: str, settings: Settings | None = None, shuffle_partitions: int = 8,
              with_s3: bool = True) -> SparkSession:
    b = (SparkSession.builder.appName(app_name)
         .master(os.environ.get("SPARK_MASTER", "local[*]"))
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false"))
    if with_s3 and settings is not None:
        access, secret = settings.minio_credentials()
        b = (b.config("spark.hadoop.fs.s3a.endpoint", settings.minio.endpoint)
             .config("spark.hadoop.fs.s3a.access.key", access)
             .config("spark.hadoop.fs.s3a.secret.key", secret)
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
             .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

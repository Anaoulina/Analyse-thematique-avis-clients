"""Reusable Spark session aligned with the repository's Hudi/S3A stack."""

import os
from functools import lru_cache

from storage.config import MINIO_ENDPOINT, MINIO_ROOT_PASSWORD, MINIO_ROOT_USER

SPARK_VERSION = "3.5.3"
SCALA_BINARY_VERSION = "2.12"
HUDI_VERSION = "0.15.0"
HADOOP_AWS_VERSION = "3.3.4"


@lru_cache(maxsize=1)
def get_spark_session(app_name: str = "CustomerReviews-Member3"):
    """Create one local, resource-bounded Spark session with Hudi and S3A."""
    import pyspark
    from pyspark.sql import SparkSession

    expected = os.getenv("PYSPARK_VERSION", SPARK_VERSION)
    if expected != SPARK_VERSION:
        raise RuntimeError(
            f"This project pins PySpark {SPARK_VERSION}; found PYSPARK_VERSION={expected}."
        )
    if pyspark.__version__ != SPARK_VERSION:
        raise RuntimeError(
            f"Expected PySpark {SPARK_VERSION}, but installed package is {pyspark.__version__}."
        )

    master = os.getenv("SPARK_MASTER", "local[2]")
    packages = ",".join(
        (
            f"org.apache.hudi:hudi-spark3.5-bundle_{SCALA_BINARY_VERSION}:{HUDI_VERSION}",
            f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}",
        )
    )
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "2"))
        .config("spark.default.parallelism", "2")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.jars.packages", packages)
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{MINIO_ENDPOINT}")
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ROOT_USER)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_ROOT_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    )
    spark = builder.getOrCreate()
    actual = spark.version
    if actual != SPARK_VERSION:
        spark.stop()
        get_spark_session.cache_clear()
        raise RuntimeError(f"Expected Spark {SPARK_VERSION}, but the JVM started Spark {actual}.")
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def stop_spark_session() -> None:
    """Stop and clear the cached session, primarily for CLI shutdown and tests."""
    session = get_spark_session.cache_info()
    if session.currsize:
        get_spark_session().stop()
    get_spark_session.cache_clear()

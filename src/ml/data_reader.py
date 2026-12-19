"""Read and validate the existing Bronze Parquet records in MinIO."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from storage.config import BUCKET_NAME, ZONE_BRONZE_PREFIX

BRONZE_REQUIRED_COLUMNS = {
    "review_json", "source", "batch_id", "ingestion_timestamp",
    "kafka_topic", "kafka_partition", "kafka_offset",
}
REVIEW_SCHEMA = StructType(
    [
        StructField("review_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("asin", StringType(), True),
        StructField("parent_asin", StringType(), True),
        StructField("rating", DoubleType(), True),
        StructField("title", StringType(), True),
        StructField("text", StringType(), True),
        StructField("timestamp", LongType(), True),
        StructField("helpful_vote", LongType(), True),
        StructField("verified_purchase", BooleanType(), True),
    ]
)


def validate_bronze_schema(df: DataFrame) -> None:
    """Raise an actionable error if the source is not the repository Bronze schema."""
    missing = sorted(BRONZE_REQUIRED_COLUMNS.difference(df.columns))
    if missing:
        raise ValueError(
            "Bronze Parquet schema is missing required columns: " + ", ".join(missing)
        )


def read_bronze(spark, sample_limit: int | None = None) -> DataFrame:
    """Read existing Bronze Parquet data; never downloads or seeds the source dataset."""
    if sample_limit is not None and sample_limit < 1:
        raise ValueError("sample_limit must be a positive integer")
    path = f"s3a://{BUCKET_NAME}/{ZONE_BRONZE_PREFIX}"
    try:
        bronze = spark.read.parquet(path)
    except Exception as exc:
        raise RuntimeError(
            f"Could not read Bronze Parquet at {path}. Start MinIO and ingest a small batch first."
        ) from exc

    validate_bronze_schema(bronze)
    if sample_limit is not None:
        bronze = bronze.limit(sample_limit)

    parsed = bronze.withColumn("_review", F.from_json(F.col("review_json"), REVIEW_SCHEMA))
    flattened = parsed.select(
        "review_json", "source", "batch_id", "ingestion_timestamp",
        "kafka_topic", "kafka_partition", "kafka_offset",
        F.col("_review.review_id").alias("source_review_id"),
        F.col("_review.user_id").alias("user_id"),
        F.coalesce(F.col("_review.parent_asin"), F.col("_review.asin")).alias("product_id"),
        F.col("_review.rating").alias("rating"),
        F.col("_review.title").alias("review_title"),
        F.col("_review.text").alias("review_text"),
        F.col("_review.timestamp").alias("timestamp"),
        F.col("_review.helpful_vote").alias("helpful_vote"),
        F.col("_review.verified_purchase").alias("verified_purchase"),
    )
    identity = F.concat_ws(
        "_",
        F.col("kafka_topic"), F.col("kafka_partition").cast("string"),
        F.col("kafka_offset").cast("string"), F.coalesce(F.col("user_id"), F.lit("anonymous")),
        F.coalesce(F.col("product_id"), F.lit("unknown_product")),
        F.coalesce(F.col("timestamp").cast("string"), F.lit("unknown_time")),
    )
    result = flattened.withColumn(
        "review_id", F.coalesce(F.col("source_review_id"), F.sha2(identity, 256).substr(1, 16))
    ).drop("source_review_id")
    validate_review_data(result)
    return result


def validate_review_data(df: DataFrame) -> None:
    """Check required review attributes exist and fail if all source records are invalid."""
    required = {"review_id", "product_id", "rating", "timestamp", "kafka_topic", "kafka_partition", "kafka_offset", "review_text"}
    missing = sorted(required.difference(df.columns))
    if missing:
        raise ValueError("Parsed review data is missing columns: " + ", ".join(missing))
    valid = df.filter(
        F.col("review_id").isNotNull()
        & F.col("product_id").isNotNull()
        & F.col("rating").between(1.0, 5.0)
    )
    if valid.limit(1).count() == 0:
        raise ValueError("Bronze contains no valid reviews with an ID, product, and rating from 1 to 5")

"""Safely merge M3 model outputs into M2's existing Hudi Silver table.

The default CLI mode validates and previews matches without writing. Use
``--apply`` only after reviewing that report.
"""

import argparse
import io
import json
import os
import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parents[2]
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
)

from storage.config import BUCKET_NAME, ZONE_SILVER_PREFIX, get_minio_client
from storage.hudi_spark_config import get_hudi_silver_options, get_spark_hudi_session

M3_DEFAULT_PATH = (
    f"s3a://{BUCKET_NAME}/silver/reviews_m3/final_model_1000/enriched/"
)
HUDI_SILVER_PATH = f"s3a://{BUCKET_NAME}/{ZONE_SILVER_PREFIX}"
SNAPSHOT_OBJECT = f"{ZONE_SILVER_PREFIX}reviews_silver.parquet"
HUDI_META_COLUMNS = {
    "_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key",
    "_hoodie_partition_path", "_hoodie_file_name",
}

# M2's complete canonical row contract, in its established output order.
SILVER_COLUMNS = (
    "review_id", "product_id", "user_id", "rating", "review_title",
    "review_text", "sentiment", "theme", "timestamp", "helpful_vote",
    "verified_purchase", "kafka_topic", "kafka_partition", "kafka_offset",
    "batch_id", "ingestion_timestamp", "processed_timestamp",
)
SILVER_TYPES = {
    "review_id": StringType,
    "product_id": StringType,
    "user_id": StringType,
    "rating": DoubleType,
    "review_title": StringType,
    "review_text": StringType,
    "sentiment": StringType,
    "theme": StringType,
    "timestamp": LongType,
    "helpful_vote": LongType,
    "verified_purchase": BooleanType,
    "kafka_topic": StringType,
    "kafka_partition": LongType,
    "kafka_offset": LongType,
    "batch_id": StringType,
    "ingestion_timestamp": StringType,
    "processed_timestamp": StringType,
}

# These are intentionally nullable. M2 rows that are not matched to M3 retain
# null enrichment values, while M2's own 17 columns remain unchanged.
ENRICHMENT_COLUMNS = (
    "m3_sentiment_prediction",
    "m3_sentiment_confidence",
    "m3_dominant_topic_id",
    "m3_topic_description",
)
ENRICHMENT_TYPES = {
    "m3_sentiment_prediction": StringType,
    "m3_sentiment_confidence": DoubleType,
    "m3_dominant_topic_id": IntegerType,
    "m3_topic_description": StringType,
}
SILVER_ENRICHED_COLUMNS = SILVER_COLUMNS + ENRICHMENT_COLUMNS
COMPOSITE_KEY_COLUMNS = ("user_id", "rating", "timestamp", "product_id")
M3_REQUIRED_TYPES = {
    "review_id": StringType,
    "user_id": StringType,
    "rating": DoubleType,
    "timestamp": LongType,
    "product_id": StringType,
    "sentiment_prediction": StringType,
    "sentiment_confidence": DoubleType,
    "dominant_topic_id": IntegerType,
    "topic_description": StringType,
}
SENTIMENT_MAP = {
    "positive": "positif",
    "negative": "négatif",
    "neutral": "neutre",
}


def validate_schema(df: DataFrame, expected_types: dict, name: str) -> None:
    fields = {field.name: field.dataType for field in df.schema.fields}
    missing = sorted(set(expected_types) - set(fields))
    if missing:
        raise ValueError(f"{name} is missing required columns: {missing}")
    wrong = {
        col: (fields[col].simpleString(), expected().simpleString())
        for col, expected in expected_types.items()
        if not isinstance(fields[col], expected)
    }
    if wrong:
        raise ValueError(f"{name} has incompatible data types (actual, expected): {wrong}")


def validate_silver_schema(df: DataFrame, name: str = "Hudi Silver") -> tuple:
    """Validate M2's row contract and allow either none or all M3 fields."""
    validate_schema(df, SILVER_TYPES, name)
    present = set(df.columns).intersection(ENRICHMENT_COLUMNS)
    if present and present != set(ENRICHMENT_COLUMNS):
        missing = sorted(set(ENRICHMENT_COLUMNS) - present)
        raise ValueError(f"{name} has a partial M3 enrichment schema; missing {missing}")
    if present:
        validate_schema(df, ENRICHMENT_TYPES, name)
    allowed = set(SILVER_TYPES) | set(ENRICHMENT_TYPES) | HUDI_META_COLUMNS
    extra = sorted(set(df.columns) - allowed)
    if extra:
        raise ValueError(f"{name} contains unrecognized columns that this adapter would not preserve: {extra}")
    return tuple(col for col in ENRICHMENT_COLUMNS if col in present)


def _assert_required_values(df: DataFrame, cols: tuple, name: str) -> None:
    condition = None
    for col in cols:
        part = F.col(col).isNull()
        if col in {"review_id", "product_id", "user_id"}:
            part = part | (F.length(F.trim(F.col(col))) == 0)
        condition = part if condition is None else condition | part
    if condition is not None and df.filter(condition).limit(1).count():
        raise ValueError(f"{name} contains null or empty required values in {list(cols)}")


def _assert_unique(df: DataFrame, col: str, name: str) -> None:
    if df.groupBy(col).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{name} contains duplicate {col} values")


def _assert_unique_composite(df: DataFrame, name: str) -> None:
    if (df.groupBy(*COMPOSITE_KEY_COLUMNS).count()
            .filter(F.col("count") > 1).limit(1).count()):
        raise ValueError(
            f"{name} contains duplicate composite keys {list(COMPOSITE_KEY_COLUMNS)}"
        )


def _validate_hudi_options() -> dict:
    options = get_hudi_silver_options()
    required = {
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "review_id",
        "hoodie.datasource.write.partitionpath.field": "product_id",
        "hoodie.datasource.write.precombine.field": "timestamp",
    }
    bad = {key: (options.get(key), value) for key, value in required.items()
           if options.get(key) != value}
    if bad:
        raise ValueError(f"M2 Hudi Silver options do not match the expected write contract: {bad}")
    return options


def _validate_m3(m3_df: DataFrame) -> None:
    validate_schema(m3_df, M3_REQUIRED_TYPES, "M3 enriched data")
    _assert_required_values(
        m3_df,
        ("review_id", "user_id", "product_id", "rating", "timestamp",
         "sentiment_prediction", "sentiment_confidence"),
        "M3 enriched data",
    )
    _assert_unique(m3_df, "review_id", "M3 enriched data")
    _assert_unique_composite(m3_df, "M3 enriched data")

    labels = [row[0] for row in m3_df.select("sentiment_prediction").distinct().collect()]
    invalid = [label for label in labels if label not in SENTIMENT_MAP]
    if invalid:
        raise ValueError(f"M3 contains missing or unsupported sentiment predictions: {invalid}")
    if m3_df.filter(
        (F.col("sentiment_confidence") < 0.0)
        | (F.col("sentiment_confidence") > 1.0)
    ).limit(1).count():
        raise ValueError("M3 sentiment_confidence must be between 0 and 1")
    if m3_df.filter(F.col("dominant_topic_id") < 0).limit(1).count():
        raise ValueError("M3 dominant_topic_id cannot be negative")
    inconsistent_topic = m3_df.filter(
        F.col("dominant_topic_id").isNull() & F.col("topic_description").isNotNull()
    )
    if inconsistent_topic.limit(1).count():
        raise ValueError("M3 topic_description is set while dominant_topic_id is null")
    missing_topic_description = m3_df.filter(
        F.col("dominant_topic_id").isNotNull()
        & (F.col("topic_description").isNull() | (F.length(F.trim("topic_description")) == 0))
    )
    if missing_topic_description.limit(1).count():
        raise ValueError("M3 topic_description is required when dominant_topic_id is set")


def _validate_existing_hudi(hudi_df: DataFrame) -> tuple:
    old_enrichment = validate_silver_schema(hudi_df, "Existing Hudi Silver table")
    required = ("review_id", "product_id", "user_id", "rating", "timestamp", "sentiment", "theme")
    _assert_required_values(hudi_df, required, "Existing Hudi Silver table")
    _assert_unique(hudi_df, "review_id", "Existing Hudi Silver table")
    _assert_unique_composite(hudi_df, "Existing Hudi Silver table")
    if old_enrichment:
        # A prior integration may leave a row entirely unenriched, but never a
        # half-populated sentiment/confidence pair.
        if hudi_df.filter(
            F.col("m3_sentiment_prediction").isNull()
            != F.col("m3_sentiment_confidence").isNull()
        ).limit(1).count():
            raise ValueError("Existing Hudi table has partially populated M3 predictions")
    return old_enrichment


def _find_id_attribute_conflicts(m3_df: DataFrame, hudi_df: DataFrame) -> None:
    """An equal ID must also agree on all identity attributes, especially product/time."""
    m3_keys = m3_df.select(
        "review_id", *[F.col(c).alias("m3_" + c) for c in COMPOSITE_KEY_COLUMNS]
    )
    hudi_keys = hudi_df.select(
        "review_id", *[F.col(c).alias("hudi_" + c) for c in COMPOSITE_KEY_COLUMNS]
    )
    same_id = m3_keys.join(hudi_keys, "review_id", "inner")
    mismatch = None
    for col in COMPOSITE_KEY_COLUMNS:
        check = ~F.col("m3_" + col).eqNullSafe(F.col("hudi_" + col))
        mismatch = check if mismatch is None else mismatch | check
    if same_id.filter(mismatch).limit(1).count():
        raise ValueError("Matching review_id values have conflicting composite identity attributes")


def _reject_near_matches_with_identity_conflicts(m3_df: DataFrame, hudi_df: DataFrame) -> None:
    """Reject unique 3-of-4 key candidates whose product or timestamp differs."""
    for omitted in ("product_id", "timestamp"):
        keys = [col for col in COMPOSITE_KEY_COLUMNS if col != omitted]
        left = m3_df.select(
            *keys, F.col("review_id").alias("m3_review_id"),
            F.col(omitted).alias("m3_value"),
        )
        right = hudi_df.select(
            *keys, F.col("review_id").alias("hudi_review_id"),
            F.col(omitted).alias("hudi_value"),
        )
        # Multiple candidates cannot safely establish which row is the same review.
        left_dup = left.groupBy(*keys).count().filter(F.col("count") > 1)
        right_dup = right.groupBy(*keys).count().filter(F.col("count") > 1)
        candidates = left.join(right, keys, "inner").filter(
            F.col("m3_review_id") != F.col("hudi_review_id")
        )
        # Only a unique pair on each side can establish a product/timestamp conflict.
        unique_candidates = candidates.join(left_dup.select(*keys), keys, "left_anti").join(
            right_dup.select(*keys), keys, "left_anti"
        )
        if unique_candidates.filter(~F.col("m3_value").eqNullSafe(F.col("hudi_value"))).limit(1).count():
            raise ValueError(f"Composite candidate has a mismatched {omitted}")


def match_m3_to_hudi(m3_df: DataFrame, hudi_df: DataFrame):
    """Match unique review composites; preserve Hudi's canonical ``review_id``.

    Exact review IDs are checked first for attribute conflicts. The actual join
    uses the validated composite key, so differing ID generators are supported
    without inventing or replacing the Hudi record key.
    """
    _validate_m3(m3_df)
    old_enrichment = _validate_existing_hudi(hudi_df)
    _find_id_attribute_conflicts(m3_df, hudi_df)
    _reject_near_matches_with_identity_conflicts(m3_df, hudi_df)
    _validate_hudi_options()

    m3_stage = m3_df.select(
        *COMPOSITE_KEY_COLUMNS,
        F.col("review_id").alias("m3_review_id"),
        F.col("sentiment_prediction").alias("new_m3_sentiment_prediction"),
        F.col("sentiment_confidence").alias("new_m3_sentiment_confidence"),
        F.col("dominant_topic_id").alias("new_m3_dominant_topic_id"),
        F.col("topic_description").alias("new_m3_topic_description"),
    )
    hudi_stage = hudi_df.select(
        *SILVER_COLUMNS,
        *[F.col(col).alias("old_" + col) for col in old_enrichment],
    )
    matched = m3_stage.join(hudi_stage, list(COMPOSITE_KEY_COLUMNS), "inner")
    matched_count = matched.count()

    # New or previously-null enrichment is safe to add at the same precombine
    # timestamp. A conflicting update at equal timestamp is ambiguous and aborts.
    if old_enrichment:
        existing_predicted = matched.filter(F.col("old_m3_sentiment_prediction").isNotNull())
        changed = None
        for col in ENRICHMENT_COLUMNS:
            delta = ~F.col("old_" + col).eqNullSafe(F.col("new_" + col))
            changed = delta if changed is None else changed | delta
        if existing_predicted.filter(changed).limit(1).count():
            raise ValueError("Conflicting M3 enrichment at equal precombine timestamp; aborting")

    # Build the upsert from Hudi's canonical fields, never M3's copied base
    # fields. Thus M2 sentiment/theme and its review_id stay authoritative.
    payload = matched.select(
        *[F.col(c) for c in SILVER_COLUMNS],
        *[F.col("new_" + c).alias(c) for c in ENRICHMENT_COLUMNS],
    ).select(*SILVER_ENRICHED_COLUMNS)
    m3_unmatched = m3_stage.join(
        hudi_stage.select(*COMPOSITE_KEY_COLUMNS), list(COMPOSITE_KEY_COLUMNS), "left_anti"
    ).count()
    hudi_unmatched = hudi_stage.join(
        m3_stage.select(*COMPOSITE_KEY_COLUMNS), list(COMPOSITE_KEY_COLUMNS), "left_anti"
    ).count()
    id_fallbacks = matched.filter(F.col("m3_review_id") != F.col("review_id")).count()
    report = {
        "m3_rows": m3_df.count(),
        "hudi_rows_before": hudi_df.count(),
        "matched_rows": matched_count,
        "m3_unmatched_rows": m3_unmatched,
        "hudi_unmatched_rows_preserved": hudi_unmatched,
        "composite_matches_with_different_review_id": id_fallbacks,
    }
    return payload, report


def build_hudi_payload(m3_df: DataFrame, hudi_df: DataFrame) -> DataFrame:
    """Compatibility convenience returning only the validated matched payload."""
    return match_m3_to_hudi(m3_df, hudi_df)[0]


def validate_then_write(m3_df: DataFrame, hudi_df: DataFrame, writer):
    """Complete all matching/schema validation before invoking a writer."""
    payload, report = match_m3_to_hudi(m3_df, hudi_df)
    if report["matched_rows"] == 0:
        raise ValueError("No M3 reviews match existing Hudi rows; refusing an empty upsert")
    writer(payload)
    return payload, report


def _completed_commits(spark) -> set:
    path = spark._jvm.org.apache.hadoop.fs.Path(HUDI_SILVER_PATH + "/.hoodie")
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return set()
    commit_suffixes = (".commit", ".deltacommit", ".replacecommit", ".compaction")
    return {
        status.getPath().getName()
        for status in fs.listStatus(path)
        if status.isFile() and status.getPath().getName().endswith(commit_suffixes)
    }


def _assert_rows_equal(expected: DataFrame, actual: DataFrame, cols: tuple, label: str) -> None:
    expected_alias = expected.select(*cols).alias("expected")
    actual_alias = actual.select(*cols).alias("actual")
    joined = expected_alias.join(actual_alias, "review_id", "left")
    differs = None
    for col in cols:
        if col == "review_id":
            continue
        expr = ~F.col("expected." + col).eqNullSafe(F.col("actual." + col))
        differs = expr if differs is None else differs | expr
    if joined.filter(F.col("actual.review_id").isNull() | differs).limit(1).count():
        raise RuntimeError(f"Hudi read-back verification failed for {label}")


def _verify_readback(payload: DataFrame, before: DataFrame, readback: DataFrame) -> None:
    validate_silver_schema(readback, "Hudi read-back")
    _assert_required_values(readback, ("review_id", "product_id", "timestamp"), "Hudi read-back")
    _assert_unique(readback, "review_id", "Hudi read-back")
    _assert_unique_composite(readback, "Hudi read-back")
    if readback.count() != before.count():
        raise RuntimeError("Hudi row count changed; refusing to refresh the Silver snapshot")
    _assert_rows_equal(payload, readback, SILVER_ENRICHED_COLUMNS, "matched M3 rows")

    matched_ids = payload.select("review_id")
    before_unmatched = before.join(matched_ids, "review_id", "left_anti")
    after_unmatched = readback.join(matched_ids, "review_id", "left_anti")
    previous_enrichment = set(before.columns).intersection(ENRICHMENT_COLUMNS)
    if not previous_enrichment:
        has_unmatched_enrichment = None
        for col in ENRICHMENT_COLUMNS:
            check = F.col(col).isNotNull()
            has_unmatched_enrichment = (
                check if has_unmatched_enrichment is None
                else has_unmatched_enrichment | check
            )
        if after_unmatched.filter(has_unmatched_enrichment).limit(1).count():
            raise RuntimeError("Unmatched Hudi rows acquired M3 enrichment during read-back")
    _assert_rows_equal(
        before_unmatched, after_unmatched, SILVER_COLUMNS + tuple(
            col for col in ENRICHMENT_COLUMNS if col in previous_enrichment
        ), "unmatched existing rows",
    )


def _refresh_snapshot(client, full_table: DataFrame) -> None:
    columns = list(SILVER_ENRICHED_COLUMNS)
    pandas_table = full_table.select(*columns).toPandas()
    arrow_types = {
        "review_id": pa.string(), "product_id": pa.string(), "user_id": pa.string(),
        "rating": pa.float64(), "review_title": pa.string(), "review_text": pa.string(),
        "sentiment": pa.string(), "theme": pa.string(), "timestamp": pa.int64(),
        "helpful_vote": pa.int64(), "verified_purchase": pa.bool_(),
        "kafka_topic": pa.string(), "kafka_partition": pa.int64(),
        "kafka_offset": pa.int64(), "batch_id": pa.string(),
        "ingestion_timestamp": pa.string(), "processed_timestamp": pa.string(),
        "m3_sentiment_prediction": pa.string(), "m3_sentiment_confidence": pa.float64(),
        "m3_dominant_topic_id": pa.int32(), "m3_topic_description": pa.string(),
    }
    schema = pa.schema([pa.field(col, arrow_types[col], nullable=True) for col in columns])
    table = pa.Table.from_pandas(pandas_table, schema=schema, preserve_index=False, safe=True)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)
    client.put_object(
        bucket_name=BUCKET_NAME,
        object_name=SNAPSHOT_OBJECT,
        data=buffer,
        length=buffer.getbuffer().nbytes,
        content_type="application/octet-stream",
    )


def _validate_existing_snapshot(client, expected_rows: int) -> None:
    """Refuse to replace a snapshot with unexpected fields or a partial table."""
    try:
        response = client.get_object(BUCKET_NAME, SNAPSHOT_OBJECT)
        data = io.BytesIO(response.read())
        response.close()
        response.release_conn()
        parquet = pq.ParquetFile(data)
    except Exception as exc:
        raise RuntimeError(f"Could not validate existing Silver snapshot {SNAPSHOT_OBJECT}") from exc

    schema = parquet.schema_arrow
    names = set(schema.names)
    base = set(SILVER_COLUMNS)
    enrichment = set(ENRICHMENT_COLUMNS)
    if not base.issubset(names):
        raise RuntimeError("Existing Silver snapshot is missing M2 contract columns")
    present_enrichment = names.intersection(enrichment)
    if present_enrichment and present_enrichment != enrichment:
        raise RuntimeError("Existing Silver snapshot has a partial M3 enrichment schema")
    extras = names - base - enrichment
    if extras:
        raise RuntimeError(
            f"Existing Silver snapshot has unrelated fields; refusing to replace it: {sorted(extras)}"
        )
    expected_types = {
        "review_id": pa.string(), "product_id": pa.string(), "user_id": pa.string(),
        "rating": pa.float64(), "review_title": pa.string(), "review_text": pa.string(),
        "sentiment": pa.string(), "theme": pa.string(), "timestamp": pa.int64(),
        "helpful_vote": pa.int64(), "verified_purchase": pa.bool_(),
        "kafka_topic": pa.string(), "kafka_partition": pa.int64(),
        "kafka_offset": pa.int64(), "batch_id": pa.string(),
        "ingestion_timestamp": pa.string(), "processed_timestamp": pa.string(),
        "m3_sentiment_prediction": pa.string(), "m3_sentiment_confidence": pa.float64(),
        "m3_dominant_topic_id": pa.int32(), "m3_topic_description": pa.string(),
    }
    bad_types = {
        col: (str(schema.field(col).type), str(expected_types[col]))
        for col in names
        if schema.field(col).type != expected_types[col]
    }
    if bad_types:
        raise RuntimeError(f"Existing Silver snapshot has incompatible types: {bad_types}")
    row_count = parquet.metadata.num_rows
    if row_count != expected_rows:
        raise RuntimeError(
            f"Existing Silver snapshot has {row_count} rows but Hudi has {expected_rows}; refusing to replace it"
        )


def _write_verify_refresh(spark, client, payload, before) -> int:
    commits_before = _completed_commits(spark)
    payload.write.format("hudi").options(**_validate_hudi_options()).mode("append").save(HUDI_SILVER_PATH)
    commits_after = _completed_commits(spark)
    if not (commits_after - commits_before):
        raise RuntimeError("Hudi write returned without a confirmed new commit")

    full_table = spark.read.format("hudi").load(HUDI_SILVER_PATH)
    _verify_readback(payload, before, full_table)
    _refresh_snapshot(client, full_table)
    return payload.count()


def _assert_hudi_exists(spark) -> None:
    path = spark._jvm.org.apache.hadoop.fs.Path(HUDI_SILVER_PATH)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    metadata = spark._jvm.org.apache.hadoop.fs.Path(HUDI_SILVER_PATH + "/.hoodie")
    if not fs.exists(path) or not fs.exists(metadata):
        raise RuntimeError("The shared Silver destination is not an initialized Hudi table; refusing to write")


def run_adapter(apply: bool = False, m3_path: str = M3_DEFAULT_PATH, spark=None, minio_client=None):
    """Read, validate, and preview; write only when ``apply`` is explicitly true."""
    owns_spark = spark is None
    spark = spark or get_spark_hudi_session("M3-to-Hudi-Silver-Adapter")
    if spark is None:
        raise RuntimeError("Spark/Hudi session could not be initialized")
    client = minio_client or get_minio_client()
    before = None
    m3_df = None
    try:
        _assert_hudi_exists(spark)
        m3_df = spark.read.parquet(m3_path).coalesce(2).cache()
        m3_df.count()
        before = spark.read.format("hudi").load(HUDI_SILVER_PATH).cache()
        hudi_rows = before.count()  # Materialize the pre-write table for unmatched-row verification.
        _validate_existing_snapshot(client, hudi_rows)
        payload, report = match_m3_to_hudi(m3_df, before)
        report.update({"apply": apply, "m3_path": m3_path, "output_columns": list(SILVER_ENRICHED_COLUMNS)})
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
        if not apply:
            return report
        if report["matched_rows"] == 0:
            raise RuntimeError("No matched rows are available for an upsert")
        _write_verify_refresh(spark, client, payload, before)
        return report
    finally:
        if before is not None:
            before.unpersist()
        if m3_df is not None:
            m3_df.unpersist()
        if owns_spark:
            spark.stop()


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--m3-path", default=os.getenv("M3_ENRICHED_PATH", M3_DEFAULT_PATH),
                        help="M3 enriched Parquet path (s3a://... or bucket-relative prefix)")
    parser.add_argument("--apply", action="store_true",
                        help="upsert matched rows and refresh the Silver snapshot")
    args = parser.parse_args(argv)
    path = args.m3_path
    if not path.startswith("s3a://"):
        path = f"s3a://{BUCKET_NAME}/{path.strip('/')}"
    run_adapter(apply=args.apply, m3_path=path)


if __name__ == "__main__":
    main()

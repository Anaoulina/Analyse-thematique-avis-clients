"""Quality checks for Kafka/MinIO connectivity and Bronze, Silver, Gold layers."""

import argparse
import io
import os
import socket
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parents[1]
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pandas as pd
import pyarrow.parquet as pq

from storage.config import (
    BUCKET_NAME,
    MINIO_ENDPOINT,
    ZONE_BRONZE_PREFIX,
    ZONE_GOLD_PRODUCTS,
    ZONE_GOLD_TEMPORAL,
    ZONE_GOLD_THEMES,
    ZONE_SILVER_PREFIX,
    get_minio_client,
)

BRONZE_REQUIRED_COLUMNS = {
    "review_json",
    "source",
    "batch_id",
    "ingestion_timestamp",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
}

VALID_SENTIMENTS = {"positif", "négatif", "neutre"}

ML_METRICS_PREFIX = "gold/ml_metrics/"
ML_METRICS_FILES = (
    "sentiment_distribution.parquet",
    "topic_frequency.parquet",
    "sentiment_per_topic.parquet",
    "sentiment_per_product.parquet",
    "temporal_sentiment.parquet",
)

SKIP_EXIT_CODE = 99


def _parse_host_port(endpoint: str, default_port: int) -> tuple[str, int]:
    first = endpoint.split(",")[0].strip()
    if ":" in first:
        host, port_str = first.rsplit(":", 1)
        return host, int(port_str)
    return first, default_port


def check_tcp_reachable(host: str, port: int, timeout: float = 5.0) -> None:
    """Verify a TCP endpoint accepts connections."""
    with socket.create_connection((host, port), timeout=timeout):
        pass


def check_services_reachable(client=None, kafka_servers: str | None = None) -> dict:
    """Verify Kafka TCP connectivity and MinIO bucket/API reachability."""
    is_container = os.path.exists("/.dockerenv") or os.getenv("IN_CONTAINER") == "true"
    kafka_env = kafka_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    if not is_container and "kafka:9092" in kafka_env:
        kafka_env = os.getenv("KAFKA_LOCAL_BOOTSTRAP_SERVERS", "localhost:9092")

    kafka_host, kafka_port = _parse_host_port(kafka_env, 9092)
    check_tcp_reachable(kafka_host, kafka_port, timeout=5.0)

    minio_client = client or get_minio_client(timeout_seconds=5)
    buckets = [b.name for b in minio_client.list_buckets()]
    return {
        "kafka": f"{kafka_host}:{kafka_port}",
        "minio": MINIO_ENDPOINT,
        "buckets_count": len(buckets),
    }


def list_bronze_parquet_objects(client=None) -> list[str]:
    """Return sorted Bronze Parquet object names."""
    minio_client = client or get_minio_client(timeout_seconds=5)
    if not minio_client.bucket_exists(BUCKET_NAME):
        return []
    objects = minio_client.list_objects(BUCKET_NAME, prefix=ZONE_BRONZE_PREFIX, recursive=True)
    return sorted(obj.object_name for obj in objects if obj.object_name.endswith(".parquet"))


def _read_parquet_object(client, object_name: str) -> pd.DataFrame:
    response = client.get_object(BUCKET_NAME, object_name)
    try:
        buffer = io.BytesIO(response.read())
        return pq.read_table(buffer).to_pandas()
    finally:
        response.close()
        response.release_conn()


def validate_bronze_data(parquet_frames: list[pd.DataFrame]) -> dict:
    """Pure validation for Bronze Parquet frames."""
    if not parquet_frames:
        raise ValueError("Bronze layer contains no Parquet objects")

    total_rows = 0
    for idx, df in enumerate(parquet_frames):
        missing = sorted(BRONZE_REQUIRED_COLUMNS - set(df.columns))
        if missing:
            raise ValueError(f"Bronze Parquet object #{idx} missing required columns: {missing}")
        total_rows += len(df)

    if total_rows <= 0:
        raise ValueError("Bronze Parquet objects exist but total row count is 0")

    return {"parquet_files": len(parquet_frames), "total_rows": total_rows}


def validate_silver_dataframe(
    df: pd.DataFrame,
    hudi_row_count: int | None = None,
    hudi_commits_count: int | None = None,
) -> dict:
    """Pure validation for Silver DataFrame and optional Hudi consistency checks."""
    if df is None or df.empty:
        raise ValueError("Silver table is empty")

    required_cols = {"review_id", "product_id", "rating", "sentiment"}
    missing = sorted(required_cols - set(df.columns))
    if missing:
        raise ValueError(f"Silver table missing required columns: {missing}")

    if df["review_id"].isna().any() or (df["review_id"].astype(str).str.strip() == "").any():
        raise ValueError("Silver contains null or empty review_id values")

    if df["review_id"].duplicated().any():
        dup_count = int(df["review_id"].duplicated().sum())
        raise ValueError(f"Silver contains {dup_count} duplicate review_id values")

    if df["product_id"].isna().any() or (df["product_id"].astype(str).str.strip() == "").any():
        raise ValueError("Silver contains null or empty product_id values")

    ratings = pd.to_numeric(df["rating"], errors="coerce")
    if ratings.isna().any() or ((ratings < 1.0) | (ratings > 5.0)).any():
        raise ValueError("Silver contains ratings outside [1, 5] or null")

    sentiments = set(df["sentiment"].dropna().astype(str).unique())
    if df["sentiment"].isna().any() or not sentiments.issubset(VALID_SENTIMENTS):
        invalid = sorted(sentiments - VALID_SENTIMENTS)
        raise ValueError(f"Silver contains invalid sentiments: {invalid}")

    if hudi_commits_count is not None and hudi_commits_count <= 0:
        raise ValueError("Silver Hudi table has no completed commits")

    if hudi_row_count is not None and hudi_row_count != len(df):
        raise ValueError(
            f"Silver Hudi row count ({hudi_row_count}) does not match snapshot row count ({len(df)})"
        )

    return {
        "silver_rows": len(df),
        "unique_products": int(df["product_id"].nunique()),
        "hudi_row_count": hudi_row_count,
        "hudi_commits_count": hudi_commits_count,
    }


def _parse_iso_utc(value: str) -> datetime:
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _check_sentiment_sum(df: pd.DataFrame, table_name: str) -> None:
    required = {"total_reviews", "positive_count", "negative_count", "neutral_count"}
    missing = sorted(required - set(df.columns))
    if missing:
        raise ValueError(f"{table_name} missing count columns: {missing}")

    sums = df["positive_count"] + df["negative_count"] + df["neutral_count"]
    bad = df[sums != df["total_reviews"]]
    if not bad.empty:
        raise ValueError(
            f"{table_name} has {len(bad)} row(s) where positive + negative + neutral != total_reviews"
        )


def _check_last_updated_recent(
    df: pd.DataFrame,
    table_name: str,
    run_started_at: datetime | None = None,
    max_age_minutes: int = 30,
    now_utc: datetime | None = None,
) -> None:
    if "last_updated" not in df.columns:
        raise ValueError(f"{table_name} missing last_updated column")

    now = now_utc or datetime.now(timezone.utc)
    cutoff = (run_started_at - timedelta(seconds=10)) if run_started_at else (now - timedelta(minutes=max_age_minutes))

    for raw_ts in df["last_updated"]:
        if pd.isna(raw_ts):
            raise ValueError(f"{table_name} contains null last_updated")
        parsed = _parse_iso_utc(str(raw_ts))
        if parsed < cutoff:
            raise ValueError(
                f"{table_name} contains stale last_updated ({parsed.isoformat()}) earlier than {cutoff.isoformat()}"
            )


def validate_gold_dataframes(
    product_df: pd.DataFrame,
    theme_df: pd.DataFrame,
    temporal_df: pd.DataFrame,
    silver_row_count: int,
    ml_tables: dict[str, pd.DataFrame] | None = None,
    hudi_product_rows: int | None = None,
    hudi_product_commits: int | None = None,
    hudi_theme_rows: int | None = None,
    hudi_theme_commits: int | None = None,
    run_started_at: datetime | None = None,
    max_age_minutes: int = 30,
    now_utc: datetime | None = None,
) -> dict:
    """Pure validation for Gold tables, arithmetic invariants, freshness, and Hudi consistency."""
    for name, df in (
        ("product_metrics", product_df),
        ("theme_metrics", theme_df),
        ("temporal_metrics", temporal_df),
    ):
        if df is None or df.empty:
            raise ValueError(f"Gold table {name} is empty or missing")
        _check_sentiment_sum(df, name)
        _check_last_updated_recent(
            df,
            name,
            run_started_at=run_started_at,
            max_age_minutes=max_age_minutes,
            now_utc=now_utc,
        )

    theme_total = int(theme_df["total_reviews"].sum())
    if theme_total != silver_row_count:
        raise ValueError(
            f"Gold theme_metrics sum ({theme_total}) does not match Silver row count ({silver_row_count})"
        )

    product_total = int(product_df["total_reviews"].sum())
    if product_total != silver_row_count:
        raise ValueError(
            f"Gold product_metrics sum ({product_total}) does not match Silver row count ({silver_row_count})"
        )

    temporal_total = int(temporal_df["total_reviews"].sum())
    if temporal_total != silver_row_count:
        raise ValueError(
            f"Gold temporal_metrics sum ({temporal_total}) does not match Silver row count ({silver_row_count})"
        )

    if hudi_product_commits is not None and hudi_product_commits <= 0:
        raise ValueError("Gold product_metrics Hudi table has no commits")
    if hudi_product_rows is not None and hudi_product_rows != len(product_df):
        raise ValueError(
            f"Gold product_metrics Hudi count ({hudi_product_rows}) != Parquet count ({len(product_df)})"
        )

    if hudi_theme_commits is not None and hudi_theme_commits <= 0:
        raise ValueError("Gold theme_metrics Hudi table has no commits")
    if hudi_theme_rows is not None and hudi_theme_rows != len(theme_df):
        raise ValueError(
            f"Gold theme_metrics Hudi count ({hudi_theme_rows}) != Parquet count ({len(theme_df)})"
        )

    if ml_tables is not None:
        for filename in ML_METRICS_FILES:
            ml_df = ml_tables.get(filename)
            if ml_df is None or ml_df.empty:
                raise ValueError(f"Gold ML metrics table {filename} is empty or missing")
            if "ml_predicted_rows" not in ml_df.columns:
                raise ValueError(f"Gold ML metrics table {filename} missing ml_predicted_rows column")
            _check_last_updated_recent(
                ml_df,
                filename,
                run_started_at=run_started_at,
                max_age_minutes=max_age_minutes,
                now_utc=now_utc,
            )

    return {
        "product_rows": len(product_df),
        "theme_rows": len(theme_df),
        "temporal_rows": len(temporal_df),
        "silver_rows": silver_row_count,
    }


def _inspect_hudi_table(spark, s3a_path: str) -> tuple[int, int]:
    """Return (row_count, completed_commit_count) for a Hudi table."""
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(f"{s3a_path.rstrip('/')}/.hoodie")
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(hadoop_path):
        raise ValueError(f"Hudi metadata directory missing at {s3a_path}")

    commit_suffixes = (".commit", ".deltacommit", ".replacecommit", ".compaction")
    commits = [
        status.getPath().getName()
        for status in fs.listStatus(hadoop_path)
        if status.isFile() and status.getPath().getName().endswith(commit_suffixes)
    ]
    if not commits:
        raise ValueError(f"No completed Hudi commits found at {s3a_path}")

    df = spark.read.format("hudi").load(s3a_path)
    return int(df.count()), len(commits)


def run_bronze_check() -> dict:
    client = get_minio_client(timeout_seconds=5)
    objects = list_bronze_parquet_objects(client)
    frames = [_read_parquet_object(client, obj) for obj in objects]
    return validate_bronze_data(frames)


def run_silver_check() -> dict:
    from storage.hudi_spark_config import get_spark_hudi_session

    client = get_minio_client(timeout_seconds=5)
    silver_obj = f"{ZONE_SILVER_PREFIX}reviews_silver.parquet"
    df = _read_parquet_object(client, silver_obj)

    spark = get_spark_hudi_session("Quality-Check-Silver")
    if spark is None:
        raise RuntimeError("Could not initialize Spark/Hudi session for Silver check")
    try:
        hudi_path = f"s3a://{BUCKET_NAME}/{ZONE_SILVER_PREFIX}"
        hudi_rows, hudi_commits = _inspect_hudi_table(spark, hudi_path)
    finally:
        spark.stop()

    return validate_silver_dataframe(df, hudi_row_count=hudi_rows, hudi_commits_count=hudi_commits)


def run_gold_check(run_started_at: datetime | None = None, max_age_minutes: int = 30) -> dict:
    from storage.hudi_spark_config import get_spark_hudi_session

    client = get_minio_client(timeout_seconds=5)
    silver_df = _read_parquet_object(client, f"{ZONE_SILVER_PREFIX}reviews_silver.parquet")
    product_df = _read_parquet_object(client, f"{ZONE_GOLD_PRODUCTS}product_metrics.parquet")
    theme_df = _read_parquet_object(client, f"{ZONE_GOLD_THEMES}theme_metrics.parquet")
    temporal_df = _read_parquet_object(client, f"{ZONE_GOLD_TEMPORAL}temporal_metrics.parquet")

    ml_tables = {
        filename: _read_parquet_object(client, f"{ML_METRICS_PREFIX}{filename}")
        for filename in ML_METRICS_FILES
    }

    spark = get_spark_hudi_session("Quality-Check-Gold")
    if spark is None:
        raise RuntimeError("Could not initialize Spark/Hudi session for Gold check")
    try:
        prod_rows, prod_commits = _inspect_hudi_table(spark, f"s3a://{BUCKET_NAME}/{ZONE_GOLD_PRODUCTS}")
        theme_rows, theme_commits = _inspect_hudi_table(spark, f"s3a://{BUCKET_NAME}/{ZONE_GOLD_THEMES}")
    finally:
        spark.stop()

    return validate_gold_dataframes(
        product_df=product_df,
        theme_df=theme_df,
        temporal_df=temporal_df,
        silver_row_count=len(silver_df),
        ml_tables=ml_tables,
        hudi_product_rows=prod_rows,
        hudi_product_commits=prod_commits,
        hudi_theme_rows=theme_rows,
        hudi_theme_commits=theme_commits,
        run_started_at=run_started_at,
        max_age_minutes=max_age_minutes,
    )


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "stage",
        choices=["services", "bronze-has-data", "bronze", "silver", "gold"],
        help="Quality check stage to execute",
    )
    parser.add_argument(
        "--force-ingest",
        default="false",
        help="When checking bronze-has-data, 'true' forces ingestion instead of skipping",
    )
    parser.add_argument(
        "--run-started-at",
        default=None,
        help="ISO-8601 UTC timestamp for Gold freshness validation",
    )
    parser.add_argument(
        "--max-age-minutes",
        type=int,
        default=30,
        help="Fallback max age in minutes for Gold last_updated check",
    )
    args = parser.parse_args(argv)

    try:
        if args.stage == "services":
            result = check_services_reachable()
            print(f"[QUALITY OK] Services reachable: {result}")
            return 0

        if args.stage == "bronze-has-data":
            force = str(args.force_ingest).strip().lower() in {"1", "true", "yes", "on"}
            if force:
                print("[QUALITY] force_ingest=true -> proceed with ingestion")
                return 0
            objects = list_bronze_parquet_objects()
            if objects:
                print(f"[QUALITY SKIP] Bronze already contains {len(objects)} Parquet object(s); skipping ingestion")
                return SKIP_EXIT_CODE
            print("[QUALITY] Bronze is empty -> proceed with ingestion")
            return 0

        if args.stage == "bronze":
            result = run_bronze_check()
            print(f"[QUALITY OK] Bronze check passed: {result}")
            return 0

        if args.stage == "silver":
            result = run_silver_check()
            print(f"[QUALITY OK] Silver check passed: {result}")
            return 0

        if args.stage == "gold":
            run_dt = _parse_iso_utc(args.run_started_at) if args.run_started_at else None
            result = run_gold_check(run_started_at=run_dt, max_age_minutes=args.max_age_minutes)
            print(f"[QUALITY OK] Gold check passed: {result}")
            return 0

    except Exception as exc:
        print(f"[QUALITY FAILED] Stage '{args.stage}': {exc}", file=sys.stderr)
        return 1

    return 1


if __name__ == "__main__":
    sys.exit(main())

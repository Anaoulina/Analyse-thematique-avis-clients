"""Aggregate M3 Spark ML predictions from merged Silver into gold/ml_metrics/."""

import io
import sys
from datetime import datetime, timezone
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parents[1]
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from storage.config import BUCKET_NAME, ZONE_SILVER_PREFIX, get_minio_client

ML_GOLD_PREFIX = "gold/ml_metrics/"

M3_ENRICHMENT_COLUMNS = (
    "m3_sentiment_prediction",
    "m3_sentiment_confidence",
    "m3_dominant_topic_id",
    "m3_topic_description",
)

SENTIMENT_FR_MAP = {
    "positive": "positif",
    "negative": "négatif",
    "neutral": "neutre",
    "positif": "positif",
    "négatif": "négatif",
    "neutre": "neutre",
}


def _normalize_sentiment(series: pd.Series) -> pd.Series:
    return series.astype("string").str.strip().str.lower().map(SENTIMENT_FR_MAP)


def _prepare_ml_frame(silver_df: pd.DataFrame) -> tuple[pd.DataFrame, int, int]:
    """Filter rows with ML predictions and return (predicted_df, ml_predicted_rows, total_silver_rows)."""
    if silver_df is None or silver_df.empty:
        raise ValueError("Silver DataFrame is empty")

    missing = sorted(set(M3_ENRICHMENT_COLUMNS) - set(silver_df.columns))
    if missing:
        raise ValueError(f"Silver data is missing M3 enrichment columns: {missing}")

    total_silver_rows = int(len(silver_df))
    df = silver_df.copy()
    df["ml_sentiment_fr"] = _normalize_sentiment(df["m3_sentiment_prediction"])
    predicted = df[df["ml_sentiment_fr"].notna()].copy()
    ml_predicted_rows = int(len(predicted))
    if ml_predicted_rows == 0:
        raise ValueError("Silver data contains 0 rows with valid M3 sentiment predictions")

    predicted["m3_sentiment_confidence"] = pd.to_numeric(
        predicted["m3_sentiment_confidence"], errors="coerce"
    )
    predicted["rating"] = pd.to_numeric(predicted["rating"], errors="coerce")
    return predicted, ml_predicted_rows, total_silver_rows


def compute_ml_sentiment_distribution(
    silver_df: pd.DataFrame, timestamp_iso: str | None = None
) -> pd.DataFrame:
    """Compute overall sentiment distribution for ML-predicted rows."""
    predicted, ml_predicted_rows, total_silver_rows = _prepare_ml_frame(silver_df)
    now_iso = timestamp_iso or datetime.now(timezone.utc).isoformat()

    records = []
    for sentiment_label in ("positif", "neutre", "négatif"):
        subset = predicted[predicted["ml_sentiment_fr"] == sentiment_label]
        count = int(len(subset))
        avg_conf = (
            round(float(subset["m3_sentiment_confidence"].mean()), 4)
            if count > 0 and subset["m3_sentiment_confidence"].notna().any()
            else 0.0
        )
        records.append({
            "sentiment": sentiment_label,
            "count": count,
            "share_pct": round((count / ml_predicted_rows) * 100, 2),
            "avg_confidence": avg_conf,
            "ml_predicted_rows": ml_predicted_rows,
            "total_silver_rows": total_silver_rows,
            "last_updated": now_iso,
        })
    return pd.DataFrame(records)


def compute_ml_topic_frequency(
    silver_df: pd.DataFrame, timestamp_iso: str | None = None
) -> pd.DataFrame:
    """Compute LDA topic frequency and top words across ML-predicted rows."""
    predicted, ml_predicted_rows, total_silver_rows = _prepare_ml_frame(silver_df)
    now_iso = timestamp_iso or datetime.now(timezone.utc).isoformat()

    with_topic = predicted[predicted["m3_dominant_topic_id"].notna()].copy()
    ml_topic_rows = int(len(with_topic))
    if ml_topic_rows == 0:
        return pd.DataFrame(
            columns=[
                "topic_id", "top_words", "total_reviews", "topic_share_pct",
                "avg_rating", "ml_predicted_rows", "ml_topic_rows",
                "total_silver_rows", "last_updated",
            ]
        )

    with_topic["topic_id_int"] = pd.to_numeric(with_topic["m3_dominant_topic_id"], errors="coerce").astype(int)
    records = []
    for topic_id, group in with_topic.groupby("topic_id_int"):
        total = int(len(group))
        descriptions = group["m3_topic_description"].dropna().astype(str)
        top_words = descriptions.iloc[0] if not descriptions.empty else ""
        avg_rating = round(float(group["rating"].mean()), 2) if group["rating"].notna().any() else 0.0
        records.append({
            "topic_id": int(topic_id),
            "top_words": top_words,
            "total_reviews": total,
            "topic_share_pct": round((total / ml_topic_rows) * 100, 2),
            "avg_rating": avg_rating,
            "ml_predicted_rows": ml_predicted_rows,
            "ml_topic_rows": ml_topic_rows,
            "total_silver_rows": total_silver_rows,
            "last_updated": now_iso,
        })

    return pd.DataFrame(records).sort_values("total_reviews", ascending=False).reset_index(drop=True)


def compute_ml_sentiment_per_topic(
    silver_df: pd.DataFrame, timestamp_iso: str | None = None
) -> pd.DataFrame:
    """Compute ML sentiment breakdown per LDA topic."""
    predicted, ml_predicted_rows, total_silver_rows = _prepare_ml_frame(silver_df)
    now_iso = timestamp_iso or datetime.now(timezone.utc).isoformat()

    with_topic = predicted[predicted["m3_dominant_topic_id"].notna()].copy()
    ml_topic_rows = int(len(with_topic))
    if ml_topic_rows == 0:
        return pd.DataFrame(
            columns=[
                "topic_id", "top_words", "total_reviews", "avg_rating",
                "positive_count", "negative_count", "neutral_count",
                "dominant_sentiment", "avg_confidence", "ml_predicted_rows",
                "ml_topic_rows", "total_silver_rows", "last_updated",
            ]
        )

    with_topic["topic_id_int"] = pd.to_numeric(with_topic["m3_dominant_topic_id"], errors="coerce").astype(int)
    records = []
    for topic_id, group in with_topic.groupby("topic_id_int"):
        total = int(len(group))
        pos = int((group["ml_sentiment_fr"] == "positif").sum())
        neg = int((group["ml_sentiment_fr"] == "négatif").sum())
        neu = int((group["ml_sentiment_fr"] == "neutre").sum())
        dominant = _dominant_sentiment(pos, neg, neu)
        descriptions = group["m3_topic_description"].dropna().astype(str)
        top_words = descriptions.iloc[0] if not descriptions.empty else ""
        avg_rating = round(float(group["rating"].mean()), 2) if group["rating"].notna().any() else 0.0
        avg_conf = (
            round(float(group["m3_sentiment_confidence"].mean()), 4)
            if group["m3_sentiment_confidence"].notna().any()
            else 0.0
        )
        records.append({
            "topic_id": int(topic_id),
            "top_words": top_words,
            "total_reviews": total,
            "avg_rating": avg_rating,
            "positive_count": pos,
            "negative_count": neg,
            "neutral_count": neu,
            "dominant_sentiment": dominant,
            "avg_confidence": avg_conf,
            "ml_predicted_rows": ml_predicted_rows,
            "ml_topic_rows": ml_topic_rows,
            "total_silver_rows": total_silver_rows,
            "last_updated": now_iso,
        })

    return pd.DataFrame(records).sort_values("total_reviews", ascending=False).reset_index(drop=True)


def compute_ml_sentiment_per_product(
    silver_df: pd.DataFrame, timestamp_iso: str | None = None
) -> pd.DataFrame:
    """Compute ML sentiment and satisfaction metrics per product."""
    predicted, ml_predicted_rows, total_silver_rows = _prepare_ml_frame(silver_df)
    now_iso = timestamp_iso or datetime.now(timezone.utc).isoformat()

    records = []
    for product_id, group in predicted.groupby("product_id"):
        total = int(len(group))
        pos = int((group["ml_sentiment_fr"] == "positif").sum())
        neg = int((group["ml_sentiment_fr"] == "négatif").sum())
        neu = int((group["ml_sentiment_fr"] == "neutre").sum())
        avg_rating = round(float(group["rating"].mean()), 2) if group["rating"].notna().any() else 0.0
        avg_conf = (
            round(float(group["m3_sentiment_confidence"].mean()), 4)
            if group["m3_sentiment_confidence"].notna().any()
            else 0.0
        )
        records.append({
            "product_id": str(product_id),
            "total_reviews": total,
            "avg_rating": avg_rating,
            "positive_count": pos,
            "negative_count": neg,
            "neutral_count": neu,
            "satisfaction_rate_pct": round((pos / total) * 100, 2) if total > 0 else 0.0,
            "avg_confidence": avg_conf,
            "ml_predicted_rows": ml_predicted_rows,
            "total_silver_rows": total_silver_rows,
            "last_updated": now_iso,
        })

    return pd.DataFrame(records).sort_values("total_reviews", ascending=False).reset_index(drop=True)


def compute_ml_temporal_sentiment(
    silver_df: pd.DataFrame, timestamp_iso: str | None = None
) -> pd.DataFrame:
    """Compute monthly (YYYY-MM) sentiment evolution from ML predictions."""
    predicted, ml_predicted_rows, total_silver_rows = _prepare_ml_frame(silver_df)
    now_iso = timestamp_iso or datetime.now(timezone.utc).isoformat()

    df = predicted.copy()
    if pd.api.types.is_numeric_dtype(df["timestamp"]):
        max_val = df["timestamp"].dropna().max()
        unit = "ms" if pd.notna(max_val) and max_val > 1e11 else "s"
        df["date"] = pd.to_datetime(df["timestamp"], unit=unit, errors="coerce", utc=True)
    else:
        df["date"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)

    df["period"] = df["date"].dt.strftime("%Y-%m").fillna("unknown")

    records = []
    for period, group in df.groupby("period"):
        total = int(len(group))
        pos = int((group["ml_sentiment_fr"] == "positif").sum())
        neg = int((group["ml_sentiment_fr"] == "négatif").sum())
        neu = int((group["ml_sentiment_fr"] == "neutre").sum())
        avg_rating = round(float(group["rating"].mean()), 2) if group["rating"].notna().any() else 0.0
        avg_conf = (
            round(float(group["m3_sentiment_confidence"].mean()), 4)
            if group["m3_sentiment_confidence"].notna().any()
            else 0.0
        )
        records.append({
            "period": str(period),
            "total_reviews": total,
            "avg_rating": avg_rating,
            "positive_count": pos,
            "negative_count": neg,
            "neutral_count": neu,
            "avg_confidence": avg_conf,
            "ml_predicted_rows": ml_predicted_rows,
            "total_silver_rows": total_silver_rows,
            "last_updated": now_iso,
        })

    return pd.DataFrame(records).sort_values("period").reset_index(drop=True)


def _dominant_sentiment(pos: int, neg: int, neu: int) -> str:
    if neg >= pos and neg >= neu:
        return "négatif"
    if neu >= pos and neu >= neg:
        return "neutre"
    return "positif"


def compute_all_ml_gold_tables(silver_df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Compute all 5 ML Gold metric tables with a shared run timestamp."""
    now_iso = datetime.now(timezone.utc).isoformat()
    return {
        "sentiment_distribution.parquet": compute_ml_sentiment_distribution(silver_df, now_iso),
        "topic_frequency.parquet": compute_ml_topic_frequency(silver_df, now_iso),
        "sentiment_per_topic.parquet": compute_ml_sentiment_per_topic(silver_df, now_iso),
        "sentiment_per_product.parquet": compute_ml_sentiment_per_product(silver_df, now_iso),
        "temporal_sentiment.parquet": compute_ml_temporal_sentiment(silver_df, now_iso),
    }


def load_merged_silver_dataframe(client=None) -> pd.DataFrame:
    """Read merged Silver from snapshot if it has M3 columns, else from Hudi Silver."""
    minio_client = client or get_minio_client(timeout_seconds=5)
    snapshot_obj = f"{ZONE_SILVER_PREFIX}reviews_silver.parquet"

    try:
        response = minio_client.get_object(BUCKET_NAME, snapshot_obj)
        try:
            buffer = io.BytesIO(response.read())
            snapshot_df = pq.read_table(buffer).to_pandas()
        finally:
            response.close()
            response.release_conn()

        if set(M3_ENRICHMENT_COLUMNS).issubset(snapshot_df.columns):
            print(f"[+] Lecture Silver enrichi depuis le snapshot Parquet ({len(snapshot_df)} lignes).")
            return snapshot_df
        print("[*] Le snapshot Silver ne contient pas les colonnes m3_*; lecture depuis Hudi Silver...")
    except Exception as exc:
        print(f"[*] Lecture directe du snapshot Silver indisponible ({exc}); lecture depuis Hudi Silver...")

    from storage.hudi_spark_config import get_spark_hudi_session

    spark = get_spark_hudi_session("ML-Gold-Metrics")
    if spark is None:
        raise RuntimeError("Impossible d'initialiser Spark/Hudi pour lire la table Silver")
    try:
        hudi_path = f"s3a://{BUCKET_NAME}/{ZONE_SILVER_PREFIX}"
        hudi_df = spark.read.format("hudi").load(hudi_path)
        if not set(M3_ENRICHMENT_COLUMNS).issubset(hudi_df.columns):
            raise RuntimeError(
                "La table Hudi Silver ne contient pas encore les colonnes m3_* (exécutez m3_hudi_adapter.py --apply)."
            )
        pdf = hudi_df.toPandas()
        print(f"[+] Lecture Silver enrichi depuis Hudi ({len(pdf)} lignes).")
        return pdf
    finally:
        spark.stop()


def save_ml_gold_tables(client, tables: dict[str, pd.DataFrame]) -> list[str]:
    """Write all computed ML Gold tables as Snappy Parquet to MinIO."""
    written = []
    for filename, df in tables.items():
        if df is None or df.empty:
            raise ValueError(f"Table ML Gold '{filename}' est vide; écriture annulée")
        table = pa.Table.from_pandas(df, preserve_index=False)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)
        object_name = f"{ML_GOLD_PREFIX}{filename}"
        client.put_object(
            bucket_name=BUCKET_NAME,
            object_name=object_name,
            data=buf,
            length=buf.getbuffer().nbytes,
            content_type="application/octet-stream",
        )
        print(f"[+] Table ML Gold enregistrée : {object_name} ({len(df)} lignes)")
        written.append(object_name)
    return written


def process_ml_silver_to_gold() -> list[str]:
    """End-to-end ML Gold metrics computation and MinIO persistence."""
    client = get_minio_client(timeout_seconds=5)
    silver_df = load_merged_silver_dataframe(client)
    tables = compute_all_ml_gold_tables(silver_df)
    return save_ml_gold_tables(client, tables)


if __name__ == "__main__":
    process_ml_silver_to_gold()

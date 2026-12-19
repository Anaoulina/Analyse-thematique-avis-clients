"""
Gestionnaire de la couche Gold (Apache Hudi & MinIO).
Responsable : Membre 2 (Data Lake & Stockage Lakehouse)

Fonctionnalités :
1. Lecture des avis dédoublonnés et enrichis depuis la zone Silver.
2. Calcul des agrégations métier requises par le cahier des charges :
   - Table 1 : Métriques par produit (volume, note moyenne, taux de satisfaction, répartition sentiments).
   - Table 2 : Analyse thématique (fréquence des thèmes, sentiment par thème, notes).
   - Table 3 : Tendances temporelles (évolution mensuelle du volume et des sentiments).
3. Upsert dans les tables Lakehouse Hudi Gold (et persistance MinIO pour le tableau de bord Streamlit).
"""

import io
import sys
from pathlib import Path
from datetime import datetime, timezone

# Résolution automatique du chemin src
SRC_DIR = Path(__file__).resolve().parent.parent.parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from storage.config import (
    get_minio_client,
    BUCKET_NAME,
    ZONE_SILVER_PREFIX,
    ZONE_GOLD_PRODUCTS,
    ZONE_GOLD_THEMES,
    ZONE_GOLD_TEMPORAL
)
from storage.hudi_spark_config import (
    get_spark_hudi_session,
    get_hudi_gold_product_options,
    get_hudi_gold_theme_options,
    get_hudi_gold_temporal_options
)


def compute_product_metrics(silver_df):
    """
    Calcule les métriques agrégées par produit.
    """
    if silver_df.empty:
        return pd.DataFrame()

    records = []
    df = silver_df.copy()
    df["sentiment"] = df["sentiment"].fillna("neutre")
    grouped = df.groupby("product_id")

    for product_id, group in grouped:
        total = len(group)
        pos = (group["sentiment"] == "positif").sum()
        neg = (group["sentiment"] == "négatif").sum()
        neu = (group["sentiment"] == "neutre").sum()
        avg_rating = round(float(group["rating"].mean()), 2)
        pos_ratio = round((pos / total) * 100, 2) if total > 0 else 0.0

        records.append({
            "product_id": str(product_id),
            "total_reviews": int(total),
            "avg_rating": float(avg_rating),
            "positive_count": int(pos),
            "negative_count": int(neg),
            "neutral_count": int(neu),
            "satisfaction_rate_pct": float(pos_ratio),
            "last_updated": datetime.now(timezone.utc).isoformat()
        })

    return pd.DataFrame(records)


def compute_theme_metrics(silver_df):
    """
    Calcule les métriques agrégées par thème.
    """
    if silver_df.empty:
        return pd.DataFrame()

    df = silver_df.copy()
    df["theme"] = df["theme"].fillna("autre")
    df["sentiment"] = df["sentiment"].fillna("neutre")
    total_all = len(df)
    records = []
    grouped = df.groupby("theme")

    for theme, group in grouped:
        total = len(group)
        pos = (group["sentiment"] == "positif").sum()
        neg = (group["sentiment"] == "négatif").sum()
        neu = (group["sentiment"] == "neutre").sum()
        avg_rating = round(float(group["rating"].mean()), 2)
        theme_share = round((total / total_all) * 100, 2) if total_all > 0 else 0.0

        dominant = "positif"
        if neg >= pos and neg >= neu:
            dominant = "négatif"
        elif neu >= pos and neu >= neg:
            dominant = "neutre"

        records.append({
            "theme": str(theme),
            "total_reviews": int(total),
            "theme_share_pct": float(theme_share),
            "avg_rating": float(avg_rating),
            "positive_count": int(pos),
            "negative_count": int(neg),
            "neutral_count": int(neu),
            "dominant_sentiment": dominant,
            "last_updated": datetime.now(timezone.utc).isoformat()
        })

    return pd.DataFrame(records)


def compute_temporal_metrics(silver_df):
    """
    Calcule l'évolution temporelle (par période YYYY-MM).
    """
    if silver_df.empty:
        return pd.DataFrame()

    df = silver_df.copy()
    df["sentiment"] = df["sentiment"].fillna("neutre")

    try:
        if pd.api.types.is_numeric_dtype(df["timestamp"]):
            max_val = df["timestamp"].max()
            if max_val > 1e11:
                df["date"] = pd.to_datetime(df["timestamp"], unit="ms", errors="coerce")
            else:
                df["date"] = pd.to_datetime(df["timestamp"], unit="s", errors="coerce")
        else:
            df["date"] = pd.to_datetime(df["timestamp"], errors="coerce")
    except Exception:
        df["date"] = pd.to_datetime(datetime.now(timezone.utc))

    df["period"] = df["date"].dt.strftime("%Y-%m").fillna("2023-01")

    records = []
    grouped = df.groupby("period")

    for period, group in grouped:
        total = len(group)
        pos = (group["sentiment"] == "positif").sum()
        neg = (group["sentiment"] == "négatif").sum()
        neu = (group["sentiment"] == "neutre").sum()
        avg_rating = round(float(group["rating"].mean()), 2)

        records.append({
            "period": str(period),
            "total_reviews": int(total),
            "avg_rating": float(avg_rating),
            "positive_count": int(pos),
            "negative_count": int(neg),
            "neutral_count": int(neu),
            "last_updated": datetime.now(timezone.utc).isoformat()
        })

    return pd.DataFrame(records)


def save_gold_table_to_minio(client, df, prefix, filename):
    """
    Sauvegarde une table Gold au format Parquet dans MinIO.
    """
    if df.empty:
        return

    table = pa.Table.from_pandas(df)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)

    object_name = f"{prefix}{filename}"
    client.put_object(
        bucket_name=BUCKET_NAME,
        object_name=object_name,
        data=buf,
        length=buf.getbuffer().nbytes,
        content_type="application/octet-stream"
    )
    print(f"[+] Table Gold enregistrée : {object_name} ({len(df)} lignes)")


def process_silver_to_gold():
    """
    Exécute le pipeline d'agrégation de la zone Silver vers la zone Gold.
    """
    client = get_minio_client()
    silver_obj_name = f"{ZONE_SILVER_PREFIX}reviews_silver.parquet"

    print("==================================================")
    print("      TRAITEMENT ZONE SILVER -> ZONE GOLD (HUDI)  ")
    print("==================================================")

    try:
        response = client.get_object(BUCKET_NAME, silver_obj_name)
        buffer = io.BytesIO(response.read())
        table = pq.read_table(buffer)
        silver_df = table.to_pandas()
        response.close()
        response.release_conn()
    except Exception as err:
        print(f"[!] Impossible de lire la couche Silver : {err}")
        print("[*] Veuillez exécuter le script Silver avant le script Gold.")
        return False

    # 1. Calcul des 3 tables Gold
    df_products = compute_product_metrics(silver_df)
    df_themes = compute_theme_metrics(silver_df)
    df_temporal = compute_temporal_metrics(silver_df)

    # 2. Sauvegarde dans MinIO (pour Streamlit et Airflow)
    save_gold_table_to_minio(client, df_products, ZONE_GOLD_PRODUCTS, "product_metrics.parquet")
    save_gold_table_to_minio(client, df_themes, ZONE_GOLD_THEMES, "theme_metrics.parquet")
    save_gold_table_to_minio(client, df_temporal, ZONE_GOLD_TEMPORAL, "temporal_metrics.parquet")

    # 3. Upsert dans Apache Hudi (si Spark actif)
    spark = get_spark_hudi_session("Hudi-Gold-Writer")
    if spark:
        try:
            print("[*] Exécution des Upserts Hudi Gold avec Apache Spark...")
            if not df_products.empty:
                spark_df_prod = spark.createDataFrame(df_products)
                spark_df_prod.write.format("hudi").options(**get_hudi_gold_product_options()).mode("append").save(
                    f"s3a://{BUCKET_NAME}/{ZONE_GOLD_PRODUCTS}"
                )
            if not df_themes.empty:
                spark_df_theme = spark.createDataFrame(df_themes)
                spark_df_theme.write.format("hudi").options(**get_hudi_gold_theme_options()).mode("append").save(
                    f"s3a://{BUCKET_NAME}/{ZONE_GOLD_THEMES}"
                )
            print("[+] Tables Hudi Gold créées et mises à jour avec succès.")
        except Exception as spark_err:
            print(f"[!] Upsert Spark Hudi non abouti ({spark_err}).")

    print("==================================================")
    print("Zone Gold mise à jour avec succès !")
    print("==================================================")
    return True


if __name__ == "__main__":
    process_silver_to_gold()

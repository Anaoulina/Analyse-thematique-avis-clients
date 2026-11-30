"""
Module de lecture et interrogation des tables Gold (MinIO / Hudi).
Responsable : Membre 2 (Data Lake & Stockage Lakehouse)
Fournit également l'accès aux données pour le tableau de bord Streamlit (Membre 4).
"""

import io
import sys
from pathlib import Path

# Résolution automatique du chemin src
SRC_DIR = Path(__file__).resolve().parent.parent.parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pandas as pd
import pyarrow.parquet as pq
from storage.config import (
    get_minio_client,
    BUCKET_NAME,
    ZONE_GOLD_PRODUCTS,
    ZONE_GOLD_THEMES,
    ZONE_GOLD_TEMPORAL
)


def load_gold_table(object_path):
    """
    Télécharge et charge un fichier Parquet Gold depuis MinIO en DataFrame Pandas.
    """
    client = get_minio_client()
    try:
        if not client.bucket_exists(BUCKET_NAME):
            return pd.DataFrame()

        response = client.get_object(BUCKET_NAME, object_path)
        buffer = io.BytesIO(response.read())
        table = pq.read_table(buffer)
        df = table.to_pandas()
        response.close()
        response.release_conn()
        return df
    except Exception:
        return pd.DataFrame()


def get_product_metrics():
    """Retourne la table Gold des métriques par produit."""
    return load_gold_table(f"{ZONE_GOLD_PRODUCTS}product_metrics.parquet")


def get_theme_metrics():
    """Retourne la table Gold des métriques par thème."""
    return load_gold_table(f"{ZONE_GOLD_THEMES}theme_metrics.parquet")


def get_temporal_metrics():
    """Retourne la table Gold des évolutions temporelles."""
    return load_gold_table(f"{ZONE_GOLD_TEMPORAL}temporal_metrics.parquet")


def display_gold_summary():
    """Affiche un résumé clair des tables Gold dans le terminal."""
    print("==================================================")
    print("              RÉSUMÉ DE LA ZONE GOLD              ")
    print("==================================================")

    df_p = get_product_metrics()
    print(f"\n--- Métriques Produits ({len(df_p)} produits) ---")
    if not df_p.empty:
        print(df_p.head(5).to_string(index=False))
    else:
        print("[*] Aucune donnée produit disponible pour l'instant.")

    df_t = get_theme_metrics()
    print(f"\n--- Métriques Thématiques ({len(df_t)} thèmes) ---")
    if not df_t.empty:
        print(df_t.to_string(index=False))
    else:
        print("[*] Aucune donnée thématique disponible pour l'instant.")

    df_time = get_temporal_metrics()
    print(f"\n--- Métriques Temporelles ({len(df_time)} périodes) ---")
    if not df_time.empty:
        print(df_time.to_string(index=False))
    else:
        print("[*] Aucune donnée temporelle disponible pour l'instant.")


if __name__ == "__main__":
    display_gold_summary()

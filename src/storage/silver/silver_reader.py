"""
Module de lecture et inspection de la couche Silver (MinIO / Hudi).
Responsable : Membre 2 (Data Lake & Stockage Lakehouse)
"""

import io
import pyarrow.parquet as pq
import pandas as pd
from storage.config import get_minio_client, BUCKET_NAME, ZONE_SILVER_PREFIX


def read_silver_reviews(limit=10):
    client = get_minio_client()
    silver_obj_name = f"{ZONE_SILVER_PREFIX}reviews_silver.parquet"

    try:
        response = client.get_object(BUCKET_NAME, silver_obj_name)
        buffer = io.BytesIO(response.read())
        table = pq.read_table(buffer)
        df = table.to_pandas()
        response.close()
        response.release_conn()

        print("==================================================")
        print("          ZONE SILVER - APERÇU DES DONNÉES        ")
        print("==================================================")
        print(f"Total avis en Silver : {len(df)}")
        print("\nColonnes disponibles :")
        for col in df.columns:
            print(f" - {col} ({df[col].dtype})")

        print(f"\nExemple des {min(limit, len(df))} premiers avis :")
        display_cols = ["review_id", "product_id", "rating", "sentiment", "theme", "review_text"]
        existing_cols = [c for c in display_cols if c in df.columns]
        print(df[existing_cols].head(limit).to_string(index=False))

        return df

    except Exception as error:
        print(f"[!] Erreur de lecture de la couche Silver : {error}")
        return None


if __name__ == "__main__":
    read_silver_reviews()

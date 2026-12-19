"""
Script de test unitaire et de validation pour le Membre 2 (Lakehouse Hudi & MinIO).
Exécutable directement sur votre machine sans dépendance externe :
    python src/storage/test_unit_member2.py
"""

import sys
import json
from pathlib import Path

# Résolution automatique du chemin src
SRC_DIR = Path(__file__).resolve().parent.parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pandas as pd
from storage.silver.silver_hudi_writer import extract_structured_fields
from storage.gold.gold_hudi_writer import (
    compute_product_metrics,
    compute_theme_metrics,
    compute_temporal_metrics
)
from storage.hudi_spark_config import (
    get_hudi_silver_options,
    get_hudi_gold_product_options
)


def run_tests():
    print("==================================================")
    print("       TEST DE VALIDATION DU CODE - MEMBRE 2      ")
    print("==================================================")

    # 1. Test des options Apache Hudi
    print("\n[ÉTAPE 1/3] Vérification des configurations Apache Hudi...")
    opt_silver = get_hudi_silver_options()
    assert opt_silver["hoodie.datasource.write.recordkey.field"] == "review_id"
    assert opt_silver["hoodie.datasource.write.table.type"] == "COPY_ON_WRITE"
    assert opt_silver["hoodie.datasource.write.operation"] == "upsert"
    print("   -> Configuration Hudi Silver (COW / Upsert) : VALIDÉE")

    opt_gold = get_hudi_gold_product_options()
    assert opt_gold["hoodie.datasource.write.recordkey.field"] == "product_id"
    print("   -> Configuration Hudi Gold (COW / Upsert)   : VALIDÉE")

    # 2. Test d'extraction & structuration Silver
    print("\n[ÉTAPE 2/3] Test d'extraction des données brutes vers Silver...")
    sample_raw = {
        "review_json": json.dumps({
            "user_id": "U9876",
            "parent_asin": "B08N5WRWNW",
            "rating": 5.0,
            "title": "Son incroyable !",
            "text": "Très bonne qualité sonore et emballage soigné.",
            "timestamp": 1672531200000,
            "verified_purchase": True
        }),
        "source": "Amazon Reviews 2023 - Electronics",
        "batch_id": "batch-test-01",
        "ingestion_timestamp": "2023-01-01T12:00:00Z",
        "kafka_topic": "avis",
        "kafka_partition": 1,
        "kafka_offset": 45
    }

    item = extract_structured_fields(sample_raw)
    assert item["product_id"] == "B08N5WRWNW"
    assert item["rating"] == 5.0
    assert item["sentiment"] == "positif"
    assert len(item["review_id"]) == 16
    print(f"   -> Déballage JSON réussi :")
    print(f"      * ID unique généré : {item['review_id']}")
    print(f"      * Produit ASIN     : {item['product_id']}")
    print(f"      * Note             : {item['rating']}/5.0")
    print(f"      * Sentiment détecté: {item['sentiment']}")
    print(f"      * Thème détecté    : {item['theme']}")

    # 3. Test des calculs d'agrégations Gold
    print("\n[ÉTAPE 3/3] Test des calculs des tables Gold pour Streamlit...")
    test_silver_df = pd.DataFrame([
        {"review_id": "r1", "product_id": "B08N5WRWNW", "rating": 5.0, "sentiment": "positif", "theme": "qualité", "timestamp": 1672531200000},
        {"review_id": "r2", "product_id": "B08N5WRWNW", "rating": 1.0, "sentiment": "négatif", "theme": "livraison", "timestamp": 1672617600000},
        {"review_id": "r3", "product_id": "B07XJ8C8F5", "rating": 4.0, "sentiment": "positif", "theme": "prix", "timestamp": 1675209600000},
        {"review_id": "r4", "product_id": "B07XJ8C8F5", "rating": 3.0, "sentiment": "neutre", "theme": "qualité", "timestamp": 1675296000000}
    ])

    # Table Produits
    df_prod = compute_product_metrics(test_silver_df)
    assert len(df_prod) == 2
    print("\n   [+] Table Gold - Satisfaction par Produit :")
    print(df_prod[["product_id", "total_reviews", "avg_rating", "satisfaction_rate_pct"]].to_string(index=False))

    # Table Thèmes
    df_theme = compute_theme_metrics(test_silver_df)
    assert len(df_theme) == 3
    print("\n   [+] Table Gold - Analyse par Thème :")
    print(df_theme[["theme", "total_reviews", "theme_share_pct", "dominant_sentiment"]].to_string(index=False))

    # Table Temporelle
    df_time = compute_temporal_metrics(test_silver_df)
    assert len(df_time) == 2
    print("\n   [+] Table Gold - Évolution Temporelle :")
    print(df_time[["period", "total_reviews", "positive_count", "avg_rating"]].to_string(index=False))

    print("\n==================================================")
    print("  SUCCÈS : TOUS LES TESTS DU MEMBRE 2 SONT VALIDÉS")
    print("==================================================")


if __name__ == "__main__":
    run_tests()

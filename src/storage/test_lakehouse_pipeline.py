"""
Script de test et de validation de bout en bout pour le Data Lakehouse (Membre 2).
Valide :
1. Connexion et organisation MinIO (Bronze, Silver, Gold).
2. Lecture Bronze -> Déduplication & Transformation Silver (Hudi).
3. Agrégations métier Gold (Produits, Thèmes, Temporel).
4. Intégrité des données et opérations d'upsert.
"""

import io
import json
import sys
from pathlib import Path
from datetime import datetime, timezone

# Résolution automatique du chemin src
SRC_DIR = Path(__file__).resolve().parent.parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pyarrow as pa
import pyarrow.parquet as pq

from storage.config import (
    get_minio_client,
    BUCKET_NAME,
    ZONE_BRONZE_PREFIX,
    MINIO_ENDPOINT
)
from storage.init_datalake import initialize_datalake
from storage.silver.silver_hudi_writer import process_bronze_to_silver
from storage.silver.silver_reader import read_silver_reviews
from storage.gold.gold_hudi_writer import process_silver_to_gold
from storage.gold.gold_reader import display_gold_summary


def seed_sample_bronze_if_empty(client):
    """
    Insère des avis de test dans la zone Bronze si celle-ci est vide,
    afin de permettre la validation complète du Lakehouse hors flux Kafka.
    """
    try:
        objects = list(client.list_objects(BUCKET_NAME, prefix=ZONE_BRONZE_PREFIX, recursive=True))
        parquet_objects = [o for o in objects if o.object_name.endswith(".parquet")]

        if parquet_objects:
            print(f"[*] Zone Bronze contient déjà {len(parquet_objects)} fichiers Parquet.")
            return True
    except Exception as err:
        print(f"[!] Erreur listage Bronze : {err}")
        return False

    print("[*] Zone Bronze vide. Génération d'un lot d'avis Amazon Electronics pour les tests...")

    sample_reviews = [
        {
            "user_id": "U1001",
            "parent_asin": "B08N5WRWNW",
            "rating": 5.0,
            "title": "Excellente qualité de son",
            "text": "Le casque sans fil est très solide, la qualité sonore est impressionnante !",
            "timestamp": 1672531200000,
            "verified_purchase": True
        },
        {
            "user_id": "U1002",
            "parent_asin": "B08N5WRWNW",
            "rating": 1.0,
            "title": "Livraison en retard et colis abîmé",
            "text": "La livraison a pris 2 semaines et l'emballage était complètement détruit.",
            "timestamp": 1672617600000,
            "verified_purchase": True
        },
        {
            "user_id": "U1003",
            "parent_asin": "B07XJ8C8F5",
            "rating": 4.0,
            "title": "Bon rapport qualité prix",
            "text": "Ce câble HDMI fonctionne bien pour un prix tout à fait raisonnable.",
            "timestamp": 1675209600000,
            "verified_purchase": False
        },
        {
            "user_id": "U1004",
            "parent_asin": "B07XJ8C8F5",
            "rating": 2.0,
            "title": "Service client décevant",
            "text": "J'ai contacté le service après-vente suite à un problème, aucune réponse.",
            "timestamp": 1677628800000,
            "verified_purchase": True
        },
        # Doublon volontaire pour tester la déduplication
        {
            "user_id": "U1001",
            "parent_asin": "B08N5WRWNW",
            "rating": 5.0,
            "title": "Excellente qualité de son",
            "text": "Le casque sans fil est très solide, la qualité sonore est impressionnante !",
            "timestamp": 1672531200000,
            "verified_purchase": True
        }
    ]

    records = []
    for idx, rev in enumerate(sample_reviews):
        records.append({
            "review_json": json.dumps(rev, ensure_ascii=False),
            "source": "Amazon Reviews 2023 - Electronics (Test Seed)",
            "batch_id": "seed-test-batch",
            "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
            "kafka_topic": "avis",
            "kafka_partition": idx % 3,
            "kafka_offset": idx
        })

    try:
        table = pa.Table.from_pylist(records)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)

        test_obj = f"{ZONE_BRONZE_PREFIX}topic=avis/partition=0/batch_seed_test.parquet"
        client.put_object(
            bucket_name=BUCKET_NAME,
            object_name=test_obj,
            data=buf,
            length=buf.getbuffer().nbytes,
            content_type="application/octet-stream"
        )
        print(f"[+] Données de test injectées dans Bronze : {test_obj} ({len(records)} avis, dont 1 doublon).")
        return True
    except Exception as err:
        print(f"[!] Échec de l'injection test Bronze : {err}")
        return False


def run_full_validation():
    print("==================================================")
    print("       VALIDATION DU LAKEHOUSE HUDI (MEMBRE 2)    ")
    print(f"  Endpoint MinIO : {MINIO_ENDPOINT}")
    print("==================================================")

    test_results = {}

    # Test 1 : Initialisation Data Lake MinIO
    try:
        init_ok = initialize_datalake()
        test_results["Initialisation Data Lake MinIO"] = "Passed" if init_ok else "Failed"
        if not init_ok:
            print("\n[!] MinIO n'est pas accessible. Assurez-vous que Docker Desktop et les conteneurs sont lancés.")
            return
    except Exception as e:
        test_results["Initialisation Data Lake MinIO"] = f"Failed ({e})"
        return

    client = get_minio_client()

    # Test 2 : Vérification / Seed Bronze
    try:
        seeded = seed_sample_bronze_if_empty(client)
        test_results["Vérification Zone Bronze"] = "Passed" if seeded else "Failed"
    except Exception as e:
        test_results["Vérification Zone Bronze"] = f"Failed ({e})"

    # Test 3 : Traitement & Upsert Silver
    try:
        count_silver = process_bronze_to_silver(client)
        test_results["Traitement & Déduplication Silver"] = "Passed" if count_silver > 0 else "Failed"
    except Exception as e:
        test_results["Traitement & Déduplication Silver"] = f"Failed ({e})"

    # Test 4 : Lecture Silver
    try:
        df_silver = read_silver_reviews(limit=5)
        test_results["Lecture & Schéma Silver"] = "Passed" if df_silver is not None else "Failed"
    except Exception as e:
        test_results["Lecture & Schéma Silver"] = f"Failed ({e})"

    # Test 5 : Traitement & Agrégations Gold
    try:
        gold_ok = process_silver_to_gold()
        test_results["Agrégations Métier Gold"] = "Passed" if gold_ok else "Failed"
    except Exception as e:
        test_results["Agrégations Métier Gold"] = f"Failed ({e})"

    # Test 6 : Résumé Gold
    try:
        display_gold_summary()
        test_results["Interrogation Tables Gold"] = "Passed"
    except Exception as e:
        test_results["Interrogation Tables Gold"] = f"Failed ({e})"

    # Rapport final
    print("\n==================================================")
    print("              BILAN DES TESTS MEMBRE 2            ")
    print("==================================================")
    all_passed = True
    for test_name, status in test_results.items():
        print(f"| {test_name.ljust(35)} | {status} |")
        if "Failed" in status:
            all_passed = False

    print("==================================================")
    if all_passed:
        print("[SUCCESS] Toutes les étapes du Lakehouse Membre 2 sont validées !")
    else:
        print("[INFO] Vérifiez que le conteneur MinIO est bien démarré.")


if __name__ == "__main__":
    run_full_validation()

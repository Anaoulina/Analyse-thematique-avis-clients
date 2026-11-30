"""
Gestionnaire de la couche Silver (Apache Hudi & MinIO).
Responsable : Membre 2 (Data Lake & Stockage Lakehouse)

Fonctionnalités :
1. Extraction et déballage des données brutes JSON depuis la zone Bronze (Parquet).
2. Nettoyage, structuration et standardisation des champs selon le cahier des charges.
3. Déduplication par identifiant d'avis (review_id ou coordonnées Kafka).
4. Écriture / Upsert dans la table Lakehouse Hudi Silver sur MinIO.
"""

import io
import json
import hashlib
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
    ZONE_BRONZE_PREFIX,
    ZONE_SILVER_PREFIX
)
from storage.hudi_spark_config import (
    get_hudi_silver_options,
    get_spark_hudi_session
)


def extract_structured_fields(raw_record):
    """
    Extrait et normalise les attributs d'un enregistrement Bronze.
    """
    review_raw = raw_record.get("review_json", "{}")
    if isinstance(review_raw, str):
        try:
            review_dict = json.loads(review_raw)
        except Exception:
            review_dict = {}
    elif isinstance(review_raw, dict):
        review_dict = review_raw
    else:
        review_dict = {}

    # Extraction des champs standards Amazon Reviews
    user_id = str(review_dict.get("user_id", "anonymous"))
    product_id = str(review_dict.get("parent_asin") or review_dict.get("asin") or "unknown_product")
    try:
        rating = float(review_dict.get("rating", 3.0))
    except (ValueError, TypeError):
        rating = 3.0

    review_title = str(review_dict.get("title", "")).strip()
    review_text = str(review_dict.get("text", "")).strip()
    raw_timestamp = review_dict.get("timestamp", int(datetime.now(timezone.utc).timestamp() * 1000))
    try:
        helpful_vote = int(review_dict.get("helpful_vote", 0))
    except (ValueError, TypeError):
        helpful_vote = 0

    verified_purchase = bool(review_dict.get("verified_purchase", False))

    # Génération d'un identifiant unique déterministe si non fourni
    kafka_topic = str(raw_record.get("kafka_topic", "avis"))
    try:
        kafka_partition = int(raw_record.get("kafka_partition", 0))
    except (ValueError, TypeError):
        kafka_partition = 0

    try:
        kafka_offset = int(raw_record.get("kafka_offset", 0))
    except (ValueError, TypeError):
        kafka_offset = 0

    review_id = review_dict.get("review_id")
    if not review_id:
        signature = f"{kafka_topic}_{kafka_partition}_{kafka_offset}_{user_id}_{product_id}_{raw_timestamp}"
        review_id = hashlib.sha256(signature.encode("utf-8")).hexdigest()[:16]

    # Baseline sentiment & thème (coordination avec Membre 3)
    sentiment = raw_record.get("sentiment")
    if not sentiment:
        if rating >= 4.0:
            sentiment = "positif"
        elif rating <= 2.0:
            sentiment = "négatif"
        else:
            sentiment = "neutre"

    theme = raw_record.get("theme")
    if not theme:
        text_lower = (review_title + " " + review_text).lower()
        if any(w in text_lower for w in ["livraison", "delivery", "shipping", "reçu", "delay", "colis"]):
            theme = "livraison"
        elif any(w in text_lower for w in ["prix", "price", "cher", "expensive", "cost", "cheap"]):
            theme = "prix"
        elif any(w in text_lower for w in ["qualité", "quality", "solide", "durable", "broken", "panne"]):
            theme = "qualité"
        elif any(w in text_lower for w in ["service", "support", "sav", "client", "contact"]):
            theme = "service client"
        elif any(w in text_lower for w in ["emballage", "package", "box", "carton", "protection"]):
            theme = "emballage"
        else:
            theme = "autre"

    return {
        "review_id": str(review_id),
        "product_id": str(product_id),
        "user_id": str(user_id),
        "rating": rating,
        "review_title": review_title,
        "review_text": review_text,
        "sentiment": str(sentiment),
        "theme": str(theme),
        "timestamp": int(raw_timestamp),
        "helpful_vote": helpful_vote,
        "verified_purchase": verified_purchase,
        "kafka_topic": kafka_topic,
        "kafka_partition": kafka_partition,
        "kafka_offset": kafka_offset,
        "batch_id": str(raw_record.get("batch_id", "")),
        "ingestion_timestamp": str(raw_record.get("ingestion_timestamp", "")),
        "processed_timestamp": datetime.now(timezone.utc).isoformat()
    }


def read_bronze_records(client=None, limit=None):
    """
    Lit tous les fichiers Parquet de la zone Bronze dans MinIO.
    """
    if client is None:
        client = get_minio_client()

    try:
        if not client.bucket_exists(BUCKET_NAME):
            print(f"[*] Le bucket '{BUCKET_NAME}' n'existe pas encore dans MinIO.")
            return []
    except Exception as err:
        print(f"[!] Erreur de connexion à MinIO : {err}")
        return []

    records = []
    try:
        objects = client.list_objects(BUCKET_NAME, prefix=ZONE_BRONZE_PREFIX, recursive=True)
        parquet_objects = [obj.object_name for obj in objects if obj.object_name.endswith(".parquet")]
        print(f"[*] Objets Parquet trouvés dans Bronze : {len(parquet_objects)}")

        for obj_name in parquet_objects:
            try:
                response = client.get_object(BUCKET_NAME, obj_name)
                buffer = io.BytesIO(response.read())
                table = pq.read_table(buffer)
                batch_records = table.to_pylist()
                records.extend(batch_records)
                response.close()
                response.release_conn()

                if limit and len(records) >= limit:
                    records = records[:limit]
                    break
            except Exception as error:
                print(f"[!] Erreur lecture {obj_name} : {error}")

    except Exception as err:
        print(f"[!] Erreur lors de l'énumération des objets Bronze : {err}")

    print(f"[+] Total avis bruts récupérés depuis Bronze : {len(records)}")
    return records


def process_bronze_to_silver(client=None, limit=None):
    """
    Transforme les avis de Bronze et les enregistre dans la zone Silver (Hudi / MinIO).
    """
    if client is None:
        client = get_minio_client()

    raw_records = read_bronze_records(client, limit=limit)
    if not raw_records:
        print("[*] Aucun enregistrement trouvé dans la zone Bronze.")
        return 0

    # Transformation & Déduplication
    structured_records = {}
    for raw in raw_records:
        item = extract_structured_fields(raw)
        review_id = item["review_id"]
        # Déduplication : si doublon, on conserve l'enregistrement le plus récent (precombine)
        if review_id in structured_records:
            if item["timestamp"] >= structured_records[review_id]["timestamp"]:
                structured_records[review_id] = item
        else:
            structured_records[review_id] = item

    cleaned_list = list(structured_records.values())
    print(f"[+] Avis après déduplication : {len(cleaned_list)}")

    # Tentative d'écriture via Spark Hudi
    spark = get_spark_hudi_session("Hudi-Silver-Writer")
    if spark:
        try:
            print("[*] Exécution de l'Upsert Hudi Silver avec Apache Spark...")
            df = spark.createDataFrame(cleaned_list)
            hudi_options = get_hudi_silver_options()
            hudi_path = f"s3a://{BUCKET_NAME}/{ZONE_SILVER_PREFIX}"

            (
                df.write.format("hudi")
                .options(**hudi_options)
                .mode("append")
                .save(hudi_path)
            )
            print(f"[+] Upsert Hudi Silver réussi sur : {hudi_path}")
        except Exception as spark_err:
            print(f"[!] Upsert Spark Hudi non abouti ({spark_err}).")

    # Écriture Parquet snapshot dans MinIO
    try:
        table = pa.Table.from_pylist(cleaned_list)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)

        silver_obj_name = f"{ZONE_SILVER_PREFIX}reviews_silver.parquet"
        client.put_object(
            bucket_name=BUCKET_NAME,
            object_name=silver_obj_name,
            data=buf,
            length=buf.getbuffer().nbytes,
            content_type="application/octet-stream"
        )
        print(f"[+] Snapshot Silver Parquet enregistré dans MinIO : {silver_obj_name}")
    except Exception as err:
        print(f"[!] Erreur lors de l'enregistrement du Parquet Silver : {err}")
        return 0

    return len(cleaned_list)


if __name__ == "__main__":
    process_bronze_to_silver()

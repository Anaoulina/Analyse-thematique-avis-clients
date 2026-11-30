
import os
import json
import uuid
import io
import hashlib

from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from minio import Minio
from minio.error import S3Error
from dotenv import load_dotenv


# ==========================================
# 1. CONFIGURATION
# ==========================================

load_dotenv()

IS_CONTAINER = os.path.exists("/.dockerenv") or os.getenv("IN_CONTAINER") == "true"
minio_env = os.getenv("MINIO_ENDPOINT", "minio:9000")
if not IS_CONTAINER and "minio:9000" in minio_env:
    MINIO_ENDPOINT = os.getenv("MINIO_LOCAL_ENDPOINT", "localhost:9000")
else:
    MINIO_ENDPOINT = minio_env

MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "avis")

BUCKET_NAME = "customer-reviews"


# ==========================================
# 2. CONNEXION A MINIO
# ==========================================

def create_minio_client():

    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )

    return client


# ==========================================
# 3. PREPARATION DES DONNEES BRONZE
# ==========================================
def prepare_records(messages):

    records = []

    for message in messages:

        review = message["review"]
        metadata = message["metadata"]
        kafka_metadata = message["kafka_metadata"]

        record = {
            # Avis original conservé en JSON
            "review_json": json.dumps(
                review,
                ensure_ascii=False
            ),

            # Métadonnées d'ingestion
            "source": metadata["source"],
            "batch_id": metadata["batch_id"],
            "ingestion_timestamp": metadata["ingestion_timestamp"],

            # Identifiants Kafka
            "kafka_topic": kafka_metadata["topic"],
            "kafka_partition": kafka_metadata["partition"],
            "kafka_offset": kafka_metadata["offset"]
        }

        records.append(record)

    return records
# ==========================================
# 4. CONVERSION EN PARQUET
# ==========================================

def convert_to_parquet(records):

    table = pa.Table.from_pylist(records)

    buffer = io.BytesIO()

    pq.write_table(
        table,
        buffer,
        compression="snappy"
    )

    buffer.seek(0)

    return buffer


# ==========================================
# 5. ECRITURE DANS MINIO
# ==========================================
def write_batch_to_bronze(messages):

    if not messages:
        print("Aucun message à enregistrer.")
        return None

    client = create_minio_client()

    if not client.bucket_exists(BUCKET_NAME):
        raise RuntimeError(
            f"Le bucket {BUCKET_NAME} n'existe pas."
        )

    # Regrouper les messages par partition Kafka
    partition_batches = {}

    for message in messages:

        kafka_metadata = message["kafka_metadata"]
        partition_id = kafka_metadata["partition"]

        partition_batches.setdefault(
            partition_id, []
        ).append(message)

    saved_objects = []

    for partition_id, partition_messages in partition_batches.items():

        # Trier les messages par offset
        partition_messages.sort(
            key=lambda msg: msg["kafka_metadata"]["offset"]
        )

        # Éliminer les éventuels offsets répétés dans le même lot
        unique_messages = {}

        for message in partition_messages:

            offset = message["kafka_metadata"]["offset"]

            unique_messages[offset] = message

        partition_messages = list(unique_messages.values())

        offsets = [
            msg["kafka_metadata"]["offset"]
            for msg in partition_messages
        ]

        # Créer une empreinte basée sur les offsets réellement reçus


        offset_signature = "_".join(
            str(offset) for offset in offsets
        )

        batch_hash = hashlib.sha256(
            offset_signature.encode("utf-8")
        ).hexdigest()[:16]

        # Préparer les données
        records = prepare_records(partition_messages)

        parquet_buffer = convert_to_parquet(records)

        file_size = parquet_buffer.getbuffer().nbytes

        object_name = (
            f"bronze/reviews/"
            f"topic={KAFKA_TOPIC}/"
            f"partition={partition_id}/"
            f"batch_{batch_hash}.parquet"
        )

        # Écriture dans MinIO
        client.put_object(
            bucket_name=BUCKET_NAME,
            object_name=object_name,
            data=parquet_buffer,
            length=file_size,
            content_type="application/octet-stream"
        )

        saved_objects.append(object_name)

        print(
            f"{len(records)} avis enregistrés : {object_name}"
        )

    return saved_objects
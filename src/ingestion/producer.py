
import os
import json
import uuid
import requests

import time
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import KafkaError


# ==========================================
# 1. CONFIGURATION
# ==========================================

IS_CONTAINER = os.path.exists("/.dockerenv") or os.getenv("IN_CONTAINER") == "true"
kafka_env = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
if not IS_CONTAINER and "kafka:9092" in kafka_env:
    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_LOCAL_BOOTSTRAP_SERVERS", "localhost:9092")
else:
    KAFKA_BOOTSTRAP_SERVERS = kafka_env

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "avis")

MAX_REVIEWS = int(os.getenv("MAX_REVIEWS", "100"))

SOURCE_URL = (
    "https://huggingface.co/datasets/"
    "McAuley-Lab/Amazon-Reviews-2023/"
    "resolve/main/raw/review_categories/Electronics.jsonl"
)


# ==========================================
# 2. CREATION DU PRODUCER KAFKA
# ==========================================

def create_kafka_producer():

    max_attempts = 5

    for attempt in range(1, max_attempts + 1):

        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                acks="all",
                retries=5,
                request_timeout_ms=30000
            )

            print("Connexion à Kafka réussie.")
            return producer

        except KafkaError as error:

            print(
                f"Échec de connexion à Kafka "
                f"(tentative {attempt}/{max_attempts}) : {error}"
            )

            if attempt == max_attempts:
                raise

            time.sleep(5)

# ==========================================
# 3. LECTURE DES AVIS DEPUIS HUGGING FACE
# ==========================================
def stream_reviews():

    max_attempts = 5

    for attempt in range(1, max_attempts + 1):

        response = None

        try:
            print(
                f"Connexion à Amazon Reviews 2023 "
                f"(tentative {attempt}/{max_attempts})..."
            )

            response = requests.get(
                SOURCE_URL,
                stream=True,
                timeout=(15, 120)
            )

            response.raise_for_status()

            print("Connexion à la source réussie.")

            for line in response.iter_lines(decode_unicode=True):

                if not line:
                    continue

                yield json.loads(line)

            return

        except requests.RequestException as error:

            print(f"Erreur réseau : {error}")

            if attempt == max_attempts:
                raise

            print("Nouvelle tentative dans 5 secondes...")
            time.sleep(5)

        finally:

            if response is not None:
                response.close()
# ==========================================
# 4. ENVOI DES AVIS VERS KAFKA
# ==========================================

def send_reviews():

    producer = create_kafka_producer()

    batch_id = str(uuid.uuid4())

    sent_count = 0

    try:

        for review in stream_reviews():

            # Métadonnées d'ingestion
            message = {
                "review": review,
                "metadata": {
                    "source": "Amazon Reviews 2023 - Electronics",
                    "batch_id": batch_id,
                    "ingestion_timestamp": datetime.now(
                        timezone.utc
                    ).isoformat()
                }
            }

            # Envoi vers Kafka
            producer.send(
                KAFKA_TOPIC,
                value=json.dumps(
                    message,
                    ensure_ascii=False
                ).encode("utf-8")
            )

            sent_count += 1

            if sent_count % 10 == 0:
                print(f"{sent_count} avis envoyés...")

            if sent_count >= MAX_REVIEWS:
                break

        producer.flush()

        print(f"\nIngestion terminée : {sent_count} avis envoyés.")

    except Exception as error:

        print("Erreur pendant l'ingestion :", error)

        raise

    finally:

        producer.close()


# ==========================================
# 5. POINT D'ENTREE
# ==========================================

if __name__ == "__main__":

    send_reviews()


import os
import json
import time
import sys
from pathlib import Path

# Résolution automatique du chemin src
SRC_DIR = Path(__file__).resolve().parent.parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from kafka.errors import KafkaError
from kafka import KafkaConsumer
from storage.bronze.bronze_writer import write_batch_to_bronze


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

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))

# Nombre de périodes d'attente avant de terminer
MAX_IDLE_POLLS = 3


# ==========================================
# 2. CREATION DU CONSUMER KAFKA
# ==========================================

def create_kafka_consumer():

    max_attempts = 5

    for attempt in range(1, max_attempts + 1):

        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id="bronze-consumer-v1",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                max_poll_records=BATCH_SIZE
            )

            print("Connexion à Kafka réussie.")
            print(f"Topic surveillé : {KAFKA_TOPIC}")

            return consumer

        except KafkaError as error:

            print(
                f"Échec de connexion à Kafka "
                f"(tentative {attempt}/{max_attempts}) : {error}"
            )

            if attempt == max_attempts:
                raise

            time.sleep(5)






def save_batch_with_retry(batch):

    max_attempts = 5

    for attempt in range(1, max_attempts + 1):

        try:
            write_batch_to_bronze(batch)
            return True

        except Exception as error:

            print(
                f"Erreur d'écriture dans MinIO "
                f"(tentative {attempt}/{max_attempts}) : {error}"
            )

            if attempt == max_attempts:
                raise

            print("Nouvelle tentative dans 5 secondes...")
            time.sleep(5)

# ==========================================
# 3. TRAITEMENT DES LOTS
# ==========================================

def consume_reviews():

    consumer = create_kafka_consumer()

    batch = []
    total_received = 0
    idle_polls = 0

    try:

        print("\nDébut de la consommation des avis...")

        while idle_polls < MAX_IDLE_POLLS:

            messages = consumer.poll(
                timeout_ms=3000,
                max_records=BATCH_SIZE
            )

            if not messages:
                idle_polls += 1
                print(
                    f"Aucun nouveau message. "
                    f"Attente {idle_polls}/{MAX_IDLE_POLLS}"
                )
                continue

            idle_polls = 0

            for partition, records in messages.items():

                for message in records:

                    review_message = json.loads(
                        message.value.decode("utf-8")
                    )

                    # Ajouter l'identifiant unique du message Kafka
                    review_message["kafka_metadata"] = {
                        "topic": message.topic,
                        "partition": message.partition,
                        "offset": message.offset
                    }

                    batch.append(review_message)
                    total_received += 1

            print(
                f"Messages reçus : {total_received}"
            )

            # Lorsque le lot atteint 100 avis
            if len(batch) >= BATCH_SIZE:

                save_batch_with_retry(batch)

                consumer.commit()

                batch.clear()

                print("Lot sauvegardé et offsets Kafka validés.")

        # Enregistrer le dernier lot s'il contient moins de 100 avis
        if batch:

            save_batch_with_retry(batch)

            consumer.commit()

            print(
                f"Dernier lot enregistré : {len(batch)} avis"
            )

        print(
            f"\nConsommation terminée : "
            f"{total_received} avis reçus."
        )

    finally:

        consumer.close()


# ==========================================
# 4. POINT D'ENTREE
# ==========================================

if __name__ == "__main__":

    consume_reviews()


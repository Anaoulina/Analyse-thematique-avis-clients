"""
Script d'initialisation et d'organisation du Data Lake MinIO.
Responsable : Membre 2 (Data Lake & Stockage Lakehouse)

Crée le bucket principal 'customer-reviews' et initialise la hiérarchie
des zones Bronze, Silver et Gold (Architecture Médaillon).
"""

import io
from minio.error import S3Error
from storage.config import (
    get_minio_client,
    BUCKET_NAME,
    ZONE_BRONZE_PREFIX,
    ZONE_SILVER_PREFIX,
    ZONE_GOLD_PRODUCTS,
    ZONE_GOLD_THEMES,
    ZONE_GOLD_TEMPORAL
)


def initialize_datalake():
    client = get_minio_client()

    print("==================================================")
    print("  INITIALISATION DU DATA LAKE MINIO (MEMBRE 2)    ")
    print("==================================================")

    try:
        # 1. Vérification et création du Bucket
        if not client.bucket_exists(BUCKET_NAME):
            client.make_bucket(BUCKET_NAME)
            print(f"[+] Bucket '{BUCKET_NAME}' créé avec succès.")
        else:
            print(f"[*] Bucket '{BUCKET_NAME}' existe déjà.")

        # 2. Initialisation des marqueurs de zone (Architecture Médaillon)
        zones = [
            (ZONE_BRONZE_PREFIX, "Zone Bronze : Données brutes issues de Kafka"),
            (ZONE_SILVER_PREFIX, "Zone Silver : Données nettoyées, enrichies & tables Hudi"),
            (ZONE_GOLD_PRODUCTS, "Zone Gold : Métriques et agrégations par produit"),
            (ZONE_GOLD_THEMES, "Zone Gold : Métriques et agrégations par thème"),
            (ZONE_GOLD_TEMPORAL, "Zone Gold : Tendances temporelles")
        ]

        empty_data = io.BytesIO(b"")

        for prefix, description in zones:
            marker_name = f"{prefix}.keep"
            # Créer un marqueur léger si non existant
            try:
                client.stat_object(BUCKET_NAME, marker_name)
                print(f"[*] {description} : Déjà initialisée ({prefix})")
            except S3Error:
                client.put_object(
                    bucket_name=BUCKET_NAME,
                    object_name=marker_name,
                    data=empty_data,
                    length=0,
                    content_type="application/octet-stream"
                )
                print(f"[+] {description} : Initialisée ({prefix})")

        print("==================================================")
        print("Data Lake MinIO prêt et structuré avec succès !")
        print("Zones disponibles : Bronze | Silver | Gold")
        print("==================================================")
        return True

    except Exception as error:
        print(f"[!] Erreur lors de l'initialisation du Data Lake : {error}")
        return False


if __name__ == "__main__":
    initialize_datalake()

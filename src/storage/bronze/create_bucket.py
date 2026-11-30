
import os
from minio import Minio
from minio.error import S3Error
from dotenv import load_dotenv

# Charger les variables du fichier .env
load_dotenv()

# Configuration de la connexion MinIO
IS_CONTAINER = os.path.exists("/.dockerenv") or os.getenv("IN_CONTAINER") == "true"
minio_env = os.getenv("MINIO_ENDPOINT", "minio:9000")
if not IS_CONTAINER and "minio:9000" in minio_env:
    MINIO_ENDPOINT = os.getenv("MINIO_LOCAL_ENDPOINT", "localhost:9000")
else:
    MINIO_ENDPOINT = minio_env
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")

BUCKET_NAME = "customer-reviews"


def create_bucket():
    # Se connecter à MinIO
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )

    try:
        # Vérifier si le bucket existe déjà
        if client.bucket_exists(BUCKET_NAME):
            print(f"Le bucket '{BUCKET_NAME}' existe déjà.")
        else:
            # Créer le bucket
            client.make_bucket(BUCKET_NAME)
            print(f"Bucket '{BUCKET_NAME}' créé avec succès !")

    except S3Error as error:
        print(f"Erreur MinIO : {error}")


if __name__ == "__main__":
    create_bucket()

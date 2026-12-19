"""
Module de configuration centralisé pour le Data Lake MinIO et le Lakehouse Apache Hudi.
"""

import os
import sys
from pathlib import Path
from dotenv import load_dotenv
import urllib3
from minio import Minio

# Assurer que 'src' est toujours présent dans sys.path
SRC_DIR = Path(__file__).resolve().parent.parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

load_dotenv()

# ==========================================
# 1. CONFIGURATION MINIO & DATA LAKE
# ==========================================

# Détection de l'environnement (Dans Docker vs sur la machine hôte)
IS_CONTAINER = os.path.exists("/.dockerenv") or os.getenv("IN_CONTAINER") == "true"

env_endpoint = os.getenv("MINIO_ENDPOINT")
if not env_endpoint:
    MINIO_ENDPOINT = "minio:9000" if IS_CONTAINER else "localhost:9000"
else:
    # Si on est sur l'hôte Windows et que la variable vaut 'minio:9000', basculer sur localhost:9000
    if not IS_CONTAINER and "minio:9000" in env_endpoint:
        MINIO_ENDPOINT = os.getenv("MINIO_LOCAL_ENDPOINT", "localhost:9000")
    else:
        MINIO_ENDPOINT = env_endpoint

MINIO_ROOT_USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

BUCKET_NAME = os.getenv("MINIO_BUCKET_NAME", "customer-reviews")

# Préfixes des zones du Data Lake (Architecture Médaillon)
ZONE_BRONZE_PREFIX = "bronze/reviews/"
ZONE_SILVER_PREFIX = "silver/reviews/"
ZONE_GOLD_PRODUCTS = "gold/product_metrics/"
ZONE_GOLD_THEMES = "gold/theme_metrics/"
ZONE_GOLD_TEMPORAL = "gold/temporal_metrics/"

# Configuration Kafka associée
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "avis")

# ==========================================
# 2. CONFIGURATION APACHE HUDI
# ==========================================

HUDI_TABLE_TYPE = os.getenv("HUDI_TABLE_TYPE", "COPY_ON_WRITE")

# Noms des tables Hudi
HUDI_SILVER_TABLE_NAME = "hudi_silver_reviews"
HUDI_GOLD_PRODUCT_TABLE = "hudi_gold_product_metrics"
HUDI_GOLD_THEME_TABLE = "hudi_gold_theme_metrics"
HUDI_GOLD_TEMPORAL_TABLE = "hudi_gold_temporal_metrics"


def get_minio_client(timeout_seconds=3):
    """
    Initialise et retourne un client Minio authentifié avec timeout configurable.
    """
    http_client = urllib3.PoolManager(
        timeout=urllib3.Timeout(connect=float(timeout_seconds), read=10.0),
        retries=urllib3.Retry(total=1, backoff_factor=0.2)
    )
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ROOT_USER,
        secret_key=MINIO_ROOT_PASSWORD,
        secure=False,
        http_client=http_client
    )

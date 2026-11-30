"""
Module de configuration centralisé pour le Data Lake MinIO et le Lakehouse Apache Hudi.
"""

import os
from dotenv import load_dotenv
from minio import Minio

load_dotenv()

# ==========================================
# 1. CONFIGURATION MINIO & DATA LAKE
# ==========================================

# Détection de l'environnement (Docker vs Local)
DEFAULT_ENDPOINT = "minio:9000" if os.path.exists("/.dockerenv") else "localhost:9000"
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", DEFAULT_ENDPOINT)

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


def get_minio_client():
    """
    Initialise et retourne un client Minio authentifié.
    """
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ROOT_USER,
        secret_key=MINIO_ROOT_PASSWORD,
        secure=False
    )

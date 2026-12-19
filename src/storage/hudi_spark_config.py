"""
Configuration Apache Hudi et Apache Spark pour le Data Lakehouse.
Responsable : Membre 2 (Data Lake & Stockage Lakehouse)

Fournit la session Spark configurée avec le connecteur Hudi et les paramètres S3A (MinIO),
ainsi que les dictionnaires d'options Hudi pour les zones Silver et Gold.
"""

import os
from storage.config import (
    MINIO_ENDPOINT,
    MINIO_ROOT_USER,
    MINIO_ROOT_PASSWORD,
    HUDI_TABLE_TYPE,
    HUDI_SILVER_TABLE_NAME,
    HUDI_GOLD_PRODUCT_TABLE,
    HUDI_GOLD_THEME_TABLE,
    HUDI_GOLD_TEMPORAL_TABLE
)


def get_hudi_silver_options():
    """
    Retourne les options Hudi pour la table Silver (Avis enrichis & dédoublonnés).
    Clé primaire : review_id
    Partitionnement : product_id
    Precombine key : timestamp (gestion des versions les plus récentes lors des upserts)
    """
    return {
        "hoodie.table.name": HUDI_SILVER_TABLE_NAME,
        "hoodie.datasource.write.table.type": HUDI_TABLE_TYPE,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "review_id",
        "hoodie.datasource.write.partitionpath.field": "product_id",
        "hoodie.datasource.write.precombine.field": "timestamp",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.cleaner.commits.retained": "5",
        "hoodie.keep.min.commits": "10",
        "hoodie.keep.max.commits": "20",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2"
    }


def get_hudi_gold_product_options():
    """
    Options Hudi pour la table Gold des métriques par produit.
    Clé primaire : product_id
    """
    return {
        "hoodie.table.name": HUDI_GOLD_PRODUCT_TABLE,
        "hoodie.datasource.write.table.type": HUDI_TABLE_TYPE,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "product_id",
        "hoodie.datasource.write.partitionpath.field": "",
        "hoodie.datasource.write.precombine.field": "last_updated",
        "hoodie.upsert.shuffle.parallelism": "2"
    }


def get_hudi_gold_theme_options():
    """
    Options Hudi pour la table Gold des métriques par thème.
    Clé primaire : theme
    """
    return {
        "hoodie.table.name": HUDI_GOLD_THEME_TABLE,
        "hoodie.datasource.write.table.type": HUDI_TABLE_TYPE,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "theme",
        "hoodie.datasource.write.partitionpath.field": "",
        "hoodie.datasource.write.precombine.field": "last_updated",
        "hoodie.upsert.shuffle.parallelism": "2"
    }


def get_hudi_gold_temporal_options():
    """
    Options Hudi pour la table Gold des évolutions temporelles.
    Clé primaire : period (ex: YYYY-MM)
    """
    return {
        "hoodie.table.name": HUDI_GOLD_TEMPORAL_TABLE,
        "hoodie.datasource.write.table.type": HUDI_TABLE_TYPE,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "period",
        "hoodie.datasource.write.partitionpath.field": "",
        "hoodie.datasource.write.precombine.field": "last_updated",
        "hoodie.upsert.shuffle.parallelism": "2"
    }


def get_spark_hudi_session(app_name="Lakehouse-Hudi-Manager"):
    """
    Crée et configure une SparkSession connectée à MinIO et intégrant Apache Hudi.
    """
    try:
        from pyspark.sql import SparkSession

        # Préparation de l'URL MinIO (s3a)
        endpoint_url = f"http://{MINIO_ENDPOINT}"

        builder = (
            SparkSession.builder
            .appName(app_name)
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
            # Connecteur Hadoop-AWS pour MinIO
            .config("spark.hadoop.fs.s3a.endpoint", endpoint_url)
            .config("spark.hadoop.fs.s3a.access.key", MINIO_ROOT_USER)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_ROOT_PASSWORD)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            # Dépendances Maven (Hudi Bundle + Hadoop AWS)
            .config(
                "spark.jars.packages",
                "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4"
            )
        )

        spark = builder.getOrCreate()
        return spark

    except ImportError:
        print("[!] PySpark n'est pas installé dans l'environnement courant.")
        return None

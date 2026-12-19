# Data Lake & Lakehouse Layer – Apache Hudi & MinIO

## 1. Vue d'ensemble

Ce module implémente la couche **Data Lake & Lakehouse** du projet Big Data *Analyse thématique des avis clients*.
Il correspond aux livrables et responsabilités du **Membre 2**.

Son rôle central est de :
1. Organiser le Data Lake MinIO selon l'**Architecture Médaillon** (Bronze, Silver, Gold).
2. Fournir la persistance ACID, les opérations d'**upsert** et la gestion de versions grâce à **Apache Hudi**.
3. Assurer le dédoublonnage et la structuration des avis pour les couches analytiques.
4. Générer et stocker les tables agrégées prêtes pour le tableau de bord Streamlit (Membre 4).
5. Offrir les interfaces de lecture et d'écriture pour les modèles de Machine Learning / NLP (Membre 3).

---

## 2. Architecture du Data Lakehouse

```text
┌────────────────────────────────────────────────────────────────────────┐
│                          MINIO DATA LAKE                               │
├───────────────────┬──────────────────────────┬─────────────────────────┤
│    ZONE BRONZE    │       ZONE SILVER        │        ZONE GOLD        │
│   (Données brutes)│   (Avis enrichis & Hudi) │  (Agrégations métier)   │
├───────────────────┼──────────────────────────┼─────────────────────────┤
│                   │                          │                         │
│  Parquet bruts    │  Table Hudi Silver       │  Tables Hudi Gold :     │
│  depuis Kafka     │  - Avis nettoyés         │  1. product_metrics     │
│  - topic=avis/    │  - Dédoublonnage         │  2. theme_metrics       │
│    partition=0/   │  - Sentiments            │  3. temporal_metrics    │
│    partition=1/   │  - Thèmes                │                         │
│    partition=2/   │  (Format Copy-On-Write)  │  (Consommées par        │
│                   │                          │   Streamlit / Membre 4) │
└─────────▲─────────┴─────────────▲────────────┴────────────▲────────────┘
          │                       │                         │
          │                       │                         │
    Python Consumer       Membre 3 (Spark NLP)       Streamlit & Airflow
     (Membre 1)           & silver_hudi_writer       (Membre 4)
```

### Rôle des zones

| Zone | Emplacement MinIO | Format | Responsabilité |
|---|---|---|---|
| **Bronze** | `customer-reviews/bronze/` | Parquet / Snappy | Données brutes issues de Kafka avec métadonnées d'ingestion. Données immuables. |
| **Silver** | `customer-reviews/silver/` | Apache Hudi / Parquet | Avis clients nettoyés, typés, dédoublonnés et enrichis avec sentiment & thème. |
| **Gold** | `customer-reviews/gold/` | Apache Hudi / Parquet | Indicateurs agrégés par produit, par thème et par période temporelle. |

---

## 3. Technologies et Connecteurs

- **MinIO** : Object Storage compatible AWS S3 hébergeant les données du Data Lake.
- **Apache Hudi** : Format Lakehouse transactionnel offrant ACID, Upserts et Time Travel.
- **Apache Spark / PySpark** : Moteur de calcul distribué pour l'exécution des opérations Hudi.
- **Hadoop AWS (s3a://)** : Connecteur de communication direct entre Spark/Hudi et MinIO.
- **PyArrow & Pandas** : Traitement vectorisé et manipulation locale des tables Parquet.

---

## 4. Configuration Apache Hudi

### 4.1. Type de table : Copy-On-Write (COW)
Pour les besoins du projet d'analyse thématique, le type de table **Copy-On-Write** a été sélectionné :
- Optimisé pour les requêtes de lecture analytiques (Dashboard Streamlit, requêtes Spark SQL).
- Réécrit les fichiers Parquet lors des commits pour garantir une vitesse de lecture maximale sans coût de fusion à la volée.

### 4.2. Clés et stratégies d'Upsert

| Table | Clé Primaire (`recordkey`) | Partitionnement (`partitionpath`) | Clé de Déduplication (`precombine`) |
|---|---|---|---|
| **Silver Reviews** | `review_id` | `product_id` | `timestamp` |
| **Gold Product Metrics** | `product_id` | Non partitionné | `last_updated` |
| **Gold Theme Metrics** | `theme` | Non partitionné | `last_updated` |
| **Gold Temporal Metrics** | `period` (YYYY-MM) | Non partitionné | `last_updated` |

---

## 5. Schéma des Tables

### 5.1. Zone Silver : `hudi_silver_reviews`

| Attribut | Type | Description |
|---|---|---|
| `review_id` | String | Identifiant unique et déterministe de l'avis |
| `product_id` | String | Identifiant du produit (ASIN Amazon) |
| `user_id` | String | Identifiant de l'utilisateur ayant déposé l'avis |
| `rating` | Float | Note attribuée (1.0 à 5.0) |
| `review_title` | String | Titre de l'avis |
| `review_text` | String | Texte complet de l'avis client |
| `sentiment` | String | Sentiment prédit : `positif`, `négatif`, `neutre` |
| `theme` | String | Thème identifié : `livraison`, `prix`, `qualité`, `service client`, `emballage` |
| `timestamp` | Long | Horodatage de l'avis (epoch en millisecondes) |
| `helpful_vote` | Integer | Nombre de mentions "utile" |
| `verified_purchase` | Boolean | Indicateur d'achat vérifié |
| `kafka_topic` | String | Topic source (`avis`) |
| `kafka_partition` | Integer | Partition Kafka d'origine |
| `kafka_offset` | Long | Offset du message Kafka |
| `processed_timestamp` | String | Horodatage du traitement en Silver |

### 5.2. Zone Gold : Tables Métriques

#### Table A : `gold_product_metrics`
* `product_id` (String) : Identifiant du produit.
* `total_reviews` (Int) : Nombre total d'avis analysés pour le produit.
* `avg_rating` (Float) : Note moyenne du produit.
* `positive_count` (Int) : Nombre d'avis positifs.
* `negative_count` (Int) : Nombre d'avis négatifs.
* `neutral_count` (Int) : Nombre d'avis neutres.
* `satisfaction_rate_pct` (Float) : Taux de satisfaction (% avis positifs).
* `last_updated` (String) : Date de mise à jour.

#### Table B : `gold_theme_metrics`
* `theme` (String) : Thème identifié.
* `total_reviews` (Int) : Nombre total d'avis traitant de ce thème.
* `theme_share_pct` (Float) : Part du thème dans l'ensemble des commentaires (%).
* `avg_rating` (Float) : Note moyenne associée au thème.
* `dominant_sentiment` (String) : Sentiment prédominant pour ce thème.
* `positive_count` / `negative_count` / `neutral_count` (Int).

#### Table C : `gold_temporal_metrics`
* `period` (String) : Mois d'analyse (`YYYY-MM`).
* `total_reviews` (Int) : Volume d'avis sur la période.
* `avg_rating` (Float) : Note moyenne sur la période.
* `positive_count` / `negative_count` / `neutral_count` (Int).

---

## 6. Structure des Fichiers du Module

```text
src/storage/
├── config.py                       # Configuration centralisée (MinIO, Hudi, S3A)
├── init_datalake.py                # Initialisation des buckets et dossiers MinIO
├── hudi_spark_config.py            # Connecteur Spark-Hudi et options d'Upsert
├── test_lakehouse_pipeline.py      # Script de validation complète
├── bronze/
│   ├── bronze_writer.py            # Écriture Parquet Bronze depuis Kafka
│   └── create_bucket.py            # Création du bucket initial
├── silver/
│   ├── silver_hudi_writer.py       # Traitement, déduplication et Upsert Silver Hudi
│   └── silver_reader.py            # Inspection des avis Silver
└── gold/
    ├── gold_hudi_writer.py         # Calcul des agrégations et Upsert Gold Hudi
    └── gold_reader.py              # Connecteur pour le Dashboard Streamlit
```

---

## 7. Guide d'Exécution

### 7.1. Démarrage de l'infrastructure
Lancer les conteneurs Docker (Kafka, MinIO, Python-app) :
```powershell
docker compose up -d
```

### 7.2. Initialiser le Data Lake MinIO
```powershell
docker exec reviews-python-app python /app/src/storage/init_datalake.py
```

### 7.3. Exécuter le pipeline Silver (Bronze -> Silver)
```powershell
docker exec reviews-python-app python /app/src/storage/silver/silver_hudi_writer.py
```

### 7.4. Exécuter le pipeline Gold (Silver -> Gold)
```powershell
docker exec reviews-python-app python /app/src/storage/gold/gold_hudi_writer.py
```

### 7.5. Lancer la validation complète de bout en bout
```powershell
docker exec reviews-python-app python /app/src/storage/test_lakehouse_pipeline.py
```

---

## 8. Interfaces d'Intégration pour les Membres 3 et 4

### Pour le Membre 3 (Spark, NLP & MLlib)
Le Membre 3 peut injecter ses prédictions de sentiments et thèmes directement lors du passage en Silver via `extract_structured_fields()` ou en appliquant son pipeline de transformation Spark sur les tables Hudi.

### Pour le Membre 4 (Streamlit & Airflow)
Le Membre 4 dispose des fonctions Python prêtes à l'emploi dans `src/storage/gold/gold_reader.py` :
```python
from storage.gold.gold_reader import (
    get_product_metrics,
    get_theme_metrics,
    get_temporal_metrics
)

# Chargement direct des DataFrames dans l'application Streamlit
df_products = get_product_metrics()
df_themes = get_theme_metrics()
df_temporal = get_temporal_metrics()
```

### Adaptateur Membre 3 → Silver Hudi

`src/storage/silver/m3_hudi_adapter.py` est un adaptateur indépendant. Il laisse
`silver_hudi_writer.py` et `get_hudi_silver_options()` inchangés. Il lit le
Parquet M3 à `s3a://customer-reviews/silver/reviews_m3/final_model_1000/enriched/`
par défaut. `--m3-path` permet de cibler la sortie d'une exécution M3 récente.

L'adaptateur valide les identifiants, la clé composite unique
`(user_id, rating, timestamp, product_id)` et les attributs requis. Il vérifie
les égalités de `review_id` et les conflits d'attributs; si les générateurs
d'ID divergent, la clé composite unique sert au rapprochement. Le `review_id`
du Hudi M2 reste toujours la clé écrite. Les correspondances ambiguës et les
mismatches produit/horodatage interrompent la validation. Les lignes M3 ou Hudi
sans correspondance sont explicitement comptées dans l'aperçu; seules les
lignes appariées sont envoyées à l'upsert. Hudi upsert conserve les lignes M2
non appariées.

Les 17 colonnes M2 restent intactes: `review_id`,
`product_id`, `user_id`, `rating`, `review_title`, `review_text`, `sentiment`,
`theme`, `timestamp`, `helpful_vote`, `verified_purchase`, `kafka_topic`,
`kafka_partition`, `kafka_offset`, `batch_id`, `ingestion_timestamp`,
`processed_timestamp`. L'adaptateur ajoute les colonnes nullables
`m3_sentiment_prediction`, `m3_sentiment_confidence`,
`m3_dominant_topic_id` et `m3_topic_description`. Les colonnes M2 `sentiment`
et `theme` ne sont pas modifiées. Les vecteurs, probabilités vectorielles et
tableaux de tokens restent dans le handoff ML, hors de Hudi Silver.

Avant tout upsert, l'adaptateur valide les types, les champs requis, les IDs
nuls/en double, les prédictions, la correspondance et les identifiants
produit/horodatages. Une ligne invalide interrompt le lot avant le writer. Les options M2 existantes
restent en vigueur: table `hudi_silver_reviews`, upsert, clé `review_id`,
partition `product_id`, précombinaison `timestamp`. Une nouvelle valeur M3
différente à timestamp égal provoque un arrêt. Les colonnes M3 sont ajoutées
comme champs nullable (Hudi 0.15 prend en charge l'ajout de champs compatibles
à l'écriture). Le snapshot Parquet est reconstruit depuis toute la table Hudi,
après commit confirmé, vérification des lignes enrichies et vérification de la
conservation des lignes non appariées.

Par défaut, la commande est une prévalidation sans écriture. Après génération
ou sélection du Parquet M3, inspecter l'aperçu:

```powershell
docker exec reviews-python-app python /app/src/storage/silver/m3_hudi_adapter.py --m3-path s3a://customer-reviews/silver/reviews_m3/final_model_1000/enriched/
```

La commande avec `--apply` effectue l'upsert; elle ne doit être lancée qu'après
validation de l'aperçu:

```powershell
docker exec reviews-python-app python /app/src/storage/silver/m3_hudi_adapter.py --apply
```

Si le commit ou la vérification échoue, le snapshot n'est pas rafraîchi. Une
panne lors du rafraîchissement après commit peut toutefois laisser le snapshot
en retard; l'aperçu suivant permet de vérifier l'état avant une reprise.
Ces fonctions fournissent directement les données requises pour les graphiques du tableau de bord.

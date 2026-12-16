# Orchestration (Apache Airflow) & Tableau de bord (Streamlit) — Membre 4

Ce document décrit les livrables du **Membre 4** : l'orchestration bout-en-bout du pipeline avec **Apache Airflow 3.x**, les contrôles qualité automatisés, l'agrégation Gold des métriques Spark ML, le tableau de bord interactif **Streamlit + Plotly**, ainsi que le déploiement complet via **Docker Compose** sur Windows.

---

## 1. Architecture globale

```text
  [Airflow 3.4.1 standalone :8081]
        │  (docker exec via /var/run/docker.sock — démo locale uniquement)
        ├──► [kafka :9092] ──► création idempotente du topic "avis" (3 partitions)
        └──► [reviews-python-app]
                ├─► quality/checks.py (services, bronze, silver, gold)
                ├─► ingestion/producer.py + consumer.py ──► MinIO Bronze
                ├─► storage/silver/silver_hudi_writer.py ──► Hudi Silver + snapshot
                ├─► ml/pipeline.py ────────────────────────► silver/reviews_m3/
                ├─► storage/silver/m3_hudi_adapter.py ─────► Silver enrichi (m3_*)
                ├─► storage/gold/gold_hudi_writer.py ──────► Gold (règles M2)
                └─► analytics/ml_gold_metrics.py ──────────► Gold ML (gold/ml_metrics/)
                                                                  │
  [Dashboard Streamlit :8501] ◄── lecture MinIO (:9000) ──────────┘
```

### Rôle des nouveaux composants

| Composant | Fichier(s) | Rôle |
|---|---|---|
| **Contrôles qualité** | `src/quality/checks.py` | Vérifie Kafka/MinIO, Bronze, Silver (unicité, notes 1–5, sentiments, Hudi vs snapshot) et Gold (sommes, cohérence Silver, fraîcheur `last_updated`, Hudi vs Parquet). |
| **Agrégations Gold ML** | `src/analytics/ml_gold_metrics.py` | Lit Silver enrichi (`m3_*`) et produit 5 tables Parquet dans `gold/ml_metrics/` avec `ml_predicted_rows` et `total_silver_rows`. |
| **Airflow** | `airflow/Dockerfile`, `airflow/dags/customer_reviews_dag.py` | Orchestre le DAG quotidien `customer_reviews_pipeline` (14 tâches). |
| **Dashboard** | `dashboard/app.py`, `dashboard/Dockerfile` | Interface française Plotly permettant de comparer *Règles (référence)* et *Modèle Spark ML* et de consulter l'évaluation du modèle. |

> **Avertissement sécurité (local uniquement) :** le conteneur `reviews-airflow` monte `/var/run/docker.sock` pour exécuter `docker exec` dans `reviews-python-app` et `kafka` sans dupliquer Spark dans l'image Airflow. Ce montage confère des droits équivalents à `root` sur le démon Docker et **n'est acceptable que pour une démonstration locale**.

---

## 2. Installation et démarrage sur Windows

### Prérequis
- **Docker Desktop pour Windows** (avec backend WSL 2 activé).
- Ressources recommandées pour Docker / WSL 2 : au moins **8 Go de RAM** disponibles pour la pile complète (voir section 6 pour la consommation mesurée).

### Démarrage depuis un clone propre

1. Copier le fichier d'environnement exemple :
   ```powershell
   Copy-Item .env.example .env
   ```
2. Construire et démarrer tous les services :
   ```powershell
   docker compose up -d --build
   ```
3. Vérifier l'état et la santé des conteneurs :
   ```powershell
   docker compose ps
   ```

### Ports exposés
| Service | URL locale |
|---|---|
| Apache Airflow 3 | http://localhost:8081 |
| Dashboard Streamlit | http://localhost:8501 |
| Kafka UI | http://localhost:8080 |
| MinIO Console | http://localhost:9001 |
| MinIO API S3 | http://localhost:9000 |

---

## 3. Récupérer les identifiants Airflow et déclencher le DAG

### Récupérer le mot de passe Airflow (`standalone`)
Au premier démarrage, Airflow 3 `standalone` génère un mot de passe administrateur aléatoire stocké dans le volume persistant `/opt/airflow` :

```powershell
docker exec reviews-airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Ou via les logs de démarrage :
```powershell
docker logs reviews-airflow 2>&1 | Select-String -Pattern "Password for user"
```

Connectez-vous ensuite sur **http://localhost:8081** avec l'utilisateur `admin` et le mot de passe affiché.

### Déclencher le DAG `customer_reviews_pipeline`

- **Via l'interface web (http://localhost:8081)** :
  1. Ouvrir le DAG `customer_reviews_pipeline` (désactiver la pause si nécessaire).
  2. Cliquer sur **Trigger** (icône lecture), puis éventuellement ajuster les paramètres :
     - `sample_limit` (`1000` par défaut, `0` pour tout Bronze)
     - `num_topics` (`5` par défaut)
     - `force_ingest` (`false` par défaut ; passer à `true` pour forcer une ré-ingestion Kafka → Bronze).

- **Via la CLI Airflow** :
  ```powershell
  docker exec reviews-airflow airflow dags unpause customer_reviews_pipeline
  docker exec reviews-airflow airflow dags trigger customer_reviews_pipeline --conf '{"sample_limit": 1000, "num_topics": 5, "force_ingest": false}'
  ```

### Ordre des 14 tâches du DAG
1. `check_services` → 2. `init_datalake` → 3. `create_topic` → 4. `produce_reviews` (ignorée si Bronze contient déjà des Parquet et `force_ingest=false`) → 5. `consume_to_bronze` (ignorée dans le même cas) → 6. `quality_bronze` → 7. `bronze_to_silver` → 8. `quality_silver` → 9. `run_spark_ml` → 10. `preview_m3_merge` → 11. `apply_m3_merge` → 12. `silver_to_gold` → 13. `ml_gold_metrics` → 14. `quality_gold`.

---

## 4. Guide du tableau de bord Streamlit

Accessible sur **http://localhost:8501** :

- **Bascule de source** (barre latérale) :
  - **Règles (référence)** : lit les tables Gold M2 (`product_metrics`, `theme_metrics`, `temporal_metrics`) via `storage.gold.gold_reader`.
  - **Modèle Spark ML** : lit les tables de `gold/ml_metrics/` générées par `ml_gold_metrics.py` et affiche la couverture (`ml_predicted_rows / total_silver_rows`).
- **Indicateurs affichés** : total d'avis, % positif / neutre / négatif, principaux thèmes / sujets LDA, sentiment par thème, satisfaction par produit, évolution mensuelle.
- **Filtres ciblés par table** : chaque filtre (thème/sujet, seuil minimum d'avis & ASIN, plage de périodes `YYYY-MM`) est appliqué uniquement aux graphiques dont la table Gold sous-jacente possède cette dimension.
- **Évaluation du modèle Spark ML** : affiche accuracy, précision, rappel, F1-score, baseline *toujours positif* et matrice de confusion lus depuis `silver/reviews_m3/artifacts/evaluation`, avec rappel explicite que les étiquettes sont dérivées des notes en étoiles.
- **Actualisation** : cache TTL de 60 secondes + bouton **🔄 Actualiser les données** dans la barre latérale.

---

## 5. Tests unitaires

Les tests unitaires (sans Kafka, MinIO ni Spark distribué) se lancent après reconstruction des images :

```powershell
docker compose build python-app
docker exec reviews-python-app python -m unittest discover -s /app/tests -v
```

---

## 6. Dépannage et limitations connues

### Dépannage courant
- **Permission refusée sur `/var/run/docker.sock` dans Airflow** : le script `airflow/entrypoint.sh` ajuste automatiquement le GID/permissions du socket au démarrage. Vérifiez que Docker Desktop est bien démarré en mode conteneurs Linux.
- **Première exécution Spark lente ou bloquée sur Maven** : `hudi-spark3.5-bundle_2.12:0.15.0` et `hadoop-aws:3.3.4` sont téléchargés depuis Maven Central lors du premier démarrage Spark ; un accès Internet sortant est requis la première fois.
- **Aucune donnée dans le tableau de bord** : vérifiez que MinIO est sain (`docker compose ps`) et qu'au moins une exécution du DAG a atteint `silver_to_gold` et `ml_gold_metrics`.
- **Échec de `preview_m3_merge` / `apply_m3_merge` lors d'une ré-exécution** : l'adaptateur M3 refuse volontairement de modifier une prédiction ML déjà fusionnée à horodatage égal si le ré-entraînement change une classe prédite.

### Limitations connues
- **Ré-ingestion (`force_ingest=true`)** : `producer.py` relit toujours les `MAX_REVIEWS` premiers avis et les `review_id` dépendent des offsets Kafka ; activer `force_ingest=true` sur un topic déjà peuplé crée des doublons de clé composite `(user_id, rating, timestamp, product_id)` qui font échouer `m3_hudi_adapter.py`.
- **Écriture Hudi Gold (`gold_hudi_writer.py`)** : le script du Membre 2 écrit `product_metrics.parquet` et `theme_metrics.parquet` dans le même répertoire non partitionné que les tables Hudi (`gold/product_metrics/`, `gold/theme_metrics/`), ce qui provoque une exception `ArrayIndexOutOfBoundsException` dans `FSUtils.getCommitTime` (capturée silencieusement avec code de sortie `0`) et n'écrit pas de table Hudi pour `temporal_metrics`. La tâche `quality_gold` détecte cette absence de commit Hudi et fait échouer le DAG comme prévu, bien que les fichiers Parquet lus par le dashboard soient bien générés.
- **Ré-exécution de `bronze_to_silver` après enrichissement ML** : lors d'un second passage du DAG, `silver_hudi_writer.py` (Membre 2) échoue silencieusement sur `MissingSchemaFieldException` (absence des 4 colonnes `m3_*` dans son schéma d'entrée) et écrase `reviews_silver.parquet` avec 17 colonnes ; `apply_m3_merge` restaure ensuite le snapshot à 21 colonnes.
- **Mémoire sous Docker Desktop Windows** : sur une machine à 8 Go de RAM (VM WSL 2 limitée par défaut à ~3,7 Go), la pile complète consomme environ 2,6 à 3,0 Go en exécution Spark/Hudi (avec `AIRFLOW_SPARK_DRIVER_MEMORY=1400m` et `AIRFLOW__CORE__PARALLELISM=2`).
- **Configuration Airflow `standalone`** : utilise SQLite par défaut dans `/opt/airflow` pour une démonstration mono-conteneur ; non destiné à une production multi-nœuds.

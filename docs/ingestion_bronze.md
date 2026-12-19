# Data Ingestion & Bronze Layer

## 1. Overview

This module implements the data ingestion pipeline for the Customer Reviews Big Data project.

Its purpose is to collect real customer reviews from the **Amazon Reviews 2023 – Electronics** dataset, transfer them through Apache Kafka, and store the raw data in MinIO using the Parquet format.

The Bronze layer preserves the original review information along with ingestion and Kafka metadata. It serves as the foundation for subsequent data processing and analysis.

**Data source:** [Amazon Reviews 2023 – Hugging Face](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023)

**Dataset category:** Electronics

## 2. Architecture

The ingestion pipeline consists of four main components:

```text
Amazon Reviews 2023
        |
        v
 Python Producer
        |
        v
 Apache Kafka
    Topic: avis
    3 partitions
        |
        v
 Python Consumer
        |
        v
  PyArrow / Parquet
        |
        v
    MinIO Storage
        |
        v
 Bronze Layer
```

### Components

| Component | Responsibility |
|---|---|
| Python Producer | Reads reviews from the source and sends them to Kafka |
| Apache Kafka | Transports and distributes review messages |
| Python Consumer | Retrieves messages, adds Kafka metadata and creates batches |
| PyArrow | Converts records into Parquet files |
| MinIO | Stores the raw data in the Bronze layer |

All components are executed using Docker Compose.

## 3. Technologies

- Python 3.12
- Apache Kafka 4.1.0
- MinIO
- Docker and Docker Compose
- kafka-python
- PyArrow
- MinIO Python SDK
- Requests
- python-dotenv

## 4. Configuration

The pipeline uses environment variables to manage its configuration.

Example `.env.example`:

```env
# MinIO
MINIO_ROOT_USER=your_minio_user
MINIO_ROOT_PASSWORD=your_minio_password

# Kafka
KAFKA_TOPIC=avis
KAFKA_PARTITIONS=3

# Ingestion
MAX_REVIEWS=1000
BATCH_SIZE=100
```

**Important:** Do not commit the actual `.env` file containing credentials. Keep it in `.gitignore` and commit only `.env.example`.

## 5. Producer

### 5.1. Description

The Producer is responsible for retrieving customer reviews from the Amazon Reviews 2023 Electronics dataset.

The source is read progressively using HTTP streaming and JSONL parsing. This avoids loading the entire dataset into memory.

Each Kafka message contains:

- `review`: the original customer review.
- `metadata`: ingestion information.

The metadata includes:

| Field | Description |
|---|---|
| `source` | Dataset origin |
| `batch_id` | Ingestion batch identifier |
| `ingestion_timestamp` | Ingestion timestamp |

### 5.2. Kafka configuration

The Producer uses the following reliability parameters:

- `acks="all"`
- `retries=5`
- `request_timeout_ms=30000`

Connection retry logic is also implemented to handle temporary Kafka availability issues.

### 5.3. Execution

```powershell
docker exec reviews-python-app python /app/src/ingestion/producer.py
```

The number of reviews to ingest is controlled through `MAX_REVIEWS`.

## 6. Consumer

### 6.1. Description

The Consumer reads messages from the Kafka topic `avis` and prepares them for storage in MinIO.

Its main responsibilities are:

1. Retrieve messages from Kafka.
2. Deserialize JSON messages.
3. Add Kafka metadata.
4. Group messages into batches.
5. Send batches to the Bronze writer.
6. Commit Kafka offsets after successful storage.

### 6.2. Kafka configuration

The Consumer uses the following configuration:

```python
group_id="bronze-consumer-v1"
auto_offset_reset="earliest"
enable_auto_commit=False
max_poll_records=BATCH_SIZE
```

Manual offset management is used to ensure that offsets are committed only after successful MinIO writes.

### 6.3. Kafka metadata

Each review is enriched with:

| Field | Description |
|---|---|
| `topic` | Kafka topic |
| `partition` | Kafka partition |
| `offset` | Unique message position within its partition |

These fields help identify messages and support downstream deduplication.

### 6.4. Error handling

The Consumer implements retry mechanisms for:

- Kafka connection failures.
- MinIO write failures.

MinIO writes are retried up to five times, with a five-second delay between attempts.

### 6.5. Execution

```powershell
docker exec -e PYTHONPATH=/app/src reviews-python-app python /app/src/ingestion/consumer.py
```

## 7. Bronze Layer – MinIO

### 7.1. Storage structure

The MinIO bucket used for the project is:

```text
customer-reviews
```

The new ingestion files are organized by Kafka topic and partition:

```text
customer-reviews/
└── bronze/
    └── reviews/
        └── topic=avis/
            ├── partition=0/
            │   └── batch_<hash>.parquet
            ├── partition=1/
            │   └── batch_<hash>.parquet
            └── partition=2/
                └── batch_<hash>.parquet
```

Each batch is stored as a separate Parquet object.

### 7.2. Stored schema

Each Parquet record contains:

| Field | Description |
|---|---|
| `review_json` | Original review serialized as JSON |
| `source` | Dataset source |
| `batch_id` | Ingestion batch identifier |
| `ingestion_timestamp` | Timestamp of ingestion |
| `kafka_topic` | Kafka topic |
| `kafka_partition` | Kafka partition |
| `kafka_offset` | Kafka message offset |

The original review is preserved in `review_json` to avoid losing source information during ingestion.

### 7.3. Parquet conversion

PyArrow is used to convert Python records into Parquet format.

```python
table = pa.Table.from_pylist(records)

pq.write_table(
    table,
    buffer,
    compression="snappy"
)
```

Snappy compression reduces storage size while maintaining efficient read performance.

## 8. Duplicate prevention and recovery

### 8.1. Manual offset commits

Automatic Kafka commits are disabled:

```python
enable_auto_commit=False
```

The Consumer commits offsets only after a successful write:

```python
save_batch_with_retry(batch)
consumer.commit()
batch.clear()
```

This reduces the risk of losing messages when a storage operation fails.

### 8.2. Deterministic object naming

A SHA-256 hash is calculated from the sorted Kafka offsets of each partition batch.

```python
offset_signature = "_".join(
    str(offset) for offset in offsets
)

batch_hash = hashlib.sha256(
    offset_signature.encode("utf-8")
).hexdigest()[:16]
```

The hash is used in the Parquet object name.

If the exact same batch is written again, it generates the same object name. MinIO therefore overwrites the existing object instead of creating another object at a different path.

**Limitation:** this mechanism handles identical batch replays. It does not guarantee deduplication when the same messages are grouped into different batches. A further deduplication step is planned for the Silver layer using:

```text
kafka_topic + kafka_partition + kafka_offset
```

### 8.3. Consumer restart test

After the initial ingestion was completed, the Consumer was restarted.

Observed result:

```text
Connexion à Kafka réussie.
Topic surveillé : avis

Début de la consommation des avis...
Aucun nouveau message. Attente 1/3
Aucun nouveau message. Attente 2/3
Aucun nouveau message. Attente 3/3

Consommation terminée : 0 avis reçus.
```

The Consumer did not consume the previously committed messages again.

The number of Parquet objects remained unchanged at 14.

## 9. Testing and validation

### 9.1. Producer test

Configured ingestion volume:

```env
MAX_REVIEWS=1000
```

Observed result:

```text
Ingestion terminée : 1000 avis envoyés.
```

### 9.2. Kafka validation

Before ingestion:

```text
avis:0:30
avis:1:32
avis:2:38
```

After ingestion:

```text
avis:0:351
avis:1:375
avis:2:374
```

New messages per partition:

| Partition | New messages |
|---|---:|
| 0 | 321 |
| 1 | 343 |
| 2 | 336 |
| **Total** | **1000** |

### 9.3. Consumer validation

The Consumer successfully processed 1,000 new reviews.

Kafka consumer group status:

| Partition | Current Offset | Log End Offset | Lag |
|---|---:|---:|---:|
| 0 | 351 | 351 | 0 |
| 1 | 375 | 375 | 0 |
| 2 | 374 | 374 | 0 |

A lag of zero indicates that the Consumer group has processed all currently available messages.

### 9.4. MinIO validation

The Parquet files were successfully stored in the `customer-reviews` bucket.

The observed storage results were:

| Data origin | Number of records |
|---|---:|
| Previous ingestion | 100 |
| New ingestion | 1,000 |
| Synthetic test records | 2 |
| **Total** | **1,102** |

A total of 14 Parquet objects was observed during validation.

The 100 previous records and the two synthetic test records are included in the total; they are not part of the new 1,000-review ingestion.

### 9.5. Test summary

| Test | Status |
|---|---|
| Kafka connection | Passed |
| MinIO connection | Passed |
| Producer ingestion | Passed |
| Consumer processing | Passed |
| Parquet conversion | Passed |
| MinIO storage | Passed |
| Manual offset commits | Passed |
| Identical batch replay | Passed |
| Consumer restart after completed ingestion | Passed |

## 10. Future improvements

The following improvements are planned:

- Automate the ingestion pipeline using Docker Compose and Apache Airflow.
- Implement source-level checkpoints to avoid rereading the same reviews.
- Improve recovery after interruptions during HTTP streaming.
- Implement robust deduplication in the Silver layer.
- Add monitoring and logging for Kafka, MinIO and Python processes.
- Improve credential management and deployment security.

## 11. Conclusion

The ingestion pipeline successfully connects the Amazon Reviews 2023 dataset to Apache Kafka and MinIO.

The implementation supports progressive data retrieval, message batching, Parquet conversion, manual Kafka offset management and storage in the Bronze layer.

The validation tests confirmed the successful ingestion and storage of 1,000 new customer reviews, as well as the Consumer's ability to restart without reprocessing already committed messages after a completed ingestion.

This Bronze layer provides the raw data foundation for subsequent cleaning, transformation, topic modeling and sentiment analysis stages.

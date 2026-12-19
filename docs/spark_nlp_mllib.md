# Membre 3 — Spark NLP and MLlib

This package reads the repository's existing Bronze Parquet records from MinIO, trains sentiment and topic models, and writes a separate enriched Parquet handoff. It does not fetch or seed the Amazon dataset.

## Runtime compatibility

The reproducible container runtime is pinned to:

| Component | Version | Reason |
|---|---:|---|
| Python | 3.11.11 | Candidate validated against the Spark 3.5 series |
| Java | OpenJDK 17 | Spark JVM runtime; isolated in Docker |
| Spark / PySpark | 3.5.3 | Exact version pin in requirements and runtime assertion |
| Hadoop | 3.3.4 | Hadoop AWS connector version already used by the repository's Hudi config |
| Scala binary | 2.12 | Matches the existing Hudi bundle coordinate |
| Apache Hudi | 0.15.0 | Existing project coordinate; this release supports Spark 3.5.x |

Hudi's 0.15.0 compatibility matrix lists Spark 3.5.x and its documented bundle coordinate uses Scala 2.12. Spark 3.5.3 requires Java at runtime. Hudi and Hadoop AWS JARs are resolved by Spark/Ivy from Maven Central on first session startup, so runtime network access is required unless the image's Ivy cache has already been populated. The host's Python and Java versions are not used by commands executed inside `reviews-python-app`.

The Compose limits reserve at most 4 GiB / 1.5 CPU for the Python/Spark container, 1.5 GiB / 1 CPU for Kafka, 1 GiB / 0.5 CPU for MinIO, and 512 MiB / 0.25 CPU for Kafka UI. Spark defaults to `local[2]`, 2 shuffle partitions, and a 2 GiB driver heap.

## Data contract

Input is `s3a://customer-reviews/bronze/reviews/`, the configured Bronze prefix. The expected Parquet fields are `review_json`, `source`, `batch_id`, `ingestion_timestamp`, `kafka_topic`, `kafka_partition`, and `kafka_offset`. The JSON is parsed for Amazon review fields; `review_id` is preserved if present or generated deterministically from Kafka identity and review attributes. Product ID uses `parent_asin`, then `asin`. Rating, timestamp, and Kafka metadata remain in the output. Null text is preserved as null in `review_text` and treated as empty text during processing.

HTML element tags are removed from review text before normalization, with a space substituted so adjacent words remain separate. Text is then lowercased, cleaned to letters/numbers/apostrophes, whitespace-normalized, tokenized with Spark MLlib, and stripped of English stop words. This removes tag fragments such as `br` from `<br />` while retaining ordinary review terms and numbers such as product names, `USB-C` (normalized to `usb c`), and `4K` (normalized to `4k`). `review_text` remains intact. English stop words are used because the source is the English Electronics category.

Preprocessing retains `filtered_tokens` unchanged for TF-IDF and sentiment. It also creates a separate `topic_tokens` array for LDA by filtering the generic terms `one`, `like`, `really`, `get`, `well`, `great`, `good`, `easy`, `love`, `reviews`, and `purchased`, plus `use`, `used`, `using`, `works`, `work`, `new`, `update`, `info`, `useful`, `never`, `seem`, `time`, `much`, `also`, `even`, `got`, `bought`, `product`, `amazon`, `need`, and `needed`. The additional terms are excluded only from `topic_tokens`; the `filtered_tokens` sentiment/TF-IDF input remains unchanged. LDA's CountVectorizer and topic assignment both use `topic_tokens`; domain terms such as `sound`, `camera`, `phone`, and `price` are retained. Empty topic-token documents remain in the enriched output with no dominant topic.

Sentiment training labels derive from rating: 1–2 → negative (0), 3 → neutral (1), 4–5 → positive (2). A reproducible 80/20 stratified split is used by default, with per-class test counts rounded to the nearest integer (singletons remain in training). Inverse-frequency class weights are computed from the training split only and passed to Logistic Regression. CountVectorizer and IDF are fitted on the training set, then reused for holdout evaluation and all-record predictions. Logistic Regression emits class probability and maximum probability confidence. These are rating-derived proxy labels, not independently human-annotated sentiment ground truth; metrics measure agreement with the rating mapping.

The evaluation report includes per-class precision, recall, F1 and support, macro and weighted aggregates, accuracy, a full confusion matrix, and the always-positive accuracy baseline. Missing classes have zero support and zero per-class scores; invalid or missing labels are excluded from evaluation.

LDA uses its own non-negative CountVectorizer representation (not TF-IDF), configurable topic count, topic word descriptions, dominant topic ID, and topic confidence. Empty-text documents safely receive no dominant topic. `fit_topic_model()` exposes `min_df` for CountVectorizer and retains the default `1.0`; Spark interprets values below `1.0` as a fraction of documents, so `min_df=0.01` requires a term in about 1% of documents. Values at or above `1.0` are absolute document counts. The function also uses seed `42` by default and passes it explicitly to Spark MLlib LDA; callers can provide another `seed` for controlled experiments. The pipeline uses both defaults without CLI options. Repeating a run with the same data, preprocessing, parameters, seed, and Spark runtime gives a reproducible initialization; topic IDs from older runs trained without an explicit seed are not stable labels.

## Install and run

Copy `.env.example` to `.env` if it does not already exist, then start the services:

```powershell
docker compose up -d --build
```

The `--sample-limit` default processes at most 1,000 existing Bronze rows. Ingest a small batch using the repository's existing producer and consumer commands if Bronze is empty; the Membre 3 command never downloads the source dataset itself.

```powershell
docker exec reviews-python-app python /app/src/ml/pipeline.py --sample-limit 1000 --num-topics 5
```

To require terms to appear in at least 1% of the documents used to fit LDA's CountVectorizer, pass a fractional `--min-df` value:

```powershell
docker exec reviews-python-app python /app/src/ml/pipeline.py --sample-limit 1000 --num-topics 5 --min-df 0.01
```

Run against all existing Bronze records only when explicitly desired:

```powershell
docker exec reviews-python-app python /app/src/ml/pipeline.py --sample-limit 0 --num-topics 5
```

Small local MLlib tests need no Kafka, MinIO, Hudi JAR downloads, or Amazon data:

```powershell
docker exec reviews-python-app python -m unittest discover -s /app/tests -v
```

## Output and downstream use

The pipeline uses the existing bucket and Silver medallion area, with isolated Membre 3 prefixes so it cannot overwrite the current Hudi table or `silver/reviews/reviews_silver.parquet` snapshot:

- Enriched Snappy Parquet: `s3a://customer-reviews/silver/reviews_m3/enriched/`
- Saved TF-IDF, sentiment, topic vectorizer, and LDA models: `s3a://customer-reviews/silver/reviews_m3/artifacts/models/`
- Evaluation JSONL, label mapping, and topic-description JSONL: `s3a://customer-reviews/silver/reviews_m3/artifacts/`

The enriched rows retain the source JSON, Bronze metadata, normalized identifiers, rating, original title/text, timestamp, and Kafka identity, and add `cleaned_text`, `tokens`, `filtered_tokens`, `features`, `sentiment_prediction`, `sentiment_probability`, `sentiment_confidence`, `dominant_topic_id`, `topic_confidence`, `topic_description`, and `processed_timestamp`.

**Silver handoff:** after M3 writes its enriched Parquet, run the separate
`src/storage/silver/m3_hudi_adapter.py`. The adapter leaves Membre 2's writer
and Hudi options unchanged. It validates `(user_id, rating, timestamp,
product_id)` uniqueness in both inputs, detects conflicting attributes for an
equal `review_id`, and joins using the validated composite key. If the two ID
generators differ, a unique composite match is allowed, but the existing Hudi
`review_id` remains the record key. Unmatched rows are reported explicitly;
only matched existing Hudi rows are upserted, and unmatched Hudi records remain
in the table.

M2's 17 fields remain unchanged, including its French `sentiment` and
keyword-derived `theme`. The adapter adds nullable scalar columns
`m3_sentiment_prediction`, `m3_sentiment_confidence`,
`m3_dominant_topic_id`, and `m3_topic_description`. It does not copy vectors,
probability vectors, or token arrays. Missing/invalid sentiment or confidence,
duplicate IDs/composite keys, ambiguous matches, product/timestamp conflicts,
and conflicts with a previous M3 prediction at equal precombine timestamp all
abort before the writer. Hudi 0.15 supports adding nullable schema fields during
a compatible write, and the adapter's read-back check validates the expanded
schema and verifies that unmatched existing rows were retained.

Default execution is read-only validation. The existing saved experiment can
be previewed explicitly:

```powershell
docker exec reviews-python-app python /app/src/storage/silver/m3_hudi_adapter.py --m3-path s3a://customer-reviews/silver/reviews_m3/final_model_1000/enriched/
```

The current `.env` `ML_OUTPUT_PREFIX` points to `silver/reviews_m3/enriched/`.
For a newly generated handoff at that path, pass it explicitly with `--m3-path`.
Only after reviewing a successful preview should the upsert and snapshot refresh
be requested:

```powershell
docker exec reviews-python-app python /app/src/storage/silver/m3_hudi_adapter.py --m3-path s3a://customer-reviews/silver/reviews_m3/final_model_1000/enriched/ --apply
```

The production `--apply` operation is not run by the M3 model pipeline. It
requires the shared Hudi table and MinIO to be available. The snapshot is
rewritten from the full Hudi table only after a completed commit and successful
verification; if the subsequent snapshot upload fails, the snapshot will need
to be refreshed after checking the Hudi commit.

Membre 4 can continue reading the existing Gold snapshots. To include ML-derived sentiments and topics in Gold, Membre 2's agreed Silver merge should happen before the existing Gold aggregation job.

## Implemented vs. requires services

Implemented: Bronze schema validation, Spark S3A read, preprocessing, TF-IDF, rating-supervised three-class Logistic Regression, holdout evaluation and confusion counts, LDA, model/report persistence, bounded sample mode, and isolated enriched Parquet staging.

Requires Docker services and data: MinIO must be running and contain Bronze Parquet. First Spark startup needs Maven access for Hudi/Hadoop JAR resolution. The complete end-to-end pipeline has not been validated until those conditions are available.

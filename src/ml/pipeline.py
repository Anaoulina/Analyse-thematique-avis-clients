"""End-to-end Member 3 Bronze-to-enriched-Silver staging pipeline."""

import argparse
import os
from datetime import datetime, timezone

from pyspark.sql import functions as F

from ml.data_reader import read_bronze
from ml.evaluation import evaluate_sentiment, save_label_mapping
from ml.preprocessing import preprocess_reviews
from ml.sentiment_model import add_rating_labels, add_sentiment_predictions, train_sentiment_model
from ml.spark_session import get_spark_session
from ml.splitting import stratified_train_test_split
from ml.tfidf import fit_tfidf
from ml.topic_modeling import (
    assign_dominant_topics,
    describe_topics,
    fit_topic_model,
    save_topic_descriptions,
)
from storage.config import BUCKET_NAME


def run_pipeline(
    sample_limit: int | None = 1000,
    num_topics: int = 5,
    test_fraction: float = 0.2,
    min_df: float = 1.0,
):
    """Train, evaluate, infer, and save models/results in a separate Silver handoff prefix."""
    if not 0.05 <= test_fraction <= 0.5:
        raise ValueError("test_fraction must be between 0.05 and 0.5")
    output_root = os.getenv("ML_OUTPUT_PREFIX", "silver/reviews_m3/enriched/").strip("/")
    artifact_root = os.getenv("ML_ARTIFACT_PREFIX", "silver/reviews_m3/artifacts/").strip("/")
    output_path = f"s3a://{BUCKET_NAME}/{output_root}"
    artifact_path = f"s3a://{BUCKET_NAME}/{artifact_root}"

    spark = get_spark_session()
    bronze = read_bronze(spark, sample_limit=sample_limit)
    base = preprocess_reviews(bronze)
    labelled = add_rating_labels(base)

    train, test = stratified_train_test_split(
        labelled, test_fraction=test_fraction, seed=42
    )
    train = train.cache()
    test = test.cache()
    training_labels = {row["label"] for row in train.select("label").distinct().collect()}
    if training_labels != {0.0, 1.0, 2.0}:
        raise ValueError(
            "The training split must contain all three rating-derived classes; "
            f"found {sorted(training_labels)}. Increase --sample-limit or ingest more varied ratings."
        )
    tfidf_model = fit_tfidf(train)
    train_features = tfidf_model.transform(train).cache()
    test_features = tfidf_model.transform(test).cache()
    classifier = train_sentiment_model(train_features)
    test_predictions = classifier.transform(test_features)
    metrics = evaluate_sentiment(test_predictions, f"{artifact_path}/evaluation")
    save_label_mapping(spark, f"{artifact_path}/sentiment_labels")

    all_features = tfidf_model.transform(base)
    sentiment = add_sentiment_predictions(all_features, classifier)
    vectorizer, lda = fit_topic_model(
        base, num_topics=num_topics, input_col="topic_tokens", min_df=min_df
    )
    topics = describe_topics(vectorizer, lda)
    enriched = assign_dominant_topics(sentiment, vectorizer, lda, input_col="topic_tokens").withColumn(
        "topic_description",
        F.udf(
            lambda topic_id: next((" ".join(item["words"]) for item in topics if item["topic_id"] == topic_id), None),
            "string",
        )(F.col("dominant_topic_id")),
    ).withColumn("processed_timestamp", F.lit(datetime.now(timezone.utc).isoformat()))

    # This is a new, isolated staging prefix under the existing MinIO Silver layer.
    # It does not write over the existing Hudi table or Membre 2 snapshot.
    enriched.write.mode("overwrite").parquet(output_path)
    tfidf_model.write().overwrite().save(f"{artifact_path}/models/tfidf")
    classifier.write().overwrite().save(f"{artifact_path}/models/sentiment")
    vectorizer.write().overwrite().save(f"{artifact_path}/models/topic_vectorizer")
    lda.write().overwrite().save(f"{artifact_path}/models/lda")
    save_topic_descriptions(spark, topics, f"{artifact_path}/topics")

    print(f"Enriched records: {enriched.count()}")
    print(f"Holdout metrics: {metrics}")
    print(f"Enriched Parquet handoff: {output_path}")
    print(f"Models and reports: {artifact_path}")
    train.unpersist()
    test.unpersist()
    train_features.unpersist()
    test_features.unpersist()
    return {"output_path": output_path, "artifact_path": artifact_path, "metrics": metrics, "topics": topics}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample-limit", type=int, default=int(os.getenv("ML_SAMPLE_LIMIT", "1000")),
                        help="Maximum existing Bronze rows to process; use 0 for all available Bronze rows")
    parser.add_argument("--num-topics", type=int, default=int(os.getenv("ML_NUM_TOPICS", "5")))
    parser.add_argument("--test-fraction", type=float, default=0.2)
    parser.add_argument("--min-df", type=float, default=1.0)
    args = parser.parse_args()
    limit = None if args.sample_limit == 0 else args.sample_limit
    run_pipeline(
        sample_limit=limit,
        num_topics=args.num_topics,
        test_fraction=args.test_fraction,
        min_df=args.min_df,
    )


if __name__ == "__main__":
    main()

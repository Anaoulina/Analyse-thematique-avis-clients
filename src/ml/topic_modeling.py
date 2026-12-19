"""Non-negative count-vector LDA topic modeling with review-level assignments."""

import json

from pyspark.ml.clustering import LDA, LDAModel
from pyspark.ml.feature import CountVectorizer, CountVectorizerModel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.linalg import VectorUDT
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _has_nonzero_topic_counts():
    """Return a null-safe predicate for count vectors containing at least one term."""
    counts = vector_to_array(F.col("topic_counts"))
    return F.coalesce(F.array_max(counts) > F.lit(0.0), F.lit(False))


def filter_non_empty_topic_documents(df: DataFrame) -> DataFrame:
    """Drop zero-count documents while retaining the original VectorUDT column."""
    if "topic_counts" not in df.columns:
        raise ValueError("Input DataFrame must include the topic_counts vector column")
    return df.filter(_has_nonzero_topic_counts())


def fit_topic_model(
    df: DataFrame,
    num_topics: int = 5,
    max_iter: int = 20,
    vocab_size: int = 20000,
    input_col: str = "filtered_tokens",
    seed: int = 42,
    min_df: float = 1.0,
):
    """Fit CountVectorizer and LDA with a reproducible seed; return both fitted models."""
    if num_topics < 2:
        raise ValueError("num_topics must be at least 2")
    if input_col not in df.columns:
        raise ValueError(f"Input DataFrame must include the token column {input_col!r}")
    vectorizer = CountVectorizer(
        inputCol=input_col,
        outputCol="topic_counts",
        minDF=min_df,
        vocabSize=vocab_size,
    )
    vectorizer_model: CountVectorizerModel = vectorizer.fit(df)
    if len(vectorizer_model.vocabulary) < num_topics:
        raise ValueError(
            f"LDA requested {num_topics} topics, but the fitted vocabulary has only "
            f"{len(vectorizer_model.vocabulary)} terms. Increase sample size or reduce topic count."
        )
    counts = filter_non_empty_topic_documents(vectorizer_model.transform(df))
    if counts.limit(1).count() == 0:
        raise ValueError("No non-empty token documents are available for LDA")
    lda_model: LDAModel = LDA(
        k=num_topics,
        maxIter=max_iter,
        seed=seed,
        featuresCol="topic_counts",
        topicDistributionCol="topic_distribution",
    ).fit(counts)
    return vectorizer_model, lda_model


def describe_topics(vectorizer_model: CountVectorizerModel, lda_model: LDAModel, words_per_topic: int = 10):
    """Return human-readable topic descriptions based on learned word weights."""
    vocabulary = vectorizer_model.vocabulary
    rows = lda_model.describeTopics(maxTermsPerTopic=words_per_topic).collect()
    return [
        {
            "topic_id": int(row["topic"]),
            "words": [vocabulary[int(index)] for index in row["termIndices"]],
            "weights": [float(weight) for weight in row["termWeights"]],
        }
        for row in rows
    ]


def assign_dominant_topics(
    df: DataFrame,
    vectorizer_model: CountVectorizerModel,
    lda_model: LDAModel,
    input_col: str = "filtered_tokens",
):
    """Append dominant topic ID and its distribution, keeping empty-text rows safe."""
    if input_col not in df.columns:
        raise ValueError(f"Input DataFrame must include the token column {input_col!r}")
    vectorizer_model.setInputCol(input_col)
    with_counts = vectorizer_model.transform(df)
    has_terms = _has_nonzero_topic_counts()
    non_empty = with_counts.filter(has_terms)
    empty = with_counts.filter(~has_terms)
    inferred = lda_model.transform(non_empty)
    distribution_col = "__m3_topic_distribution_array"
    inferred = (
        inferred.withColumn(distribution_col, vector_to_array(F.col("topic_distribution")))
        # SQL array_position accepts the array_max expression and returns the first match.
        .withColumn(
            "dominant_topic_id",
            F.expr(
                f"array_position({distribution_col}, array_max({distribution_col})) - 1"
            ).cast("int"),
        )
        .withColumn("topic_confidence", F.array_max(F.col(distribution_col)))
        .drop(distribution_col)
    )
    empty = (
        empty.withColumn("topic_distribution", F.lit(None).cast(VectorUDT()))
        .withColumn("dominant_topic_id", F.lit(None).cast("int"))
        .withColumn("topic_confidence", F.lit(None).cast("double"))
    )
    return inferred.unionByName(empty)


def save_topic_descriptions(spark, descriptions, output_path: str) -> None:
    payload = [(json.dumps(item, ensure_ascii=False),) for item in descriptions]
    (spark.createDataFrame(payload, ["value"]).coalesce(1).write.mode("overwrite").text(output_path))

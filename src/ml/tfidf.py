"""Reusable Spark MLlib CountVectorizer + IDF feature extraction."""

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import CountVectorizer, IDF
from pyspark.sql import DataFrame


def fit_tfidf(training_df: DataFrame, min_df: float = 1.0, vocab_size: int = 20000) -> PipelineModel:
    """Fit count vocabulary and IDF weights on training data only."""
    count = CountVectorizer(
        inputCol="filtered_tokens", outputCol="term_counts", minDF=min_df, vocabSize=vocab_size
    )
    idf = IDF(inputCol="term_counts", outputCol="features", minDocFreq=1)
    return Pipeline(stages=[count, idf]).fit(training_df)

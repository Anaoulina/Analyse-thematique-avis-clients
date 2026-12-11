"""Null-safe Spark NLP text preparation while retaining original review text."""

from pyspark.ml.feature import StopWordsRemover, Tokenizer
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

GENERIC_TOPIC_TERMS = (
    "one", "like", "really", "get", "well", "great", "good", "easy", "love", "reviews", "purchased",
)
ADDITIONAL_TOPIC_STOPWORDS = (
    "use", "used", "using", "works", "work", "new", "update", "info", "useful", "never", "seem",
    "time", "much", "also", "even", "got", "bought", "product", "amazon", "need", "needed",
)


def preprocess_reviews(df: DataFrame, language: str = "english") -> DataFrame:
    """Create normalized text and token columns; do not discard original fields."""
    if "review_text" not in df.columns:
        raise ValueError("Input DataFrame must include the original review_text column")
    text_without_html = F.regexp_replace(
        F.coalesce(F.col("review_text"), F.lit("")),
        r"(?i)<\s*/?\s*[a-z][^>]*>",
        " ",
    )
    result = df.withColumn(
        "cleaned_text",
        F.trim(
            F.regexp_replace(
                F.regexp_replace(F.lower(text_without_html), r"[^\p{L}\p{N}']+", " "),
                r"\s+", " ",
            )
        ),
    )
    result = Tokenizer(inputCol="cleaned_text", outputCol="tokens").transform(result)
    remover = StopWordsRemover(inputCol="tokens", outputCol="filtered_tokens", caseSensitive=False)
    if language.lower() != "english":
        raise ValueError("Spark MLlib StopWordsRemover currently supports the configured English stopword list only")
    result = remover.transform(result)
    result = result.withColumn(
        "filtered_tokens",
        F.filter(
            F.coalesce(F.col("filtered_tokens"), F.from_json(F.lit("[]"), "array<string>")),
            lambda token: token != "",
        ),
    )
    return result.withColumn(
        "topic_tokens",
        F.filter(
            F.col("filtered_tokens"),
            lambda token: ~token.isin(*(GENERIC_TOPIC_TERMS + ADDITIONAL_TOPIC_STOPWORDS)),
        ),
    )

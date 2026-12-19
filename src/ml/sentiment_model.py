"""Three-class rating-supervised sentiment classification using Spark MLlib."""

from pyspark.ml.classification import LogisticRegression, LogisticRegressionModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

RATING_LABELS = "Ratings 1-2=negative (0), 3=neutral (1), 4-5=positive (2)."
SENTIMENT_NAMES = {0: "negative", 1: "neutral", 2: "positive"}
CLASS_WEIGHT_COLUMN = "class_weight"


def add_inverse_frequency_weights(
    training_df: DataFrame,
    label_col: str = "label",
    weight_col: str = CLASS_WEIGHT_COLUMN,
) -> DataFrame:
    """Add balanced inverse-frequency weights calculated only from this frame."""
    if label_col not in training_df.columns:
        raise ValueError(f"Training DataFrame must include {label_col!r}")
    valid = training_df.filter(F.col(label_col).isin(0.0, 1.0, 2.0))
    counts = valid.groupBy(label_col).count()
    class_count = counts.count()
    if class_count == 0:
        raise ValueError("Cannot calculate class weights from an empty labeled training set")
    total = counts.agg(F.sum("count").alias("total")).first()["total"]
    weights = counts.withColumn(
        weight_col,
        F.lit(float(total) / class_count) / F.col("count"),
    ).select(label_col, weight_col)
    return valid.drop(weight_col).join(weights, on=label_col, how="inner")


def add_rating_labels(df: DataFrame) -> DataFrame:
    """Map numeric ratings to the explicitly documented three-class label scheme."""
    if "rating" not in df.columns:
        raise ValueError("Sentiment training requires the rating column")
    return df.withColumn(
        "label",
        F.when(F.col("rating").between(1.0, 2.0), 0.0)
        .when(F.col("rating") == 3.0, 1.0)
        .when(F.col("rating").between(4.0, 5.0), 2.0)
        .otherwise(F.lit(None).cast("double")),
    ).filter(F.col("label").isNotNull())


def train_sentiment_model(train_df: DataFrame, max_iter: int = 30, reg_param: float = 0.05) -> LogisticRegressionModel:
    """Fit multinomial logistic regression from TF-IDF features."""
    weighted_train = add_inverse_frequency_weights(train_df)
    labels = [row["label"] for row in weighted_train.select("label").distinct().collect()]
    if set(labels) != {0.0, 1.0, 2.0}:
        raise ValueError(
            "Training data must contain negative, neutral, and positive labels (0, 1, 2); "
            f"found {sorted(labels)}. Increase the sample or ingest more varied ratings."
        )
    model = LogisticRegression(
        featuresCol="features", labelCol="label", predictionCol="prediction",
        probabilityCol="probability", maxIter=max_iter, regParam=reg_param,
        family="multinomial", weightCol=CLASS_WEIGHT_COLUMN,
    ).fit(weighted_train)
    return model


def add_sentiment_predictions(df: DataFrame, model: LogisticRegressionModel) -> DataFrame:
    """Append label, named prediction, probability vector and max-class confidence."""
    predicted = model.transform(df)
    to_name = F.udf(lambda value: SENTIMENT_NAMES.get(int(value), "unknown"), "string")
    return (
        predicted.withColumn("sentiment_prediction", to_name(F.col("prediction")))
        .withColumn("sentiment_probability", F.col("probability"))
        .withColumn("sentiment_confidence", F.array_max(vector_to_array(F.col("probability"))))
    )

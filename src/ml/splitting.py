"""Reproducible, per-class train/test splitting for the rating-derived labels."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

SENTIMENT_LABELS = (0.0, 1.0, 2.0)


def stratified_train_test_split(
    df: DataFrame,
    test_fraction: float = 0.2,
    seed: int = 42,
    label_col: str = "label",
    id_col: str = "review_id",
) -> tuple[DataFrame, DataFrame]:
    """Split each present class independently using stable hash ordering.

    Test counts are rounded to the nearest integer per class. Classes with at least
    two rows retain at least one row in each split; singleton classes stay in train.
    Rows with missing or unsupported labels are excluded.
    """
    if not 0.0 < test_fraction < 1.0:
        raise ValueError("test_fraction must be strictly between 0 and 1")
    missing = [name for name in (label_col, id_col) if name not in df.columns]
    if missing:
        raise ValueError("Input DataFrame is missing required columns: " + ", ".join(missing))

    valid = df.filter(F.col(label_col).isin(*SENTIMENT_LABELS))
    class_sizes = (
        valid.groupBy(label_col)
        .count()
        .withColumn(
            "__test_count",
            F.when(
                F.col("count") >= 2,
                F.greatest(
                    F.lit(1),
                    F.least(
                        F.col("count") - 1,
                        F.floor(F.col("count") * F.lit(test_fraction) + F.lit(0.5)).cast("int"),
                    ),
                ),
            ).otherwise(F.lit(0)),
        )
        .select(label_col, "__test_count")
    )
    ordering = Window.partitionBy(label_col).orderBy(
        F.xxhash64(F.lit(seed), F.col(label_col), F.col(id_col)), F.col(id_col)
    )
    ranked = (
        valid.withColumn("__class_row_number", F.row_number().over(ordering))
        .join(class_sizes, on=label_col, how="inner")
    )
    test = ranked.filter(F.col("__class_row_number") <= F.col("__test_count"))
    train = ranked.filter(F.col("__class_row_number") > F.col("__test_count"))
    helpers = ["__class_row_number", "__test_count"]
    return train.drop(*helpers), test.drop(*helpers)

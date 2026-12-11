"""Multiclass evaluation outputs for the held-out sentiment set."""

import json

from pyspark.sql import DataFrame

LABEL_ORDER = (0, 1, 2)
LABEL_NAMES = {0: "negative", 1: "neutral", 2: "positive"}


def compute_evaluation_metrics(predictions: DataFrame) -> dict:
    """Compute complete multiclass metrics, including safe zero-support classes."""
    if "label" not in predictions.columns or "prediction" not in predictions.columns:
        raise ValueError("Predictions must contain label and prediction columns")
    valid = predictions.filter(
        predictions["label"].isin(*LABEL_ORDER)
        & predictions["prediction"].isin(*LABEL_ORDER)
    )
    matrix = [[0 for _ in LABEL_ORDER] for _ in LABEL_ORDER]
    for row in valid.groupBy("label", "prediction").count().collect():
        matrix[int(row["label"])][int(row["prediction"])] = int(row["count"])

    supports = [sum(row) for row in matrix]
    total = sum(supports)
    if total == 0:
        raise ValueError("Cannot evaluate an empty set of valid labeled predictions")
    predicted_counts = [sum(matrix[i][j] for i in LABEL_ORDER) for j in LABEL_ORDER]
    per_class = []
    for label in LABEL_ORDER:
        true_positive = matrix[label][label]
        precision = true_positive / predicted_counts[label] if predicted_counts[label] else 0.0
        recall = true_positive / supports[label] if supports[label] else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        per_class.append({
            "label": label,
            "name": LABEL_NAMES[label],
            "precision": precision,
            "recall": recall,
            "f1": f1,
            "support": supports[label],
        })

    accuracy = sum(matrix[label][label] for label in LABEL_ORDER) / total
    macro_precision = sum(item["precision"] for item in per_class) / len(LABEL_ORDER)
    macro_recall = sum(item["recall"] for item in per_class) / len(LABEL_ORDER)
    macro_f1 = sum(item["f1"] for item in per_class) / len(LABEL_ORDER)
    weighted_precision = sum(item["precision"] * item["support"] for item in per_class) / total
    weighted_recall = sum(item["recall"] * item["support"] for item in per_class) / total
    weighted_f1 = sum(item["f1"] * item["support"] for item in per_class) / total
    metrics = {
        "accuracy": accuracy,
        "precision": weighted_precision,
        "recall": weighted_recall,
        "f1": weighted_f1,
        "weighted_precision": weighted_precision,
        "weighted_recall": weighted_recall,
        "weighted_f1": weighted_f1,
        "macro_precision": macro_precision,
        "macro_recall": macro_recall,
        "macro_f1": macro_f1,
        "always_positive_baseline_accuracy": supports[2] / total,
    }
    confusion_counts = [
        {"actual": actual, "predicted": predicted, "count": matrix[actual][predicted]}
        for actual in LABEL_ORDER
        for predicted in LABEL_ORDER
        if matrix[actual][predicted]
    ]
    return {
        "metrics": metrics,
        "label_order": [LABEL_NAMES[label] for label in LABEL_ORDER],
        "per_class_metrics": per_class,
        "confusion_matrix": matrix,
        "confusion_matrix_counts": confusion_counts,
        "valid_evaluation_rows": total,
    }


def evaluate_sentiment(predictions: DataFrame, output_path: str) -> dict:
    """Evaluate held-out predictions and write the JSON report to S3A."""
    report = compute_evaluation_metrics(predictions)
    spark = predictions.sparkSession
    target = f"{output_path.rstrip('/')}/metrics"
    (spark.createDataFrame([(json.dumps(report, ensure_ascii=False),)], ["value"])
     .coalesce(1).write.mode("overwrite").text(target))
    return report


def save_label_mapping(spark, output_path: str) -> None:
    mapping = [(0.0, "negative"), (1.0, "neutral"), (2.0, "positive")]
    (spark.createDataFrame(mapping, ["label", "sentiment"])
     .coalesce(1).write.mode("overwrite").json(output_path))

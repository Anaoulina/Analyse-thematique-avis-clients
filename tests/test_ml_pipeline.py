"""Small Spark-local tests; they need no Kafka, MinIO, external dataset, or Maven packages."""

import inspect
import os
import unittest
from unittest.mock import DEFAULT, MagicMock, patch

os.environ.setdefault("PYSPARK_PYTHON", "python")

from pyspark.sql import SparkSession
from pyspark.ml.linalg import Vectors
from pyspark.sql.types import StringType, StructField, StructType

from ml.data_reader import validate_bronze_schema
from ml.preprocessing import preprocess_reviews
from ml.evaluation import compute_evaluation_metrics
from ml.pipeline import main as pipeline_main
from ml.sentiment_model import (
    add_inverse_frequency_weights,
    add_rating_labels,
    add_sentiment_predictions,
    train_sentiment_model,
)
from ml.splitting import stratified_train_test_split
from ml.tfidf import fit_tfidf
from ml.topic_modeling import (
    assign_dominant_topics,
    filter_non_empty_topic_documents,
    fit_topic_model,
)


class SparkMLPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("member3-unit-tests")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_bronze_schema_validation(self):
        good = self.spark.createDataFrame([], StructType([
            StructField(name, StringType(), True) for name in
            ("review_json", "source", "batch_id", "ingestion_timestamp", "kafka_topic", "kafka_partition", "kafka_offset")
        ]))
        validate_bronze_schema(good)
        with self.assertRaisesRegex(ValueError, "review_json"):
            validate_bronze_schema(self.spark.createDataFrame([], "wrong STRING"))

    def test_null_empty_and_text_preprocessing_preserves_original(self):
        df = self.spark.createDataFrame(
            [(None,), ("",), ("   ",), ("  Great!!! Battery-life  ",), ("the and of",)],
            ["review_text"],
        )
        rows = preprocess_reviews(df).select("review_text", "cleaned_text", "filtered_tokens").collect()
        for row in rows[:3]:
            self.assertEqual(row["cleaned_text"], "")
            self.assertEqual(row["filtered_tokens"], [])
        self.assertIsNone(rows[0]["review_text"])
        self.assertEqual(rows[3]["review_text"], "  Great!!! Battery-life  ")
        self.assertEqual(rows[3]["cleaned_text"], "great battery life")
        self.assertIn("great", rows[3]["filtered_tokens"])
        self.assertEqual(rows[4]["filtered_tokens"], [])

    def test_preprocessing_removes_html_without_losing_product_terms(self):
        original = "Great<br />sound from <b>USB-C</b> adapter 4K!"
        df = self.spark.createDataFrame([(original,)], ["review_text"])

        row = preprocess_reviews(df).select(
            "review_text", "cleaned_text", "tokens", "filtered_tokens"
        ).first()

        self.assertEqual(row["review_text"], original)
        self.assertEqual(row["cleaned_text"], "great sound from usb c adapter 4k")
        self.assertNotIn("br", row["tokens"])
        self.assertEqual(row["filtered_tokens"], ["great", "sound", "usb", "c", "adapter", "4k"])

    def test_topic_tokens_filter_generic_terms_without_changing_sentiment_tokens(self):
        df = self.spark.createDataFrame(
            [("Great camera is really good",), ("Easy lens setup",)], ["review_text"]
        )
        rows = preprocess_reviews(df).select("filtered_tokens", "topic_tokens").collect()

        self.assertEqual(rows[0]["filtered_tokens"], ["great", "camera", "really", "good"])
        self.assertEqual(rows[0]["topic_tokens"], ["camera"])
        self.assertEqual(rows[1]["filtered_tokens"], ["easy", "lens", "setup"])
        self.assertEqual(rows[1]["topic_tokens"], ["lens", "setup"])

    def test_additional_topic_stopwords_preserve_filtered_and_domain_terms(self):
        original = (
            "use used using works work new update info useful never seem time much also even "
            "got bought product amazon need needed one like really get well great good easy love "
            "reviews purchased sound camera phone price"
        )
        additional = {
            "use", "used", "using", "works", "work", "new", "update", "info", "useful", "never",
            "seem", "time", "much", "also", "even", "got", "bought", "product", "amazon", "need", "needed",
        }
        domain_terms = {"sound", "camera", "phone", "price"}
        df = self.spark.createDataFrame([(original,)], ["review_text"])

        row = preprocess_reviews(df).select(
            "review_text", "filtered_tokens", "topic_tokens"
        ).first()

        self.assertEqual(row["review_text"], original)
        self.assertTrue(additional.issubset(set(row["filtered_tokens"])))
        self.assertTrue(additional.isdisjoint(set(row["topic_tokens"])))
        self.assertTrue({"great", "good", "easy", "reviews", "purchased"}.issubset(set(row["filtered_tokens"])))
        self.assertTrue({"great", "good", "easy", "reviews", "purchased"}.isdisjoint(set(row["topic_tokens"])))
        self.assertTrue(domain_terms.issubset(set(row["filtered_tokens"])))
        self.assertTrue(domain_terms.issubset(set(row["topic_tokens"])))

    def test_pipeline_cli_passes_custom_min_df_to_run_pipeline(self):
        names = (
            "get_spark_session", "read_bronze", "preprocess_reviews", "add_rating_labels",
            "stratified_train_test_split", "fit_tfidf", "train_sentiment_model",
            "evaluate_sentiment", "save_label_mapping", "add_sentiment_predictions",
            "fit_topic_model", "describe_topics", "assign_dominant_topics",
            "save_topic_descriptions",
        )
        train = MagicMock()
        test = MagicMock()
        train.cache.return_value = train
        test.cache.return_value = test
        train.select.return_value.distinct.return_value.collect.return_value = [
            {"label": label} for label in (0.0, 1.0, 2.0)
        ]
        tfidf_model = MagicMock()
        train_features = MagicMock()
        test_features = MagicMock()
        train_features.cache.return_value = train_features
        test_features.cache.return_value = test_features
        tfidf_model.transform.side_effect = lambda frame: (
            train_features if frame is train else test_features
        )
        enriched = MagicMock()
        enriched.withColumn.return_value = enriched

        with patch.multiple("ml.pipeline", **{name: DEFAULT for name in names}) as mocks:
            mocks["stratified_train_test_split"].return_value = (train, test)
            mocks["fit_tfidf"].return_value = tfidf_model
            mocks["assign_dominant_topics"].return_value = enriched
            mocks["describe_topics"].return_value = []
            mocks["fit_topic_model"].return_value = (MagicMock(), MagicMock())
            mocks["train_sentiment_model"].return_value = MagicMock()
            with patch("sys.argv", ["pipeline.py", "--min-df", "0.01"]):
                pipeline_main()

        mocks["fit_topic_model"].assert_called_once_with(
            mocks["preprocess_reviews"].return_value,
            num_topics=5,
            input_col="topic_tokens",
            min_df=0.01,
        )

    def test_topic_models_use_configured_tokens_and_tfidf_keeps_filtered_tokens(self):
        df = self.spark.createDataFrame(
            [
                ("r1", ["great", "camera", "lens"], ["camera", "lens"]),
                ("r2", ["good", "lens", "zoom"], ["lens", "zoom"]),
                ("r3", ["easy", "speaker", "sound"], ["speaker", "sound"]),
                ("r4", ["really", "sound", "audio"], ["sound", "audio"]),
                ("empty", ["great", "good"], []),
            ],
            ["review_id", "filtered_tokens", "topic_tokens"],
        )

        tfidf_model = fit_tfidf(df)
        sentiment_features = tfidf_model.transform(df)
        self.assertEqual(tfidf_model.stages[0].getInputCol(), "filtered_tokens")
        self.assertIn("great", tfidf_model.stages[0].vocabulary)
        self.assertGreater(sentiment_features.where("review_id = 'empty'").first()["features"].numNonzeros(), 0)

        vectorizer, lda_model = fit_topic_model(
            df,
            num_topics=2,
            max_iter=2,
            vocab_size=20,
            input_col="topic_tokens",
            seed=2718,
            min_df=0.01,
        )
        self.assertEqual(vectorizer.getInputCol(), "topic_tokens")
        self.assertEqual(vectorizer.getMinDF(), 0.01)
        self.assertEqual(inspect.signature(fit_topic_model).parameters["min_df"].default, 1.0)
        self.assertEqual(set(vectorizer.vocabulary), {"camera", "lens", "zoom", "speaker", "sound", "audio"})
        self.assertEqual(lda_model.getSeed(), 2718)
        self.assertEqual(inspect.signature(fit_topic_model).parameters["seed"].default, 42)
        assignments = assign_dominant_topics(df, vectorizer, lda_model, input_col="topic_tokens")
        self.assertEqual(assignments.count(), df.count())
        empty = assignments.where("review_id = 'empty'").first()
        self.assertIsNone(empty["dominant_topic_id"])
        self.assertIsNone(empty["topic_distribution"])

    def test_rating_label_mapping(self):
        df = self.spark.createDataFrame([(1.0,), (2.0,), (3.0,), (4.0,), (5.0,), (None,)], ["rating"])
        labels = [row["label"] for row in add_rating_labels(df).orderBy("rating").collect()]
        self.assertEqual(labels, [0.0, 0.0, 1.0, 2.0, 2.0])

    def test_multiclass_classifier_emits_probability_and_named_prediction(self):
        rows = [
            (0.0, Vectors.dense([2.0, 0.0, 0.0])),
            (0.0, Vectors.dense([1.5, 0.0, 0.0])),
            (1.0, Vectors.dense([0.0, 2.0, 0.0])),
            (1.0, Vectors.dense([0.0, 1.5, 0.0])),
            (2.0, Vectors.dense([0.0, 0.0, 2.0])),
            (2.0, Vectors.dense([0.0, 0.0, 1.5])),
        ]
        df = self.spark.createDataFrame(rows, ["label", "features"])
        model = train_sentiment_model(df, max_iter=5)
        result = add_sentiment_predictions(df, model).first()
        self.assertIn(result["sentiment_prediction"], {"negative", "neutral", "positive"})
        self.assertEqual(len(result["sentiment_probability"]), 3)
        self.assertAlmostEqual(result["sentiment_confidence"], max(result["sentiment_probability"]))
        self.assertEqual(model.getWeightCol(), "class_weight")

    def test_stratified_split_is_reproducible_disjoint_and_per_class(self):
        rows = [
            (f"r-{label}-{i}", float(label))
            for label, count in ((0, 7), (1, 5), (2, 13))
            for i in range(count)
        ] + [("missing", None), ("unsupported", 3.0)]
        df = self.spark.createDataFrame(rows, ["review_id", "label"])

        train, test = stratified_train_test_split(df, test_fraction=0.2, seed=42)
        train_again, test_again = stratified_train_test_split(df, test_fraction=0.2, seed=42)
        train_ids = {row["review_id"] for row in train.select("review_id").collect()}
        test_ids = {row["review_id"] for row in test.select("review_id").collect()}
        train_again_ids = {row["review_id"] for row in train_again.select("review_id").collect()}
        test_again_ids = {row["review_id"] for row in test_again.select("review_id").collect()}
        test_counts = {int(row["label"]): row["count"] for row in test.groupBy("label").count().collect()}

        self.assertEqual(test_counts, {0: 1, 1: 1, 2: 3})
        self.assertFalse(train_ids & test_ids)
        self.assertEqual(train_ids | test_ids, {f"r-{label}-{i}" for label, count in ((0, 7), (1, 5), (2, 13)) for i in range(count)})
        self.assertEqual(train_ids, train_again_ids)
        self.assertEqual(test_ids, test_again_ids)

    def test_inverse_frequency_weights_use_only_provided_training_rows(self):
        df = self.spark.createDataFrame(
            [(0.0,), (0.0,), (1.0,), (2.0,), (None,), (9.0,)], ["label"]
        )

        weighted = add_inverse_frequency_weights(df)
        weights = {
            int(row["label"]): row["class_weight"]
            for row in weighted.select("label", "class_weight").distinct().collect()
        }

        self.assertAlmostEqual(weights[0], 2.0 / 3.0)
        self.assertAlmostEqual(weights[1], 4.0 / 3.0)
        self.assertAlmostEqual(weights[2], 4.0 / 3.0)
        self.assertEqual(weighted.count(), 4)

    def test_evaluation_reports_all_classes_macro_weighted_and_baseline_metrics(self):
        rows = (
            [(0.0, 0.0)] * 2 + [(0.0, 2.0)]
            + [(1.0, 2.0)] * 2
            + [(2.0, 2.0)] * 4 + [(2.0, 1.0)]
        )
        df = self.spark.createDataFrame(rows, ["label", "prediction"])

        report = compute_evaluation_metrics(df)
        metrics = report["metrics"]
        by_label = {item["label"]: item for item in report["per_class_metrics"]}

        self.assertEqual(report["valid_evaluation_rows"], 10)
        self.assertEqual(report["confusion_matrix"], [[2, 0, 1], [0, 0, 2], [0, 1, 4]])
        self.assertAlmostEqual(metrics["accuracy"], 0.6)
        self.assertAlmostEqual(metrics["macro_precision"], (1.0 + 0.0 + 4.0 / 7.0) / 3.0)
        self.assertAlmostEqual(metrics["macro_recall"], (2.0 / 3.0 + 0.0 + 0.8) / 3.0)
        self.assertAlmostEqual(metrics["macro_f1"], (0.8 + 0.0 + 2.0 / 3.0) / 3.0)
        self.assertAlmostEqual(metrics["weighted_precision"], 41.0 / 70.0)
        self.assertAlmostEqual(metrics["weighted_recall"], 0.6)
        self.assertAlmostEqual(metrics["weighted_f1"], 0.8 * 0.3 + (2.0 / 3.0) * 0.5)
        self.assertAlmostEqual(metrics["always_positive_baseline_accuracy"], 0.5)
        self.assertEqual(by_label[1]["support"], 2)
        self.assertEqual(by_label[1]["f1"], 0.0)

    def test_evaluation_handles_missing_class_and_invalid_labels(self):
        df = self.spark.createDataFrame(
            [(0.0, 0.0), (2.0, 2.0), (None, 2.0), (1.0, 7.0)],
            ["label", "prediction"],
        )

        report = compute_evaluation_metrics(df)

        self.assertEqual(report["valid_evaluation_rows"], 2)
        self.assertEqual(report["confusion_matrix"], [[1, 0, 0], [0, 0, 0], [0, 0, 1]])
        self.assertEqual(report["per_class_metrics"][1]["support"], 0)
        self.assertEqual(report["per_class_metrics"][1]["precision"], 0.0)
        self.assertEqual(report["per_class_metrics"][1]["recall"], 0.0)

    def test_lda_filters_zero_count_vectors_not_vectors_with_dimensions(self):
        rows = [
            ("all-zero-sparse", Vectors.sparse(4, [], [])),
            ("all-zero-dense", Vectors.dense([0.0, 0.0, 0.0, 0.0])),
            ("has-term", Vectors.sparse(4, [2], [1.0])),
        ]
        df = self.spark.createDataFrame(rows, ["review_id", "topic_counts"])

        kept_ids = [row["review_id"] for row in filter_non_empty_topic_documents(df).collect()]

        self.assertEqual(kept_ids, ["has-term"])

    def test_dominant_topic_uses_first_index_when_distribution_is_tied(self):
        rows = [
            (
                "tie", Vectors.sparse(3, [1], [1.0]),
                Vectors.dense([0.6, 0.6, 0.2]),
            ),
            (
                "empty", Vectors.sparse(3, [], []),
                Vectors.dense([0.2, 0.5, 0.3]),
            ),
        ]
        df = self.spark.createDataFrame(
            rows, ["review_id", "topic_counts", "topic_distribution"]
        )

        class IdentityModel:
            def setInputCol(self, input_col):
                self.input_col = input_col
                return self

            def transform(self, frame):
                return frame

        result = assign_dominant_topics(
            df, IdentityModel(), IdentityModel(), input_col="topic_counts"
        )
        by_id = {row["review_id"]: row for row in result.collect()}

        self.assertEqual(by_id["tie"]["dominant_topic_id"], 0)
        self.assertAlmostEqual(by_id["tie"]["topic_confidence"], 0.6)
        self.assertEqual(list(by_id["tie"]["topic_distribution"]), [0.6, 0.6, 0.2])
        self.assertIsNone(by_id["empty"]["dominant_topic_id"])
        self.assertIsNone(by_id["empty"]["topic_confidence"])
        self.assertIn("topic_distribution", result.columns)
        self.assertNotIn("__m3_topic_distribution_array", result.columns)


if __name__ == "__main__":
    unittest.main()

"""Unit tests for src/analytics/ml_gold_metrics.py (no live MinIO/Spark required)."""

import sys
import unittest
from pathlib import Path

import pandas as pd

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from analytics.ml_gold_metrics import (
    compute_all_ml_gold_tables,
    compute_ml_sentiment_distribution,
    compute_ml_sentiment_per_product,
    compute_ml_sentiment_per_topic,
    compute_ml_temporal_sentiment,
    compute_ml_topic_frequency,
)


class MLGoldMetricsTests(unittest.TestCase):
    def _sample_silver(self) -> pd.DataFrame:
        return pd.DataFrame([
            {
                "review_id": "r1",
                "product_id": "P1",
                "rating": 5.0,
                "timestamp": 1672531200000,  # 2023-01
                "m3_sentiment_prediction": "positive",
                "m3_sentiment_confidence": 0.92,
                "m3_dominant_topic_id": 0,
                "m3_topic_description": "sound audio bass battery",
            },
            {
                "review_id": "r2",
                "product_id": "P1",
                "rating": 1.0,
                "timestamp": 1672617600000,  # 2023-01
                "m3_sentiment_prediction": "negative",
                "m3_sentiment_confidence": 0.85,
                "m3_dominant_topic_id": 1,
                "m3_topic_description": "cable charger port broken",
            },
            {
                "review_id": "r3",
                "product_id": "P2",
                "rating": 3.0,
                "timestamp": 1675209600000,  # 2023-02
                "m3_sentiment_prediction": "neutral",
                "m3_sentiment_confidence": 0.60,
                "m3_dominant_topic_id": 0,
                "m3_topic_description": "sound audio bass battery",
            },
            {
                "review_id": "r4",
                "product_id": "P2",
                "rating": 4.0,
                "timestamp": 1675296000000,  # 2023-02
                "m3_sentiment_prediction": "positive",
                "m3_sentiment_confidence": 0.80,
                "m3_dominant_topic_id": None,  # empty topic tokens
                "m3_topic_description": None,
            },
            {
                "review_id": "r5-unmatched",
                "product_id": "P3",
                "rating": 5.0,
                "timestamp": 1675382400000,  # 2023-02
                "m3_sentiment_prediction": None,
                "m3_sentiment_confidence": None,
                "m3_dominant_topic_id": None,
                "m3_topic_description": None,
            },
        ])

    def test_sentiment_distribution_counts_and_unmatched_tracking(self):
        df = self._sample_silver()
        dist = compute_ml_sentiment_distribution(df, timestamp_iso="2026-12-16T00:00:00+00:00")
        by_sent = dist.set_index("sentiment")

        self.assertEqual(int(by_sent.loc["positif", "count"]), 2)
        self.assertEqual(int(by_sent.loc["neutre", "count"]), 1)
        self.assertEqual(int(by_sent.loc["négatif", "count"]), 1)
        self.assertAlmostEqual(float(by_sent.loc["positif", "share_pct"]), 50.0)
        self.assertTrue((dist["ml_predicted_rows"] == 4).all())
        self.assertTrue((dist["total_silver_rows"] == 5).all())

    def test_topic_frequency_and_sentiment_per_topic(self):
        df = self._sample_silver()
        freq = compute_ml_topic_frequency(df, timestamp_iso="2026-12-16T00:00:00+00:00")
        self.assertEqual(len(freq), 2)
        self.assertTrue((freq["ml_predicted_rows"] == 4).all())
        self.assertTrue((freq["ml_topic_rows"] == 3).all())

        by_topic = freq.set_index("topic_id")
        self.assertEqual(int(by_topic.loc[0, "total_reviews"]), 2)
        self.assertEqual(by_topic.loc[0, "top_words"], "sound audio bass battery")

        sent_topic = compute_ml_sentiment_per_topic(df, timestamp_iso="2026-12-16T00:00:00+00:00")
        s_by_topic = sent_topic.set_index("topic_id")
        self.assertEqual(int(s_by_topic.loc[0, "positive_count"]), 1)
        self.assertEqual(int(s_by_topic.loc[0, "neutral_count"]), 1)
        self.assertEqual(int(s_by_topic.loc[0, "negative_count"]), 0)
        self.assertEqual(s_by_topic.loc[1, "dominant_sentiment"], "négatif")

    def test_sentiment_per_product_and_temporal(self):
        df = self._sample_silver()
        prod = compute_ml_sentiment_per_product(df).set_index("product_id")
        self.assertNotIn("P3", prod.index)  # unmatched row excluded from ML aggregations
        self.assertEqual(int(prod.loc["P1", "total_reviews"]), 2)
        self.assertAlmostEqual(float(prod.loc["P1", "satisfaction_rate_pct"]), 50.0)
        self.assertEqual(int(prod.loc["P1", "ml_predicted_rows"]), 4)

        temp = compute_ml_temporal_sentiment(df).set_index("period")
        self.assertEqual(list(temp.index), ["2023-01", "2023-02"])
        self.assertEqual(int(temp.loc["2023-01", "positive_count"]), 1)
        self.assertEqual(int(temp.loc["2023-01", "negative_count"]), 1)
        self.assertEqual(int(temp.loc["2023-02", "neutral_count"]), 1)
        self.assertEqual(int(temp.loc["2023-02", "positive_count"]), 1)
        self.assertTrue((temp["ml_predicted_rows"] == 4).all())

    def test_compute_all_tables_and_error_cases(self):
        tables = compute_all_ml_gold_tables(self._sample_silver())
        self.assertEqual(
            set(tables.keys()),
            {
                "sentiment_distribution.parquet",
                "topic_frequency.parquet",
                "sentiment_per_topic.parquet",
                "sentiment_per_product.parquet",
                "temporal_sentiment.parquet",
            },
        )

        # Missing enrichment columns
        bad = pd.DataFrame([{"review_id": "r1", "product_id": "P1", "rating": 5.0, "timestamp": 1672531200000}])
        with self.assertRaisesRegex(ValueError, "missing M3 enrichment columns"):
            compute_all_ml_gold_tables(bad)

        # Zero ML predictions
        no_pred = self._sample_silver().iloc[[4]]
        with self.assertRaisesRegex(ValueError, "0 rows with valid M3 sentiment"):
            compute_all_ml_gold_tables(no_pred)


if __name__ == "__main__":
    unittest.main()

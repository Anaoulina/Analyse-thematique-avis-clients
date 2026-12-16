"""Unit tests for src/quality/checks.py (no live Kafka/MinIO/Spark required)."""

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pandas as pd

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from quality.checks import (
    ML_METRICS_FILES,
    SKIP_EXIT_CODE,
    main as quality_main,
    validate_bronze_data,
    validate_gold_dataframes,
    validate_silver_dataframe,
)


class QualityChecksTests(unittest.TestCase):
    def test_validate_bronze_data_passes_and_rejects_invalid(self):
        good_df = pd.DataFrame([
            {
                "review_json": "{}",
                "source": "amazon",
                "batch_id": "b1",
                "ingestion_timestamp": "2026-01-01T00:00:00Z",
                "kafka_topic": "avis",
                "kafka_partition": 0,
                "kafka_offset": 1,
            }
        ])
        res = validate_bronze_data([good_df])
        self.assertEqual(res["parquet_files"], 1)
        self.assertEqual(res["total_rows"], 1)

        with self.assertRaisesRegex(ValueError, "no Parquet objects"):
            validate_bronze_data([])

        with self.assertRaisesRegex(ValueError, "missing required columns"):
            validate_bronze_data([good_df.drop(columns=["review_json"])])

        with self.assertRaisesRegex(ValueError, "total row count is 0"):
            validate_bronze_data([good_df.iloc[0:0]])

    def test_validate_silver_dataframe_rules_and_hudi_match(self):
        df = pd.DataFrame([
            {"review_id": "r1", "product_id": "p1", "rating": 5.0, "sentiment": "positif"},
            {"review_id": "r2", "product_id": "p2", "rating": 2.0, "sentiment": "négatif"},
            {"review_id": "r3", "product_id": "p1", "rating": 3.0, "sentiment": "neutre"},
        ])
        res = validate_silver_dataframe(df, hudi_row_count=3, hudi_commits_count=1)
        self.assertEqual(res["silver_rows"], 3)
        self.assertEqual(res["unique_products"], 2)

        # Duplicate review_id
        dup = pd.concat([df, df.iloc[[0]]], ignore_index=True)
        with self.assertRaisesRegex(ValueError, "duplicate review_id"):
            validate_silver_dataframe(dup)

        # Null product_id
        bad_prod = df.copy()
        bad_prod.loc[0, "product_id"] = None
        with self.assertRaisesRegex(ValueError, "null or empty product_id"):
            validate_silver_dataframe(bad_prod)

        # Rating out of bounds
        bad_rating = df.copy()
        bad_rating.loc[0, "rating"] = 6.0
        with self.assertRaisesRegex(ValueError, "outside \\[1, 5\\]"):
            validate_silver_dataframe(bad_rating)

        # Invalid sentiment
        bad_sent = df.copy()
        bad_sent.loc[0, "sentiment"] = "positive"
        with self.assertRaisesRegex(ValueError, "invalid sentiments"):
            validate_silver_dataframe(bad_sent)

        # Hudi mismatch / missing commits
        with self.assertRaisesRegex(ValueError, "no completed commits"):
            validate_silver_dataframe(df, hudi_row_count=3, hudi_commits_count=0)

        with self.assertRaisesRegex(ValueError, "does not match snapshot"):
            validate_silver_dataframe(df, hudi_row_count=2, hudi_commits_count=1)

    def test_validate_gold_dataframes_arithmetic_freshness_and_ml(self):
        now = datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc)
        now_iso = now.isoformat()

        prod_df = pd.DataFrame([
            {
                "product_id": "p1",
                "total_reviews": 3,
                "positive_count": 2,
                "negative_count": 1,
                "neutral_count": 0,
                "last_updated": now_iso,
            },
            {
                "product_id": "p2",
                "total_reviews": 2,
                "positive_count": 1,
                "negative_count": 0,
                "neutral_count": 1,
                "last_updated": now_iso,
            },
        ])
        theme_df = pd.DataFrame([
            {
                "theme": "qualité",
                "total_reviews": 4,
                "positive_count": 3,
                "negative_count": 0,
                "neutral_count": 1,
                "last_updated": now_iso,
            },
            {
                "theme": "prix",
                "total_reviews": 1,
                "positive_count": 0,
                "negative_count": 1,
                "neutral_count": 0,
                "last_updated": now_iso,
            },
        ])
        temporal_df = pd.DataFrame([
            {
                "period": "2023-01",
                "total_reviews": 5,
                "positive_count": 3,
                "negative_count": 1,
                "neutral_count": 1,
                "last_updated": now_iso,
            }
        ])
        ml_tables = {
            name: pd.DataFrame([{"ml_predicted_rows": 5, "last_updated": now_iso}])
            for name in ML_METRICS_FILES
        }

        res = validate_gold_dataframes(
            product_df=prod_df,
            theme_df=theme_df,
            temporal_df=temporal_df,
            silver_row_count=5,
            ml_tables=ml_tables,
            hudi_product_rows=2,
            hudi_product_commits=1,
            hudi_theme_rows=2,
            hudi_theme_commits=1,
            run_started_at=now - timedelta(seconds=30),
            now_utc=now,
        )
        self.assertEqual(res["silver_rows"], 5)

        # Arithmetic mismatch
        bad_prod = prod_df.copy()
        bad_prod.loc[0, "positive_count"] = 99
        with self.assertRaisesRegex(ValueError, "positive \\+ negative \\+ neutral != total_reviews"):
            validate_gold_dataframes(bad_prod, theme_df, temporal_df, silver_row_count=5, now_utc=now)

        # Theme total != silver_row_count
        with self.assertRaisesRegex(ValueError, "theme_metrics sum"):
            validate_gold_dataframes(prod_df, theme_df, temporal_df, silver_row_count=6, now_utc=now)

        # Stale last_updated
        stale_prod = prod_df.copy()
        stale_prod["last_updated"] = (now - timedelta(hours=2)).isoformat()
        with self.assertRaisesRegex(ValueError, "stale last_updated"):
            validate_gold_dataframes(
                stale_prod,
                theme_df,
                temporal_df,
                silver_row_count=5,
                run_started_at=now - timedelta(minutes=5),
                now_utc=now,
            )

    def test_cli_bronze_has_data_skip_and_force_ingest(self):
        with patch("quality.checks.list_bronze_parquet_objects", return_value=["bronze/reviews/a.parquet"]):
            self.assertEqual(quality_main(["bronze-has-data", "--force-ingest", "false"]), SKIP_EXIT_CODE)
            self.assertEqual(quality_main(["bronze-has-data", "--force-ingest", "true"]), 0)

        with patch("quality.checks.list_bronze_parquet_objects", return_value=[]):
            self.assertEqual(quality_main(["bronze-has-data", "--force-ingest", "false"]), 0)


if __name__ == "__main__":
    unittest.main()

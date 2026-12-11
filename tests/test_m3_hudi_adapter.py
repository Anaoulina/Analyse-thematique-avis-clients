"""Spark-local tests for M3 enrichment matching and Hudi payload safety."""

import io
import os
import unittest
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
os.environ.setdefault("PYSPARK_PYTHON", "python")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from storage.silver.m3_hudi_adapter import (
    ENRICHMENT_COLUMNS,
    SILVER_COLUMNS,
    SILVER_ENRICHED_COLUMNS,
    SILVER_TYPES,
    _verify_readback,
    _validate_existing_snapshot,
    build_hudi_payload,
    match_m3_to_hudi,
    validate_then_write,
    validate_silver_schema,
)


BASE_SCHEMA = StructType([
    StructField(name, type_class(), name != "sentiment")
    for name, type_class in SILVER_TYPES.items()
])
M3_SCHEMA = StructType([
    StructField("review_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("rating", DoubleType(), True),
    StructField("timestamp", LongType(), True),
    StructField("product_id", StringType(), True),
    StructField("sentiment_prediction", StringType(), True),
    StructField("sentiment_confidence", DoubleType(), True),
    StructField("dominant_topic_id", IntegerType(), True),
    StructField("topic_description", StringType(), True),
])
class M3HudiAdapterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("m3-hudi-adapter-tests")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "2")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def hudi_rows(self, rows=None):
        rows = rows or [(
            "m2-r1", "p1", "u1", 5.0, "M2 title", "M2 review", "positif",
            "prix", 100, 0, True, "avis", 0, 1, "b1", "ingest1", "processed1",
        )]
        return self.spark.createDataFrame(rows, BASE_SCHEMA)

    def m3_rows(self, rows=None):
        rows = rows or [(
            "m3-r1", "u1", 5.0, 100, "p1", "positive", 0.91, 2, "sound camera price",
        )]
        return self.spark.createDataFrame(rows, M3_SCHEMA)

    def test_composite_match_preserves_canonical_hudi_id_and_maps_enrichment(self):
        payload, report = match_m3_to_hudi(self.m3_rows(), self.hudi_rows())
        row = payload.first()
        self.assertEqual(row.review_id, "m2-r1")
        self.assertEqual(row.sentiment, "positif")
        self.assertEqual(row.theme, "prix")
        self.assertEqual(row.m3_sentiment_prediction, "positive")
        self.assertEqual(row.m3_sentiment_confidence, 0.91)
        self.assertEqual(row.m3_dominant_topic_id, 2)
        self.assertEqual(row.m3_topic_description, "sound camera price")
        self.assertEqual(tuple(payload.columns), SILVER_ENRICHED_COLUMNS)
        self.assertEqual(report["matched_rows"], 1)
        self.assertEqual(report["composite_matches_with_different_review_id"], 1)

    def test_matching_ids_are_validated_and_reported(self):
        m3 = self.m3_rows([("m2-r1", "u1", 5.0, 100, "p1", "positive", 0.91, 2, "sound")])
        _, report = match_m3_to_hudi(m3, self.hudi_rows())
        self.assertEqual(report["matched_rows"], 1)
        self.assertEqual(report["composite_matches_with_different_review_id"], 0)

    def test_same_id_with_product_or_timestamp_mismatch_is_rejected(self):
        bad_product = self.m3_rows([("m2-r1", "u1", 5.0, 100, "wrong", "positive", 0.91, 2, "sound")])
        with self.assertRaisesRegex(ValueError, "conflicting composite identity"):
            build_hudi_payload(bad_product, self.hudi_rows())
        bad_time = self.m3_rows([("m2-r1", "u1", 5.0, 101, "p1", "positive", 0.91, 2, "sound")])
        with self.assertRaisesRegex(ValueError, "conflicting composite identity|mismatched timestamp"):
            build_hudi_payload(bad_time, self.hudi_rows())

    def test_different_ids_with_a_product_or_timestamp_near_match_are_rejected(self):
        bad_product = self.m3_rows([("different", "u1", 5.0, 100, "wrong", "positive", 0.91, 2, "sound")])
        with self.assertRaisesRegex(ValueError, "mismatched product_id"):
            build_hudi_payload(bad_product, self.hudi_rows())
        bad_time = self.m3_rows([("different", "u1", 5.0, 101, "p1", "positive", 0.91, 2, "sound")])
        with self.assertRaisesRegex(ValueError, "mismatched timestamp"):
            build_hudi_payload(bad_time, self.hudi_rows())

    def test_duplicate_ids_and_composite_keys_are_rejected(self):
        duplicate_id = self.m3_rows([
            ("x", "u1", 5.0, 100, "p1", "positive", 0.9, 1, "a"),
            ("x", "u2", 4.0, 101, "p2", "negative", 0.8, 2, "b"),
        ])
        with self.assertRaisesRegex(ValueError, "duplicate review_id"):
            build_hudi_payload(duplicate_id, self.hudi_rows())
        duplicate_composite = self.m3_rows([
            ("x", "u1", 5.0, 100, "p1", "positive", 0.9, 1, "a"),
            ("y", "u1", 5.0, 100, "p1", "positive", 0.8, 1, "a"),
        ])
        with self.assertRaisesRegex(ValueError, "duplicate composite keys"):
            build_hudi_payload(duplicate_composite, self.hudi_rows())

        duplicate_hudi_composite = self.hudi_rows([
            ("h1", "p1", "u1", 5.0, "t", "x", "positif", "prix", 100, 0, True, "avis", 0, 1, "b", "i", "p"),
            ("h2", "p1", "u1", 5.0, "t", "x", "positif", "prix", 100, 0, True, "avis", 0, 1, "b", "i", "p"),
        ])
        with self.assertRaisesRegex(ValueError, "duplicate composite keys"):
            build_hudi_payload(self.m3_rows(), duplicate_hudi_composite)

    def test_null_id_and_null_or_invalid_prediction_are_rejected(self):
        null_id = self.spark.createDataFrame(
            [(None, "u1", 5.0, 100, "p1", "positive", 0.9, 1, "sound")], M3_SCHEMA
        )
        with self.assertRaisesRegex(ValueError, "null or empty"):
            build_hudi_payload(null_id, self.hudi_rows())
        null_prediction = self.spark.createDataFrame(
            [("m3-r1", "u1", 5.0, 100, "p1", None, 0.9, 1, "sound")], M3_SCHEMA
        )
        with self.assertRaisesRegex(ValueError, "null or empty|missing or unsupported"):
            build_hudi_payload(null_prediction, self.hudi_rows())
        invalid_prediction = self.m3_rows([("m3-r1", "u1", 5.0, 100, "p1", "mixed", 0.9, 1, "sound")])
        with self.assertRaisesRegex(ValueError, "unsupported sentiment"):
            build_hudi_payload(invalid_prediction, self.hudi_rows())
        invalid_confidence = self.m3_rows([("m3-r1", "u1", 5.0, 100, "p1", "positive", 1.1, 1, "sound")])
        with self.assertRaisesRegex(ValueError, "confidence must be between"):
            build_hudi_payload(invalid_confidence, self.hudi_rows())
        missing_topic_description = self.m3_rows([("m3-r1", "u1", 5.0, 100, "p1", "positive", 0.9, 1, None)])
        with self.assertRaisesRegex(ValueError, "topic_description is required"):
            build_hudi_payload(missing_topic_description, self.hudi_rows())

    def test_existing_m2_fields_are_preserved(self):
        payload = build_hudi_payload(self.m3_rows(), self.hudi_rows())
        row = payload.first()
        self.assertEqual(row.review_title, "M2 title")
        self.assertEqual(row.review_text, "M2 review")
        self.assertEqual(row.sentiment, "positif")
        self.assertEqual(row.theme, "prix")
        self.assertEqual(row.kafka_offset, 1)

    def test_unmatched_hudi_rows_are_reported_and_not_in_payload(self):
        hudi = self.hudi_rows([
            ("m2-r1", "p1", "u1", 5.0, "title1", "text1", "positif", "prix", 100, 0, True, "avis", 0, 1, "b1", "i1", "p1"),
            ("hudi-only", "p2", "u2", 3.0, "title2", "text2", "neutre", "qualité", 200, 0, True, "avis", 0, 2, "b2", "i2", "p2"),
        ])
        payload, report = match_m3_to_hudi(self.m3_rows(), hudi)
        self.assertEqual(payload.count(), 1)
        self.assertEqual(report["hudi_unmatched_rows_preserved"], 1)
        self.assertEqual(report["m3_unmatched_rows"], 0)
        self.assertNotIn("hudi-only", {row.review_id for row in payload.collect()})

    def test_unmatched_m3_rows_are_reported_not_silently_inserted(self):
        batch = self.m3_rows([
            ("m3-r1", "u1", 5.0, 100, "p1", "positive", 0.9, 1, "sound"),
            ("new-id", "new-user", 2.0, 300, "new-product", "negative", 0.8, 0, "topic"),
        ])
        payload, report = match_m3_to_hudi(batch, self.hudi_rows())
        self.assertEqual(payload.count(), 1)
        self.assertEqual(report["m3_unmatched_rows"], 1)
        self.assertEqual(report["matched_rows"], 1)
        no_match, no_match_report = match_m3_to_hudi(
            batch.filter("review_id = 'new-id'"), self.hudi_rows()
        )
        self.assertEqual(no_match.count(), 0)
        self.assertEqual(no_match_report["m3_unmatched_rows"], 1)

    def test_equal_timestamp_conflicts_abort_on_rerun(self):
        initial = build_hudi_payload(self.m3_rows(), self.hudi_rows())
        conflicting = self.m3_rows([("m3-r1", "u1", 5.0, 100, "p1", "negative", 0.91, 2, "sound camera price")])
        with self.assertRaisesRegex(ValueError, "Conflicting M3 enrichment"):
            build_hudi_payload(conflicting, initial)
        same = build_hudi_payload(self.m3_rows(), initial)
        self.assertEqual(same.first().review_id, "m2-r1")

    def test_validation_failure_never_invokes_writer(self):
        writer = Mock()
        invalid = self.m3_rows([("m3-r1", "u1", 5.0, 100, "p1", "unknown", 0.9, 1, "sound")])
        with self.assertRaises(ValueError):
            validate_then_write(invalid, self.hudi_rows(), writer)
        writer.assert_not_called()
        unmatched = self.m3_rows([("new", "new-user", 1.0, 300, "new-product", "negative", 0.8, 1, "x")])
        with self.assertRaisesRegex(ValueError, "No M3 reviews match"):
            validate_then_write(unmatched, self.hudi_rows(), writer)
        writer.assert_not_called()

    def test_readback_verification_checks_matched_and_unmatched_rows(self):
        m3 = self.m3_rows()
        before = self.hudi_rows([
            ("m2-r1", "p1", "u1", 5.0, "title1", "text1", "positif", "prix", 100, 0, True, "avis", 0, 1, "b1", "i1", "p1"),
            ("hudi-only", "p2", "u2", 3.0, "title2", "text2", "neutre", "autre", 200, 0, True, "avis", 0, 2, "b2", "i2", "p2"),
        ])
        payload = build_hudi_payload(m3, before)
        from pyspark.sql import functions as F
        readback = before.join(payload.select("review_id", *ENRICHMENT_COLUMNS), "review_id", "left")
        readback = readback.select(*SILVER_ENRICHED_COLUMNS)
        _verify_readback(payload, before, readback)
        damaged = readback.withColumn(
            "theme", F.when(F.col("review_id") == "hudi-only", F.lit("changed")).otherwise(F.col("theme"))
        )
        with self.assertRaisesRegex(RuntimeError, "unmatched existing rows"):
            _verify_readback(payload, before, damaged)

    def test_schema_validation_rejects_missing_wrong_and_unpreserved_columns(self):
        with self.assertRaisesRegex(ValueError, "missing required columns"):
            validate_silver_schema(self.hudi_rows().drop("theme"))
        wrong_m3 = self.m3_rows().withColumn("rating", F.col("rating").cast("string"))
        with self.assertRaisesRegex(ValueError, "incompatible data types"):
            build_hudi_payload(wrong_m3, self.hudi_rows())
        with self.assertRaisesRegex(ValueError, "unrecognized columns"):
            validate_silver_schema(self.hudi_rows().withColumn("unrelated", F.lit("keep?")))

    def test_existing_snapshot_validation_blocks_unrelated_fields(self):
        arrow_types = {
            "review_id": pa.string(), "product_id": pa.string(), "user_id": pa.string(),
            "rating": pa.float64(), "review_title": pa.string(), "review_text": pa.string(),
            "sentiment": pa.string(), "theme": pa.string(), "timestamp": pa.int64(),
            "helpful_vote": pa.int64(), "verified_purchase": pa.bool_(),
            "kafka_topic": pa.string(), "kafka_partition": pa.int64(), "kafka_offset": pa.int64(),
            "batch_id": pa.string(), "ingestion_timestamp": pa.string(), "processed_timestamp": pa.string(),
        }
        row = self.hudi_rows().first().asDict()
        schema = pa.schema([pa.field(name, arrow_types[name], nullable=True) for name in SILVER_COLUMNS])

        class Response(io.BytesIO):
            def release_conn(self):
                pass

        def client_for(table):
            buffer = io.BytesIO()
            pq.write_table(table, buffer)
            client = Mock()
            client.get_object.return_value = Response(buffer.getvalue())
            return client

        valid = pa.Table.from_pylist([row], schema=schema)
        _validate_existing_snapshot(client_for(valid), expected_rows=1)

        extra_schema = pa.schema(list(schema) + [pa.field("unrelated", pa.string())])
        extra = pa.Table.from_pylist([{**row, "unrelated": "do not erase"}], schema=extra_schema)
        with self.assertRaisesRegex(RuntimeError, "unrelated fields"):
            _validate_existing_snapshot(client_for(extra), expected_rows=1)


if __name__ == "__main__":
    unittest.main()

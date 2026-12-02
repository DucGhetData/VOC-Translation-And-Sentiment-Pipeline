"""
Unit tests for Phase 5 Silver Data Quality gate.
"""
from __future__ import annotations

import json
import sys
from datetime import UTC, date, datetime
from io import BytesIO
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).parents[3] / "src"))

from quality.silver_checks import DataQualityError, run_silver_quality_checks
from transformation.silver.etl_silver import SILVER_SCHEMA


def _test_config(max_drop_rate: float = 0.10) -> dict:
    return {
        "storage": {
            "bucket": "voc-analytics-dev",
            "paths": {
                "silver": "silver/reviews",
                "quality": "quality",
            },
        },
        "quality": {
            "thresholds": {
                "max_drop_rate": max_drop_rate,
                "null_review_id_max_rate": 0.0,
                "null_required_max_rate": 0.0,
                "invalid_star_rating_max_rate": 0.0,
                "duplicate_review_id_max_rate": 0.0,
                "invalid_votes_max_rate": 0.0,
                "invalid_rating_group_max_rate": 0.0,
            }
        },
    }


def _silver_row(
    review_id: str = "R1",
    star_rating: int = 5,
    helpful_votes: int = 1,
    total_votes: int = 2,
    helpful_ratio: float = 0.5,
    rating_group: str = "positive",
) -> dict:
    text = "Great product works well"
    return {
        "review_id": review_id,
        "customer_id": "C1",
        "product_id": "P1",
        "product_parent": "PP1",
        "marketplace": "US",
        "product_title": "Headphones",
        "product_category": "Electronics",
        "star_rating": star_rating,
        "helpful_votes": helpful_votes,
        "total_votes": total_votes,
        "vine": False,
        "verified_purchase": True,
        "review_text": text,
        "review_date": date(2026, 11, 28),
        "source_dataset": "multilingual_us",
        "review_length": len(text),
        "review_word_count": 4,
        "helpful_ratio": helpful_ratio,
        "rating_group": rating_group,
        "_ingestion_timestamp": datetime(2026, 11, 28, 7, 0, tzinfo=UTC),
        "_source_file": "s3://voc-analytics-dev/raw/test.tsv",
        "_pipeline_version": "0.1.0",
    }


def _upload_silver_part(s3_client, bucket: str, key: str, rows: list[dict]) -> None:
    df = pd.DataFrame(rows)
    for col in ("star_rating", "helpful_votes", "total_votes", "review_length", "review_word_count"):
        df[col] = df[col].astype("Int32")
    for col in ("vine", "verified_purchase"):
        df[col] = df[col].astype("boolean")
    df["helpful_ratio"] = df["helpful_ratio"].astype("float64")
    df["_ingestion_timestamp"] = pd.to_datetime(df["_ingestion_timestamp"], utc=True).astype(
        "datetime64[us, UTC]"
    )

    table = pa.Table.from_pandas(df, schema=SILVER_SCHEMA, preserve_index=False)
    buf = BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    s3_client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


class TestRunSilverQualityChecks:
    def test_passes_valid_silver_output_and_writes_report(self, s3_bucket):
        bucket = "voc-analytics-dev"
        key1 = "silver/reviews/year=2026/month=11/part-2026-11-28-00000.parquet"
        key2 = "silver/reviews/year=2026/month=11/part-2026-11-28-00001.parquet"
        _upload_silver_part(s3_bucket, bucket, key1, [_silver_row(review_id="R1")])
        _upload_silver_part(
            s3_bucket,
            bucket,
            key2,
            [_silver_row(review_id="R2", star_rating=3, rating_group="neutral")],
        )

        silver_result = {
            "ingestion_date": "2026-11-28",
            "rows_read": 2,
            "rows_dropped_invalid": 0,
            "rows_dropped_duplicate": 0,
            "rows_written": 2,
            "output_keys": [key1, key2],
        }

        report = run_silver_quality_checks(
            run_date="2026-11-28",
            silver_result=silver_result,
            bucket=bucket,
            config=_test_config(),
            s3_client=s3_bucket,
        )

        assert report["status"] == "passed"
        assert report["total_rows"] == 2
        assert report["failed_checks"] == 0

        obj = s3_bucket.get_object(Bucket=bucket, Key=report["report_key"])
        saved = json.loads(obj["Body"].read().decode("utf-8"))
        assert saved["status"] == "passed"
        assert saved["ingestion_date"] == "2026-11-28"

    def test_fails_when_drop_rate_exceeds_threshold_and_persists_report(self, s3_bucket):
        bucket = "voc-analytics-dev"
        key1 = "silver/reviews/year=2026/month=11/part-2026-11-28-00000.parquet"
        _upload_silver_part(s3_bucket, bucket, key1, [_silver_row(review_id="R1")])

        silver_result = {
            "rows_read": 10,
            "rows_dropped_invalid": 4,
            "rows_dropped_duplicate": 0,
            "rows_written": 6,
            "output_keys": [key1],
        }

        with pytest.raises(DataQualityError, match="bronze_to_silver_drop_rate"):
            run_silver_quality_checks(
                run_date="2026-11-28",
                silver_result=silver_result,
                bucket=bucket,
                config=_test_config(max_drop_rate=0.10),
                s3_client=s3_bucket,
            )

        report_obj = s3_bucket.get_object(
            Bucket=bucket,
            Key="quality/silver/ingestion_date=2026-11-28/report.json",
        )
        saved = json.loads(report_obj["Body"].read().decode("utf-8"))
        assert saved["status"] == "failed"

    def test_fails_on_duplicate_review_id_and_invalid_business_rules(self, s3_bucket):
        bucket = "voc-analytics-dev"
        key1 = "silver/reviews/year=2026/month=11/part-2026-11-28-00000.parquet"
        key2 = "silver/reviews/year=2026/month=11/part-2026-11-28-00001.parquet"
        _upload_silver_part(s3_bucket, bucket, key1, [_silver_row(review_id="R1")])
        _upload_silver_part(
            s3_bucket,
            bucket,
            key2,
            [
                _silver_row(
                    review_id="R1",  # cross-file duplicate
                    star_rating=9,   # invalid star rating
                    helpful_votes=5,
                    total_votes=2,   # helpful > total
                    rating_group="bad_group",
                )
            ],
        )

        with pytest.raises(DataQualityError) as exc_info:
            run_silver_quality_checks(
                run_date="2026-11-28",
                bucket=bucket,
                config=_test_config(),
                s3_client=s3_bucket,
            )

        msg = str(exc_info.value)
        assert "review_id_unique" in msg
        assert "star_rating_range" in msg
        assert "votes_consistency" in msg
        assert "rating_group_domain" in msg

    def test_fails_on_schema_mismatch(self, s3_bucket):
        bucket = "voc-analytics-dev"
        bad_key = "silver/reviews/year=2026/month=11/part-2026-11-28-00000.parquet"
        buf = BytesIO()
        pd.DataFrame({"review_id": ["R1"]}).to_parquet(buf, index=False)
        buf.seek(0)
        s3_bucket.put_object(Bucket=bucket, Key=bad_key, Body=buf.getvalue())

        with pytest.raises(DataQualityError, match="silver_schema_contract"):
            run_silver_quality_checks(
                run_date="2026-11-28",
                bucket=bucket,
                config=_test_config(),
                s3_client=s3_bucket,
            )

    def test_fails_when_no_silver_files_exist(self, s3_bucket):
        with pytest.raises(DataQualityError, match="silver_files_present"):
            run_silver_quality_checks(
                run_date="2026-11-28",
                bucket="voc-analytics-dev",
                config=_test_config(),
                s3_client=s3_bucket,
            )

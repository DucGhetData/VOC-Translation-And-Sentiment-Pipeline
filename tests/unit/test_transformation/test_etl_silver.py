"""
Unit tests for Phase 4 Silver ETL (Bronze Parquet -> cleaned, partitioned Silver Parquet).
"""
from __future__ import annotations

import sys
from datetime import UTC, date, datetime
from io import BytesIO
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).parents[3] / "src"))

from transformation.bronze.etl_bronze import BRONZE_SCHEMA
from transformation.silver.etl_silver import (
    SILVER_SCHEMA,
    clean_text_value,
    combine_headline_body,
    run_silver_etl,
)


def _test_config() -> dict:
    return {
        "storage": {
            "bucket": "voc-analytics-dev",
            "paths": {
                "bronze": "bronze/reviews",
                "silver": "silver/reviews",
            },
        },
        "processing": {
            "parquet_compression": "snappy",
        },
    }


def _upload_bronze_part(s3_client, bucket: str, key: str, rows: list[dict]) -> None:
    df = pd.DataFrame(rows)
    df["star_rating"] = df["star_rating"].astype("Int32")
    df["helpful_votes"] = df["helpful_votes"].astype("Int32")
    df["total_votes"] = df["total_votes"].astype("Int32")
    df["vine"] = df["vine"].astype("boolean")
    df["verified_purchase"] = df["verified_purchase"].astype("boolean")
    df["_ingestion_timestamp"] = pd.to_datetime(df["_ingestion_timestamp"], utc=True).astype(
        "datetime64[us, UTC]"
    )

    table = pa.Table.from_pandas(df, schema=BRONZE_SCHEMA, preserve_index=False)
    buf = BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    s3_client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def _sample_row(
    review_id: str = "R1",
    product_id: str = "P1",
    star_rating: int | None = 5,
    helpful_votes: int = 2,
    total_votes: int = 4,
    headline: str | None = "Great &amp; fast",
    body: str | None = "Works well<br />recommended\x1a",
    review_date: date | None = date(2026, 11, 28),
    ts: datetime | None = None,
) -> dict:
    return {
        "review_id": review_id,
        "customer_id": "C1",
        "product_id": product_id,
        "product_parent": "PP1",
        "marketplace": "US",
        "product_title": "Test &quot;Product&quot;",
        "product_category": "Electronics",
        "star_rating": star_rating,
        "helpful_votes": helpful_votes,
        "total_votes": total_votes,
        "vine": False,
        "verified_purchase": True,
        "review_headline": headline,
        "review_body": body,
        "review_date": review_date,
        "source_dataset": "multilingual_us",
        "_ingestion_timestamp": ts or datetime(2026, 11, 28, 7, 0, tzinfo=UTC),
        "_source_file": "s3://voc-analytics-dev/raw/test.tsv",
        "_pipeline_version": "0.1.0",
    }


class TestTextCleaning:
    def test_clean_text_value_handles_html_br_and_control_chars(self):
        assert clean_text_value("A&amp;B<br />h\x1arenswert  <BR>  ok") == "A&B h?renswert ok"
        assert clean_text_value(None) == ""

    def test_combine_headline_body_skips_empty_sides(self):
        assert combine_headline_body("Title", None) == "Title"
        assert combine_headline_body(None, "Body") == "Body"
        assert combine_headline_body("Title", "Body") == "Title Body"


class TestRunSilverEtl:
    def test_cleans_derives_dedups_and_partitions_by_review_year_month(self, s3_bucket):
        bucket = "voc-analytics-dev"
        part0 = "bronze/reviews/ingestion_date=2026-11-28/part-00000.parquet"
        part1 = "bronze/reviews/ingestion_date=2026-11-28/part-00001.parquet"

        _upload_bronze_part(
            s3_bucket,
            bucket,
            part0,
            [
                # Valid Nov 2026 review
                _sample_row(review_id="R1", star_rating=5, helpful_votes=2, total_votes=4),
                # Valid Oct 2026 review with total_votes=0 -> helpful_ratio=0.0
                _sample_row(
                    review_id="R2",
                    star_rating=3,
                    helpful_votes=0,
                    total_votes=0,
                    headline="Okay",
                    body="Average",
                    review_date=date(2026, 10, 15),
                ),
                # Invalid star_rating (out of 1..5)
                _sample_row(review_id="R_BAD_STAR", star_rating=6),
                # Invalid votes (helpful > total)
                _sample_row(review_id="R_BAD_VOTES", helpful_votes=5, total_votes=2),
                # Invalid null review_date
                _sample_row(review_id="R_NULL_DATE", review_date=None),
                # Invalid empty text
                _sample_row(review_id="R_EMPTY", headline="  ", body=None),
            ],
        )
        _upload_bronze_part(
            s3_bucket,
            bucket,
            part1,
            [
                # Cross-chunk duplicate of R1 -> dropped
                _sample_row(review_id="R1", star_rating=5),
                # Valid low rating review
                _sample_row(
                    review_id="R3",
                    star_rating=1,
                    helpful_votes=1,
                    total_votes=2,
                    headline="Bad",
                    body="Broken",
                    review_date=date(2026, 11, 1),
                ),
            ],
        )

        result = run_silver_etl(
            run_date="2026-11-28",
            bucket=bucket,
            config=_test_config(),
            s3_client=s3_bucket,
        )

        assert result["ingestion_date"] == "2026-11-28"
        assert result["bronze_files_read"] == 2
        assert result["rows_read"] == 8
        assert result["rows_dropped_invalid"] == 4
        assert result["rows_dropped_duplicate"] == 1
        assert result["rows_written"] == 3
        assert result["partitions_written"] == ["year=2026/month=10", "year=2026/month=11"]

        nov_keys = [k for k in result["output_keys"] if "year=2026/month=11/" in k]
        assert len(nov_keys) == 2

        # Verify schema and transformed values from first Nov partition file
        obj = s3_bucket.get_object(Bucket=bucket, Key=nov_keys[0])
        table = pq.read_table(BytesIO(obj["Body"].read()))
        assert table.schema.equals(SILVER_SCHEMA)

        df = table.to_pandas()
        assert df["review_id"].iloc[0] == "R1"
        assert df["review_text"].iloc[0] == "Great & fast Works well recommended?"
        assert df["product_title"].iloc[0] == 'Test "Product"'
        assert df["rating_group"].iloc[0] == "positive"
        assert df["helpful_ratio"].iloc[0] == pytest.approx(0.5)
        assert df["review_length"].iloc[0] == len("Great & fast Works well recommended?")
        assert df["review_word_count"].iloc[0] == 6

    def test_idempotent_rerun_only_replaces_same_ingestion_date_files(self, s3_bucket):
        bucket = "voc-analytics-dev"
        other_day_key = "silver/reviews/year=2026/month=11/part-2026-11-27-00000.parquet"
        stale_same_day_key = "silver/reviews/year=2026/month=11/part-2026-11-28-99999.parquet"
        s3_bucket.put_object(Bucket=bucket, Key=other_day_key, Body=b"keep-me")
        s3_bucket.put_object(Bucket=bucket, Key=stale_same_day_key, Body=b"delete-me")

        _upload_bronze_part(
            s3_bucket,
            bucket,
            "bronze/reviews/ingestion_date=2026-11-28/part-00000.parquet",
            [_sample_row(review_id="R1")],
        )

        result = run_silver_etl(
            run_date="2026-11-28",
            bucket=bucket,
            config=_test_config(),
            s3_client=s3_bucket,
        )

        listed = s3_bucket.list_objects_v2(Bucket=bucket, Prefix="silver/reviews/year=2026/month=11/")
        keys = [o["Key"] for o in listed.get("Contents", [])]
        assert other_day_key in keys
        assert stale_same_day_key not in keys
        assert result["output_keys"][0] in keys

    def test_returns_zero_when_no_bronze_files(self, s3_bucket):
        result = run_silver_etl(
            run_date="2026-11-28",
            bucket="voc-analytics-dev",
            config=_test_config(),
            s3_client=s3_bucket,
        )
        assert result["rows_written"] == 0
        assert result["output_keys"] == []

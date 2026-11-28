"""
Unit tests for daily raw S3 source discovery.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[3] / "src"))

from ingestion.check_source import build_raw_daily_prefix, check_raw_source


def _test_config(datasets: list[str] | None = None) -> dict:
    return {
        "storage": {
            "bucket": "voc-analytics-dev",
            "paths": {
                "raw": "raw/amazon_reviews",
                "bronze": "bronze/reviews",
            },
        },
        "source": {
            "datasets": datasets or ["multilingual_us"],
            "partition_template": "year={year}/month={month:02d}/day={day:02d}",
            "allowed_extensions": [".tsv", ".csv"],
        },
    }


class TestBuildRawDailyPrefix:
    def test_zero_pads_month_and_day(self):
        prefix = build_raw_daily_prefix("raw/amazon_reviews", "multilingual_us", "2026-01-05")
        assert prefix == "raw/amazon_reviews/multilingual_us/year=2026/month=01/day=05/"


class TestCheckRawSource:
    def test_discovers_tsv_and_csv_for_target_date(self, s3_bucket):
        bucket = "voc-analytics-dev"
        # Folder marker (empty) and unsupported extension should be ignored
        s3_bucket.put_object(
            Bucket=bucket,
            Key="raw/amazon_reviews/multilingual_us/year=2026/month=11/day=28/",
            Body=b"",
        )
        s3_bucket.put_object(
            Bucket=bucket,
            Key="raw/amazon_reviews/multilingual_us/year=2026/month=11/day=28/notes.txt",
            Body=b"ignore me",
        )
        s3_bucket.put_object(
            Bucket=bucket,
            Key="raw/amazon_reviews/multilingual_us/year=2026/month=11/day=28/reviews.tsv",
            Body=b"review_id\tstar_rating\nR1\t5\n",
        )
        s3_bucket.put_object(
            Bucket=bucket,
            Key="raw/amazon_reviews/multilingual_us/year=2026/month=11/day=28/extra.CSV",
            Body=b"review_id,star_rating\nR2,4\n",
        )
        # Another day should not be returned
        s3_bucket.put_object(
            Bucket=bucket,
            Key="raw/amazon_reviews/multilingual_us/year=2026/month=11/day=27/old.tsv",
            Body=b"review_id\tstar_rating\nR0\t3\n",
        )

        files = check_raw_source(
            run_date="2026-11-28",
            bucket=bucket,
            config=_test_config(),
            s3_client=s3_bucket,
        )

        assert [f["key"] for f in files] == [
            "raw/amazon_reviews/multilingual_us/year=2026/month=11/day=28/extra.CSV",
            "raw/amazon_reviews/multilingual_us/year=2026/month=11/day=28/reviews.tsv",
        ]
        assert all(f["dataset"] == "multilingual_us" for f in files)

    def test_returns_empty_when_no_files_exist(self, s3_bucket):
        files = check_raw_source(
            run_date="2026-11-28",
            bucket="voc-analytics-dev",
            config=_test_config(),
            s3_client=s3_bucket,
        )
        assert files == []

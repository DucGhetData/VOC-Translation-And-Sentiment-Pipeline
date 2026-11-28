"""
Unit tests for Phase 4 Bronze ETL (Raw TSV/CSV -> Bronze Parquet on S3).
"""
from __future__ import annotations

import sys
from io import BytesIO
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).parents[3] / "src"))

from transformation.bronze.etl_bronze import BRONZE_SCHEMA, run_bronze_etl

HEADER = (
    "marketplace\tcustomer_id\treview_id\tproduct_id\tproduct_parent\t"
    "product_title\tproduct_category\tstar_rating\thelpful_votes\ttotal_votes\t"
    "vine\tverified_purchase\treview_headline\treview_body\treview_date"
)


def _test_config(chunk_size: int = 50_000) -> dict:
    return {
        "storage": {
            "bucket": "voc-analytics-dev",
            "paths": {
                "raw": "raw/amazon_reviews",
                "bronze": "bronze/reviews",
            },
        },
        "source": {
            "datasets": ["multilingual_us"],
            "partition_template": "year={year}/month={month:02d}/day={day:02d}",
            "allowed_extensions": [".tsv", ".csv"],
        },
        "processing": {
            "chunk_size": chunk_size,
            "parquet_compression": "snappy",
        },
    }


class TestRunBronzeEtl:
    def test_transforms_tsv_and_csv_into_chunked_bronze_parquet(self, s3_bucket):
        bucket = "voc-analytics-dev"
        tsv_body = "\n".join(
            [
                HEADER,
                "US\tC1\tR1\tP1\tPP1\tHeadphones\tElectronics\t5\t2\t3\tN\tY\tGreat\tWorks well\t2026-11-28",
                "US\tC2\tR2\tP2\tPP2\tMouse\tElectronics\t1\t0\t1\tY\tN\tBad\tBroken\t2026-11-28",
                "US\tC3\tR3\tP3\tPP3\tCable\tElectronics\tbad_int\t0\t0\tN\tY\tOkay\tFine\t2026-11-28",
            ]
        ).encode("utf-8")
        csv_body = (
            b"marketplace,customer_id,review_id,product_id,product_parent,"
            b"product_title,product_category,star_rating,helpful_votes,total_votes,"
            b"vine,verified_purchase,review_headline,review_body,review_date\n"
            b"US,C4,R4,P4,PP4,Keyboard,Electronics,4,1,1,N,Y,Nice,Solid keys,2026-11-28\n"
        )

        tsv_key = "raw/amazon_reviews/multilingual_us/year=2026/month=11/day=28/batch1.tsv"
        csv_key = "raw/amazon_reviews/multilingual_us/year=2026/month=11/day=28/batch2.csv"
        s3_bucket.put_object(Bucket=bucket, Key=tsv_key, Body=tsv_body)
        s3_bucket.put_object(Bucket=bucket, Key=csv_key, Body=csv_body)

        result = run_bronze_etl(
            run_date="2026-11-28",
            bucket=bucket,
            config=_test_config(chunk_size=2),
            s3_client=s3_bucket,
        )

        assert result["ingestion_date"] == "2026-11-28"
        assert result["files_processed"] == 2
        assert result["rows_written"] == 4
        # 3 rows in TSV (chunk_size=2 -> 2 parts) + 1 row in CSV (1 part) = 3 Parquet files
        assert len(result["output_keys"]) == 3

        # Read first Parquet part and verify exact schema and values
        obj = s3_bucket.get_object(Bucket=bucket, Key=result["output_keys"][0])
        table = pq.read_table(BytesIO(obj["Body"].read()))
        assert table.schema.equals(BRONZE_SCHEMA)
        df = table.to_pandas()
        assert list(df["review_id"]) == ["R1", "R2"]
        assert list(df["vine"]) == [False, True]
        assert list(df["verified_purchase"]) == [True, False]
        assert list(df["source_dataset"]) == ["multilingual_us", "multilingual_us"]
        assert df["_source_file"].iloc[0] == f"s3://{bucket}/{csv_key}" or df["_source_file"].iloc[0] == f"s3://{bucket}/{tsv_key}"

    def test_overwrite_is_idempotent_for_same_ingestion_date(self, s3_bucket):
        bucket = "voc-analytics-dev"
        stale_key = "bronze/reviews/ingestion_date=2026-11-28/part-99999.parquet"
        s3_bucket.put_object(Bucket=bucket, Key=stale_key, Body=b"stale")

        tsv_key = "raw/amazon_reviews/multilingual_us/year=2026/month=11/day=28/data.tsv"
        tsv_body = "\n".join(
            [
                HEADER,
                "US\tC1\tR1\tP1\tPP1\tItem\tBooks\t5\t0\t0\tN\tY\tGood\tNice book\t2026-11-28",
            ]
        ).encode("utf-8")
        s3_bucket.put_object(Bucket=bucket, Key=tsv_key, Body=tsv_body)

        result = run_bronze_etl(
            run_date="2026-11-28",
            bucket=bucket,
            config=_test_config(),
            s3_client=s3_bucket,
        )

        listed = s3_bucket.list_objects_v2(
            Bucket=bucket, Prefix="bronze/reviews/ingestion_date=2026-11-28/"
        )
        keys = [o["Key"] for o in listed.get("Contents", [])]
        assert stale_key not in keys
        assert keys == result["output_keys"]

    def test_returns_zero_when_no_raw_files(self, s3_bucket):
        result = run_bronze_etl(
            run_date="2026-11-28",
            raw_files=[],
            bucket="voc-analytics-dev",
            config=_test_config(),
            s3_client=s3_bucket,
        )
        assert result["files_processed"] == 0
        assert result["rows_written"] == 0
        assert result["output_keys"] == []

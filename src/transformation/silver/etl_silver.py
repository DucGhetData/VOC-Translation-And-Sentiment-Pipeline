"""
Phase 4 ETL — Bronze (ingestion_date Parquet) -> Silver (cleaned, partitioned Parquet).

Reads daily Bronze Parquet files from:
    s3://<bucket>/bronze/reviews/ingestion_date=YYYY-MM-DD/*.parquet

Applies cleaning, deduplication, text normalization, derived fields, and writes
Snappy-compressed Parquet partitioned by review_date (year/month) to:
    s3://<bucket>/silver/reviews/year=YYYY/month=MM/part-YYYY-MM-DD-XXXXX.parquet
"""
from __future__ import annotations

import html
import os
import re
from datetime import date
from io import BytesIO
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from common.utils import get_s3_client, load_config, s3_key
from ingestion.check_source import parse_execution_date

SILVER_SCHEMA = pa.schema(
    [
        pa.field("review_id", pa.string()),
        pa.field("customer_id", pa.string()),
        pa.field("product_id", pa.string()),
        pa.field("product_parent", pa.string()),
        pa.field("marketplace", pa.string()),
        pa.field("product_title", pa.string()),
        pa.field("product_category", pa.string()),
        pa.field("star_rating", pa.int32()),
        pa.field("helpful_votes", pa.int32()),
        pa.field("total_votes", pa.int32()),
        pa.field("vine", pa.bool_()),
        pa.field("verified_purchase", pa.bool_()),
        pa.field("review_text", pa.string()),
        pa.field("review_date", pa.date32()),
        pa.field("source_dataset", pa.string()),
        pa.field("review_length", pa.int32()),
        pa.field("review_word_count", pa.int32()),
        pa.field("helpful_ratio", pa.float64()),
        pa.field("rating_group", pa.string()),
        pa.field("_ingestion_timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("_source_file", pa.string()),
        pa.field("_pipeline_version", pa.string()),
    ]
)

_BR_TAG_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x19\x1b-\x1f\x7f]")


def clean_text_value(value: Any) -> str:
    """Unescape HTML entities, replace <br> tags and control chars, collapse whitespace."""
    if value is None or pd.isna(value):
        return ""
    text = html.unescape(str(value))
    text = text.replace("\x1a", "?")
    text = _BR_TAG_RE.sub(" ", text)
    text = _CONTROL_CHAR_RE.sub(" ", text)
    return " ".join(text.split())


def combine_headline_body(headline: Any, body: Any) -> str:
    """Clean and join review_headline and review_body into a single review_text."""
    parts = [p for p in (clean_text_value(headline), clean_text_value(body)) if p]
    return " ".join(parts)


def map_rating_group(star_rating: pd.Series) -> pd.Series:
    """Map star_rating (1..5) to negative / neutral / positive."""
    ratings = star_rating.astype("int64").to_numpy()
    conditions = [
        ratings <= 2,
        ratings == 3,
        ratings >= 4,
    ]
    choices = ["negative", "neutral", "positive"]
    return pd.Series(
        np.select(conditions, choices, default="unknown"),
        index=star_rating.index,
        dtype="string",
    )


def list_bronze_partition_keys(s3_client: Any, bucket: str, bronze_base: str, ds: str) -> list[str]:
    """List Bronze Parquet keys for a specific ingestion_date=YYYY-MM-DD."""
    prefix = f"{s3_key(bronze_base, f'ingestion_date={ds}')}/"
    paginator = s3_client.get_paginator("list_objects_v2")
    keys: list[str] = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = str(obj["Key"])
            size = int(obj.get("Size", 0))
            if size > 0 and key.endswith(".parquet"):
                keys.append(key)

    return sorted(keys)


def delete_silver_files_for_ingestion_date(
    s3_client: Any, bucket: str, silver_base: str, ds: str
) -> int:
    """
    Delete existing Silver Parquet parts written by a previous run for `ds`.

    Only removes files named `part-{ds}-*.parquet` so other ingestion dates in
    the same year/month partitions remain untouched.
    """
    prefix = f"{silver_base.strip('/')}/"
    file_prefix = f"part-{ds}-"
    paginator = s3_client.get_paginator("list_objects_v2")
    deleted = 0

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        to_delete = [
            {"Key": obj["Key"]}
            for obj in page.get("Contents", [])
            if obj["Key"].rsplit("/", 1)[-1].startswith(file_prefix)
        ]
        if not to_delete:
            continue
        s3_client.delete_objects(Bucket=bucket, Delete={"Objects": to_delete})
        deleted += len(to_delete)

    return deleted


def transform_silver_dataframe(
    df: pd.DataFrame,
    seen_review_ids: set[str] | None = None,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """
    Clean, validate, deduplicate, and enrich a Bronze DataFrame into Silver format.

    Returns (silver_df_with_year_month, stats_dict).
    """
    rows_read = len(df)
    if rows_read == 0:
        empty = pd.DataFrame(columns=[f.name for f in SILVER_SCHEMA] + ["year", "month"])
        return empty, {"rows_read": 0, "rows_dropped_invalid": 0, "rows_dropped_duplicate": 0}

    work = df.copy()

    # Trim identifier strings
    for col in ("review_id", "customer_id", "product_id", "product_parent", "marketplace"):
        if col in work.columns:
            work[col] = work[col].astype("string").str.strip()

    # Build cleaned review_text from headline + body
    work["review_text"] = pd.Series(
        [
            combine_headline_body(h, b)
            for h, b in zip(work["review_headline"], work["review_body"], strict=False)
        ],
        index=work.index,
        dtype="string",
    )

    # Validate required keys, numeric bounds, and non-empty text
    valid_mask = (
        work["review_id"].notna()
        & (work["review_id"] != "")
        & work["product_id"].notna()
        & (work["product_id"] != "")
        & work["review_date"].notna()
        & work["star_rating"].between(1, 5, inclusive="both")
        & work["helpful_votes"].notna()
        & work["total_votes"].notna()
        & (work["helpful_votes"] >= 0)
        & (work["total_votes"] >= 0)
        & (work["helpful_votes"] <= work["total_votes"])
        & (work["review_text"].str.len() > 0)
    )

    valid_df = work.loc[valid_mask.fillna(False)].copy()
    rows_dropped_invalid = rows_read - len(valid_df)

    if valid_df.empty:
        empty = pd.DataFrame(columns=[f.name for f in SILVER_SCHEMA] + ["year", "month"])
        return empty, {
            "rows_read": rows_read,
            "rows_dropped_invalid": rows_dropped_invalid,
            "rows_dropped_duplicate": 0,
        }

    # Deduplicate keeping latest _ingestion_timestamp within chunk & across chunks
    if "_ingestion_timestamp" in valid_df.columns:
        valid_df = valid_df.sort_values("_ingestion_timestamp", kind="mergesort")

    before_dedup = len(valid_df)
    valid_df = valid_df.drop_duplicates(subset=["review_id"], keep="last")

    if seen_review_ids is not None:
        is_new = ~valid_df["review_id"].isin(seen_review_ids)
        valid_df = valid_df.loc[is_new]
        seen_review_ids.update(valid_df["review_id"].tolist())

    rows_dropped_duplicate = before_dedup - len(valid_df)

    if valid_df.empty:
        empty = pd.DataFrame(columns=[f.name for f in SILVER_SCHEMA] + ["year", "month"])
        return empty, {
            "rows_read": rows_read,
            "rows_dropped_invalid": rows_dropped_invalid,
            "rows_dropped_duplicate": rows_dropped_duplicate,
        }

    # Clean text metadata columns
    for col in ("product_title", "product_category"):
        if col in valid_df.columns:
            valid_df[col] = pd.Series(
                [clean_text_value(v) for v in valid_df[col]],
                index=valid_df.index,
                dtype="string",
            )

    # Derived fields
    valid_df["review_length"] = valid_df["review_text"].str.len().astype("Int32")
    valid_df["review_word_count"] = valid_df["review_text"].str.split().str.len().astype("Int32")
    total_votes_num = valid_df["total_votes"].to_numpy(dtype="float64")
    helpful_votes_num = valid_df["helpful_votes"].to_numpy(dtype="float64")
    valid_df["helpful_ratio"] = np.divide(
        helpful_votes_num,
        total_votes_num,
        out=np.zeros_like(total_votes_num, dtype="float64"),
        where=total_votes_num > 0,
    )
    valid_df["rating_group"] = map_rating_group(valid_df["star_rating"])

    # Extract partition keys from review_date
    parsed_dates = pd.to_datetime(valid_df["review_date"])
    valid_df["review_date"] = parsed_dates.dt.date
    valid_df["year"] = parsed_dates.dt.year.astype("int32")
    valid_df["month"] = parsed_dates.dt.month.astype("int32")

    # Enforce output column types
    for col in ("star_rating", "helpful_votes", "total_votes"):
        valid_df[col] = valid_df[col].astype("Int32")
    for col in ("vine", "verified_purchase"):
        valid_df[col] = valid_df[col].astype("boolean")

    ordered_cols = [field.name for field in SILVER_SCHEMA] + ["year", "month"]
    return valid_df[ordered_cols].reset_index(drop=True), {
        "rows_read": rows_read,
        "rows_dropped_invalid": rows_dropped_invalid,
        "rows_dropped_duplicate": rows_dropped_duplicate,
    }


def run_silver_etl(
    run_date: str | date,
    bronze_keys: list[str] | None = None,
    bucket: str | None = None,
    config: dict[str, Any] | None = None,
    s3_client: Any = None,
) -> dict[str, Any]:
    """
    Execute Bronze -> Silver ETL for a single Bronze `ingestion_date=YYYY-MM-DD`.
    """
    cfg = config or load_config()
    target_bucket = bucket or os.environ.get("S3_BUCKET") or cfg["storage"]["bucket"]
    client = s3_client or get_s3_client()
    dt = parse_execution_date(run_date)
    ds = dt.isoformat()

    bronze_base = cfg["storage"]["paths"]["bronze"]
    silver_base = cfg["storage"]["paths"]["silver"]
    compression = str(cfg.get("processing", {}).get("parquet_compression", "snappy"))

    input_keys = (
        bronze_keys
        if bronze_keys is not None
        else list_bronze_partition_keys(client, target_bucket, bronze_base, ds)
    )

    if not input_keys:
        logger.warning(f"No Bronze Parquet files found for ingestion_date={ds}")
        return {
            "ingestion_date": ds,
            "bronze_files_read": 0,
            "rows_read": 0,
            "rows_dropped_invalid": 0,
            "rows_dropped_duplicate": 0,
            "rows_written": 0,
            "partitions_written": [],
            "output_keys": [],
        }

    removed = delete_silver_files_for_ingestion_date(client, target_bucket, silver_base, ds)
    if removed:
        logger.info(f"Cleared {removed} existing Silver object(s) for ingestion_date={ds}")

    seen_review_ids: set[str] = set()
    total_read = 0
    total_dropped_invalid = 0
    total_dropped_duplicate = 0
    total_written = 0
    part_idx = 0
    output_keys: list[str] = []
    partitions_written: set[str] = set()

    silver_cols = [field.name for field in SILVER_SCHEMA]

    for b_key in input_keys:
        logger.info(f"Reading Bronze Parquet: s3://{target_bucket}/{b_key}")
        obj = client.get_object(Bucket=target_bucket, Key=b_key)
        df_bronze = pq.read_table(BytesIO(obj["Body"].read())).to_pandas()

        df_silver, stats = transform_silver_dataframe(
            df_bronze,
            seen_review_ids=seen_review_ids,
        )
        total_read += stats["rows_read"]
        total_dropped_invalid += stats["rows_dropped_invalid"]
        total_dropped_duplicate += stats["rows_dropped_duplicate"]

        if df_silver.empty:
            continue

        for (year_val, month_val), part_df in df_silver.groupby(["year", "month"], sort=True):
            partition_path = f"year={int(year_val)}/month={int(month_val):02d}"
            out_key = s3_key(silver_base, partition_path, f"part-{ds}-{part_idx:05d}.parquet")

            table = pa.Table.from_pandas(
                part_df[silver_cols],
                schema=SILVER_SCHEMA,
                preserve_index=False,
            )
            buffer = BytesIO()
            pq.write_table(table, buffer, compression=compression)
            buffer.seek(0)

            client.put_object(Bucket=target_bucket, Key=out_key, Body=buffer.getvalue())
            output_keys.append(out_key)
            partitions_written.add(partition_path)
            total_written += len(part_df)
            part_idx += 1

    logger.info(
        f"Silver ETL complete for ingestion_date={ds}: "
        f"read={total_read:,}, written={total_written:,}, "
        f"dropped_invalid={total_dropped_invalid:,}, dropped_dup={total_dropped_duplicate:,}, "
        f"partitions={len(partitions_written)}"
    )

    return {
        "ingestion_date": ds,
        "bronze_files_read": len(input_keys),
        "rows_read": total_read,
        "rows_dropped_invalid": total_dropped_invalid,
        "rows_dropped_duplicate": total_dropped_duplicate,
        "rows_written": total_written,
        "partitions_written": sorted(partitions_written),
        "output_keys": output_keys,
    }

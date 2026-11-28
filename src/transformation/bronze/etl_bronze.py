"""
Phase 4 ETL — Raw (.tsv / .csv) -> Bronze (schema-controlled Parquet on S3).

Reads daily partitioned raw files from:
    s3://<bucket>/raw/amazon_reviews/<dataset>/year=YYYY/month=MM/day=DD/*.{tsv,csv}

Writes Snappy-compressed Parquet chunks to:
    s3://<bucket>/bronze/reviews/ingestion_date=YYYY-MM-DD/part-XXXXX.parquet
"""
from __future__ import annotations

import os
from datetime import UTC, date, datetime
from io import BytesIO
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from common.utils import get_s3_client, load_config, s3_key, s3_path
from ingestion.check_source import list_daily_raw_files, parse_execution_date

RAW_SOURCE_COLUMNS = [
    "review_id",
    "customer_id",
    "product_id",
    "product_parent",
    "marketplace",
    "product_title",
    "product_category",
    "star_rating",
    "helpful_votes",
    "total_votes",
    "vine",
    "verified_purchase",
    "review_headline",
    "review_body",
    "review_date",
]

BRONZE_SCHEMA = pa.schema(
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
        pa.field("review_headline", pa.string()),
        pa.field("review_body", pa.string()),
        pa.field("review_date", pa.date32()),
        pa.field("source_dataset", pa.string()),
        pa.field("_ingestion_timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("_source_file", pa.string()),
        pa.field("_pipeline_version", pa.string()),
    ]
)

_TRUE_VALUES = {"y", "yes", "true", "1"}
_FALSE_VALUES = {"n", "no", "false", "0"}


def _parse_bool_series(series: pd.Series) -> pd.Series:
    """Convert Y/N or true/false string values into nullable pandas boolean dtype."""
    normalized = series.astype("string").str.strip().str.lower()
    mapped = pd.Series(pd.NA, index=series.index, dtype="boolean")
    mapped[normalized.isin(_TRUE_VALUES)] = True
    mapped[normalized.isin(_FALSE_VALUES)] = False
    return mapped


def _detect_separator(key: str) -> str:
    """Return delimiter based on file extension."""
    ext = Path(key).suffix.lower()
    if ext == ".tsv":
        return "\t"
    if ext == ".csv":
        return ","
    raise ValueError(f"Unsupported raw file extension for '{key}'")


def transform_bronze_chunk(
    df: pd.DataFrame,
    source_dataset: str,
    source_file_uri: str,
    ingestion_ts: datetime,
    pipeline_version: str,
) -> pa.Table:
    """Enforce Bronze schema and append ingestion lineage metadata to a chunk."""
    out = pd.DataFrame(index=df.index)

    for col in (
        "review_id",
        "customer_id",
        "product_id",
        "product_parent",
        "marketplace",
        "product_title",
        "product_category",
        "review_headline",
        "review_body",
    ):
        if col in df.columns:
            out[col] = df[col].astype("string")
        else:
            out[col] = pd.Series(pd.NA, index=df.index, dtype="string")

    for col in ("star_rating", "helpful_votes", "total_votes"):
        if col in df.columns:
            out[col] = pd.to_numeric(df[col], errors="coerce").astype("Int32")
        else:
            out[col] = pd.Series(pd.NA, index=df.index, dtype="Int32")

    for col in ("vine", "verified_purchase"):
        if col in df.columns:
            out[col] = _parse_bool_series(df[col])
        else:
            out[col] = pd.Series(pd.NA, index=df.index, dtype="boolean")

    if "review_date" in df.columns:
        out["review_date"] = pd.to_datetime(df["review_date"], errors="coerce").dt.date
    else:
        out["review_date"] = pd.Series(pd.NaT, index=df.index).dt.date

    out["source_dataset"] = pd.Series(source_dataset, index=df.index, dtype="string")
    out["_ingestion_timestamp"] = pd.Series(
        pd.Timestamp(ingestion_ts), index=df.index, dtype="datetime64[us, UTC]"
    )
    out["_source_file"] = pd.Series(source_file_uri, index=df.index, dtype="string")
    out["_pipeline_version"] = pd.Series(pipeline_version, index=df.index, dtype="string")

    ordered_cols = [field.name for field in BRONZE_SCHEMA]
    return pa.Table.from_pandas(out[ordered_cols], schema=BRONZE_SCHEMA, preserve_index=False)


def delete_s3_prefix(s3_client: Any, bucket: str, prefix: str) -> int:
    """Delete all objects under `prefix` for idempotent partition overwrites."""
    paginator = s3_client.get_paginator("list_objects_v2")
    deleted = 0

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", []) if not obj["Key"].endswith("/")]
        if not keys:
            continue
        s3_client.delete_objects(Bucket=bucket, Delete={"Objects": keys})
        deleted += len(keys)

    return deleted


def run_bronze_etl(
    run_date: str | date,
    raw_files: list[dict[str, Any]] | None = None,
    bucket: str | None = None,
    config: dict[str, Any] | None = None,
    s3_client: Any = None,
) -> dict[str, Any]:
    """
    Execute Raw -> Bronze ETL for a single execution date (`ingestion_date=YYYY-MM-DD`).
    """
    cfg = config or load_config()
    target_bucket = bucket or os.environ.get("S3_BUCKET") or cfg["storage"]["bucket"]
    client = s3_client or get_s3_client()
    dt = parse_execution_date(run_date)
    ds = dt.isoformat()

    files = (
        raw_files
        if raw_files is not None
        else list_daily_raw_files(s3_client=client, bucket=target_bucket, run_date=dt, config=cfg)
    )

    if not files:
        logger.warning(f"No raw files to process for Bronze ingestion_date={ds}")
        return {
            "ingestion_date": ds,
            "files_processed": 0,
            "rows_written": 0,
            "output_keys": [],
        }

    bronze_base = cfg["storage"]["paths"]["bronze"]
    chunk_size = int(cfg.get("processing", {}).get("chunk_size", 50_000))
    compression = str(cfg.get("processing", {}).get("parquet_compression", "snappy"))
    pipeline_version = os.environ.get("PIPELINE_VERSION", "0.1.0")
    ingestion_ts = datetime.now(UTC)

    partition_prefix = f"{s3_key(bronze_base, f'ingestion_date={ds}')}/"
    removed = delete_s3_prefix(client, target_bucket, partition_prefix)
    if removed:
        logger.info(f"Cleared {removed} existing Bronze object(s) under {partition_prefix}")

    output_keys: list[str] = []
    total_rows = 0
    part_idx = 0

    for file_info in files:
        key = str(file_info["key"])
        dataset = str(file_info["dataset"])
        sep = _detect_separator(key)
        source_uri = s3_path(target_bucket, key)

        logger.info(f"Reading raw file {source_uri} (sep={sep!r}, chunk_size={chunk_size})")
        obj = client.get_object(Bucket=target_bucket, Key=key)

        reader = pd.read_csv(
            obj["Body"],
            sep=sep,
            dtype=str,
            chunksize=chunk_size,
            on_bad_lines="skip",
            encoding="utf-8",
            keep_default_na=True,
        )

        for chunk in reader:
            if chunk.empty:
                continue
            table = transform_bronze_chunk(
                df=chunk,
                source_dataset=dataset,
                source_file_uri=source_uri,
                ingestion_ts=ingestion_ts,
                pipeline_version=pipeline_version,
            )
            buffer = BytesIO()
            pq.write_table(table, buffer, compression=compression)
            buffer.seek(0)

            out_key = s3_key(bronze_base, f"ingestion_date={ds}", f"part-{part_idx:05d}.parquet")
            client.put_object(Bucket=target_bucket, Key=out_key, Body=buffer.getvalue())
            output_keys.append(out_key)
            total_rows += len(chunk)
            part_idx += 1

    logger.info(
        f"Bronze ETL complete for ingestion_date={ds}: "
        f"{len(files)} file(s), {total_rows:,} row(s), {len(output_keys)} Parquet part(s)"
    )
    return {
        "ingestion_date": ds,
        "files_processed": len(files),
        "rows_written": total_rows,
        "output_keys": output_keys,
    }

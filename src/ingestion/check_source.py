"""
Phase 3/4 Ingestion Check — Discover daily raw files on S3.

Expected S3 raw layout:
    s3://<bucket>/raw/amazon_reviews/<dataset>/year=YYYY/month=MM/day=DD/<file>.(tsv|csv)
"""
from __future__ import annotations

import os
from datetime import date, datetime
from pathlib import Path
from typing import Any

from loguru import logger

from common.utils import get_s3_client, load_config, s3_key

DEFAULT_PARTITION_TEMPLATE = "year={year}/month={month:02d}/day={day:02d}"
DEFAULT_ALLOWED_EXTENSIONS = (".tsv", ".csv")


def parse_execution_date(run_date: str | date) -> date:
    """Parse an execution date (YYYY-MM-DD) into a datetime.date."""
    if isinstance(run_date, datetime):
        return run_date.date()
    if isinstance(run_date, date):
        return run_date
    return datetime.strptime(run_date, "%Y-%m-%d").date()


def build_raw_daily_prefix(
    raw_base_path: str,
    dataset: str,
    run_date: str | date,
    partition_template: str = DEFAULT_PARTITION_TEMPLATE,
) -> str:
    """Build the S3 prefix for a single dataset and execution date."""
    dt = parse_execution_date(run_date)
    partition = partition_template.format(year=dt.year, month=dt.month, day=dt.day)
    return f"{s3_key(raw_base_path, dataset, partition)}/"


def list_daily_raw_files(
    s3_client: Any,
    bucket: str,
    run_date: str | date,
    config: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """
    List non-empty .tsv/.csv files for the given run_date across configured datasets.

    Returns a list of dicts: [{"dataset": str, "key": str, "size": int}, ...].
    """
    cfg = config or load_config()
    raw_base_path: str = cfg["storage"]["paths"]["raw"]
    source_cfg: dict[str, Any] = cfg.get("source", {})
    datasets: list[str] = source_cfg.get("datasets", ["multilingual_us"])
    partition_template: str = source_cfg.get("partition_template", DEFAULT_PARTITION_TEMPLATE)
    allowed_exts = tuple(
        ext.lower() for ext in source_cfg.get("allowed_extensions", DEFAULT_ALLOWED_EXTENSIONS)
    )

    discovered: list[dict[str, Any]] = []
    paginator = s3_client.get_paginator("list_objects_v2")

    for dataset in datasets:
        prefix = build_raw_daily_prefix(raw_base_path, dataset, run_date, partition_template)
        logger.info(f"Checking S3 raw prefix: s3://{bucket}/{prefix}")

        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key: str = obj["Key"]
                size: int = int(obj.get("Size", 0))
                if key.endswith("/") or size <= 0:
                    continue
                if Path(key).suffix.lower() not in allowed_exts:
                    logger.debug(f"Skipping unsupported file extension: s3://{bucket}/{key}")
                    continue
                discovered.append({"dataset": dataset, "key": key, "size": size})

    return discovered


def check_raw_source(
    run_date: str | date,
    bucket: str | None = None,
    config: dict[str, Any] | None = None,
    s3_client: Any = None,
) -> list[dict[str, Any]]:
    """
    Entrypoint for checking whether daily raw files exist on S3 for `run_date`.
    """
    cfg = config or load_config()
    target_bucket = bucket or os.environ.get("S3_BUCKET") or cfg["storage"]["bucket"]
    client = s3_client or get_s3_client()

    files = list_daily_raw_files(
        s3_client=client,
        bucket=target_bucket,
        run_date=run_date,
        config=cfg,
    )

    if files:
        total_bytes = sum(int(f["size"]) for f in files)
        logger.info(
            f"Found {len(files)} raw file(s) ({total_bytes:,} bytes) for {run_date} "
            f"in bucket '{target_bucket}'"
        )
    else:
        logger.warning(f"No raw .tsv/.csv files found for {run_date} in bucket '{target_bucket}'")

    return files

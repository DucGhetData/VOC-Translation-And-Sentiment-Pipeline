"""
Phase 5 Data Quality — Custom validation gate for Silver Parquet outputs.

Validates Silver Parquet partitions produced for `ingestion_date=YYYY-MM-DD`,
writes a JSON quality report to:
    s3://<bucket>/quality/silver/ingestion_date=YYYY-MM-DD/report.json
and raises DataQualityError if any rule violates configured thresholds.
"""
from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from io import BytesIO
from typing import Any

import pyarrow.parquet as pq
from loguru import logger

from common.utils import get_s3_client, load_config, s3_key
from ingestion.check_source import parse_execution_date
from transformation.silver.etl_silver import SILVER_SCHEMA

VALID_RATING_GROUPS = frozenset({"negative", "neutral", "positive"})


class DataQualityError(ValueError):
    """Raised when one or more critical Silver data-quality checks fail."""


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single data quality check."""

    name: str
    category: str
    passed: bool
    checked_rows: int
    failed_rows: int
    failed_rate: float
    threshold: float
    details: str


def list_silver_files_for_ingestion_date(
    s3_client: Any, bucket: str, silver_base: str, ds: str
) -> list[str]:
    """List Silver Parquet keys written for `ingestion_date=ds` across all partitions."""
    prefix = f"{silver_base.strip('/')}/"
    file_prefix = f"part-{ds}-"
    paginator = s3_client.get_paginator("list_objects_v2")
    keys: list[str] = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = str(obj["Key"])
            size = int(obj.get("Size", 0))
            if size > 0 and key.endswith(".parquet") and key.rsplit("/", 1)[-1].startswith(file_prefix):
                keys.append(key)

    return sorted(keys)


def _safe_rate(failed: int, total: int) -> float:
    return round(failed / total, 6) if total > 0 else 0.0


def _evaluate_rate_check(
    name: str,
    category: str,
    checked_rows: int,
    failed_rows: int,
    max_rate: float,
    details: str,
) -> CheckResult:
    rate = _safe_rate(failed_rows, checked_rows)
    return CheckResult(
        name=name,
        category=category,
        passed=rate <= max_rate,
        checked_rows=checked_rows,
        failed_rows=failed_rows,
        failed_rate=rate,
        threshold=max_rate,
        details=details,
    )


def evaluate_silver_files(
    s3_client: Any,
    bucket: str,
    silver_keys: list[str],
    thresholds: dict[str, Any],
    silver_stats: dict[str, Any] | None = None,
) -> tuple[list[CheckResult], int]:
    """
    Stream each Silver Parquet file and run schema, volume, completeness,
    uniqueness, and business-validity checks.
    """
    checks: list[CheckResult] = []
    max_drop_rate = float(thresholds.get("max_drop_rate", 0.10))
    null_review_id_max_rate = float(thresholds.get("null_review_id_max_rate", 0.0))
    null_required_max_rate = float(thresholds.get("null_required_max_rate", 0.0))
    dup_max_rate = float(thresholds.get("duplicate_review_id_max_rate", 0.0))
    invalid_star_max_rate = float(thresholds.get("invalid_star_rating_max_rate", 0.0))
    invalid_votes_max_rate = float(thresholds.get("invalid_votes_max_rate", 0.0))
    invalid_rg_max_rate = float(thresholds.get("invalid_rating_group_max_rate", 0.0))

    # 1. Volume / drop-rate check from upstream Silver stats (when available)
    if silver_stats is not None:
        rows_read = int(silver_stats.get("rows_read", 0))
        rows_written = int(silver_stats.get("rows_written", 0))
        dropped_total = int(silver_stats.get("rows_dropped_invalid", 0)) + int(
            silver_stats.get("rows_dropped_duplicate", 0)
        )
        checks.append(
            _evaluate_rate_check(
                name="bronze_to_silver_drop_rate",
                category="volume",
                checked_rows=rows_read,
                failed_rows=dropped_total,
                max_rate=max_drop_rate,
                details=f"dropped={dropped_total}/{rows_read} from Bronze to Silver",
            )
        )
        if rows_read > 0 and rows_written == 0:
            checks.append(
                CheckResult(
                    name="non_empty_silver_output",
                    category="volume",
                    passed=False,
                    checked_rows=rows_read,
                    failed_rows=rows_read,
                    failed_rate=1.0,
                    threshold=0.0,
                    details="Bronze had rows but Silver produced 0 output rows",
                )
            )

    if not silver_keys:
        checks.append(
            CheckResult(
                name="silver_files_present",
                category="volume",
                passed=False,
                checked_rows=0,
                failed_rows=1,
                failed_rate=1.0,
                threshold=0.0,
                details="No Silver Parquet files found to validate",
            )
        )
        return checks, 0

    schema_failures = 0
    total_rows = 0
    null_review_id_rows = 0
    null_required_rows = 0
    duplicate_rows = 0
    invalid_star_rows = 0
    invalid_votes_rows = 0
    invalid_ratio_rows = 0
    invalid_text_metrics_rows = 0
    invalid_rating_group_rows = 0
    seen_review_ids: set[str] = set()

    for key in silver_keys:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
        table = pq.read_table(BytesIO(obj["Body"].read()))

        if not table.schema.equals(SILVER_SCHEMA):
            schema_failures += 1
            logger.error(f"Schema mismatch in s3://{bucket}/{key}")
            continue

        df = table.to_pandas()
        n = len(df)
        total_rows += n
        if n == 0:
            continue

        # Completeness
        rev_id = df["review_id"].astype("string").str.strip()
        bad_rev_id = rev_id.isna() | (rev_id == "")
        null_review_id_rows += int(bad_rev_id.sum())

        bad_prod_id = df["product_id"].isna() | (df["product_id"].astype("string").str.strip() == "")
        bad_text = df["review_text"].isna() | (df["review_text"].astype("string").str.strip() == "")
        bad_required = bad_rev_id | bad_prod_id | df["review_date"].isna() | df["star_rating"].isna() | bad_text
        null_required_rows += int(bad_required.sum())

        # Uniqueness across all files of the batch
        valid_ids = rev_id.loc[~bad_rev_id].tolist()
        for rid in valid_ids:
            if rid in seen_review_ids:
                duplicate_rows += 1
            else:
                seen_review_ids.add(rid)

        # Validity & business rules
        star_ok = df["star_rating"].between(1, 5, inclusive="both").fillna(False)
        invalid_star_rows += int((~star_ok).sum())

        votes_ok = (
            df["helpful_votes"].notna()
            & df["total_votes"].notna()
            & (df["helpful_votes"] >= 0)
            & (df["total_votes"] >= 0)
            & (df["helpful_votes"] <= df["total_votes"])
        ).fillna(False)
        invalid_votes_rows += int((~votes_ok).sum())

        ratio_ok = df["helpful_ratio"].between(0.0, 1.0, inclusive="both").fillna(False)
        invalid_ratio_rows += int((~ratio_ok).sum())

        metrics_ok = (
            df["review_length"].notna()
            & df["review_word_count"].notna()
            & (df["review_length"] > 0)
            & (df["review_word_count"] > 0)
        ).fillna(False)
        invalid_text_metrics_rows += int((~metrics_ok).sum())

        rg_ok = df["rating_group"].isin(VALID_RATING_GROUPS).fillna(False)
        invalid_rating_group_rows += int((~rg_ok).sum())

    checks.append(
        CheckResult(
            name="silver_schema_contract",
            category="schema",
            passed=schema_failures == 0,
            checked_rows=len(silver_keys),
            failed_rows=schema_failures,
            failed_rate=_safe_rate(schema_failures, len(silver_keys)),
            threshold=0.0,
            details=f"{len(silver_keys) - schema_failures}/{len(silver_keys)} file(s) matched SILVER_SCHEMA",
        )
    )

    if schema_failures == 0:
        checks.extend(
            [
                _evaluate_rate_check(
                    name="review_id_not_null",
                    category="completeness",
                    checked_rows=total_rows,
                    failed_rows=null_review_id_rows,
                    max_rate=null_review_id_max_rate,
                    details="review_id must be non-null and non-empty",
                ),
                _evaluate_rate_check(
                    name="required_fields_not_null",
                    category="completeness",
                    checked_rows=total_rows,
                    failed_rows=null_required_rows,
                    max_rate=null_required_max_rate,
                    details="review_id, product_id, review_date, star_rating, review_text must be non-null",
                ),
                _evaluate_rate_check(
                    name="review_id_unique",
                    category="uniqueness",
                    checked_rows=total_rows,
                    failed_rows=duplicate_rows,
                    max_rate=dup_max_rate,
                    details="review_id must be unique across the ingestion batch",
                ),
                _evaluate_rate_check(
                    name="star_rating_range",
                    category="validity",
                    checked_rows=total_rows,
                    failed_rows=invalid_star_rows,
                    max_rate=invalid_star_max_rate,
                    details="star_rating must be between 1 and 5",
                ),
                _evaluate_rate_check(
                    name="votes_consistency",
                    category="validity",
                    checked_rows=total_rows,
                    failed_rows=invalid_votes_rows,
                    max_rate=invalid_votes_max_rate,
                    details="helpful_votes >= 0, total_votes >= 0, helpful_votes <= total_votes",
                ),
                _evaluate_rate_check(
                    name="helpful_ratio_range",
                    category="validity",
                    checked_rows=total_rows,
                    failed_rows=invalid_votes_rows + invalid_ratio_rows,
                    max_rate=invalid_votes_max_rate,
                    details="helpful_ratio must be in [0.0, 1.0]",
                ),
                _evaluate_rate_check(
                    name="review_text_metrics_positive",
                    category="validity",
                    checked_rows=total_rows,
                    failed_rows=invalid_text_metrics_rows,
                    max_rate=null_required_max_rate,
                    details="review_length > 0 and review_word_count > 0",
                ),
                _evaluate_rate_check(
                    name="rating_group_domain",
                    category="validity",
                    checked_rows=total_rows,
                    failed_rows=invalid_rating_group_rows,
                    max_rate=invalid_rg_max_rate,
                    details="rating_group must be in {'negative', 'neutral', 'positive'}",
                ),
            ]
        )

    return checks, total_rows


def run_silver_quality_checks(
    run_date: str | date,
    silver_result: dict[str, Any] | None = None,
    bucket: str | None = None,
    config: dict[str, Any] | None = None,
    s3_client: Any = None,
) -> dict[str, Any]:
    """
    Validate Silver Parquet outputs for `run_date`, persist report JSON to S3,
    and raise DataQualityError if any check fails.
    """
    cfg = config or load_config()
    target_bucket = bucket or os.environ.get("S3_BUCKET") or cfg["storage"]["bucket"]
    client = s3_client or get_s3_client()
    dt = parse_execution_date(run_date)
    ds = dt.isoformat()

    silver_base = cfg["storage"]["paths"]["silver"]
    quality_base = cfg["storage"]["paths"]["quality"]
    thresholds: dict[str, Any] = cfg.get("quality", {}).get("thresholds", {})

    silver_keys = (
        list(silver_result.get("output_keys", []))
        if silver_result is not None and "output_keys" in silver_result
        else list_silver_files_for_ingestion_date(client, target_bucket, silver_base, ds)
    )

    checks, total_rows = evaluate_silver_files(
        s3_client=client,
        bucket=target_bucket,
        silver_keys=silver_keys,
        thresholds=thresholds,
        silver_stats=silver_result,
    )

    failed_checks = [c for c in checks if not c.passed]
    status = "passed" if not failed_checks else "failed"
    report_key = s3_key(quality_base, "silver", f"ingestion_date={ds}", "report.json")

    report: dict[str, Any] = {
        "ingestion_date": ds,
        "checked_at": datetime.now(UTC).isoformat(),
        "status": status,
        "files_checked": len(silver_keys),
        "total_rows": total_rows,
        "passed_checks": len(checks) - len(failed_checks),
        "failed_checks": len(failed_checks),
        "report_key": report_key,
        "checks": [asdict(c) for c in checks],
    }

    client.put_object(
        Bucket=target_bucket,
        Key=report_key,
        Body=json.dumps(report, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    logger.info(
        f"Silver quality report written to s3://{target_bucket}/{report_key} "
        f"(status={status}, passed={report['passed_checks']}/{len(checks)})"
    )

    if failed_checks:
        names = ", ".join(c.name for c in failed_checks)
        raise DataQualityError(f"Silver data quality failed for {ds}: {names}")

    return report

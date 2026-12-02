"""
VOC Pipeline — Main Airflow DAG.
"""
from __future__ import annotations

import logging
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import pendulum
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

SRC_DIR = str(Path(__file__).resolve().parents[1] / "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from ingestion.check_source import check_raw_source  # noqa: E402
from quality.silver_checks import run_silver_quality_checks  # noqa: E402
from transformation.bronze.etl_bronze import run_bronze_etl  # noqa: E402
from transformation.silver.etl_silver import run_silver_etl  # noqa: E402

logger = logging.getLogger(__name__)

default_args = {
    "owner": "voc-pipeline",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


def _check_source_task(ds: str, **context: Any) -> list[dict[str, Any]]:
    """
    Check whether daily raw .tsv/.csv files exist on S3 for `ds`.

    Raises FileNotFoundError when missing so Airflow retries every 15 minutes
    (1 initial run + 4 retries = 5 attempts total) before failing the DAG.
    """
    ti = context["ti"]
    try_number = getattr(ti, "try_number", 1)
    max_tries = getattr(ti, "max_tries", 5)

    files = check_raw_source(run_date=ds)
    if not files:
        msg = (
            f"No raw .tsv/.csv files found on S3 for {ds} "
            f"(attempt {try_number}/{max_tries})."
        )
        logger.warning(msg)
        raise FileNotFoundError(msg)

    ti.xcom_push(key="raw_files", value=files)
    return files


def _load_to_bronze_task(ds: str, **context: Any) -> dict[str, Any]:
    """Read daily raw files from S3 and write schema-controlled Bronze Parquet."""
    raw_files = context["ti"].xcom_pull(task_ids="check_source", key="raw_files")
    return run_bronze_etl(run_date=ds, raw_files=raw_files)


def _load_to_silver_task(ds: str, **context: Any) -> dict[str, Any]:
    """Clean, enrich, and partition Bronze Parquet into Silver Parquet on S3."""
    bronze_result = context["ti"].xcom_pull(task_ids="load_to_bronze")
    bronze_keys = bronze_result.get("output_keys") if isinstance(bronze_result, dict) else None
    return run_silver_etl(run_date=ds, bronze_keys=bronze_keys)


def _data_quality_task(ds: str, **context: Any) -> dict[str, Any]:
    """Validate Silver Parquet outputs and persist quality report to S3."""
    silver_result = context["ti"].xcom_pull(task_ids="load_to_silver")
    return run_silver_quality_checks(run_date=ds, silver_result=silver_result)


# def _placeholder_task(task_name: str) -> None:
#     """Placeholder — replace with real implementation in each phase."""
#     logger.info("[%s] Placeholder — not yet implemented", task_name)


with DAG(
    dag_id="voc_pipeline",
    description="VOC Translation & Sentiment Pipeline — Main DAG",
    schedule="0 7 * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    default_args=default_args,
    tags=["voc", "nlp", "etl"],
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # ── Phase 3/4: Raw Daily Check (5 attempts x 15 min) ──────────────────────
    check_source = PythonOperator(
        task_id="check_source",
        python_callable=_check_source_task,
        retries=4,
        retry_delay=timedelta(minutes=15),
        retry_exponential_backoff=False,
    )

    # ── Phase 4: ETL ─────────────────────────────────────────────────────────
    load_to_bronze = PythonOperator(
        task_id="load_to_bronze",
        python_callable=_load_to_bronze_task,
    )
    load_to_silver = PythonOperator(
        task_id="load_to_silver",
        python_callable=_load_to_silver_task,
    )
    #
    # ── Phase 5: Quality ─────────────────────────────────────────────────────
    data_quality = PythonOperator(
        task_id="data_quality",
        python_callable=_data_quality_task,
        retries=0,
    )
    #
    # # ── Phase 6: NLP ──────────────────────────────────────────────────────────
    # load_nlp_tracking = PythonOperator(
    #     task_id="load_nlp_tracking",
    #     python_callable=_placeholder_task,
    #     op_kwargs={"task_name": "load_nlp_tracking"},
    # )
    # language_detection = PythonOperator(
    #     task_id="language_detection",
    #     python_callable=_placeholder_task,
    #     op_kwargs={"task_name": "language_detection"},
    # )
    # translation = PythonOperator(
    #     task_id="translation",
    #     python_callable=_placeholder_task,
    #     op_kwargs={"task_name": "translation"},
    # )
    # sentiment = PythonOperator(
    #     task_id="sentiment",
    #     python_callable=_placeholder_task,
    #     op_kwargs={"task_name": "sentiment"},
    # )
    # update_nlp_tracking = PythonOperator(
    #     task_id="update_nlp_tracking",
    #     python_callable=_placeholder_task,
    #     op_kwargs={"task_name": "update_nlp_tracking"},
    # )
    #
    # # ── Phase 7: Gold ─────────────────────────────────────────────────────────
    # build_gold = PythonOperator(
    #     task_id="build_gold",
    #     python_callable=_placeholder_task,
    #     op_kwargs={"task_name": "build_gold"},
    # )
    # repair_athena_partitions = PythonOperator(
    #     task_id="repair_athena_partitions",
    #     python_callable=_placeholder_task,
    #     op_kwargs={"task_name": "repair_athena_partitions"},
    # )
    # final_quality_check = PythonOperator(
    #     task_id="final_quality_check",
    #     python_callable=_placeholder_task,
    #     op_kwargs={"task_name": "final_quality_check"},
    # )

    # ── Task Dependencies ─────────────────────────────────────────────────────
    (
        start
        >> check_source
        >> load_to_bronze
        >> load_to_silver
        >> data_quality
        # >> load_nlp_tracking
        # >> language_detection
        # >> translation
        # >> sentiment
        # >> update_nlp_tracking
        # >> build_gold
        # >> repair_athena_partitions
        # >> final_quality_check
        >> end
    )

"""
dags/assignment_batch_pipeline.py
==================================
Assignment Ingestion Pipeline: CSV → Hive Metastore Raw Layer
"""

from datetime import datetime, timedelta
from airflow import DAG
from dag_utils import (
    make_spark_task,
    make_validation_task,
    make_notify_task,
)

default_args = {
    "owner":             "data-engineering",
    "depends_on_past":   False,
    "retries":           2,
    "retry_delay":       timedelta(minutes=5),
    "retry_exponential_backoff": False,
    "email_on_failure":  False,
    "email_on_retry":    False,
}

RAW_TABLES = [
    "assignment_raw.orders",
    "assignment_raw.order_items"
]

with DAG(
    dag_id="assignment_csv_to_hive_ingestion",
    default_args=default_args,
    description="Pipeline murni ekstraksi data CSV masuk ke Hive Metastore Raw Layer",
    start_date=datetime(2025, 1, 1),
    schedule=None,          # Trigger manual via UI
    catchup=False,
    max_active_runs=1,
    tags=["assignment", "ingest", "pyspark", "hive"],
    doc_md=__doc__,
) as dag:

    # 1. Jalankan job pemindahan data CSV ke Hive
    extract_and_load_to_hive = make_spark_task(
        task_id="extract_and_load_to_hive",
        job_file="assignment_pyspark_job.py",
        driver_memory="1g",
        timeout_minutes=15,
    )

    # 2. Validasi row-count untuk memastikan data masuk ke Hive
    validate_raw_tables = make_validation_task(
        task_id="validate_raw_tables",
        database="assignment_raw",
        tables=RAW_TABLES,
        timeout_minutes=5,
    )

    # 3. Log notifikasi sukses
    notify_ingest_complete = make_notify_task(
        task_id="notify_ingest_complete",
        message="Data CSV sukses di-load ke Hive Metastore! Siap diolah di Jupyter Lab.",
    )

    # Urutan eksekusi pipeline
    extract_and_load_to_hive >> validate_raw_tables >> notify_ingest_complete

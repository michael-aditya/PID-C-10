from __future__ import annotations

import os
import time
from datetime import timedelta

import pendulum
import pymysql
import pymysql.cursors
import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator
from pymongo import MongoClient

from warehouse.etl import load_cnc_etl_result, run_cnc_etl_pipeline
from warehouse.loader import DEVICE_FIELDS, MACHINE_FIELDS


def _read_mysql_records(connection, table: str, fields: tuple[str, ...]) -> list[dict]:
    cursor = connection.cursor()
    try:
        cursor.execute("SELECT %s FROM %s ORDER BY %s" % (
            ", ".join(fields),
            table,
            fields[0],
        ))
        return list(cursor.fetchall())
    finally:
        cursor.close()


def _wait_for_initial_backfill(raw_db, timeout_seconds: float = 90.0) -> None:
    """Wait briefly on cold start if the simulator is still seeding the 7-day backfill."""
    backfill_days = int(os.getenv("BACKFILL_DAYS", "7"))
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        has_raw = raw_db["telemetry_raw"].count_documents({}, limit=1) > 0
        if backfill_days <= 0:
            if has_raw:
                return
        else:
            has_backfill_raw = (
                raw_db["telemetry_raw"].count_documents({"source": "backfill"}, limit=1) > 0
            )
            has_backfill_audit = (
                raw_db["injection_audit_log"].count_documents({"source": "backfill"}, limit=1) > 0
            )
            if has_raw and (not has_backfill_raw or has_backfill_audit):
                return
        time.sleep(2.0)


def run_cnc_etl() -> dict[str, int]:
    mongo_client = MongoClient(os.getenv("MONGO_URI", "mongodb://mongodb:27017/"))
    try:
        mysql_connection = pymysql.connect(
            host=os.getenv("MYSQL_HOST", "mysql"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            user=os.getenv("MYSQL_USER", "cnc_app"),
            password=os.getenv("MYSQL_PASSWORD", "cnc_app_password"),
            database=os.getenv("MYSQL_DATABASE", "cnc_master"),
            charset="utf8mb4",
            cursorclass=pymysql.cursors.DictCursor,
        )
        try:
            postgres_connection = psycopg2.connect(
                os.getenv(
                    "POSTGRES_DSN",
                    "postgresql://cnc_app:cnc_app_password@postgres:5432/cnc_dwh",
                )
            )
            try:
                raw_db = mongo_client[os.getenv("MONGO_DB", "cnc_raw")]
                _wait_for_initial_backfill(raw_db)
                raw_readings = raw_db["telemetry_raw"].find({}, {"_id": 0}, batch_size=5000)
                audit_log = raw_db["injection_audit_log"].find({}, {"_id": 0}, batch_size=5000)
                master_machines = _read_mysql_records(
                    mysql_connection, "machine", MACHINE_FIELDS
                )
                master_sensors = _read_mysql_records(mysql_connection, "device", DEVICE_FIELDS)
                result = run_cnc_etl_pipeline(
                    raw_readings,
                    audit_log,
                    master_machines,
                    master_sensors,
                )
                return load_cnc_etl_result(result, mysql_connection, postgres_connection)
            finally:
                postgres_connection.close()
        finally:
            mysql_connection.close()
    finally:
        mongo_client.close()


with DAG(
    dag_id="cnc_pandas_etl",
    description="Clean CNC telemetry, calculate health and RUL, and load cnc_dwh",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="@hourly",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={"owner": "anggota-3", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["cnc", "etl", "data-quality"],
) as dag:
    run_pipeline = PythonOperator(
        task_id="extract_clean_analyze_load",
        python_callable=run_cnc_etl,
        execution_timeout=timedelta(hours=2),
    )

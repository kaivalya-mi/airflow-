"""
ingestion_pipeline DAG
======================
Orchestrates the full Bronze → Silver → Gold pipeline.

Schedule: every 5 minutes (configurable via Airflow Variable 'pipeline_schedule')

Task graph:
  1. check_minio_health        – ping MinIO API
  2. load_bronze_to_postgres   – read new NDJSON files from MinIO, insert into
                                  bronze.raw_market_ticks / raw_sensor_readings
  3. dbt_run_bronze            – dbt run --select bronze  (staging views)
  4. dbt_test_bronze           – dbt test --select bronze
  5. dbt_run_silver            – dbt run --select silver  (incremental models)
  6. dbt_test_silver           – dbt test --select silver
  7. dbt_run_gold              – dbt run --select gold    (aggregate tables)
  8. dbt_test_gold             – dbt test --select gold
  9. record_pipeline_metrics   – write run stats to the pipeline_runs audit table
 10. notify_on_failure         – (branch) send alert if any upstream task failed

Design decisions:
  - DockerOperator for dbt so dbt's Python environment is isolated
  - PythonOperator for the MinIO→Postgres loader so we avoid network hops
  - All tasks use retry=2, retry_delay=2min to handle transient MinIO/PG issues
  - XComs carry loaded-file counts between tasks for the metrics task
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from io import BytesIO
from textwrap import dedent
from typing import Any

import boto3
import psycopg2
from psycopg2.extras import execute_values

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.operators.docker import DockerOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET",     "bronze")

PG_HOST     = os.getenv("PG_HOST",     "postgres")
PG_PORT     = int(os.getenv("PG_PORT", "5432"))
PG_DB       = os.getenv("PG_DB",       "ingestion")
PG_USER     = os.getenv("PG_USER",     "airflow")
PG_PASSWORD = os.getenv("PG_PASSWORD", "airflow_password")

DBT_IMAGE = os.getenv("DBT_IMAGE", "ingestion-platform-dbt:latest")

# ---------------------------------------------------------------------------
# Default args
# ---------------------------------------------------------------------------
DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,      # replace with True + email config in prod
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
}

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _pg_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
        connect_timeout=10,
    )


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def _ensure_bronze_tables(conn) -> None:
    """Create bronze tables if they do not exist (idempotent DDL)."""
    ddl = dedent("""
        CREATE SCHEMA IF NOT EXISTS bronze;
        CREATE SCHEMA IF NOT EXISTS silver;
        CREATE SCHEMA IF NOT EXISTS gold;

        CREATE TABLE IF NOT EXISTS bronze.raw_market_ticks (
            event_id        TEXT        NOT NULL,
            event_type      TEXT        NOT NULL DEFAULT 'market_tick',
            symbol          TEXT        NOT NULL,
            price           NUMERIC(20,8),
            bid             NUMERIC(20,8),
            ask             NUMERIC(20,8),
            volume          NUMERIC(20,8),
            exchange        TEXT,
            produced_at     TIMESTAMPTZ,
            ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
            source_file     TEXT,
            PRIMARY KEY (event_id, produced_at)
        ) PARTITION BY RANGE (produced_at);

        -- Auto-create monthly partitions for current and next month
        DO $$
        DECLARE
            cur_month DATE := date_trunc('month', now());
        BEGIN
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS bronze.raw_market_ticks_%s
                 PARTITION OF bronze.raw_market_ticks
                 FOR VALUES FROM (%L) TO (%L)',
                to_char(cur_month, 'YYYY_MM'),
                cur_month,
                cur_month + interval '1 month'
            );
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS bronze.raw_market_ticks_%s
                 PARTITION OF bronze.raw_market_ticks
                 FOR VALUES FROM (%L) TO (%L)',
                to_char(cur_month + interval '1 month', 'YYYY_MM'),
                cur_month + interval '1 month',
                cur_month + interval '2 months'
            );
        END $$;

        CREATE TABLE IF NOT EXISTS bronze.raw_sensor_readings (
            event_id        TEXT        NOT NULL,
            event_type      TEXT        NOT NULL DEFAULT 'sensor_reading',
            sensor_id       TEXT        NOT NULL,
            temperature     NUMERIC(10,4),
            humidity        NUMERIC(10,4),
            pressure        NUMERIC(10,4),
            battery_pct     NUMERIC(6,2),
            lat             NUMERIC(12,8),
            lon             NUMERIC(12,8),
            status          TEXT,
            produced_at     TIMESTAMPTZ,
            ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
            source_file     TEXT,
            PRIMARY KEY (event_id, produced_at)
        ) PARTITION BY RANGE (produced_at);

        DO $$
        DECLARE
            cur_month DATE := date_trunc('month', now());
        BEGIN
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS bronze.raw_sensor_readings_%s
                 PARTITION OF bronze.raw_sensor_readings
                 FOR VALUES FROM (%L) TO (%L)',
                to_char(cur_month, 'YYYY_MM'),
                cur_month,
                cur_month + interval '1 month'
            );
        END $$;

        -- Audit table
        CREATE TABLE IF NOT EXISTS public.pipeline_runs (
            run_id              BIGSERIAL   PRIMARY KEY,
            dag_id              TEXT        NOT NULL,
            run_date            TIMESTAMPTZ NOT NULL DEFAULT now(),
            files_processed     INT         DEFAULT 0,
            market_rows_loaded  INT         DEFAULT 0,
            sensor_rows_loaded  INT         DEFAULT 0,
            status              TEXT        NOT NULL DEFAULT 'running',
            error_message       TEXT,
            duration_seconds    NUMERIC(10,2)
        );

        -- Watermark table: tracks which MinIO files we have already loaded
        CREATE TABLE IF NOT EXISTS public.minio_watermarks (
            bucket      TEXT    NOT NULL,
            object_key  TEXT    NOT NULL,
            loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
            row_count   INT     NOT NULL DEFAULT 0,
            PRIMARY KEY (bucket, object_key)
        );
    """)
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()


# ---------------------------------------------------------------------------
# Task functions
# ---------------------------------------------------------------------------

def check_minio_health(**ctx) -> None:
    s3 = _s3_client()
    try:
        s3.list_buckets()
        log.info("MinIO health check passed")
    except Exception as exc:
        raise RuntimeError(f"MinIO unreachable: {exc}") from exc


def load_bronze_to_postgres(**ctx) -> dict[str, int]:
    """
    Read unprocessed NDJSON files from MinIO bronze bucket,
    insert rows into Postgres bronze tables, mark files as processed
    in the minio_watermarks table.

    Returns a dict of counts pushed to XCom.
    """
    s3   = _s3_client()
    conn = _pg_conn()

    _ensure_bronze_tables(conn)

    # Discover all objects in the bucket
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=MINIO_BUCKET)

    all_keys = []
    for page in pages:
        for obj in page.get("Contents", []):
            all_keys.append(obj["Key"])

    if not all_keys:
        log.info("No objects found in bucket '%s'", MINIO_BUCKET)
        return {"files": 0, "market_rows": 0, "sensor_rows": 0}

    # Find already-loaded keys
    with conn.cursor() as cur:
        cur.execute(
            "SELECT object_key FROM public.minio_watermarks WHERE bucket = %s",
            (MINIO_BUCKET,),
        )
        loaded_keys = {row[0] for row in cur.fetchall()}

    new_keys = [k for k in all_keys if k not in loaded_keys]
    log.info("Found %d new files to load (total=%d, already loaded=%d)",
             len(new_keys), len(all_keys), len(loaded_keys))

    market_rows = 0
    sensor_rows = 0
    ingested_at = datetime.now(timezone.utc)

    MARKET_COLS = "(event_id, symbol, price, bid, ask, volume, exchange, produced_at, ingested_at, source_file)"
    SENSOR_COLS = "(event_id, sensor_id, temperature, humidity, pressure, battery_pct, lat, lon, status, produced_at, ingested_at, source_file)"

    for key in new_keys:
        try:
            obj = s3.get_object(Bucket=MINIO_BUCKET, Key=key)
            body = obj["Body"].read().decode("utf-8")
            records = [json.loads(line) for line in body.splitlines() if line.strip()]

            market_batch = []
            sensor_batch = []

            for r in records:
                event_type = r.get("event_type", "")
                produced_at = r.get("produced_at")

                if event_type == "market_tick":
                    market_batch.append((
                        r.get("event_id"),
                        r.get("symbol"),
                        r.get("price"),
                        r.get("bid"),
                        r.get("ask"),
                        r.get("volume"),
                        r.get("exchange"),
                        produced_at,
                        ingested_at,
                        key,
                    ))
                elif event_type == "sensor_reading":
                    loc = r.get("location") or {}
                    sensor_batch.append((
                        r.get("event_id"),
                        r.get("sensor_id"),
                        r.get("temperature"),
                        r.get("humidity"),
                        r.get("pressure"),
                        r.get("battery_pct"),
                        loc.get("lat"),
                        loc.get("lon"),
                        r.get("status"),
                        produced_at,
                        ingested_at,
                        key,
                    ))

            with conn.cursor() as cur:
                if market_batch:
                    execute_values(
                        cur,
                        f"""
                        INSERT INTO bronze.raw_market_ticks {MARKET_COLS} VALUES %s
                        ON CONFLICT (event_id, produced_at) DO NOTHING
                        """,
                        market_batch,
                    )
                    market_rows += len(market_batch)

                if sensor_batch:
                    execute_values(
                        cur,
                        f"""
                        INSERT INTO bronze.raw_sensor_readings {SENSOR_COLS} VALUES %s
                        ON CONFLICT (event_id, produced_at) DO NOTHING
                        """,
                        sensor_batch,
                    )
                    sensor_rows += len(sensor_batch)

                # Mark file as processed
                cur.execute(
                    """
                    INSERT INTO public.minio_watermarks (bucket, object_key, loaded_at, row_count)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (bucket, object_key) DO NOTHING
                    """,
                    (MINIO_BUCKET, key, ingested_at, len(records)),
                )

            conn.commit()
            log.info("Loaded %s  market=%d sensor=%d", key, len(market_batch), len(sensor_batch))

        except Exception as exc:
            conn.rollback()
            log.error("Failed to load %s: %s", key, exc)
            raise

    conn.close()

    result = {"files": len(new_keys), "market_rows": market_rows, "sensor_rows": sensor_rows}
    ctx["ti"].xcom_push(key="load_stats", value=result)
    log.info("Load complete: %s", result)
    return result


def record_pipeline_metrics(**ctx) -> None:
    """Write pipeline run statistics to the audit table."""
    ti = ctx["ti"]
    dag_run = ctx["dag_run"]
    stats = ti.xcom_pull(task_ids="load_bronze_to_postgres", key="load_stats") or {}

    start_time = dag_run.start_date
    end_time   = datetime.now(timezone.utc)
    duration   = (end_time - start_time).total_seconds() if start_time else None

    conn = _pg_conn()
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO public.pipeline_runs
                (dag_id, run_date, files_processed, market_rows_loaded,
                 sensor_rows_loaded, status, duration_seconds)
            VALUES (%s, %s, %s, %s, %s, 'success', %s)
            """,
            (
                ctx["dag"].dag_id,
                end_time,
                stats.get("files", 0),
                stats.get("market_rows", 0),
                stats.get("sensor_rows", 0),
                duration,
            ),
        )
    conn.commit()
    conn.close()
    log.info("Pipeline metrics recorded: %s", stats)


def check_for_failures(**ctx) -> str:
    """Branch: if any upstream task failed, route to notify; else skip."""
    ti = ctx["ti"]
    failed_tasks = [
        t for t in ctx["dag_run"].get_task_instances()
        if t.state == "failed"
    ]
    if failed_tasks:
        log.warning("Failed tasks detected: %s", [t.task_id for t in failed_tasks])
        return "notify_on_failure"
    return "skip_notification"


def notify_on_failure(**ctx) -> None:
    """
    Placeholder notification task.
    In production: send to Slack / PagerDuty / email.
    """
    ti = ctx["ti"]
    dag_id  = ctx["dag"].dag_id
    run_id  = ctx["dag_run"].run_id
    log.error("ALERT: Pipeline %s run %s has failures. Implement Slack/PD here.", dag_id, run_id)
    # Example Slack webhook call:
    # import requests
    # requests.post(Variable.get("slack_webhook_url"), json={
    #     "text": f":red_circle: Pipeline `{dag_id}` failed on run `{run_id}`"
    # })


# ---------------------------------------------------------------------------
# Shared dbt DockerOperator kwargs factory
# ---------------------------------------------------------------------------

def dbt_task(task_id: str, dbt_command: list[str], dag: DAG) -> DockerOperator:
    """
    Factory for dbt DockerOperator tasks.
    All dbt tasks share the same image, env vars, and network.
    """
    return DockerOperator(
        task_id=task_id,
        image=DBT_IMAGE,
        command=dbt_command + ["--profiles-dir", "/root/.dbt", "--project-dir", "/dbt"],
        network_mode="ingestion-platform_default",  # matches docker-compose network
        auto_remove="force",
        environment={
            "DBT_DB_HOST":     PG_HOST,
            "DBT_DB_PORT":     str(PG_PORT),
            "DBT_DB_USER":     "dbt",
            "DBT_DB_PASSWORD": os.getenv("DBT_DB_PASSWORD", "dbt_password"),
            "DBT_DB_NAME":     PG_DB,
        },
        mount_tmp_dir=False,
        dag=dag,
        retries=DEFAULT_ARGS["retries"],
        retry_delay=DEFAULT_ARGS["retry_delay"],
    )


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

with DAG(
    dag_id="ingestion_pipeline",
    description="Bronze→Silver→Gold ingestion pipeline (WebSocket → MinIO → Postgres → dbt)",
    default_args=DEFAULT_ARGS,
    schedule=Variable.get("pipeline_schedule", default_var="*/5 * * * *"),
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,          # prevent concurrent runs trampling each other
    tags=["ingestion", "bronze", "silver", "gold", "dbt"],
) as dag:

    # ------------------------------------------------------------------
    # 1. Health check
    # ------------------------------------------------------------------
    t_health = PythonOperator(
        task_id="check_minio_health",
        python_callable=check_minio_health,
    )

    # ------------------------------------------------------------------
    # 2. Bronze load
    # ------------------------------------------------------------------
    t_load = PythonOperator(
        task_id="load_bronze_to_postgres",
        python_callable=load_bronze_to_postgres,
    )

    # ------------------------------------------------------------------
    # 3–4. dbt Bronze
    # ------------------------------------------------------------------
    t_dbt_bronze_run  = dbt_task("dbt_run_bronze",  ["dbt", "run",  "--select", "bronze"], dag)
    t_dbt_bronze_test = dbt_task("dbt_test_bronze", ["dbt", "test", "--select", "bronze"], dag)

    # ------------------------------------------------------------------
    # 5–6. dbt Silver
    # ------------------------------------------------------------------
    t_dbt_silver_run  = dbt_task("dbt_run_silver",  ["dbt", "run",  "--select", "silver"], dag)
    t_dbt_silver_test = dbt_task("dbt_test_silver", ["dbt", "test", "--select", "silver"], dag)

    # ------------------------------------------------------------------
    # 7–8. dbt Gold
    # ------------------------------------------------------------------
    t_dbt_gold_run  = dbt_task("dbt_run_gold",  ["dbt", "run",  "--select", "gold"], dag)
    t_dbt_gold_test = dbt_task("dbt_test_gold", ["dbt", "test", "--select", "gold"], dag)

    # ------------------------------------------------------------------
    # 9. Metrics
    # ------------------------------------------------------------------
    t_metrics = PythonOperator(
        task_id="record_pipeline_metrics",
        python_callable=record_pipeline_metrics,
        trigger_rule=TriggerRule.ALL_DONE,   # run even if tests fail
    )

    # ------------------------------------------------------------------
    # 10. Branch + notification
    # ------------------------------------------------------------------
    t_branch = BranchPythonOperator(
        task_id="check_for_failures",
        python_callable=check_for_failures,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    t_notify = PythonOperator(
        task_id="notify_on_failure",
        python_callable=notify_on_failure,
    )

    t_skip = EmptyOperator(task_id="skip_notification")

    t_done = EmptyOperator(
        task_id="pipeline_complete",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ------------------------------------------------------------------
    # Dependency graph
    # ------------------------------------------------------------------
    (
        t_health
        >> t_load
        >> t_dbt_bronze_run
        >> t_dbt_bronze_test
        >> t_dbt_silver_run
        >> t_dbt_silver_test
        >> t_dbt_gold_run
        >> t_dbt_gold_test
        >> t_metrics
        >> t_branch
        >> [t_notify, t_skip]
        >> t_done
    )

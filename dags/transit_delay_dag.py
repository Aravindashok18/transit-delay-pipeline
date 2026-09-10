"""Airflow DAG: daily Chennai transit delay ETL.

Pulls the prior day's records from the transit feed, validates schema/null
rules, and upserts into Postgres at 6 AM local time. Each stage is a
PythonOperator calling straight into `src.pipeline` / `src.validate` /
`src.load` so the DAG stays a thin scheduling layer over logic that is unit
tested independently of Airflow.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.api_client import MockTransitAPIClient
from src.load import connect_postgres, connect_sqlite, upsert_records
from src.validate import validate_records

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _service_date(**context) -> str:
    return context["logical_date"].date().isoformat()


def extract_task(**context):
    service_date = date.fromisoformat(_service_date(**context))
    client = MockTransitAPIClient(records_per_day=50_000)
    records = list(client.fetch_records(service_date))
    context["ti"].xcom_push(key="raw_count", value=len(records))
    return [r.__dict__ for r in records]


def validate_task(**context):
    from src.api_client import RawRecord

    raw_dicts = context["ti"].xcom_pull(task_ids="extract")
    raw = [RawRecord(**d) for d in raw_dicts]
    result = validate_records(raw)
    context["ti"].xcom_push(key="reject_rate", value=result.reject_rate)
    return [c.__dict__ for c in result.clean]


def load_task(**context):
    import os

    from src.validate import CleanRecord

    clean_dicts = context["ti"].xcom_pull(task_ids="validate")
    clean = [CleanRecord(**d) for d in clean_dicts]

    dsn = os.environ.get("DATABASE_URL")
    if dsn:
        conn, paramstyle = connect_postgres(dsn), "pyformat"
    else:
        conn, paramstyle = connect_sqlite("/tmp/transit.db"), "qmark"

    written = upsert_records(conn, clean, paramstyle=paramstyle)
    conn.close()
    context["ti"].xcom_push(key="written", value=written)


with DAG(
    dag_id="transit_delay_daily_etl",
    default_args=default_args,
    description="Extract, validate, and load Chennai transit delay records into Postgres.",
    schedule_interval="0 6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["transit", "etl"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=extract_task)
    validate = PythonOperator(task_id="validate", python_callable=validate_task)
    load = PythonOperator(task_id="load", python_callable=load_task)

    extract >> validate >> load

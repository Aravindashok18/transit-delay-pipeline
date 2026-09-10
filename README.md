# Transit Delay Pipeline

A daily batch ETL pipeline for transit on-time-performance data: extract from
a feed API, validate schema and null rules, and load into a relational
database with idempotent upserts.

## Why

Transit delay data is useful for reporting only if re-running a day's load
(after a failed task, a schema fix, or a backfill) doesn't create duplicate
rows. This project is built around that constraint: every load is an upsert
keyed on `(route_id, vehicle_id, scheduled_time)`, so the pipeline can be
re-run freely.

## Architecture

```
Airflow DAG (dags/transit_delay_dag.py)
  extract  -> src/api_client.py   fetch one service_date from the feed
  validate -> src/validate.py     schema + null-rule checks, splits clean/rejected
  load     -> src/load.py         batched upsert into Postgres/SQLite
```

The DAG is a thin scheduling layer: each task calls straight into `src/`,
which is unit tested independently of Airflow (`tests/`).

### Data source

There is no public, authenticated-free, real-time Chennai transit delay API
suitable for unattended CI, so `src/api_client.py` defines the client
interface (`TransitAPIClient.fetch_records`) plus a `MockTransitAPIClient`
that generates schema-accurate synthetic records (with ~0.5% malformed rows,
matching real feed noise) for local development and tests. Pointing the
pipeline at a real feed means implementing that same interface — nothing
downstream changes.

### Database

The upsert SQL (`INSERT ... ON CONFLICT (...) DO UPDATE SET ...`) is valid on
both SQLite (>= 3.24) and Postgres (>= 9.5), so `src/load.py` targets SQLite
by default for local dev/tests and switches to Postgres when `DATABASE_URL`
is set — same code path, same SQL template.

## Running it

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# one day's load, against local SQLite
python -m src.pipeline --date 2026-01-05 --records 50000

# against Postgres
export DATABASE_URL=postgresql://user:pass@localhost:5432/transit
python -m src.pipeline --date 2026-01-05 --records 50000
```

Run the tests:

```bash
pytest tests/ -v
```

To run under Airflow, put `dags/` on your `AIRFLOW__CORE__DAGS_FOLDER` and
`src/` on the Python path; `apache-airflow` is not installed by default here
since it's a heavy dependency not needed to run or test the pipeline logic
itself.

## Measured performance

Measured on this machine (Python 3.9, SQLite, single process, no network —
see `src/pipeline.py`):

| Stage | Time (50,000 records) |
|---|---|
| extract (mock feed) | ~0.29s |
| validate | ~0.07s |
| load (batched upsert, batch_size=1000) | ~0.09–0.13s |
| **total** | **~0.45–0.49s** |

Idempotency check: running the same service date 3 times in a row against a
fresh database produces the same row count as running it once — no
duplicate rows (`tests/test_pipeline.py::test_upsert_is_idempotent_across_reruns`).

Against a real Postgres instance over a network, load time will be higher
than the SQLite numbers above; `execute_values`-style batching in
`upsert_records` is what keeps that cost down as record volume grows.

## Project layout

```
dags/transit_delay_dag.py   Airflow DAG definition
src/api_client.py           feed client interface + mock implementation
src/validate.py             schema/null validation
src/load.py                 batched upsert loader (SQLite + Postgres)
src/pipeline.py             standalone runner used by both the CLI and the DAG
tests/                      pytest suite (validation + idempotency)
```

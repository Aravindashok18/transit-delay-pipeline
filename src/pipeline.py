"""End-to-end pipeline: extract -> validate -> load.

Runnable standalone (`python -m src.pipeline`) for local development, and
imported by the Airflow DAG so the task callables and this script share the
exact same logic.
"""
from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import date

from src.api_client import MockTransitAPIClient
from src.load import connect_postgres, connect_sqlite, upsert_records
from src.validate import validate_records

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("transit_pipeline")


def run(service_date: date, records_per_day: int = 50_000, sqlite_path: str = "transit.db", seed: int | None = None) -> dict:
    start = time.perf_counter()

    client = MockTransitAPIClient(records_per_day=records_per_day, seed=seed)
    raw = list(client.fetch_records(service_date))
    extract_s = time.perf_counter() - start

    t = time.perf_counter()
    result = validate_records(raw)
    validate_s = time.perf_counter() - t

    t = time.perf_counter()
    dsn = os.environ.get("DATABASE_URL")
    if dsn:
        conn = connect_postgres(dsn)
        paramstyle = "pyformat"
    else:
        conn = connect_sqlite(sqlite_path)
        paramstyle = "qmark"
    written = upsert_records(conn, result.clean, paramstyle=paramstyle)
    conn.close()
    load_s = time.perf_counter() - t

    total_s = time.perf_counter() - start
    stats = {
        "service_date": service_date.isoformat(),
        "fetched": len(raw),
        "clean": len(result.clean),
        "rejected": len(result.rejected),
        "reject_rate": round(result.reject_rate, 4),
        "written": written,
        "extract_s": round(extract_s, 2),
        "validate_s": round(validate_s, 2),
        "load_s": round(load_s, 2),
        "total_s": round(total_s, 2),
    }
    logger.info("pipeline run complete: %s", stats)
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the transit delay ETL pipeline for one service date.")
    parser.add_argument("--date", default=date.today().isoformat())
    parser.add_argument("--records", type=int, default=50_000)
    parser.add_argument("--sqlite-path", default="transit.db")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    run(date.fromisoformat(args.date), records_per_day=args.records, sqlite_path=args.sqlite_path, seed=args.seed)

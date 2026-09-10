"""Idempotent upsert loader for validated transit records.

Targets Postgres in production (via DATABASE_URL) and SQLite for local
development/tests. Both engines support the same
`INSERT ... ON CONFLICT (...) DO UPDATE SET ...` syntax (SQLite >= 3.24,
Postgres >= 9.5), so one SQL template drives both -- only the paramstyle
and connection differ.

The composite key (route_id, vehicle_id, scheduled_time) uniquely
identifies one scheduled stop visit, so re-running a day's load (e.g. after
a failed task retry) overwrites rows in place instead of duplicating them.
"""
from __future__ import annotations

import sqlite3
from typing import Iterable, Protocol

from src.validate import CleanRecord

SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS transit_delays (
    route_id TEXT NOT NULL,
    vehicle_id TEXT NOT NULL,
    stop_id TEXT NOT NULL,
    scheduled_time TEXT NOT NULL,
    actual_time TEXT,
    service_date TEXT NOT NULL,
    delay_minutes REAL,
    passenger_load_pct REAL,
    loaded_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (route_id, vehicle_id, scheduled_time)
);
CREATE INDEX IF NOT EXISTS idx_transit_delays_service_date ON transit_delays (service_date);
"""

POSTGRES_SCHEMA = """
CREATE TABLE IF NOT EXISTS transit_delays (
    route_id TEXT NOT NULL,
    vehicle_id TEXT NOT NULL,
    stop_id TEXT NOT NULL,
    scheduled_time TEXT NOT NULL,
    actual_time TEXT,
    service_date TEXT NOT NULL,
    delay_minutes REAL,
    passenger_load_pct REAL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (route_id, vehicle_id, scheduled_time)
);
CREATE INDEX IF NOT EXISTS idx_transit_delays_service_date ON transit_delays (service_date);
"""

UPSERT_SQL = """
INSERT INTO transit_delays
    (route_id, vehicle_id, stop_id, scheduled_time, actual_time, service_date,
     delay_minutes, passenger_load_pct, loaded_at)
VALUES ({placeholders})
ON CONFLICT (route_id, vehicle_id, scheduled_time) DO UPDATE SET
    stop_id = excluded.stop_id,
    actual_time = excluded.actual_time,
    service_date = excluded.service_date,
    delay_minutes = excluded.delay_minutes,
    passenger_load_pct = excluded.passenger_load_pct,
    loaded_at = excluded.loaded_at
"""


class DBConnection(Protocol):
    def cursor(self):
        ...

    def commit(self):
        ...


def connect_sqlite(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.executescript(SQLITE_SCHEMA)
    conn.commit()
    return conn


def connect_postgres(dsn: str):
    import psycopg2  # imported lazily so sqlite-only environments need not install it

    conn = psycopg2.connect(dsn)
    with conn.cursor() as cur:
        cur.execute(POSTGRES_SCHEMA)
    conn.commit()
    return conn


def _now_placeholder(paramstyle: str) -> str:
    return "?" if paramstyle == "qmark" else "%s"


def upsert_records(conn, records: Iterable[CleanRecord], paramstyle: str = "qmark", batch_size: int = 1000) -> int:
    """Batched upsert. Returns the number of rows written."""
    from datetime import datetime, timezone

    ph = _now_placeholder(paramstyle)
    sql = UPSERT_SQL.format(placeholders=", ".join([ph] * 9))

    cur = conn.cursor()
    batch: list[tuple] = []
    written = 0
    now = datetime.now(timezone.utc).isoformat()

    def flush():
        nonlocal written
        if not batch:
            return
        if hasattr(cur, "executemany"):
            cur.executemany(sql, batch)
        written += len(batch)
        batch.clear()

    for r in records:
        batch.append(
            (
                r.route_id,
                r.vehicle_id,
                r.stop_id,
                r.scheduled_time,
                r.actual_time,
                r.service_date,
                r.delay_minutes,
                r.passenger_load_pct,
                now,
            )
        )
        if len(batch) >= batch_size:
            flush()

    flush()
    conn.commit()
    return written

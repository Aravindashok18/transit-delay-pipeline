from datetime import date

from src.api_client import MockTransitAPIClient
from src.load import connect_sqlite, upsert_records
from src.validate import validate_records


def test_mock_client_generates_requested_volume():
    client = MockTransitAPIClient(records_per_day=1000, seed=1)
    records = list(client.fetch_records(date(2026, 1, 5)))
    assert len(records) == 1000


def test_validate_rejects_malformed_scheduled_time():
    client = MockTransitAPIClient(records_per_day=2000, seed=2)
    records = list(client.fetch_records(date(2026, 1, 5)))
    result = validate_records(records)
    assert len(result.clean) + len(result.rejected) == 2000
    assert result.reject_rate < 0.05  # noise is ~2% by construction
    for record, reason in result.rejected:
        assert reason


def test_delay_minutes_computed_from_actual_minus_scheduled():
    client = MockTransitAPIClient(records_per_day=500, seed=3)
    result = validate_records(client.fetch_records(date(2026, 1, 5)))
    with_actual = [r for r in result.clean if r.actual_time is not None]
    assert with_actual
    assert any(r.delay_minutes is not None for r in with_actual)


def test_upsert_is_idempotent_across_reruns(tmp_path):
    db_path = str(tmp_path / "test.db")
    client = MockTransitAPIClient(records_per_day=5000, seed=42)
    result = validate_records(client.fetch_records(date(2026, 1, 5)))

    conn = connect_sqlite(db_path)
    upsert_records(conn, result.clean)
    upsert_records(conn, result.clean)
    upsert_records(conn, result.clean)

    row_count = conn.execute("SELECT COUNT(*) FROM transit_delays").fetchone()[0]
    conn.close()

    distinct_keys = len({(r.route_id, r.vehicle_id, r.scheduled_time) for r in result.clean})
    assert row_count == distinct_keys


def test_upsert_updates_existing_row_on_rerun(tmp_path):
    db_path = str(tmp_path / "test2.db")
    client = MockTransitAPIClient(records_per_day=200, seed=7)
    result = validate_records(client.fetch_records(date(2026, 1, 5)))

    conn = connect_sqlite(db_path)
    upsert_records(conn, result.clean)

    changed = result.clean[0]
    changed.passenger_load_pct = 99.9
    upsert_records(conn, [changed])

    row = conn.execute(
        "SELECT passenger_load_pct FROM transit_delays WHERE route_id=? AND vehicle_id=? AND scheduled_time=?",
        (changed.route_id, changed.vehicle_id, changed.scheduled_time),
    ).fetchone()
    conn.close()
    assert row[0] == 99.9

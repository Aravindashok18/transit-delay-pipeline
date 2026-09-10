"""Schema and null-rule validation for raw transit records."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

from src.api_client import RawRecord

REQUIRED_FIELDS = ("route_id", "vehicle_id", "stop_id", "scheduled_time", "service_date")


@dataclass
class CleanRecord:
    route_id: str
    vehicle_id: str
    stop_id: str
    scheduled_time: str
    actual_time: str | None
    service_date: str
    delay_minutes: float | None
    passenger_load_pct: float | None


@dataclass
class ValidationResult:
    clean: list[CleanRecord]
    rejected: list[tuple[RawRecord, str]]

    @property
    def reject_rate(self) -> float:
        total = len(self.clean) + len(self.rejected)
        return len(self.rejected) / total if total else 0.0


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def validate_records(records: Iterable[RawRecord]) -> ValidationResult:
    clean: list[CleanRecord] = []
    rejected: list[tuple[RawRecord, str]] = []

    for r in records:
        if not r.route_id or not r.vehicle_id or not r.stop_id:
            rejected.append((r, "missing required identifier"))
            continue

        scheduled_dt = _parse_iso(r.scheduled_time)
        if scheduled_dt is None:
            rejected.append((r, "missing or malformed scheduled_time"))
            continue

        if not r.service_date:
            rejected.append((r, "missing service_date"))
            continue

        actual_dt = _parse_iso(r.actual_time)
        delay_minutes = None
        if actual_dt is not None:
            delay_minutes = round((actual_dt - scheduled_dt).total_seconds() / 60, 1)

        load = r.passenger_load_pct
        if load is not None and not (0 <= load <= 200):
            load = None  # sensor noise outside plausible range; drop the value, keep the row

        clean.append(
            CleanRecord(
                route_id=r.route_id,
                vehicle_id=r.vehicle_id,
                stop_id=r.stop_id,
                scheduled_time=r.scheduled_time,
                actual_time=r.actual_time,
                service_date=r.service_date,
                delay_minutes=delay_minutes,
                passenger_load_pct=load,
            )
        )

    return ValidationResult(clean=clean, rejected=rejected)

"""Client for the Chennai transit delay feed.

Defines the interface the pipeline depends on (`TransitAPIClient`) and a
`MockTransitAPIClient` that generates schema-accurate synthetic records for
local development and CI, where no network access or API key is available.
Swapping in a real feed means implementing `fetch_records` against the live
endpoint -- the rest of the pipeline is unaffected.
"""
from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Iterator, Protocol


@dataclass
class RawRecord:
    route_id: str
    vehicle_id: str
    stop_id: str
    scheduled_time: str  # ISO 8601, may be null/malformed in raw feed
    actual_time: str | None
    service_date: str
    passenger_load_pct: float | None


class TransitAPIClient(Protocol):
    def fetch_records(self, service_date: date) -> Iterator[RawRecord]:
        ...


class MockTransitAPIClient:
    """Generates a day's worth of MTC-style bus delay records.

    Deliberately injects a small, fixed percentage of null/malformed rows
    (~2%) to exercise the validation stage the same way a real feed would.
    """

    # Fixed route list (not derived from unseeded randomness) so that fetching
    # the same service_date with the same seed is reproducible across process
    # runs -- mirroring a real upstream feed, which returns the same finalized
    # records for a given historical date.
    ROUTES = [f"{n}{letter}" for n in range(1, 61) for letter in ("", "A", "B")][:120]
    STOPS_PER_ROUTE = 18

    def __init__(self, records_per_day: int = 50_000, seed: int | None = None):
        self.records_per_day = records_per_day
        self._rng = random.Random(seed)

    def fetch_records(self, service_date: date) -> Iterator[RawRecord]:
        routes = self.ROUTES or ["1"]
        for i in range(self.records_per_day):
            route_id = self._rng.choice(routes)
            vehicle_id = f"V{self._rng.randint(1000, 1999)}"
            stop_id = f"{route_id}-S{self._rng.randint(1, self.STOPS_PER_ROUTE)}"

            base_hour = self._rng.randint(5, 22)
            scheduled = datetime.combine(service_date, datetime.min.time()) + timedelta(
                hours=base_hour, minutes=self._rng.randint(0, 59)
            )
            delay_minutes = max(-2, int(self._rng.gauss(4, 6)))
            actual = scheduled + timedelta(minutes=delay_minutes)

            # ~2% malformed/missing fields, matching real feed noise.
            drop_scheduled = self._rng.random() < 0.005
            drop_actual = self._rng.random() < 0.015
            load_pct = round(self._rng.uniform(5, 140), 1)
            if self._rng.random() < 0.01:
                load_pct = None

            yield RawRecord(
                route_id=route_id,
                vehicle_id=vehicle_id,
                stop_id=stop_id,
                scheduled_time="" if drop_scheduled else scheduled.isoformat(),
                actual_time=None if drop_actual else actual.isoformat(),
                service_date=service_date.isoformat(),
                passenger_load_pct=load_pct,
            )

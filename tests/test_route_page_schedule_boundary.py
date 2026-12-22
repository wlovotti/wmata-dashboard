"""Route page across a schedule change (issues #313, #314).

The live schedule stops covering earlier dates once a new GTFS feed is loaded.
The day-type filter and the service-delivered trend both look back past that
point, so each past date must use the schedule in force on it (or the value
stored for it).
"""

from datetime import date, datetime, timedelta

import pytest

from api import aggregations as agg
from src.models import (
    Calendar,
    GTFSSnapshot,
    Route,
    RouteMetricsDailyOverlay,
    Run,
    StopEvent,
    StopTime,
    Trip,
)

pytestmark = pytest.mark.smoke

ROUTE = "R313"
OLD, NEW = 1, 2
SATURDAY = date(2026, 5, 2)  # last Saturday on the old schedule
TODAY = date(2026, 5, 6)  # Wednesday; new schedule started Sunday 5/3
N_TRIPS = 4


@pytest.fixture(autouse=True)
def _pin_today_and_clear_caches(monkeypatch):
    """Pin today's service date and drop process-lifetime caches between tests."""
    import src.ewt as ewt
    import src.timezones as tz

    monkeypatch.setattr(tz, "eastern_today", lambda: TODAY)

    def _clear():
        """Empty every cache keyed only by database identity."""
        for cache in (
            agg._live_metrics_cache,
            agg._window_metrics_cache,
            agg._retention_cache,
            ewt._schedule_cache,
        ):
            cache.clear()
        for name in dir(ewt):
            value = getattr(ewt, name)
            if name.endswith("_cache") and isinstance(value, dict):
                value.clear()

    _clear()
    yield
    _clear()


def _seed_schedules(db) -> None:
    """Two schedules for one route: OLD through 5/2, NEW (current) from 5/3.

    Each runs N_TRIPS trips a day from noon, ten minutes apart on OLD and five on
    NEW: both count as frequent, but scheduled waits differ (300 s vs 150 s), so
    using the wrong schedule shows.
    """
    for snap, loaded, start, end in (
        (OLD, datetime(2026, 4, 1), "20260401", "20260502"),
        (NEW, datetime(2026, 5, 3, 12), "20260503", "20261231"),
    ):
        gap = 10 if snap == OLD else 5
        common = {"snapshot_id": snap, "is_current": snap == NEW}
        db.add(GTFSSnapshot(snapshot_id=snap, snapshot_date=loaded, feed_version=f"F{snap}"))
        db.flush()
        days = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
        db.add(
            Calendar(
                service_id=f"S{snap}",
                start_date=start,
                end_date=end,
                **dict.fromkeys(days, 1),
                **common,
            )
        )
        db.add(Route(route_id=ROUTE, route_short_name=ROUTE, route_type=3, **common))
        for i in range(N_TRIPS):
            tid = f"T{snap}_{i}"
            db.add(
                Trip(trip_id=tid, route_id=ROUTE, direction_id=0, service_id=f"S{snap}", **common)
            )
            db.add(
                StopTime(
                    trip_id=tid,
                    stop_id="A",
                    stop_sequence=1,
                    arrival_time=f"12:{i * gap:02d}:00",
                    departure_time=f"12:{i * gap:02d}:00",
                    **common,
                )
            )
    db.commit()


def _seed_service(
    db, day: date, snap: int, n_trips: int, stops_observed: int = 2, route: str = ROUTE
) -> None:
    """Record ``n_trips`` of a schedule's trips as run on ``day``, with noon arrivals."""
    noon_utc = datetime(day.year, day.month, day.day, 16)  # EDT
    for i in range(n_trips):
        tid = f"T{snap}_{i}" if route == ROUTE else f"{route}_{i}"
        at = noon_utc + timedelta(minutes=10 * i)
        db.add(
            Run(
                service_date=day.isoformat(),
                trip_id=tid,
                route_id=route,
                direction_id=0,
                source="trip_update",
                stops_observable=2,
                stops_observed=stops_observed,
            )
        )
        for source in ("proximity", "trip_update"):
            db.add(
                StopEvent(
                    service_date=day.isoformat(),
                    trip_id=tid,
                    route_id=route,
                    direction_id=0,
                    stop_id="A",
                    stop_sequence=1,
                    scheduled_arrival_ts=at,
                    observed_arrival_ts=at,
                    deviation_sec=0,
                    source=source,
                    schedule_relationship="SCHEDULED",
                )
            )
    db.commit()


def _overlay(db, day: date, scheduled: int, delivered: int) -> None:
    """Store a route-day aggregate row."""
    db.add(
        RouteMetricsDailyOverlay(
            route_id=ROUTE,
            service_date=day.isoformat(),
            day_type="weekday",
            scheduled_trips=scheduled,
            delivered_trips=delivered,
        )
    )
    db.commit()


def _sd_trend(db, **kwargs) -> dict[str, float | None]:
    """Service-delivered trend as ``{date: ratio}``."""
    out = agg.get_route_trend_data(db, ROUTE, metric="service_delivered", days=7, **kwargs)
    return {r["date"]: r["service_delivered_ratio"] for r in out["trend_data"]}


def test_day_type_lookup_returns_latest_matching_date(db_session):
    """Each day type resolves to its newest date with data; none returns None."""
    _seed_service(db_session, date(2026, 4, 25), OLD, 1)
    _seed_service(db_session, SATURDAY, OLD, 1)
    _seed_service(db_session, date(2026, 5, 4), NEW, 1)
    latest = agg._latest_service_date_for_day_type
    assert latest(db_session, "saturday") == SATURDAY
    assert latest(db_session, "weekday") == date(2026, 5, 4)
    assert latest(db_session, "sunday") is None


def test_day_type_lookup_handles_gaps_and_empty_table(db_session):
    """A long gap doesn't stop the search, and an empty table returns None."""
    latest = agg._latest_service_date_for_day_type
    assert latest(db_session, "saturday") is None
    _seed_service(db_session, date(2026, 2, 7), OLD, 1)
    _seed_service(db_session, date(2026, 5, 4), NEW, 1)
    assert latest(db_session, "saturday") == date(2026, 2, 7)


def test_filtered_tiles_use_the_schedule_in_force_that_day(db_session):
    """Saturday's tiles are measured against the old schedule, not the live one."""
    _seed_schedules(db_session)
    _seed_service(db_session, SATURDAY, OLD, 3)
    _seed_service(db_session, date(2026, 5, 5), NEW, N_TRIPS)

    metrics, as_of = agg.get_live_metrics_for_route_today(
        db_session, ROUTE, day_type_filter="saturday"
    )

    assert as_of == SATURDAY
    assert metrics["service_delivered"]["scheduled_trips"] == N_TRIPS
    assert metrics["service_delivered"]["ratio"] == 0.75
    assert metrics["ewt"]["swt_seconds"] == 300.0
    assert metrics["bunching"]["total_headways"] == 2


def test_snapshot_lookup_never_uses_the_live_schedule_for_a_held_date(db_session, monkeypatch):
    """With no schedule from the right id era, nothing is scheduled rather than guessed."""
    _seed_schedules(db_session)
    monkeypatch.setattr(agg, "_agency_id_epochs", lambda agency: (date(2026, 3, 1),))
    snap = agg._gtfs_snapshot_for_live_date(db_session, date(2026, 2, 7), "wmata")
    assert snap is not None
    result = agg.compute_service_delivered(db_session, ROUTE, date(2026, 2, 7), snap)
    assert result["scheduled_trips"] == 0


def test_sd_trend_reads_stored_values_across_a_schedule_change(db_session):
    """Days before the live schedule keep their stored ratio."""
    _seed_schedules(db_session)
    for day, snap in ((SATURDAY, OLD), (date(2026, 5, 4), NEW)):
        _seed_service(db_session, day, snap, 3)
        _overlay(db_session, day, scheduled=4, delivered=3)
    trend = _sd_trend(db_session)
    assert len(trend) == 8
    assert trend["2026-05-02"] == 0.75
    assert trend["2026-05-04"] == 0.75
    assert trend["2026-05-03"] is None


def test_sd_trend_without_a_stored_row_uses_that_days_schedule(db_session):
    """A derived day with no aggregate is computed against its own schedule."""
    _seed_schedules(db_session)
    _seed_service(db_session, SATURDAY, OLD, 3)
    assert _sd_trend(db_session)["2026-05-02"] == 0.75


def test_sd_trend_zero_versus_no_data(db_session):
    """Zero delivered is 0 when runs were observed and null when none were."""
    _seed_schedules(db_session)
    observed, unobserved = date(2026, 5, 4), date(2026, 5, 5)
    _seed_service(db_session, observed, NEW, 2, stops_observed=0)
    _overlay(db_session, observed, scheduled=4, delivered=0)
    _overlay(db_session, unobserved, scheduled=4, delivered=0)
    trend = _sd_trend(db_session)
    assert trend["2026-05-04"] == 0.0
    assert trend["2026-05-05"] is None


def test_sd_trend_respects_day_type_filter(db_session):
    """Dates of other day types stay null even with a stored value."""
    _seed_schedules(db_session)
    for day, snap in ((SATURDAY, OLD), (date(2026, 5, 4), NEW)):
        _seed_service(db_session, day, snap, 3)
        _overlay(db_session, day, scheduled=4, delivered=3)
    trend = _sd_trend(db_session, day_type_filter="saturday")
    assert [d for d, v in trend.items() if v is not None] == ["2026-05-02"]


def test_period_breakdown_uses_the_schedule_in_force_that_day(db_session):
    """The time-of-day breakdown reconciles with the tiles across a schedule change."""
    _seed_schedules(db_session)
    _seed_service(db_session, SATURDAY, OLD, 3)
    metrics, as_of = agg.get_live_metrics_for_route_today(db_session, ROUTE)
    breakdown = agg.get_route_period_drilldown(db_session, ROUTE)
    assert breakdown["service_date"] == as_of.isoformat() == SATURDAY.isoformat()
    ewt = {r["time_period"]: r for r in breakdown["ewt"] if r["n_scheduled_headways"]}
    assert len(ewt) == 1
    (noon,) = ewt.values()
    assert noon["swt_seconds"] == metrics["ewt"]["swt_seconds"] == 300.0
    assert sum(r["total_headways"] for r in breakdown["bunching"]) == 2


def test_outage_day_is_not_hidden_after_a_schedule_change(db_session):
    """A route scheduled but unseen on the latest day stays on that day, at 0."""
    _seed_schedules(db_session)
    _seed_service(db_session, date(2026, 5, 1), OLD, 3)
    _seed_service(db_session, SATURDAY, OLD, 1, route="OTHER")
    metrics, as_of = agg.get_live_metrics_for_route_today(db_session, ROUTE)
    assert as_of == SATURDAY
    assert metrics["service_delivered"]["ratio"] == 0.0

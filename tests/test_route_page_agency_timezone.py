"""Request-time route metrics use the agency's own clock hour (issue #315).

GTFS times are agency-local, so observed arrivals must be bucketed in the same
zone. A Pacific agency bucketed by Eastern hours compares arrivals with a
schedule three hours away.
"""

from datetime import date, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

import api.main
from api import aggregations as agg
from src.models import (
    Calendar,
    GTFSSnapshot,
    Route,
    RouteMetricsDailyOverlay,
    Run,
    Stop,
    StopEvent,
    StopTime,
    Trip,
)
from src.route_metrics_overlay import compute_route_metrics_overlay_for_date
from src.system_metrics import compute_system_metrics_for_date

pytestmark = pytest.mark.smoke

ROUTE = "49"
DAY = date(2026, 5, 6)  # Wednesday, PDT (UTC-7)
PACIFIC = "America/Los_Angeles"
SCHEDULED_MINUTES = (0, 10, 20, 30, 40, 50)
OBSERVED_MINUTES = (0, 11, 13, 30, 41, 43)  # 11→13 and 41→43 are bunched


@pytest.fixture(autouse=True)
def _pin_today_and_clear_caches(monkeypatch):
    """Pin today's service date and drop process-lifetime caches between tests."""
    import src.ewt as ewt
    import src.timezones as tz

    monkeypatch.setattr(tz, "eastern_today", lambda: DAY)

    def _clear():
        """Empty every module-level cache the route endpoints read."""
        for module in (agg, ewt):
            for name in dir(module):
                value = getattr(module, name)
                if name.endswith("_cache") and isinstance(value, dict):
                    value.clear()

    _clear()
    yield
    _clear()


@pytest.fixture
def pacific_db(db_session):
    """One route with service from 8 a.m. to noon Pacific, observed from 8 to 9 only.

    8 a.m. Pacific is 11 a.m. Eastern. Buses run every 10 minutes until 11 and
    every 30 after, so the wrong zone judges frequent service as infrequent
    and reports no wait figure.
    """
    db = db_session
    common = {"snapshot_id": 1, "is_current": True}
    db.add(GTFSSnapshot(snapshot_id=1, snapshot_date=datetime(2026, 4, 1), feed_version="F1"))
    db.flush()
    days = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
    db.add(
        Calendar(
            service_id="S",
            start_date="20260401",
            end_date="20261231",
            **dict.fromkeys(days, 1),
            **common,
        )
    )
    db.add(Route(route_id=ROUTE, route_short_name=ROUTE, route_type=3, **common))
    db.add(Stop(stop_id="A", stop_name="A", stop_lat=37.8, stop_lon=-122.4, **common))
    trips = [(h, m) for h in (8, 9, 10) for m in SCHEDULED_MINUTES]
    trips += [(11, 0), (11, 30)]
    for hour, minute in trips:
        tid = f"T{hour}_{minute}"
        db.add(Trip(trip_id=tid, route_id=ROUTE, direction_id=0, service_id="S", **common))
        clock = f"{hour}:{minute:02d}:00"
        db.add(
            StopTime(
                trip_id=tid,
                stop_id="A",
                stop_sequence=1,
                arrival_time=clock,
                departure_time=clock,
                **common,
            )
        )
    eight_am = datetime(2026, 5, 6, 15)
    for planned, actual in zip(SCHEDULED_MINUTES, OBSERVED_MINUTES, strict=True):
        observed = eight_am + timedelta(minutes=actual)
        for source in ("proximity", "trip_update"):
            db.add(
                Run(
                    service_date=DAY.isoformat(),
                    trip_id=f"T8_{planned}",
                    route_id=ROUTE,
                    direction_id=0,
                    source=source,
                    stops_observable=2,
                    stops_observed=2,
                    first_obs_ts=observed,
                    last_obs_ts=observed,
                )
            )
            db.add(
                StopEvent(
                    service_date=DAY.isoformat(),
                    trip_id=f"T8_{planned}",
                    route_id=ROUTE,
                    direction_id=0,
                    stop_id="A",
                    stop_sequence=1,
                    scheduled_arrival_ts=eight_am + timedelta(minutes=planned),
                    observed_arrival_ts=observed,
                    deviation_sec=(actual - planned) * 60,
                    source=source,
                    schedule_relationship="SCHEDULED",
                )
            )
    db.commit()
    return db


def _stored(db) -> dict:
    """The row the daily batch stores for the seeded Pacific route-day."""
    rows = compute_route_metrics_overlay_for_date(db, DAY, tz_name=PACIFIC, agency="sfmta")
    (row,) = [r for r in rows if r["route_id"] == ROUTE]
    assert row["ewt_n_observed_headways"] == 5
    assert row["bunching_count"] == 2
    return row


def _assert_matches_stored(metrics: dict, stored: dict) -> None:
    """Live wait and bunching figures equal the stored row's."""
    expected = agg._hydrate_overlay_row(RouteMetricsDailyOverlay(**stored))
    for metric in ("ewt", "bunching"):
        for key in ("ewt_seconds", "swt_seconds", "bunching_rate", "total_headways"):
            if key in expected[metric]:
                assert metrics[metric][key] == pytest.approx(expected[metric][key], abs=0.01), key


def test_tiles_match_the_stored_row(pacific_db):
    """The route page's wait and bunching tiles equal what the daily batch stores."""
    metrics, as_of = agg.get_live_metrics_for_route_today(pacific_db, ROUTE, agency="sfmta")
    assert as_of == DAY
    _assert_matches_stored(metrics, _stored(pacific_db))


def test_route_list_live_fallback_matches_the_stored_row(pacific_db):
    """A date with no stored row is computed live in the agency's zone."""
    metrics = agg.get_live_metrics_for_window(pacific_db, DAY, 1, agency="sfmta")[ROUTE]
    _assert_matches_stored(metrics, _stored(pacific_db))
    agg._live_metrics_cache.clear()
    single = agg._compute_live_metrics_uncached(pacific_db, DAY, agency="sfmta")[ROUTE]
    _assert_matches_stored(single, _stored(pacific_db))


def test_period_breakdown_puts_arrivals_in_the_local_period(pacific_db):
    """8 a.m. Pacific arrivals land in the AM peak, not midday."""
    out = agg.get_route_period_drilldown(pacific_db, ROUTE, agency="sfmta")
    observed = {r["time_period"]: r["n_observed_headways"] for r in out["ewt"]}
    assert {p: n for p, n in observed.items() if n} == {"AM Peak (6-9)": 5}
    pairs = {r["time_period"]: r["bunching_count"] for r in out["bunching"]}
    assert {p: n for p, n in pairs.items() if n} == {"AM Peak (6-9)": 2}


@pytest.mark.parametrize(("period", "n"), [("am_peak", 6), ("midday", 0)])
def test_on_time_tile_filters_by_local_hour(pacific_db, period, n):
    """The time-of-day filter on the on-time tile uses Pacific hours."""
    metrics, _ = agg.get_live_metrics_for_route_today(
        pacific_db, ROUTE, period_key=period, agency="sfmta"
    )
    assert metrics["otp_split"]["all_timepoints"]["n"] == n


@pytest.mark.parametrize(("period", "value"), [("am_peak", 66.67), ("midday", None)])
def test_on_time_trend_filters_by_local_hour(pacific_db, period, value):
    """The time-of-day filter on the on-time trend uses Pacific hours."""
    out = agg.get_route_trend_data(
        pacific_db, ROUTE, metric="otp", days=1, period_key=period, agency="sfmta"
    )
    got = out["trend_data"][-1]["otp_percentage"]
    assert got == (value if value is None else pytest.approx(value, abs=0.01))


def test_system_trend_computes_today_in_the_agency_zone(pacific_db):
    """Today's live point on the system trend matches the daily batch's value."""
    expected = compute_system_metrics_for_date(pacific_db, DAY, tz_name=PACIFIC, agency="sfmta")
    out = agg.get_system_trend_data(pacific_db, metric="ewt", days=1, agency="sfmta")
    assert expected["ewt_seconds"] is not None
    assert out["trend_data"][-1]["ewt_seconds"] == expected["ewt_seconds"]


@pytest.fixture
def client(pacific_db, monkeypatch):
    """TestClient whose sessions all read the seeded Pacific database."""
    monkeypatch.setenv("SFMTA_DATABASE_URL", "sqlite://")
    monkeypatch.setattr(api.main, "eastern_today", lambda: DAY)
    monkeypatch.setattr(api.main, "_warm_scorecard_cache_sync", lambda: None)
    monkeypatch.setattr(pacific_db, "close", lambda: None)
    monkeypatch.setattr(api.main, "get_session", lambda db_url=None: pacific_db)
    with TestClient(api.main.app) as test_client:
        yield test_client


@pytest.mark.parametrize(("period", "n"), [("am_peak", 6), ("midday", 0)])
def test_stop_table_filters_by_local_hour(client, period, n):
    """The per-stop table's time-of-day filter uses Pacific hours."""
    body = client.get(f"/api/routes/{ROUTE}/stops?agency=sfmta&period={period}").json()
    assert body["stops"][0]["n_observations"] == n


@pytest.mark.parametrize(("period", "n"), [("all", 2), ("am_peak", 2), ("midday", 0)])
def test_bunching_causes_use_local_hour(client, period, n):
    """Bunched pairs are judged against, and filtered by, the Pacific hour."""
    body = client.get(f"/api/routes/{ROUTE}/bunching-causes?agency=sfmta&period={period}").json()
    assert body["n_bunched_pairs"] == n


@pytest.mark.parametrize(("agency", "hour"), [("sfmta", "08"), ("wmata", "11")])
def test_run_times_show_in_the_agency_zone(client, agency, hour):
    """Recent runs and run detail print the agency's local clock.

    The same stored instants read as WMATA's come out in Eastern.
    """
    runs = client.get(f"/api/routes/{ROUTE}/recent-runs?agency={agency}").json()["runs"]
    assert sorted(r["start_time"] for r in runs) == [f"{hour}:{m:02d}" for m in OBSERVED_MINUTES]
    assert all(r["end_time"] == r["start_time"] for r in runs)

    (run,) = [r for r in runs if r["trip_id"] == "T8_10"]
    detail = client.get(f"/api/runs/{run['run_id']}/deviations?agency={agency}").json()
    assert detail["first_obs_ts"] == detail["last_obs_ts"] == f"2026-05-06T{hour}:11:00"
    (stop,) = detail["deviations"]
    assert stop["scheduled"] == f"2026-05-06T{hour}:10:00"
    assert stop["actual"] == f"2026-05-06T{hour}:11:00"

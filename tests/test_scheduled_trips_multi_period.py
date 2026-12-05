"""Date-aware scheduled-trip counts and blocks empty-service handling (#293).

Covers the two-period (`B_2609-*` / `B_2612-*`) feed shape from the
2026-12-09 WMATA feed change, SFMTA-style calendar_dates-only weekdays,
and the "empty active set means no service" rule for the blocks endpoints.
"""

from datetime import date

from api.aggregations import (
    _scheduled_trips_in_window_by_route,
    compute_block_timeline,
    get_active_blocks,
    get_route_blocks,
)
from src.models import Calendar, CalendarDate, Trip

_ALL_WEEKDAYS = {
    "monday": 1,
    "tuesday": 1,
    "wednesday": 1,
    "thursday": 1,
    "friday": 1,
    "saturday": 0,
    "sunday": 0,
}


def _calendar(db, service_id, start, end, **flags):
    """Add a current `Calendar` row (all flags 0 unless given)."""
    base = dict.fromkeys(_ALL_WEEKDAYS, 0)
    base.update(flags)
    db.add(Calendar(service_id=service_id, start_date=start, end_date=end, is_current=True, **base))


def _trips(db, route_id, service_id, n, block_id=None):
    """Add `n` current trips for `service_id` on `route_id`."""
    for i in range(n):
        db.add(
            Trip(
                trip_id=f"{service_id}-{route_id}-{i}",
                route_id=route_id,
                service_id=service_id,
                direction_id=i % 2,
                block_id=block_id,
                is_current=True,
            )
        )


def _two_period_feed(db):
    """Old period weekdays to 12/12, new period weekdays from 12/13."""
    _calendar(db, "B_2609-WK", "20260901", "20261212", **_ALL_WEEKDAYS)
    _calendar(db, "B_2612-WK", "20261213", "20270601", **_ALL_WEEKDAYS)
    _trips(db, "R1", "B_2609-WK", 10, block_id="BLK")
    _trips(db, "R1", "B_2612-WK", 4, block_id="BLK")
    db.commit()


class TestScheduledTripsWindow:
    """`_scheduled_trips_in_window_by_route` resolves services per date."""

    def test_two_period_feed_counts_each_period_once(self, db_session):
        """A window inside one period counts only that period's trips."""
        _two_period_feed(db_session)
        # Mon 2026-12-07 .. Fri 2026-12-11: five old-period weekdays.
        assert _scheduled_trips_in_window_by_route(db_session, date(2026, 12, 11), 5) == {"R1": 50}
        # Mon 2026-12-14 .. Fri 2026-12-18: five new-period weekdays.
        assert _scheduled_trips_in_window_by_route(db_session, date(2026, 12, 18), 5) == {"R1": 20}

    def test_window_spanning_boundary_mixes_periods(self, db_session):
        """Fri 12/11 (old) + Sat/Sun (none) + Mon 12/14 (new)."""
        _two_period_feed(db_session)
        out = _scheduled_trips_in_window_by_route(db_session, date(2026, 12, 14), 4)
        assert out == {"R1": 10 + 4}

    def test_calendar_dates_only_weekday_service(self, db_session):
        """SFMTA style: no weekday flags, type-1 calendar_dates add service."""
        _calendar(db_session, "SF-WK", "20261201", "20271231")
        _trips(db_session, "M1", "SF-WK", 6)
        for d in ("20261207", "20261208"):
            db_session.add(
                CalendarDate(service_id="SF-WK", date=d, exception_type=1, is_current=True)
            )
        db_session.commit()
        assert _scheduled_trips_in_window_by_route(db_session, date(2026, 12, 8), 2) == {"M1": 12}

    def test_removed_service_date_not_counted(self, db_session):
        """A type-2 removal drops that date's trips from the window."""
        _calendar(db_session, "WK", "20261201", "20271231", **_ALL_WEEKDAYS)
        _trips(db_session, "R1", "WK", 3)
        db_session.add(
            CalendarDate(service_id="WK", date="20261208", exception_type=2, is_current=True)
        )
        db_session.commit()
        assert _scheduled_trips_in_window_by_route(db_session, date(2026, 12, 8), 2) == {"R1": 3}

    def test_no_service_in_window_yields_empty(self, db_session):
        """Dates with no active service contribute nothing."""
        _two_period_feed(db_session)
        assert _scheduled_trips_in_window_by_route(db_session, date(2026, 12, 13), 2) == {}


class TestBlocksEmptyService:
    """Empty active service set means no service, not no filter."""

    def test_timeline_respects_period(self, db_session):
        """Only the active period's trips chain on a given date."""
        _two_period_feed(db_session)
        old = compute_block_timeline(db_session, "BLK", date(2026, 12, 8))
        new = compute_block_timeline(db_session, "BLK", date(2026, 12, 14))
        assert len(old["trips"]) == 10
        assert len(new["trips"]) == 4

    def test_timeline_empty_service_date_returns_none(self, db_session):
        """A Saturday with no service yields None, not every trip."""
        _two_period_feed(db_session)
        assert compute_block_timeline(db_session, "BLK", date(2026, 12, 12)) is None

    def test_route_blocks_empty_service_date(self, db_session):
        """No active service -> no blocks."""
        _two_period_feed(db_session)
        from src.models import Route

        db_session.add(Route(route_id="R1", route_short_name="R1", route_type=3, is_current=True))
        db_session.commit()
        out = get_route_blocks(db_session, "R1", date(2026, 12, 12))
        assert out["blocks"] == []

    def test_active_blocks_empty_service_date(self, db_session):
        """No active service -> no blocks system-wide."""
        _two_period_feed(db_session)
        out = get_active_blocks(db_session, date(2026, 12, 12))
        assert out["blocks"] == []

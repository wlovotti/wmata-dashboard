"""API id-epoch note on clamped stop/segment windows (issue #294).

Epochs are injected through ``api.main._id_epochs`` and "today" is pinned to a
fixed date, so nothing here depends on the real clock or the shipped config.
"""

from datetime import date, datetime

import pytest

from src.models import RouteDiagnosticSegment

pytestmark = [pytest.mark.smoke, pytest.mark.api]

EPOCH = date(2026, 12, 9)
TODAY = date(2026, 12, 20)


@pytest.fixture
def pinned(monkeypatch):
    """Pin 'today' to TODAY everywhere the endpoints read it; return the epochs setter."""
    import api.main as main
    import src.timezones as tz

    monkeypatch.setattr(tz, "eastern_today", lambda: TODAY)
    monkeypatch.setattr(main, "eastern_today", lambda: TODAY)

    def set_epochs(epochs):
        """Make ``_id_epochs`` return ``epochs`` for every agency."""
        monkeypatch.setattr(main, "_id_epochs", lambda _agency: tuple(epochs))

    return set_epochs


def _seed_segment(db, computed_at: datetime, route_id: str = "R1"):
    """Insert one materialized segment row stamped ``computed_at`` (naive UTC)."""
    db.add(
        RouteDiagnosticSegment(
            route_id=route_id,
            direction_id=0,
            period="all",
            from_seq=1,
            from_stop_id="a",
            to_seq=2,
            to_stop_id="b",
            mean_slip_sec=1.0,
            cum_slip_sec=1.0,
            n_observations=5,
            is_timepoint=False,
            computed_at=computed_at,
        )
    )
    db.commit()


@pytest.mark.parametrize("path", ["stops", "bunching-causes"])
def test_pooled_window_spanning_epoch_carries_note(client, pinned, path):
    """A 30-day window ending 12/20 spans the 12/9 epoch: the note says where it starts."""
    pinned([EPOCH])
    body = client.get(f"/api/routes/R1/{path}?days=30").json()
    assert body["id_epoch"] == {
        "id_epoch": "2026-12-09",
        "requested_start": "2026-11-20",
        "effective_start": "2026-12-09",
        "window_end": "2026-12-20",
    }
    # The retention block follows the effective window, not the requested one.
    assert body["retention"]["window_start"] == "2026-12-09"


@pytest.mark.parametrize("path", ["stops", "bunching-causes"])
def test_pooled_window_after_epoch_has_no_note(client, pinned, path):
    """A window that starts on or after the epoch is not clamped: note is null."""
    pinned([EPOCH])
    body = client.get(f"/api/routes/R1/{path}?days=5").json()
    assert body["id_epoch"] is None


@pytest.mark.parametrize("path", ["stops", "bunching-causes"])
def test_agency_without_epochs_has_no_note(client, pinned, path):
    """No epochs configured (e.g. SFMTA): never clamped."""
    pinned([])
    body = client.get(f"/api/routes/R1/{path}?days=30").json()
    assert body["id_epoch"] is None


def test_profile_window_derived_from_computed_at(client, db_session, pinned):
    """A profile refreshed 12/20 (window 11/20..12/19) is reported as clamped at 12/9."""
    pinned([EPOCH])
    _seed_segment(db_session, datetime(2026, 12, 20, 15, 0, 0))
    note = client.get("/api/routes/R1/diagnostic_profile").json()["id_epoch"]
    assert note["effective_start"] == "2026-12-09"
    assert note["requested_start"] == "2026-11-20"
    assert note["window_end"] == "2026-12-19"


def test_profile_refreshed_before_epoch_has_no_note(client, db_session, pinned):
    """A profile whose window ended before the epoch is wholly old-era: no note."""
    pinned([EPOCH])
    _seed_segment(db_session, datetime(2026, 12, 8, 15, 0, 0))
    assert client.get("/api/routes/R1/diagnostic_profile").json()["id_epoch"] is None


def test_profile_without_materialized_rows_has_no_note(client, pinned):
    """Nothing materialized: null note, no error."""
    pinned([EPOCH])
    assert client.get("/api/routes/R1/diagnostic_profile").json()["id_epoch"] is None


@pytest.mark.parametrize("level", ["segment", "corridor"])
def test_cross_route_views_carry_note(client, db_session, pinned, level):
    """Cross-route segment and corridor views report the stored window's clamp."""
    pinned([EPOCH])
    _seed_segment(db_session, datetime(2026, 12, 20, 15, 0, 0))
    body = client.get(f"/api/segments?level={level}").json()
    assert body["id_epoch"]["effective_start"] == "2026-12-09"
    pinned([])
    assert client.get(f"/api/segments?level={level}").json()["id_epoch"] is None

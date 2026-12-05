"""Id-epoch window clamp helper (issue #294)."""

from datetime import date

import pytest

from src.id_epochs import clamp_window_start, epoch_note

pytestmark = pytest.mark.smoke

EPOCH = date(2026, 12, 9)
EPOCHS = (EPOCH,)


def test_window_wholly_before_epoch_is_unchanged():
    """A window ending before the epoch is wholly in the old era."""
    assert clamp_window_start(EPOCHS, date(2026, 11, 1), date(2026, 12, 8)) == (
        date(2026, 11, 1),
        None,
    )


def test_window_spanning_epoch_is_clamped():
    """A window that starts before and ends after the epoch starts at the epoch."""
    assert clamp_window_start(EPOCHS, date(2026, 11, 20), date(2026, 12, 20)) == (EPOCH, EPOCH)


def test_window_wholly_after_epoch_is_unchanged():
    """A window starting on or after the epoch needs no clamp."""
    assert clamp_window_start(EPOCHS, date(2026, 12, 9), date(2027, 1, 5)) == (
        date(2026, 12, 9),
        None,
    )
    assert clamp_window_start(EPOCHS, date(2026, 12, 15), date(2027, 1, 5)) == (
        date(2026, 12, 15),
        None,
    )


def test_end_exactly_on_epoch_clamps_to_one_day():
    """The epoch date itself is on the new side, so an end on it still clamps."""
    assert clamp_window_start(EPOCHS, date(2026, 11, 10), EPOCH) == (EPOCH, EPOCH)


def test_no_epochs_is_unchanged():
    """Agencies without id epochs are never clamped."""
    assert clamp_window_start((), date(2026, 11, 20), date(2026, 12, 20)) == (
        date(2026, 11, 20),
        None,
    )


def test_latest_epoch_not_after_end_wins():
    """With several epochs the latest one at or before the window end applies."""
    epochs = (date(2026, 6, 1), EPOCH, date(2027, 6, 1))
    assert clamp_window_start(epochs, date(2026, 5, 1), date(2026, 12, 20)) == (EPOCH, EPOCH)
    assert clamp_window_start(epochs, date(2026, 5, 1), date(2026, 7, 1)) == (
        date(2026, 6, 1),
        date(2026, 6, 1),
    )


def test_epoch_note_shape_and_absence():
    """The note carries epoch, requested and effective start; it is None when not clamped."""
    note = epoch_note(EPOCHS, date(2026, 11, 20), date(2026, 12, 20))
    assert note == {
        "id_epoch": "2026-12-09",
        "requested_start": "2026-11-20",
        "effective_start": "2026-12-09",
        "window_end": "2026-12-20",
    }
    assert epoch_note(EPOCHS, date(2026, 11, 1), date(2026, 12, 8)) is None
    assert epoch_note((), date(2026, 11, 20), date(2026, 12, 20)) is None


# --- Stored diagnostic window + stale-era filter (issue #294 review) -------------------

from datetime import datetime  # noqa: E402

from src.id_epochs import (  # noqa: E402
    DIAGNOSTIC_LOOKBACK_DAYS,
    current_era_cutoff,
    diagnostic_era_cutoff,
    diagnostic_window,
)
from src.models import RouteDiagnosticSegment  # noqa: E402

# 15:00 UTC is 10:00 / 11:00 Eastern: same Eastern calendar date as the UTC date.
POST = datetime(2026, 12, 20, 15, 0)  # window 11/20..12/19
PRE = datetime(2026, 12, 8, 15, 0)  # window 11/9..12/7, wholly old era
BOUNDARY = datetime(2026, 12, 9, 15, 0)  # window ends 12/8: still old era


def test_diagnostic_window_clamped():
    """A refresh on 12/20 covers 11/20..12/19; clamped it is 12/9..12/19 = 11 days."""
    w = diagnostic_window(EPOCHS, POST)
    assert (w.requested_start, w.end) == (date(2026, 11, 20), date(2026, 12, 19))
    assert w.effective_start == EPOCH and w.epoch == EPOCH and w.days == 11
    assert w.note()["effective_start"] == "2026-12-09"


def test_diagnostic_window_unclamped_has_full_days_and_no_note():
    """Before the epoch (or without epochs) the window is the full lookback."""
    for epochs, stamped in ((EPOCHS, PRE), ((), POST)):
        w = diagnostic_window(epochs, stamped)
        assert w.days == DIAGNOSTIC_LOOKBACK_DAYS and w.epoch is None and w.note() is None


def test_current_era_cutoff():
    """Rows count as the same era by their window end; the epoch-day refresh is still old era."""
    assert current_era_cutoff((), POST) is None
    assert current_era_cutoff(EPOCHS, PRE) is None
    assert current_era_cutoff(EPOCHS, BOUNDARY) is None
    # First post-epoch refresh (12/10, window ends 12/9) keeps rows stamped from Eastern 12/10.
    cutoff = current_era_cutoff(EPOCHS, datetime(2026, 12, 10, 15, 0))
    assert cutoff == datetime(2026, 12, 10, 5, 0)


def _seg(db, route_id, computed_at):
    """Insert one diagnostic segment row stamped ``computed_at``."""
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
            n_observations=1,
            is_timepoint=False,
            computed_at=computed_at,
        )
    )
    db.commit()


def test_diagnostic_era_cutoff_excludes_pre_epoch_rows(db_session):
    """After the epoch a route left at its old stamp is behind the cutoff; before it, nothing is."""
    _seg(db_session, "OLD", PRE)
    _seg(db_session, "NEW", POST)
    cutoff, n_stale = diagnostic_era_cutoff(db_session, EPOCHS)
    assert cutoff is not None and PRE < cutoff <= POST and n_stale == 1
    assert diagnostic_era_cutoff(db_session, ()) == (None, 0)


def test_diagnostic_era_cutoff_nothing_excluded_before_epoch(db_session):
    """All rows stamped before the epoch: no cutoff."""
    _seg(db_session, "A", PRE)
    _seg(db_session, "B", datetime(2026, 12, 7, 15, 0))
    assert diagnostic_era_cutoff(db_session, EPOCHS) == (None, 0)

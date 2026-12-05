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

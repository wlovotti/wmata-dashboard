"""Clamp stop- and segment-level windows at an agency's id epoch (issue #294).

On an id epoch (``id_epochs`` in ``config/agencies/<agency>.yaml``, e.g. WMATA
``2026-12-09``) every stop_id, stop_sequence numbering and trip_id changes, but
history keeps the old ids. Windows that pool stop-level rows across the epoch
silently drop or mislabel one era, so they never start before the latest epoch
that is on or before the window's end. Windows ending before the epoch are
wholly old-era and untouched; agencies with no epochs are never clamped.
"""

from __future__ import annotations

from datetime import date as date_type
from datetime import datetime, timedelta
from typing import NamedTuple

from sqlalchemy import func
from sqlalchemy.orm import Session

from src.models import RouteDiagnosticSegment
from src.timezones import eastern_date_from_naive_utc, eastern_midnight_as_utc

# The one definition of the route-diagnostic lookback: the refresh's default, the
# default ``default_service_date_range`` window, and the API's schedule-audit and
# cross-route divisors all derive from it.
DIAGNOSTIC_LOOKBACK_DAYS = 30


def clamp_window_start(
    id_epochs: tuple[date_type, ...], start: date_type, end: date_type
) -> tuple[date_type, date_type | None]:
    """Return ``(effective_start, epoch)`` for a service-date window ``[start, end]``.

    ``epoch`` is the latest id-epoch date that is ``<= end`` when it forced
    the start forward (``start < epoch``), else ``None`` and ``effective_start``
    equals ``start``. A window ending exactly on an epoch clamps to that single
    day: the epoch date is the first day of the new id era.
    """
    eligible = [e for e in id_epochs if e <= end]
    if not eligible:
        return start, None
    epoch = max(eligible)
    if start < epoch:
        return epoch, epoch
    return start, None


def epoch_note(id_epochs: tuple[date_type, ...], start: date_type, end: date_type) -> dict | None:
    """Return the API ``id_epoch`` note block for a requested window, or ``None``.

    The block is ``None`` unless the window was clamped. Otherwise it carries
    the epoch date, the requested start, the effective start and the window
    end, all ISO dates, so the frontend can say what the view covers.
    """
    effective, epoch = clamp_window_start(id_epochs, start, end)
    if epoch is None:
        return None
    return {
        "id_epoch": epoch.isoformat(),
        "requested_start": start.isoformat(),
        "effective_start": effective.isoformat(),
        "window_end": end.isoformat(),
    }


class DiagnosticWindow(NamedTuple):
    """The service-date window a stored ``route_diagnostic_*`` refresh covered."""

    requested_start: date_type
    end: date_type
    effective_start: date_type
    epoch: date_type | None
    days: int

    def note(self) -> dict | None:
        """Return the API ``id_epoch`` block, or ``None`` when the window was not clamped."""
        if self.epoch is None:
            return None
        return {
            "id_epoch": self.epoch.isoformat(),
            "requested_start": self.requested_start.isoformat(),
            "effective_start": self.effective_start.isoformat(),
            "window_end": self.end.isoformat(),
        }


def diagnostic_window(id_epochs: tuple[date_type, ...], computed_at: datetime) -> DiagnosticWindow:
    """Re-derive the window of a diagnostic refresh stamped ``computed_at`` (naive UTC).

    The refresh stores no window dates. It runs over the default
    ``DIAGNOSTIC_LOOKBACK_DAYS`` ending the Eastern day before its stamp, clamped
    at the latest id epoch on or before that end. Known limits: a hand-run
    non-default ``--lookback-days`` is not reflected, and a single-route
    ``--route X`` refresh stamps only that route (see ``diagnostic_window_note``).
    """
    end = eastern_date_from_naive_utc(computed_at) - timedelta(days=1)
    requested = end - timedelta(days=DIAGNOSTIC_LOOKBACK_DAYS - 1)
    effective, epoch = clamp_window_start(id_epochs, requested, end)
    return DiagnosticWindow(requested, end, effective, epoch, (end - effective).days + 1)


def current_era_cutoff(
    id_epochs: tuple[date_type, ...], newest_computed_at: datetime
) -> datetime | None:
    """Earliest ``computed_at`` (naive UTC) still on the newest refresh's side of an id epoch.

    Rows are judged by their window end (Eastern stamp date minus one), the same
    basis as ``diagnostic_window``: a refresh run on the epoch date itself still
    covers only the old era. ``None`` when the newest refresh's window has no
    epoch behind it, so nothing is excluded.
    """
    end = eastern_date_from_naive_utc(newest_computed_at) - timedelta(days=1)
    eligible = [e for e in id_epochs if e <= end]
    if not eligible:
        return None
    return eastern_midnight_as_utc(max(eligible) + timedelta(days=1))


def diagnostic_era_cutoff(
    db: Session, id_epochs: tuple[date_type, ...], count_stale: bool = True
) -> tuple[datetime | None, int]:
    """Return ``(cutoff, n_stale)`` for the ``route_diagnostic_*`` tables (issue #294).

    Rows of routes the refresh dropped or failed on keep the stamp (and stop ids)
    of an older window. Readers that aggregate across routes keep only rows with
    ``computed_at >= cutoff`` (no cutoff: keep all). ``n_stale`` counts the
    excluded segment rows so pipelines can log it (0 without the extra COUNT query
    when ``count_stale`` is False, as on the API read path). Nothing is deleted.
    """
    if not id_epochs:
        return None, 0
    newest = db.query(func.max(RouteDiagnosticSegment.computed_at)).scalar()
    if newest is None:
        return None, 0
    cutoff = current_era_cutoff(id_epochs, newest)
    if cutoff is None:
        return None, 0
    if not count_stale:
        return cutoff, 0
    n_stale = (
        db.query(func.count(RouteDiagnosticSegment.id))
        .filter(RouteDiagnosticSegment.computed_at < cutoff)
        .scalar()
    )
    return cutoff, n_stale

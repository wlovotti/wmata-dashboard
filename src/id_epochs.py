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

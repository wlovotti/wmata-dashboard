"""Pure logic for the old-stop_id to new-stop_id crosswalk (issue #294).

On an id epoch (WMATA: 2026-12-09) every bus ``stop_id`` becomes the stop's
old ``stop_code``. This module matches the last pre-epoch snapshot's stops to
a post-epoch snapshot's stops via ``old.stop_code == new.stop_id`` and measures
how far each matched stop moved. No database access: callers pass plain dicts
and persist the returned rows themselves (``scripts/build_stop_crosswalk.py``).

The crosswalk is for ad hoc longitudinal analysis only; nothing in the API or
pipelines reads it.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date
from typing import Any

DEFAULT_MOVED_THRESHOLD_M = 50.0
EARTH_RADIUS_M = 6_371_008.8


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Return the great-circle distance in metres between two lat/lon points."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = p2 - p1
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(min(1.0, math.sqrt(a)))


@dataclass
class CrosswalkSummary:
    """Counts and problem lists from one crosswalk build.

    ``total_old`` counts distinct old stop_ids. Old stops with a blank or
    duplicated stop_code are never matched (the mapping would be a guess) and
    so count against ``match_pct``.
    """

    total_old: int = 0
    matched: int = 0
    unmatched_old: list[str] = field(default_factory=list)
    new_only: list[str] = field(default_factory=list)
    moved: int = 0
    moved_threshold_m: float = DEFAULT_MOVED_THRESHOLD_M
    blank_codes: list[str] = field(default_factory=list)
    duplicate_codes: dict[str, list[str]] = field(default_factory=dict)
    duplicate_old_ids: list[str] = field(default_factory=list)
    duplicate_new_ids: list[str] = field(default_factory=list)

    @property
    def match_pct(self) -> float:
        """Percent of old stops matched to a new stop_id (0.0 when there are none)."""
        return 100.0 * self.matched / self.total_old if self.total_old else 0.0

    def lines(self, sample: int = 10) -> list[str]:
        """Render the summary as printable lines, with up to ``sample`` ids per list."""

        def show(ids):
            """Format a short sample of ids."""
            ids = list(ids)
            more = f" (+{len(ids) - sample} more)" if len(ids) > sample else ""
            return ", ".join(ids[:sample]) + more

        out = [
            f"old stops:            {self.total_old}",
            f"matched:              {self.matched} ({self.match_pct:.2f}%)",
            f"unmatched old:        {len(self.unmatched_old)}",
            f"new-only ids:         {len(self.new_only)}",
            f"moved > {self.moved_threshold_m:g} m:       {self.moved}",
            f"blank old codes:      {len(self.blank_codes)}",
            f"duplicate old codes:  {len(self.duplicate_codes)}",
            f"duplicate old ids:    {len(self.duplicate_old_ids)}",
            f"duplicate new ids:    {len(self.duplicate_new_ids)}",
        ]
        if self.unmatched_old:
            out.append(f"  unmatched old ids: {show(self.unmatched_old)}")
        if self.new_only:
            out.append(f"  new-only ids: {show(self.new_only)}")
        if self.blank_codes:
            out.append(f"  blank-code old ids: {show(self.blank_codes)}")
        for code, ids in list(self.duplicate_codes.items())[:sample]:
            out.append(f"  duplicate code {code!r}: old ids {', '.join(ids)}")
        if self.duplicate_old_ids:
            out.append(f"  duplicate old ids: {show(self.duplicate_old_ids)}")
        if self.duplicate_new_ids:
            out.append(f"  duplicate new ids: {show(self.duplicate_new_ids)}")
        return out


def _clean(value: Any) -> str | None:
    """Strip a code/id to a string, or None when missing or blank."""
    if value is None:
        return None
    s = str(value).strip()
    return s or None


def build_crosswalk(
    old_stops: list[dict[str, Any]],
    new_stops: list[dict[str, Any]],
    *,
    epoch_date: date,
    old_snapshot_id: int,
    new_snapshot_id: int,
    moved_threshold_m: float = DEFAULT_MOVED_THRESHOLD_M,
) -> tuple[list[dict[str, Any]], CrosswalkSummary]:
    """Match old stops to new stops and return (rows, summary).

    Each stop dict needs ``stop_id``, ``stop_code``, ``stop_lat``, ``stop_lon``.
    One row is produced per distinct old ``stop_id``; ``new_stop_id`` is None
    when the old ``stop_code`` is blank, shared by several old stops
    (ambiguous: reported, never picked), or absent from the new stop_ids.
    ``moved_flag`` is True when the haversine distance exceeds
    ``moved_threshold_m``. A repeated old/new ``stop_id`` keeps its first row
    and is listed in the summary.
    """
    summary = CrosswalkSummary(moved_threshold_m=moved_threshold_m)

    new_by_id: dict[str, dict[str, Any]] = {}
    for stop in new_stops:
        sid = _clean(stop["stop_id"])
        if sid is None:
            continue
        if sid in new_by_id:
            if sid not in summary.duplicate_new_ids:
                summary.duplicate_new_ids.append(sid)
            continue
        new_by_id[sid] = stop

    old_by_id: dict[str, dict[str, Any]] = {}
    for stop in old_stops:
        sid = _clean(stop["stop_id"])
        if sid is None:
            continue
        if sid in old_by_id:
            if sid not in summary.duplicate_old_ids:
                summary.duplicate_old_ids.append(sid)
            continue
        old_by_id[sid] = stop

    by_code: dict[str, list[str]] = defaultdict(list)
    for sid, stop in old_by_id.items():
        code = _clean(stop.get("stop_code"))
        if code is None:
            summary.blank_codes.append(sid)
        else:
            by_code[code].append(sid)
    summary.duplicate_codes = {c: ids for c, ids in by_code.items() if len(ids) > 1}

    rows: list[dict[str, Any]] = []
    matched_new: set[str] = set()
    for sid, stop in old_by_id.items():
        code = _clean(stop.get("stop_code"))
        new_id = None
        new_stop = None
        if code is not None and code not in summary.duplicate_codes:
            new_stop = new_by_id.get(code)
            if new_stop is not None:
                new_id = code
        moved_m = None
        moved_flag = False
        if new_stop is not None:
            matched_new.add(new_id)
            moved_m = haversine_m(
                stop["stop_lat"], stop["stop_lon"], new_stop["stop_lat"], new_stop["stop_lon"]
            )
            moved_flag = moved_m > moved_threshold_m
            summary.matched += 1
            summary.moved += int(moved_flag)
        elif code is not None and code not in summary.duplicate_codes:
            summary.unmatched_old.append(sid)
        rows.append(
            {
                "epoch_date": epoch_date,
                "old_stop_id": sid,
                "stop_code": code,
                "new_stop_id": new_id,
                "old_lat": stop["stop_lat"],
                "old_lon": stop["stop_lon"],
                "new_lat": new_stop["stop_lat"] if new_stop is not None else None,
                "new_lon": new_stop["stop_lon"] if new_stop is not None else None,
                "moved_m": moved_m,
                "moved_flag": moved_flag,
                "old_snapshot_id": old_snapshot_id,
                "new_snapshot_id": new_snapshot_id,
            }
        )

    summary.total_old = len(rows)
    summary.new_only = [sid for sid in new_by_id if sid not in matched_new]
    return rows, summary

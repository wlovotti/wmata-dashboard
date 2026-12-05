"""
Per-route diagnostic primitives (NOTES-57) — slip, cumulative slip,
timepoint behavior classification, and direction asymmetry.

Codifies the analytical pattern from the D80 deep-dive (May 2026
session). Materialized nightly into the `route_diagnostic_*` tables
so dashboard panels (RouteDetail diagnosis panel PR #124, NOTES-59/60/61/62) are O(1) reads of
pre-aggregated rows rather than ad-hoc scans of `stop_events`.

Reference implementation: ``visualizations/slip_trajectory.py:fetch_slip``
already proved the segment-slip pattern on D80. This module
generalizes it across all routes / directions / periods, adds
timepoint behavior classification and direction asymmetry, and
returns plain dict rows suitable for upsert into the materialized
tables.

Source choice (slip is deviation-based)
---------------------------------------
We read ``stop_events.source = 'proximity'``. Slip is computed
between consecutive stop arrivals on a single trip — the
``trip_update`` source can't observe the origin departure (NOTES-31)
and would systematically blind us to the very segment we exclude on
purpose. ``proximity`` covers every stop the bus pings near and is
the right source for OTP / per-stop spatial analysis (CLAUDE.md).

Origin-departure + multi-bay-terminal segments are excluded
-------------------------------------------------------------
The "slip" of the first observed segment is dominated by layover
artifact (the bus parking at the layover well before pull-out, not
real on-route slippage). Mirrors the drop applied in
``visualizations/slip_trajectory.py:fetch_slip``. At multi-bay
terminals this artifact isn't confined to the single canonical origin
bay — a laying-over bus pings every bay in the loop — so
``compute_layover_stop_ids`` generalizes the exclusion to any
from-stop that is both near the route's true origin and behaviorally
grossly-early (see the guard-choice comment above
``ORIGIN_PROXIMITY_GUARD_METERS`` below).

Period bucketing
----------------
Periods are determined by the *scheduled* time-of-day at the
"from" stop, evaluated in Eastern. We don't use the observed time
because a chronically-late bus would migrate into the wrong period
and skew the slip estimate for the period it ought to have been
operating in.

Stop_id direction-uniqueness
----------------------------
Termini and hub stops are shared across both directions under one
``stop_id``. Every grouping in this module includes
``direction_id`` to avoid the silent double-count documented in
CLAUDE.md.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from datetime import date as date_type
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from src.corridor_identity import haversine_meters
from src.id_epochs import DIAGNOSTIC_LOOKBACK_DAYS, clamp_window_start
from src.timezones import utcnow_naive

# ---------------------------------------------------------------------------
# Periods
# ---------------------------------------------------------------------------

# Period name -> (start_hour, end_hour). Half-open [start, end).
# `late` and `all` are sentinels handled below — `late` is the wrap-around
# 22:00-06:00 bucket; `all` means no time filter.
PERIOD_HOURS: dict[str, tuple[int, int] | None] = {
    "all": None,
    "am_peak": (6, 10),
    "midday": (10, 15),
    "pm_peak": (15, 19),
    "evening": (19, 22),
    "late": None,  # handled specially: hour >= 22 OR hour < 6
}

ALL_PERIODS: tuple[str, ...] = ("all", "am_peak", "midday", "pm_peak", "evening", "late")


# ---------------------------------------------------------------------------
# Classification thresholds
# ---------------------------------------------------------------------------

# Median deviation drop across a timepoint that qualifies as "recovery" — the
# bus arrives ~120s+ late on average and leaves much closer to schedule.
RECOVERY_MEDIAN_DROP_SEC = 120

# Downstream p10 drop that qualifies as "leaky" — the leading edge of the
# distribution moves notably earlier across the timepoint, i.e., a non-trivial
# share of buses depart early.
LEAKY_P10_DROP_SEC = 180

# Median deviation entering a timepoint that qualifies as "underpowered"
# territory — the bus is meaningfully late entering but the median doesn't
# compress.
UNDERPOWERED_ENTERING_MEDIAN_SEC = 120
UNDERPOWERED_MEDIAN_DROP_MAX_SEC = 60  # < this is "no material compression"

# Neutral band around zero median entering, used to distinguish "boring,
# well-behaved timepoint" from "underpowered".
NEUTRAL_MEDIAN_BAND_SEC = 60

# Minimum observations per (direction_id, stop_sequence) segment to be
# included. Below this the mean slip is too noisy to publish.
MIN_SEGMENT_OBSERVATIONS = 50

# Minimum observations per timepoint side (entering / leaving) for the
# classification to be emitted. Two-sided sample requirement; either side
# falling short suppresses the row.
MIN_TIMEPOINT_OBSERVATIONS = 30

# Asymmetry-signature thresholds. WMATA's −2 / +7 OTP window already buckets
# every deviation_sec into early / on_time / late; we just count the buckets
# per direction and compare percentages.
EARLY_THRESHOLD_SEC = -120  # -2 min, per OTP standard
LATE_THRESHOLD_SEC = 7 * 60  # +7 min, per OTP standard

# A direction is "early-dominant" if early% exceeds late% by this margin (and
# vice versa for late-dominant). Below the margin it's "balanced".
ASYMMETRY_MARGIN_PCT = 5.0


# ---------------------------------------------------------------------------
# Multi-bay-terminal layover guard
# ---------------------------------------------------------------------------
#
# `_assemble_segment_slip_output`'s original origin-departure exclusion
# drops only the minimum-`from_seq` segment per direction. That misses
# multi-bay terminals: a bus laying over in a terminal loop registers a
# proximity ping at every bay in the loop while parked, so a *second* bay's
# from-stop timestamp can be just as layover-contaminated as the origin's,
# even though its `from_seq` isn't the minimum (e.g. Fort Totten+Bay A ->
# Bay K, ~39m apart, both inside the loop — the matched proximity radius is
# 50m, `src/analytics.py` `calculate_headways` `proximity_meters` default).
#
# `compute_layover_stop_ids` flags a from-stop as layover-contaminated only
# when BOTH conditions hold:
#
#   1. Spatial — it sits within `ORIGIN_PROXIMITY_GUARD_METERS` of its
#      direction's true schedule-origin stop (2x the 50m proximity-matcher
#      radius, generous enough to cover the ~39-90m bay spacing seen at
#      real WMATA multi-bay terminals).
#   2. Behavioral — its median `deviation_sec` over the window is at or
#      below `LAYOVER_MEDIAN_DEV_THRESHOLD_SEC` (grossly early — the
#      layover-dwell signature, not ordinary early running).
#
# Neither condition alone is reliable. A blast-radius sweep of
# `route_diagnostic_segment` (documented in the closing PR body) found:
#   - Spatial-only false positive: C71 dir-0's "N Capitol St NE+E St NE"
#     sits ~96m from its origin but runs LATE (median +59s) — a genuine
#     street segment, not a layover bay. Four other near-origin stops
#     (C43 x2, C53, C33) showed the same pattern (median +24.5s to
#     +170.5s).
#   - Behavioral-only risk: applied with no spatial scope, a "grossly
#     early median" filter would also catch legitimate mid-route
#     recovery / leaky-timepoint segments (`classify_timepoint`) that are
#     a real, distinct diagnostic signal this module already surfaces —
#     conflating the two would silently suppress that signal.
#   - Combined: six routes (D10, D24, C63, C23, M60, C75) had a
#     near-origin from-stop with grossly-early median deviation (-74s to
#     -467s); every one of those six stop_names carries "+Bay" terminal
#     naming (Southern Av, Deanwood, Fort Totten, Georgia Av-Petworth),
#     confirming multi-bay terminals. The five non-"+Bay" near-origin
#     stops above all had positive median deviation and are correctly
#     left alone by the AND.
ORIGIN_PROXIMITY_GUARD_METERS = 100.0  # 2x the 50m proximity-matcher radius

# Chosen from the sweep's observed gap: contaminated stops' medians ranged
# -74s to -467s; non-contaminated near-origin stops' medians ranged +24.5s
# to +170.5s. -60s sits in that gap with margin on both sides. Deliberately
# more lenient than the module's existing -120s OTP `EARLY_THRESHOLD_SEC` —
# that threshold buckets individual observations for the −2/+7 OTP window,
# not medians, and reusing it here would have missed half the confirmed
# multi-bay cases (C63 -220.5s, D24 -190s, C75 -74s all clear -60s but not
# a stricter bar tied to the OTP bucket).
LAYOVER_MEDIAN_DEV_THRESHOLD_SEC = -60.0

# Maximum GTFS `stop_sequence` offset from a direction's schedule origin
# (see `_fetch_gtfs_schedule_origins`) that `compute_layover_stop_ids` will
# even consider as a layover-bay candidate. The mechanism this guard
# targets — a bus looping through a handful of physical bays at a terminal
# before pulling out onto the route — only contaminates the *head* of the
# trajectory, so the spatial+behavioral scan is bounded to a short leading
# run of sequences rather than every canonical stop on the route.
#
# Confirmed multi-bay offsets from the schedule origin are all 1-2:
# Fort Totten Bay A(seq2)->Bay K(seq3) is offset 1; the original sweep's
# D10/M60/C23/C63/D24/C75 near-origin contaminated stops are all offset 1-2
# from their direction's GTFS schedule-origin stop_sequence. Confirmed
# false positives — the *same* stop_id revisited later in a loop, or an
# opposite-side/nearby street stop that happens to sit within the spatial
# radius but is nowhere near the terminal — start at offset 13 (P15 dir1
# seq15, "Riggs Rd+Apache St" opposite-side stop) and run up to offset 33
# (M20 dir1 seq35, a same-stop_id revisit far downstream). 5 sits with
# ample margin on both sides of that 2-vs-13 gap.
LAYOVER_GUARD_MAX_LEAD_SEQ_SPAN = 5


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def default_service_date_range(
    today: date_type, days: int = DIAGNOSTIC_LOOKBACK_DAYS
) -> tuple[date_type, date_type]:
    """Return (start, end) inclusive — last `days` Eastern service dates.

    Default window of 30 days matches the production data depth and gives
    a stable per-segment / per-timepoint sample without over-pooling stale
    schedule revisions.
    """
    end = today - timedelta(days=1)  # yesterday is the latest complete day
    start = end - timedelta(days=days - 1)
    return start, end


# ---------------------------------------------------------------------------
# Per-segment slip + cumulative slip
# ---------------------------------------------------------------------------


def compute_canonical_stop_mapping(
    db: Session,
    route_id: str,
    service_date_range: tuple[date_type, date_type],
) -> dict[tuple[int, int], str]:
    """Most-served stop_id per (direction_id, stop_sequence) for one route.

    Determines the canonical stop pattern by trip frequency. Used by
    ``compute_segment_slip`` to filter out minority-variant trips so per-
    segment slip and cumulative slip are mathematically well-defined.

    Route variants (express/local splits, mid-route detours) legitimately
    produce multiple stop_ids at the same ``(direction_id, stop_sequence)``
    over a 30-day window. Without filtering, the slip aggregation emits
    one row per (from_stop_id, to_stop_id) pair at each
    ``(direction_id, from_seq, to_seq)``, which violates the
    ``route_diagnostic_segment`` unique constraint and silently inflates
    ``cum_slip_sec`` when the cumsum loop walks the duplicates.

    Selection rule: pick the stop_id with the most ``stop_events`` rows
    (proximity / SCHEDULED / observed-non-null) at each
    ``(direction_id, stop_sequence)``. Ties are broken by lexically
    smaller stop_id for determinism — without a deterministic tiebreak
    the canonical mapping could flip between runs and silently change
    which trips count.

    Uses the same source / schedule_relationship / observed-arrival
    filters as ``compute_segment_slip`` so the two are anchored to the
    same observation set.

    Returns ``{(direction_id, stop_sequence): stop_id}`` for every
    (direction_id, stop_sequence) the route has observed in the window.
    Returns an empty dict for a route with no eligible observations.
    """
    start, end = service_date_range
    sql = text(
        """
        WITH ranked AS (
          SELECT
            se.direction_id,
            se.stop_sequence,
            se.stop_id,
            COUNT(*) AS n,
            ROW_NUMBER() OVER (
              PARTITION BY se.direction_id, se.stop_sequence
              ORDER BY COUNT(*) DESC, se.stop_id ASC
            ) AS rk
          FROM stop_events se
          WHERE se.route_id = :route_id
            AND se.source = 'proximity'
            AND se.observed_arrival_ts IS NOT NULL
            AND se.scheduled_arrival_ts IS NOT NULL
            AND se.schedule_relationship = 'SCHEDULED'
            AND se.service_date BETWEEN :start AND :end
          GROUP BY se.direction_id, se.stop_sequence, se.stop_id
        )
        SELECT direction_id, stop_sequence, stop_id
        FROM ranked
        WHERE rk = 1;
        """
    )
    rows = db.execute(
        sql,
        {
            "route_id": route_id,
            "start": start.isoformat(),
            "end": end.isoformat(),
        },
    ).fetchall()
    return {(int(r.direction_id), int(r.stop_sequence)): r.stop_id for r in rows}


def _fetch_gtfs_schedule_origins(db: Session, route_id: str) -> dict[int, tuple[int, str]]:
    """Modal (stop_sequence, stop_id) of the first *scheduled* stop per direction.

    This is the GTFS-static schedule origin — the first stop of the trips
    that serve ``route_id``, current schedule version only (``is_current``,
    per CLAUDE.md) — not an observed minimum from ``stop_events``. The
    distinction matters for :func:`compute_layover_stop_ids`: if the true
    origin bay is under-observed by the proximity matcher (precisely the
    multi-bay failure mode the guard targets), an observed-minimum anchor
    would slide downstream to whichever bay happened to get pinged most,
    silently mis-measuring distance from every other bay.

    For each ``(direction_id, trip_id)`` we take the trip's own minimum
    ``stop_sequence`` row, then pick the ``(stop_sequence, stop_id)`` pair
    most trips agree on — mirrors :func:`compute_canonical_stop_mapping`'s
    frequency-vote + lexical tiebreak so the two "canonical" notions in
    this module stay consistent.

    Returns ``{direction_id: (stop_sequence, stop_id)}``. A direction with
    no current trips/stop_times (e.g. a synthetic test route with no GTFS
    schedule seeded) is simply absent from the result — callers must treat
    a missing direction as "no schedule-origin anchor available" and fall
    back to flagging nothing for it, rather than guessing.
    """
    sql = text(
        """
        WITH first_stops AS (
          SELECT DISTINCT ON (t.trip_id)
            t.trip_id, t.direction_id, st.stop_sequence, st.stop_id
          FROM trips t
          JOIN stop_times st ON st.trip_id = t.trip_id AND st.is_current
          WHERE t.route_id = :route_id
            AND t.is_current
            AND t.direction_id IS NOT NULL
          ORDER BY t.trip_id, st.stop_sequence ASC
        ),
        ranked AS (
          SELECT
            direction_id,
            stop_sequence,
            stop_id,
            COUNT(*) AS n,
            ROW_NUMBER() OVER (
              PARTITION BY direction_id
              ORDER BY COUNT(*) DESC, stop_id ASC
            ) AS rk
          FROM first_stops
          GROUP BY direction_id, stop_sequence, stop_id
        )
        SELECT direction_id, stop_sequence, stop_id
        FROM ranked
        WHERE rk = 1;
        """
    )
    rows = db.execute(sql, {"route_id": route_id}).fetchall()
    return {int(r.direction_id): (int(r.stop_sequence), r.stop_id) for r in rows}


def compute_layover_stop_ids(
    db: Session,
    route_id: str,
    canonical_mapping: dict[tuple[int, int], str],
    service_date_range: tuple[date_type, date_type],
) -> dict[int, set[tuple[int, str]]]:
    """Per-direction set of ``(from_seq, from_stop_id)`` pairs that are layover-contaminated.

    Generalizes the single-segment origin-departure exclusion in
    :func:`_assemble_segment_slip_output` to every bay of a multi-bay
    terminal, not just the canonical minimum-``stop_sequence`` bay. See
    the module-level comment above ``ORIGIN_PROXIMITY_GUARD_METERS`` for
    the guard-choice rationale (spatial AND behavioral, not either alone).

    Flagging is keyed on ``(stop_sequence, stop_id)``, not ``stop_id``
    alone — the same physical stop location can legitimately reappear
    later in a route (a loop, or an opposite-side stop near a shared
    intersection), and a from_stop_id-only key would exclude that
    unrelated mid-route segment too. See ``LAYOVER_GUARD_MAX_LEAD_SEQ_SPAN``
    for confirmed examples of this (M20, M12, P93).

    A canonical ``(stop_sequence, stop_id)`` pair (from ``canonical_mapping``,
    as produced by :func:`compute_canonical_stop_mapping`) qualifies only
    when all hold:

    1. **Head-of-trajectory** — its ``stop_sequence`` is within
       ``LAYOVER_GUARD_MAX_LEAD_SEQ_SPAN`` of its direction's GTFS
       schedule-origin ``stop_sequence`` (see
       :func:`_fetch_gtfs_schedule_origins`). This bounds the scan to the
       terminal-loop mechanism the guard targets, rather than every
       canonical stop on the route.
    2. **Spatial** — it's within ``ORIGIN_PROXIMITY_GUARD_METERS`` of that
       same GTFS schedule-origin stop.
    3. **Behavioral** — its median ``deviation_sec`` (``stop_events``,
       ``source='proximity'``, ``schedule_relationship='SCHEDULED'``,
       matched on the same ``stop_sequence`` so a downstream revisit of
       the same stop_id can't pollute the origin bay's median or vice
       versa) over ``service_date_range`` is at or below
       ``LAYOVER_MEDIAN_DEV_THRESHOLD_SEC``.

    Returns ``{direction_id: {(stop_sequence, stop_id), ...}}`` for every
    direction present in ``canonical_mapping``, defaulting to an empty set
    when no pair qualifies (the common case — most routes have no
    multi-bay terminal) or when the direction has no GTFS schedule-origin
    anchor available. Callers should use ``.get(direction_id, set())``
    regardless, since a route with no canonical mapping at all returns
    ``{}``.
    """
    if not canonical_mapping:
        return {}

    schedule_origins = _fetch_gtfs_schedule_origins(db, route_id)

    stop_ids = sorted(
        set(canonical_mapping.values()) | {sid for _, sid in schedule_origins.values()}
    )
    latlon_rows = db.execute(
        text(
            """
            SELECT stop_id, stop_lat, stop_lon
            FROM stops
            WHERE is_current AND stop_id = ANY(:ids)
            """
        ),
        {"ids": stop_ids},
    ).fetchall()
    latlon = {r.stop_id: (float(r.stop_lat), float(r.stop_lon)) for r in latlon_rows}

    by_dir: dict[int, list[tuple[int, str]]] = defaultdict(list)
    for (direction_id, stop_sequence), stop_id in canonical_mapping.items():
        by_dir[direction_id].append((stop_sequence, stop_id))

    # Spatial pass: for each direction, find canonical (seq, stop_id) pairs
    # in the leading run near the GTFS schedule origin (bounded by
    # LAYOVER_GUARD_MAX_LEAD_SEQ_SPAN) that also sit within the guard
    # radius of that origin. A pair exactly matching the origin itself is
    # skipped — that's the already-handled single-bay case in
    # `_assemble_segment_slip_output`'s always-drop-minimum-from_seq rule.
    spatial_candidates: dict[int, set[tuple[int, str]]] = {}
    for direction_id, seqs in by_dir.items():
        origin = schedule_origins.get(direction_id)
        if origin is None:
            spatial_candidates[direction_id] = set()
            continue
        origin_seq, origin_stop_id = origin
        if origin_stop_id not in latlon:
            spatial_candidates[direction_id] = set()
            continue
        olat, olon = latlon[origin_stop_id]
        candidates: set[tuple[int, str]] = set()
        for seq, stop_id in seqs:
            if seq == origin_seq and stop_id == origin_stop_id:
                continue
            offset = seq - origin_seq
            if offset < 0 or offset > LAYOVER_GUARD_MAX_LEAD_SEQ_SPAN:
                continue
            if stop_id not in latlon:
                continue
            lat, lon = latlon[stop_id]
            if haversine_meters(olat, olon, lat, lon) <= ORIGIN_PROXIMITY_GUARD_METERS:
                candidates.add((seq, stop_id))
        spatial_candidates[direction_id] = candidates

    all_pairs = sorted(
        {
            (direction_id, seq, stop_id)
            for direction_id, cands in spatial_candidates.items()
            for seq, stop_id in cands
        }
    )
    if not all_pairs:
        return {direction_id: set() for direction_id in by_dir}

    # Behavioral pass: median deviation, restricted to the (already small)
    # spatially-qualifying candidate set and matched on stop_sequence (not
    # just stop_id + direction_id) so a downstream revisit of the same
    # stop_id doesn't blend its deviations into the origin bay's median.
    start, end = service_date_range
    values_placeholders: list[str] = []
    cand_params: dict[str, Any] = {}
    for i, (direction_id, seq, stop_id) in enumerate(all_pairs):
        values_placeholders.append(f"(:cd_{i}, :cs_{i}, :ci_{i})")
        cand_params[f"cd_{i}"] = direction_id
        cand_params[f"cs_{i}"] = seq
        cand_params[f"ci_{i}"] = stop_id
    values_clause = ",\n            ".join(values_placeholders)

    dev_sql = text(
        f"""
        WITH candidates (direction_id, stop_sequence, stop_id) AS (
          VALUES
            {values_clause}
        )
        SELECT
          c.direction_id,
          c.stop_sequence,
          c.stop_id,
          PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY se.deviation_sec) AS median_dev
        FROM candidates c
        JOIN stop_events se
          ON se.direction_id = c.direction_id
         AND se.stop_sequence = c.stop_sequence
         AND se.stop_id = c.stop_id
        WHERE se.route_id = :route_id
          AND se.source = 'proximity'
          AND se.schedule_relationship = 'SCHEDULED'
          AND se.deviation_sec IS NOT NULL
          AND se.service_date BETWEEN :start AND :end
        GROUP BY c.direction_id, c.stop_sequence, c.stop_id
        """
    )
    dev_params: dict[str, Any] = {
        "route_id": route_id,
        "start": start.isoformat(),
        "end": end.isoformat(),
    }
    dev_params.update(cand_params)
    dev_rows = db.execute(dev_sql, dev_params).fetchall()
    median_dev = {
        (int(r.direction_id), int(r.stop_sequence), r.stop_id): float(r.median_dev)
        for r in dev_rows
    }

    out: dict[int, set[tuple[int, str]]] = {}
    for direction_id, candidates in spatial_candidates.items():
        out[direction_id] = {
            (seq, stop_id)
            for seq, stop_id in candidates
            if median_dev.get((direction_id, seq, stop_id), 0.0) <= LAYOVER_MEDIAN_DEV_THRESHOLD_SEC
        }
    return out


def compute_segment_slip(
    db: Session,
    route_id: str,
    period: str,
    service_date_range: tuple[date_type, date_type],
) -> list[dict[str, Any]]:
    """Per-(direction, from_seq, to_seq) mean slip + count for one route/period.

    Slip = observed segment travel time − scheduled segment travel time,
    averaged across all observed trips on dates in
    ``service_date_range`` (inclusive). The origin-departure segment is
    excluded — its "slip" is dominated by layover artifact, not real
    on-route slippage. Mirrors
    ``visualizations/slip_trajectory.py:fetch_slip``.

    Each returned row carries ``cum_slip_sec`` — the running sum of mean
    slip from the first non-origin segment, in direction-order — so the
    materialization stores both the per-segment value and its cumulative
    counterpart in one pass.

    Route variants (express+local splits, mid-route detours) are collapsed
    to a single canonical pattern via :func:`compute_canonical_stop_mapping`
    — observations are kept only when both endpoint ``stop_id``s match
    the most-served stop at their ``(direction_id, stop_sequence)``
    position. Without this filter, multiple stop_id pairs land at the same
    ``(direction_id, from_seq, to_seq)`` and produce both a constraint
    violation on insert and an inflated cumsum on safe routes.

    Performance note (PR #109 follow-up)
    ------------------------------------
    The canonical mapping is computed by a separate small query first
    (:func:`compute_canonical_stop_mapping`) and then passed into the slip
    SQL as a small ``VALUES``-CTE used purely as a hash-filter join target.
    An earlier shape that derived ``canonical`` inline from the same
    ``ordered`` CTE caused Postgres to re-materialize the 30-day window
    (~60s/route on production data, a 45x regression). Keep canonical out
    of the inline pipeline.
    """
    if period not in PERIOD_HOURS:
        raise ValueError(f"unknown period: {period}")
    start, end = service_date_range

    # Resolve the canonical (direction_id, stop_sequence) -> stop_id mapping
    # via a separate small query — this keeps the dominant-pattern join in
    # the slip SQL a tiny hash filter rather than a re-aggregation over the
    # 30-day window.
    canonical_mapping = compute_canonical_stop_mapping(db, route_id, service_date_range)
    if not canonical_mapping:
        return []

    # Per-direction from-stops that are layover-contaminated beyond the
    # single canonical origin bay (multi-bay terminals) — see the
    # module-level comment above ORIGIN_PROXIMITY_GUARD_METERS.
    layover_stop_ids = compute_layover_stop_ids(db, route_id, canonical_mapping, service_date_range)

    # Period filter on the *scheduled* hour of the from-stop in Eastern. We
    # don't filter on observed hour because chronic lateness would push
    # observations into the wrong period and confound the slip we're trying
    # to measure for the *scheduled* period.
    period_clause = ""
    if period == "late":
        period_clause = "AND (o.sched_et_hr >= 22 OR o.sched_et_hr < 6)"
    elif period != "all":
        lo, hi = PERIOD_HOURS[period]  # type: ignore[misc]
        period_clause = f"AND o.sched_et_hr >= {lo} AND o.sched_et_hr < {hi}"

    # Build the canonical VALUES list with parameter binding — never
    # string-format stop_ids into SQL (injection + escaping risk). One
    # named placeholder per column per row; values bound via the params
    # dict below.
    values_placeholders: list[str] = []
    canonical_params: dict[str, Any] = {}
    for i, ((direction_id, stop_sequence), stop_id) in enumerate(sorted(canonical_mapping.items())):
        values_placeholders.append(f"(:c_dir_{i}, :c_seq_{i}, :c_stop_{i})")
        canonical_params[f"c_dir_{i}"] = direction_id
        canonical_params[f"c_seq_{i}"] = stop_sequence
        canonical_params[f"c_stop_{i}"] = stop_id
    values_clause = ",\n            ".join(values_placeholders)

    # The `canonical` CTE is now a tiny VALUES-driven set (one row per
    # (direction_id, stop_sequence) — typically O(stops) ~ tens to low
    # hundreds). The `seg` CTE joins each event row + its LEAD-next row to
    # canonical twice, once on each endpoint, so any observation that
    # diverges from the canonical pattern at either end is dropped. Both
    # joins are hash lookups against the small VALUES set, not scans of
    # the 30-day window — that's the fix for the PR #109 perf regression.
    sql = text(
        f"""
        WITH canonical (direction_id, stop_sequence, stop_id) AS (
          VALUES
            {values_clause}
        ),
        ordered AS (
          SELECT
            se.trip_id,
            se.service_date,
            se.direction_id,
            se.stop_sequence,
            se.stop_id,
            se.observed_arrival_ts,
            se.scheduled_arrival_ts,
            EXTRACT(HOUR FROM (se.scheduled_arrival_ts AT TIME ZONE 'UTC')
              AT TIME ZONE 'America/New_York')::INT AS sched_et_hr,
            LEAD(se.stop_sequence) OVER w AS next_seq,
            LEAD(se.stop_id) OVER w AS next_stop_id,
            LEAD(se.observed_arrival_ts) OVER w AS next_obs,
            LEAD(se.scheduled_arrival_ts) OVER w AS next_sched
          FROM stop_events se
          WHERE se.route_id = :route_id
            AND se.source = 'proximity'
            AND se.observed_arrival_ts IS NOT NULL
            AND se.scheduled_arrival_ts IS NOT NULL
            AND se.schedule_relationship = 'SCHEDULED'
            AND se.service_date BETWEEN :start AND :end
          WINDOW w AS (
            PARTITION BY se.service_date, se.trip_id
            ORDER BY se.stop_sequence
          )
        ),
        seg AS (
          SELECT
            o.direction_id,
            o.stop_sequence AS from_seq,
            o.stop_id AS from_stop_id,
            o.next_seq AS to_seq,
            o.next_stop_id AS to_stop_id,
            EXTRACT(EPOCH FROM (o.next_obs - o.observed_arrival_ts)) AS obs_gap,
            EXTRACT(EPOCH FROM (o.next_sched - o.scheduled_arrival_ts)) AS sched_gap
          FROM ordered o
          JOIN canonical c_from
            ON c_from.direction_id = o.direction_id
           AND c_from.stop_sequence = o.stop_sequence
           AND c_from.stop_id = o.stop_id
          JOIN canonical c_to
            ON c_to.direction_id = o.direction_id
           AND c_to.stop_sequence = o.next_seq
           AND c_to.stop_id = o.next_stop_id
          WHERE o.next_obs IS NOT NULL
            AND o.next_sched IS NOT NULL
            {period_clause}
            AND EXTRACT(EPOCH FROM (o.next_obs - o.observed_arrival_ts)) BETWEEN 0 AND 1800
        )
        SELECT
          direction_id,
          from_seq,
          from_stop_id,
          to_seq,
          to_stop_id,
          COUNT(*) AS n,
          AVG(obs_gap - sched_gap)::FLOAT AS mean_slip_sec
        FROM seg
        GROUP BY direction_id, from_seq, from_stop_id, to_seq, to_stop_id
        HAVING COUNT(*) >= :min_obs
        ORDER BY direction_id, from_seq;
        """
    )

    params: dict[str, Any] = {
        "route_id": route_id,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "min_obs": MIN_SEGMENT_OBSERVATIONS,
    }
    params.update(canonical_params)
    rows = db.execute(sql, params).fetchall()

    raw_rows = [
        {
            "direction_id": int(r.direction_id),
            "from_seq": int(r.from_seq),
            "from_stop_id": r.from_stop_id,
            "to_seq": int(r.to_seq),
            "to_stop_id": r.to_stop_id,
            "n_observations": int(r.n),
            "mean_slip_sec": float(r.mean_slip_sec),
        }
        for r in rows
    ]
    return _assemble_segment_slip_output(raw_rows, period, layover_stop_ids)


def _assemble_segment_slip_output(
    raw_rows: list[dict[str, Any]],
    period: str,
    layover_stop_ids: dict[int, set[tuple[int, str]]] | None = None,
) -> list[dict[str, Any]]:
    """Drop layover-contaminated from-stops per direction and attach cum_slip_sec.

    Splits from :func:`compute_segment_slip` so the cumsum walk is unit-
    testable without standing up the Postgres-only slip SQL.

    Origin-departure + multi-bay-terminal exclusion
    ------------------------------------------------
    Two exclusions run before the cumsum walk, both scoped per
    ``direction_id`` (stop_id isn't direction-unique — CLAUDE.md):

    1. The minimum-``from_seq`` segment is always dropped — its "slip" is
       dominated by layover artifact (the bus parking at the origin bay
       well before pull-out).
    2. Any segment whose ``(from_seq, from_stop_id)`` pair appears in
       ``layover_stop_ids[direction_id]`` is also dropped. This generalizes
       (1) to multi-bay terminals, where a laying-over bus registers a
       proximity ping at every bay in the loop, not just the canonical
       minimum-``from_seq`` bay — see the guard-choice comment above
       ``ORIGIN_PROXIMITY_GUARD_METERS`` in this module. Keying on the pair
       rather than ``from_stop_id`` alone matters: the same stop_id can
       legitimately reappear at a much later ``from_seq`` (a loop, or an
       opposite-side stop near a shared intersection), and dropping every
       occurrence of that stop_id would silently punch a hole in the
       cumsum walk for an unrelated mid-route segment.

    ``layover_stop_ids`` defaults to ``None`` (treated as empty), so
    omitting it reproduces the original min-``from_seq``-only behavior.

    Skip-N edges (NOTES-57 fast-follow)
    -----------------------------------
    On routes with sparse proximity observations the same ``from_seq``
    can appear in multiple rows with different ``to_seq`` values — the
    bus's *next observed* stop varies trip-to-trip depending on which
    intermediate stops happened to log a proximity ping. These "skip-N"
    edges are correct in isolation (slip 3→5 measures the actual A→B→C
    slip for trips that traversed it), but their per-edge mean already
    includes the intermediate consecutive edges' slip implicitly, so
    walking them in the cumsum would double/triple-count.

    The fix: for each ``from_seq`` only the minimum-``to_seq`` row (the
    consecutive edge — densest, shortest-skip) contributes to the
    cumulative walk. Skip-N rows remain in the output (they're useful
    for cross-route segment-level analysis — NOTES-59) but receive a
    different ``cum_slip_sec`` value:

    - **Consecutive edges** (min ``to_seq`` per ``from_seq``):
      ``cum_slip_sec`` is the cumulative slip measured at this edge's
      *to-stop*, walking only consecutive edges from origin.
    - **Skip-N edges** (non-min ``to_seq`` for a given ``from_seq``):
      ``cum_slip_sec`` is the cumulative slip measured at this edge's
      *from-stop* (well-defined, but the column's stop-of-measurement
      differs from consecutive edges). Skip-N rows don't participate in
      the cumulative walk; their per-row ``mean_slip_sec`` remains the
      meaningful quantity for cross-route segment ranking (NOTES-59).

    The dual semantics keep the column non-nullable (no schema
    migration) while preserving the cross-route ranking value of skip-N
    rows. Callers that need the headline trajectory line should filter
    to consecutive-edge rows; the canonical filter that runs upstream
    no longer enforces "one row per (direction_id, from_seq)".
    """
    layover_stop_ids = layover_stop_ids or {}

    by_dir: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for r in raw_rows:
        by_dir[r["direction_id"]].append(dict(r))

    out: list[dict[str, Any]] = []
    for direction_id, segs in by_dir.items():
        if not segs:
            continue
        # Sort by (from_seq, to_seq) so the consecutive edge (min to_seq
        # per from_seq) is visited before any of its skip-N siblings.
        segs.sort(key=lambda d: (d["from_seq"], d["to_seq"]))
        # Drop origin-departure (minimum from_seq for this direction) and
        # any other (from_seq, from_stop_id) pair flagged as layover-
        # contaminated (multi-bay terminals — see the module-level comment
        # above ``ORIGIN_PROXIMITY_GUARD_METERS``).
        min_from = segs[0]["from_seq"]
        dir_layover_stop_ids = layover_stop_ids.get(direction_id, set())
        kept = [
            s
            for s in segs
            if s["from_seq"] != min_from
            and (s["from_seq"], s["from_stop_id"]) not in dir_layover_stop_ids
        ]
        if not kept:
            continue

        # For each from_seq, identify the consecutive edge (min to_seq).
        # That's the only edge that contributes to the cumulative walk;
        # skip-N edges store a from_seq-origin cumsum value but don't
        # walk.
        consecutive_to_seq: dict[int, int] = {}
        for s in kept:
            fs = s["from_seq"]
            if fs not in consecutive_to_seq or s["to_seq"] < consecutive_to_seq[fs]:
                consecutive_to_seq[fs] = s["to_seq"]

        # Walk consecutive edges in from_seq order, recording both:
        #   cumsum_at_arrival_of[fs] — cumsum AFTER walking the
        #     consecutive edge originating at fs (i.e., at the to-stop
        #     of that edge). This is what consecutive-edge rows store.
        #   cumsum_at_origin_of[fs]  — cumsum BEFORE the from_seq's own
        #     consecutive edge (i.e., at the from-stop). This is what
        #     skip-N rows store.
        cumsum_at_arrival_of: dict[int, float] = {}
        cumsum_at_origin_of: dict[int, float] = {}
        prior_cum = 0.0
        for s in kept:
            fs = s["from_seq"]
            if fs in cumsum_at_origin_of:
                # Already visited this from_seq via its consecutive edge
                # (sort order puts consecutive edge first). Skip-N rows
                # for the same from_seq don't advance the walk.
                continue
            cumsum_at_origin_of[fs] = prior_cum
            # The first row encountered for this from_seq is its
            # consecutive edge by sort order; advance the walk by its
            # mean_slip_sec.
            cumsum_at_arrival_of[fs] = prior_cum + s["mean_slip_sec"]
            prior_cum = cumsum_at_arrival_of[fs]

        # Assign cum_slip_sec to every row.
        for s in kept:
            fs = s["from_seq"]
            if s["to_seq"] == consecutive_to_seq[fs]:
                s["cum_slip_sec"] = cumsum_at_arrival_of[fs]
            else:
                # skip-N edge: store the cumsum at this from_seq's
                # origin (well-defined; documented semantics above).
                s["cum_slip_sec"] = cumsum_at_origin_of[fs]
            s["period"] = period
            s["direction_id"] = direction_id
        out.extend(kept)
    return out


# ---------------------------------------------------------------------------
# Timepoint mapping + behavior classification
# ---------------------------------------------------------------------------


def fetch_route_timepoint_stops(db: Session, route_id: str) -> set[str]:
    """Return public-GTFS ``stop_id``s on `route_id` that match a WMATA timepoint.

    Joins ``timepoints`` (GTFS-Plus internal stop_ids) to public-GTFS
    ``stops`` via 50m haversine — direct stop_id joins return zero
    matches because the two id spaces don't share keys (CLAUDE.md).
    """
    sql = text(
        """
        WITH route_stops AS (
          SELECT DISTINCT se.stop_id, s.stop_lat, s.stop_lon
          FROM stop_events se
          JOIN stops s ON s.stop_id = se.stop_id AND s.is_current
          WHERE se.route_id = :route_id AND se.source = 'proximity'
        )
        SELECT DISTINCT rs.stop_id
        FROM route_stops rs
        JOIN timepoints tp ON
          6371000 * 2 * ASIN(SQRT(
            POWER(SIN(RADIANS(rs.stop_lat - tp.stop_lat) / 2), 2) +
            COS(RADIANS(rs.stop_lat)) * COS(RADIANS(tp.stop_lat)) *
            POWER(SIN(RADIANS(rs.stop_lon - tp.stop_lon) / 2), 2)
          )) < 50;
        """
    )
    return {row[0] for row in db.execute(sql, {"route_id": route_id}).fetchall()}


def _percentile(values: list[float], p: float) -> float | None:
    """Linear-interpolation percentile (p in [0, 100]).

    Returns None for empty input. We implement this ourselves rather than
    leaning on ``numpy.percentile`` because the rest of this module stays
    in stdlib + sqlalchemy; the segment-slip code path uses SQL ``AVG``
    directly, so no per-row Python is required for slip. Only the
    timepoint classification needs medians / p10s, on small samples
    (one timepoint × one direction × one period), where the implementation
    is irrelevant for speed.
    """
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return float(s[0])
    k = (len(s) - 1) * (p / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    frac = k - lo
    return float(s[lo] + (s[hi] - s[lo]) * frac)


def classify_timepoint(
    entering_devs: list[float],
    leaving_devs: list[float],
) -> tuple[str, dict[str, float | None]]:
    """Classify a single timepoint from its entering / leaving deviation samples.

    The ``entering_devs`` sample is the deviation_sec at the stop one
    sequence position *before* the timepoint; ``leaving_devs`` is the
    deviation_sec at the timepoint itself. Distribution shift across the
    pair determines behavior:

      - **recovery** — median drops by ≥ ``RECOVERY_MEDIAN_DROP_SEC`` (the
        timepoint is doing its job: late buses arrive, on-time buses leave)
      - **leaky** — p10 drops by ≥ ``LEAKY_P10_DROP_SEC`` (early-departure
        bleed; operators hold a hair, then push off and run hot)
      - **underpowered** — median entering ≥ ``UNDERPOWERED_ENTERING_MEDIAN_SEC``
        and the drop is < ``UNDERPOWERED_MEDIAN_DROP_MAX_SEC`` (the
        timepoint is loaded with late arrivals but has no recovery padding
        — a candidate for schedule revision, not operator coaching)
      - **neutral** — well-behaved timepoint, median in
        ±``NEUTRAL_MEDIAN_BAND_SEC`` entering, no notable distribution shift

    Returns ``(classification, stats)`` where stats include the four
    distribution summaries the panels surface — ``median_dev_entering``,
    ``median_dev_leaving``, ``p10_dev_entering``, ``p10_dev_leaving``. If
    either sample is below ``MIN_TIMEPOINT_OBSERVATIONS`` the
    classification is ``"insufficient_data"`` and the stats may be None.
    """
    stats: dict[str, float | None] = {
        "median_dev_entering": _percentile(entering_devs, 50),
        "median_dev_leaving": _percentile(leaving_devs, 50),
        "p10_dev_entering": _percentile(entering_devs, 10),
        "p10_dev_leaving": _percentile(leaving_devs, 10),
        "n_entering": float(len(entering_devs)),
        "n_leaving": float(len(leaving_devs)),
    }
    if (
        len(entering_devs) < MIN_TIMEPOINT_OBSERVATIONS
        or len(leaving_devs) < MIN_TIMEPOINT_OBSERVATIONS
    ):
        return "insufficient_data", stats

    med_in = stats["median_dev_entering"]
    med_out = stats["median_dev_leaving"]
    p10_in = stats["p10_dev_entering"]
    p10_out = stats["p10_dev_leaving"]
    assert med_in is not None and med_out is not None
    assert p10_in is not None and p10_out is not None

    median_drop = med_in - med_out
    p10_drop = p10_in - p10_out

    # Recovery takes priority: a meaningful median compression is the most
    # informative signal even if the p10 also moved.
    if median_drop >= RECOVERY_MEDIAN_DROP_SEC:
        return "recovery", stats

    # Leaky: the early tail leaks earlier downstream of the timepoint.
    if p10_drop >= LEAKY_P10_DROP_SEC:
        return "leaky", stats

    # Underpowered: bus is late entering and the median doesn't compress.
    if (
        med_in >= UNDERPOWERED_ENTERING_MEDIAN_SEC
        and median_drop < UNDERPOWERED_MEDIAN_DROP_MAX_SEC
    ):
        return "underpowered", stats

    # Neutral: well-behaved timepoint, median near zero entering, no big shift.
    if abs(med_in) <= NEUTRAL_MEDIAN_BAND_SEC:
        return "neutral", stats

    # Catch-all when none of the diagnostic criteria fire — emit neutral as a
    # safe default. (Panels treat "neutral" as a quiet style.)
    return "neutral", stats


def compute_timepoint_behavior(
    db: Session,
    route_id: str,
    period: str,
    service_date_range: tuple[date_type, date_type],
) -> list[dict[str, Any]]:
    """Classify every timepoint on `route_id` for one period.

    For each (direction_id, timepoint_stop_id) we collect the deviation_sec
    samples at the timepoint (``leaving``) and at the immediately preceding
    sequence position (``entering``), then run :func:`classify_timepoint`.

    Returns one row per classified timepoint shaped for upsert.
    """
    if period not in PERIOD_HOURS:
        raise ValueError(f"unknown period: {period}")
    start, end = service_date_range

    timepoint_stop_ids = fetch_route_timepoint_stops(db, route_id)
    if not timepoint_stop_ids:
        return []

    # Pull per-(direction, stop_sequence, stop_id, trip) deviation samples
    # for this route. We can't pre-filter by period in SQL — the period is
    # determined by the *from* stop's scheduled hour, but the from-stop is
    # the stop one sequence position before each timepoint and is only
    # knowable trip-by-trip. So we read the unfiltered sequence and apply
    # the period filter in Python via ``_hour_in_period`` during pairing.
    sql = text(
        """
        SELECT
          se.service_date,
          se.trip_id,
          se.direction_id,
          se.stop_sequence,
          se.stop_id,
          se.deviation_sec,
          EXTRACT(HOUR FROM (se.scheduled_arrival_ts AT TIME ZONE 'UTC')
            AT TIME ZONE 'America/New_York')::INT AS sched_et_hr
        FROM stop_events se
        WHERE se.route_id = :route_id
          AND se.source = 'proximity'
          AND se.deviation_sec IS NOT NULL
          AND se.scheduled_arrival_ts IS NOT NULL
          AND se.schedule_relationship = 'SCHEDULED'
          AND se.service_date BETWEEN :start AND :end
        ORDER BY se.service_date, se.trip_id, se.direction_id, se.stop_sequence
        """
    )
    rows = db.execute(
        sql,
        {
            "route_id": route_id,
            "start": start.isoformat(),
            "end": end.isoformat(),
        },
    ).fetchall()

    # Pair each timepoint observation with the immediately-preceding stop
    # observation on the same (service_date, trip_id). The deviation at the
    # preceding stop is the "entering" sample; the deviation at the
    # timepoint is the "leaving" sample.
    samples: dict[tuple[int, str], dict[str, list[float]]] = defaultdict(
        lambda: {"entering": [], "leaving": []}
    )
    # last_per_trip[(service_date, trip_id)] = (stop_sequence, deviation_sec,
    #     sched_et_hr). We don't require strict sequence adjacency — GTFS
    # uses non-contiguous stop_sequence values and one missed observation
    # shouldn't disqualify the pairing. The immediately-prior observation
    # on the trip is the closest entering sample we have either way.
    last_per_trip: dict[tuple[str, str], tuple[int, float, int | None]] = {}
    for r in rows:
        if r.deviation_sec is None:
            continue
        key = (r.service_date, r.trip_id)
        if r.stop_id in timepoint_stop_ids and key in last_per_trip:
            prev_seq, prev_dev, prev_hr = last_per_trip[key]
            # Period filter applies to the *from* stop's scheduled hour, the
            # same anchoring used for segment slip.
            in_period = _hour_in_period(prev_hr, period) if prev_hr is not None else False
            if in_period and prev_seq < r.stop_sequence:
                samples[(r.direction_id, r.stop_id)]["entering"].append(float(prev_dev))
                samples[(r.direction_id, r.stop_id)]["leaving"].append(float(r.deviation_sec))
        last_per_trip[key] = (
            r.stop_sequence,
            float(r.deviation_sec),
            r.sched_et_hr,
        )

    out: list[dict[str, Any]] = []
    for (direction_id, stop_id), sample in samples.items():
        cls, stats = classify_timepoint(sample["entering"], sample["leaving"])
        if cls == "insufficient_data":
            continue
        out.append(
            {
                "direction_id": direction_id,
                "timepoint_stop_id": stop_id,
                "period": period,
                "classification": cls,
                "median_dev_entering": stats["median_dev_entering"],
                "median_dev_leaving": stats["median_dev_leaving"],
                "p10_dev_entering": stats["p10_dev_entering"],
                "p10_dev_leaving": stats["p10_dev_leaving"],
                "n_observations": int(stats["n_leaving"] or 0),
            }
        )
    return out


def _hour_in_period(hour: int, period: str) -> bool:
    """Return True iff `hour` (Eastern, 0-23) falls inside `period`."""
    if period == "all":
        return True
    if period == "late":
        return hour >= 22 or hour < 6
    bounds = PERIOD_HOURS[period]
    if bounds is None:
        return False
    lo, hi = bounds
    return lo <= hour < hi


# ---------------------------------------------------------------------------
# Direction asymmetry signature
# ---------------------------------------------------------------------------


def compute_direction_asymmetry(
    db: Session,
    route_id: str,
    period: str,
    service_date_range: tuple[date_type, date_type],
) -> list[dict[str, Any]]:
    """Per-direction early% / late% / signature for one route / period.

    Reads ``stop_events`` rows with ``source='proximity'`` and a populated
    ``deviation_sec``; buckets each into early / on_time / late by the
    same −2/+7 thresholds the OTP module uses. Returns one row per
    direction with the resulting percentages and a categorical signature
    (early-dominant / late-dominant / balanced).

    The signature is intended for headline UI emphasis — D80 dir 0
    early-dominant at 26% early, dir 1 late-dominant at 26% late, etc.
    """
    if period not in PERIOD_HOURS:
        raise ValueError(f"unknown period: {period}")
    start, end = service_date_range

    period_clause = ""
    if period == "late":
        period_clause = "AND (sched_et_hr >= 22 OR sched_et_hr < 6)"
    elif period != "all":
        lo, hi = PERIOD_HOURS[period]  # type: ignore[misc]
        period_clause = f"AND sched_et_hr >= {lo} AND sched_et_hr < {hi}"

    sql = text(
        f"""
        WITH base AS (
          SELECT
            se.direction_id,
            se.deviation_sec,
            EXTRACT(HOUR FROM (se.scheduled_arrival_ts AT TIME ZONE 'UTC')
              AT TIME ZONE 'America/New_York')::INT AS sched_et_hr
          FROM stop_events se
          WHERE se.route_id = :route_id
            AND se.source = 'proximity'
            AND se.deviation_sec IS NOT NULL
            AND se.scheduled_arrival_ts IS NOT NULL
            AND se.schedule_relationship = 'SCHEDULED'
            AND se.service_date BETWEEN :start AND :end
        )
        SELECT
          direction_id,
          COUNT(*) AS n,
          SUM(CASE WHEN deviation_sec < :early_thresh THEN 1 ELSE 0 END) AS early_n,
          SUM(CASE WHEN deviation_sec > :late_thresh  THEN 1 ELSE 0 END) AS late_n
        FROM base
        WHERE 1=1
          {period_clause}
        GROUP BY direction_id
        ORDER BY direction_id;
        """
    )
    rows = db.execute(
        sql,
        {
            "route_id": route_id,
            "start": start.isoformat(),
            "end": end.isoformat(),
            "early_thresh": EARLY_THRESHOLD_SEC,
            "late_thresh": LATE_THRESHOLD_SEC,
        },
    ).fetchall()

    out: list[dict[str, Any]] = []
    for r in rows:
        n = int(r.n or 0)
        if n == 0:
            continue
        early_pct = 100.0 * (r.early_n or 0) / n
        late_pct = 100.0 * (r.late_n or 0) / n
        diff = early_pct - late_pct
        if diff > ASYMMETRY_MARGIN_PCT:
            signature = "early_dominant"
        elif diff < -ASYMMETRY_MARGIN_PCT:
            signature = "late_dominant"
        else:
            signature = "balanced"
        out.append(
            {
                "direction_id": int(r.direction_id),
                "period": period,
                "early_pct": float(early_pct),
                "late_pct": float(late_pct),
                "signature": signature,
                "n_observations": n,
            }
        )
    return out


# ---------------------------------------------------------------------------
# Top-level orchestration
# ---------------------------------------------------------------------------


def compute_route_diagnostics(
    db: Session,
    route_id: str,
    service_date_range: tuple[date_type, date_type],
    periods: Iterable[str] = ALL_PERIODS,
    id_epochs: tuple[date_type, ...] = (),
    computed_at: datetime | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Compute all three diagnostic surfaces for one route across periods.

    Returns a dict shaped for the materialization layer::

        {
          "segments":   [ ...segment rows for every period... ],
          "timepoints": [ ...timepoint rows for every period... ],
          "directions": [ ...direction asymmetry rows for every period... ],
        }

    Each row carries a ``period`` field so the caller can upsert into the
    materialized tables with one (route_id, period) sweep per surface.

    ``id_epochs`` (``AgencyConfig.id_epochs``): the window start is clamped
    forward to the latest epoch on or before the window end (issue #294), so
    the canonical stop mapping, segment slip and timepoint behaviour only
    ever see one id era. The clamp lives here, at the single entry point, so
    every stop-keyed sub-computation shares the same effective window.
    Direction asymmetry is route-level (no stop ids) and keeps the requested
    window.

    ``computed_at`` stamps every returned row (default: one ``utcnow_naive()``
    taken per call). A refresh passes one timestamp taken at its start so a run
    crossing Eastern midnight cannot straddle two windows.
    """
    requested_range = service_date_range
    start, end = service_date_range
    service_date_range = (clamp_window_start(id_epochs, start, end)[0], end)
    stamp = computed_at if computed_at is not None else utcnow_naive()
    segments: list[dict[str, Any]] = []
    timepoints: list[dict[str, Any]] = []
    directions: list[dict[str, Any]] = []

    for period in periods:
        seg = compute_segment_slip(db, route_id, period, service_date_range)
        for s in seg:
            s["route_id"] = route_id
            s["computed_at"] = stamp
        segments.extend(seg)

        tp = compute_timepoint_behavior(db, route_id, period, service_date_range)
        for t in tp:
            t["route_id"] = route_id
            t["computed_at"] = stamp
        timepoints.extend(tp)

        ds = compute_direction_asymmetry(db, route_id, period, requested_range)
        for d in ds:
            d["route_id"] = route_id
            d["computed_at"] = stamp
        directions.extend(ds)

    return {
        "segments": segments,
        "timepoints": timepoints,
        "directions": directions,
    }

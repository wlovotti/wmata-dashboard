"""
Aggregation functions for dashboard API

These functions compute high-level metrics from raw vehicle position data,
optimized for fast API responses and dashboard visualization.
"""

import logging
import math
import time
from collections import defaultdict
from collections.abc import Callable
from datetime import date as date_type
from datetime import datetime, timedelta
from threading import Event, Lock
from zoneinfo import ZoneInfo

from sqlalchemy import case, func
from sqlalchemy.orm import Session

from src.analytics import (
    calculate_time_period_otp,
)
from src.bunching import (
    BUNCHING_ABSOLUTE_FLOOR_SEC,
    BUNCHING_RATIO,
    MAX_OBSERVED_HEADWAY_SEC,
    compute_bunching_cause_breakdown,
    compute_bunching_for_route_date,
    compute_bunching_headline_for_route,
    compute_bunching_headline_for_routes,
)
from src.diagnosis_hash import compute_profile_hash, compute_system_snapshot_hash
from src.ewt import (
    _capped_scheduled,
    _day_type_for,
    _db_identity,
    _hour_in_zone,
    _is_cell_hour_frequent,
    bus_route_ids,
    compute_awt,
    compute_ewt_for_route_date,
    compute_ewt_headline_for_route,
    compute_ewt_headline_for_routes,
    ewt_old_method_dates,
    fetch_scheduled_cell_hours_for_date,
    pair_observed_headways,
)
from src.excess_trip_time import compute_excess_trip_time
from src.frequent_routes import get_cell_hour_gate_sec, load_frequent_route_ids
from src.gtfs_calendar import scheduled_service_ids_for_date
from src.id_epochs import DIAGNOSTIC_LOOKBACK_DAYS
from src.models import (
    Corridor,
    CorridorRouteMembership,
    CorridorSlipRollup,
    CrossRouteSegmentRollup,
    Route,
    RouteDiagnosisNarrative,
    RouteDiagnosticDirection,
    RouteDiagnosticSegment,
    RouteDiagnosticTimepoint,
    RouteMetricsDailyOverlay,
    RouteServiceProfile,
    Run,
    Shape,
    Stop,
    StopEvent,
    StopTime,
    SystemMetricsDaily,
    SystemWeeklyNarrative,
    Trip,
)
from src.otp_constants import OTP_EARLY_SEC, OTP_LATE_SEC, otp_window_bounds
from src.otp_metrics import compute_otp_split, compute_otp_split_for_routes
from src.route_targets import (
    get_system_targets,
    get_target,
    get_targets_for_route,
)
from src.service_delivered import (
    compute_service_delivered,
    compute_service_delivered_for_routes,
    route_scheduled_on_date,
)
from src.service_profile import (
    classify_route_frequency,
    compute_route_frequency_classes,
)
from src.shape_simplify import simplify_polyline
from src.time_periods import (
    ALL_DAY_TYPES,
    ALL_HOURS,
    is_hour_in_period,
)
from src.timezones import utcnow_naive

# Per-service-date cache of the new live-computed scorecard metrics. Cold
# per-date compute costs ~6-7s (scheduled fetch + observed stop_events pull
# + Python pairing). Historical dates never change once the pipeline has
# derived them, so they're safe to cache for a long time. Today's date
# being up to an hour stale on a 7-day rollup dashboard is invisible (the
# window dwarfs any in-day delta) -- AS LONG AS the underlying data hasn't
# actually changed since the entry was cached.
#
# Invalidation is two-layered (issue #246): the `_LIVE_METRICS_TTL_SEC`
# clock below is a secondary bound, and the primary signal is a "data
# version" stamp (`_current_data_version`) captured alongside each entry.
# A `bin/pull-and-derive.sh` run (on demand) can land fresh derived data at any
# point inside that hour-long TTL window -- before this, the API (run
# manually, no restart hook) kept serving the pre-derive numbers until the
# TTL happened to expire, which is what forced a manual restart after the
# 2026-09-07 run. `_current_data_version` reads
# `MAX(system_metrics_daily.computed_at)` once per request -- cheap
# single-row aggregate -- and a cached entry whose stored stamp doesn't
# match the current one is treated as a miss regardless of its age.
logger = logging.getLogger(__name__)

_LIVE_METRICS_TTL_SEC = 3600.0
# Keyed `(db_identity, service_date_iso)` (NOTES-139 review finding 1) --
# `db_identity` (`src.ewt._db_identity`) namespaces entries by which
# physical database `db` is bound to, so `?agency=sfmta` and the default
# WMATA request never share an entry even though both may compute the
# SAME service_date string. Without it, whichever agency's request
# happened to populate a given date's slot first would silently serve
# its numbers back to every other agency's request for that date.
# Value is `(cached_at_monotonic, data_version, payload)` -- see the
# module comment above for what `data_version` guards against.
_live_metrics_cache: dict[tuple[str, str], tuple[float, str, dict[str, dict]]] = {}
_live_metrics_lock = Lock()


def _current_data_version(db: Session) -> str:
    """Cheap once-per-request marker for "has new derived data landed".

    Reads `MAX(system_metrics_daily.computed_at)` -- cheap not because
    the column is indexed (it isn't) but because the table itself is
    tiny, one row per service_date (a few hundred rows even months in),
    so the aggregate is a full-table scan of a handful of rows rather
    than anything close to a `stop_events`-scale scan -- and returns its
    ISO string, or `"none"` if the table is empty for this database.
    `pipelines/upsert_system_metrics_daily.py`
    (dispatched per-date from `run_daily_batch.py`, which
    `bin/pull-and-derive.sh` runs on each refresh) stamps a fresh `computed_at`
    on every derive, including a same-date re-derive, so this advances
    exactly when there's new data worth invalidating a cache entry for.

    Used by both `_live_metrics_cache` and `_window_metrics_cache` as part
    of each entry's identity (issue #246) -- a stored stamp that doesn't
    match the current one is a miss, independent of TTL. Not itself
    cached: the whole point is that it's read fresh on every cache
    lookup, and a single-row `MAX()` is cheap enough that caching it would
    just be reintroducing the staleness this exists to close.
    """
    stamp = db.query(func.max(SystemMetricsDaily.computed_at)).scalar()
    return stamp.isoformat() if stamp is not None else "none"


# Default scorecard window (in days). The scorecard pools each metric over
# this window so a route that only runs Mon-Fri doesn't appear empty just
# because the latest service_date is a Sunday. Comparable across rows: every
# route's metric is computed over the same calendar window.
_SCORECARD_WINDOW_DAYS = 7

# Windowed live-metrics cache keyed by `(db_identity, end_service_date,
# days)`. The `db_identity` component (NOTES-139 review finding 1 -- see
# `_live_metrics_cache`'s module comment) keeps `?agency=sfmta` and the
# default WMATA request from sharing a windowed-rollup entry. Shorter
# TTL than the per-date cache because this layer also caches the
# cross-route aggregation pass; refreshing it lets newly-warmed per-date
# entries flow into the rollup without waiting an hour. Same
# `data_version`-stamped invalidation as `_live_metrics_cache` (issue
# #246, see `_current_data_version`) -- value is
# `(cached_at_monotonic, data_version, payload)`.
_WINDOW_METRICS_TTL_SEC = 300.0
_window_metrics_cache: dict[tuple[str, str, int], tuple[float, str, dict[str, dict]]] = {}
_window_metrics_lock = Lock()

# Singleflight registry for windowed-cache compute. Without this, two
# concurrent callers on a cold cache (e.g. the lifespan-startup warm task
# and the first user request) each run the full ~40s compute in parallel.
# Threads that find an in-flight Event for their cache key wait on it,
# then read the freshly-populated cache. Keyed the same
# `(db_identity, end_service_date, days)` way as `_window_metrics_cache`
# so two different agencies' cold-cache requests never wait on each
# other's compute.
_window_metrics_inflight: dict[tuple[str, str, int], Event] = {}


def _latest_service_date_with_stop_events(db: Session):
    """Return the most recent service_date that has any stop_events, or None.

    The new metrics depend on `stop_events`, which is materialized by the
    derivation pipelines (`pipelines/derive_stop_events*.py`) — typically run
    after a day completes. Today's date may have no derived events yet, so
    the scorecard should anchor on whatever the latest derived date is, not
    `eastern_today()`. Cache key naturally advances when the pipeline runs.
    """
    row = db.query(func.max(StopEvent.service_date)).scalar()
    if not row:
        return None
    return datetime.strptime(row, "%Y-%m-%d").date()


def _latest_service_date_for_day_type(db: Session, day_type_filter: str):
    """Return the latest service_date with stop_events matching `day_type_filter`.

    `day_type_filter` is one of `all` / `weekday` / `saturday` / `sunday`.
    `all` falls through to `_latest_service_date_with_stop_events`. Otherwise
    we step back through the stored dates and return the first whose day_type
    matches. Returns None when no matching date has stop_events. Used by
    the RouteDetail filter (NOTES-41) so the headline picks a date the
    user's day-type filter would actually contribute to — anchoring on
    today's literal date but filtering live can produce empty cards.
    """
    if day_type_filter == ALL_DAY_TYPES:
        return _latest_service_date_with_stop_events(db)

    # Step back one stored date at a time. Each step is a single index probe
    # (service_date leads the unique index), where SELECT DISTINCT would read
    # the whole table (issue #313).
    current = _latest_service_date_with_stop_events(db)
    while current is not None and _day_type_for(current) != day_type_filter:
        earlier = (
            db.query(func.max(StopEvent.service_date))
            .filter(StopEvent.service_date < current.isoformat())
            .scalar()
        )
        current = date_type.fromisoformat(earlier) if earlier else None
    return current


def _latest_service_date_for_route(db: Session, route_id: str):
    """Return the most recent service_date with stop_events for `route_id`, or None.

    Route-scoped variant of `_latest_service_date_with_stop_events` (NOTES-117).
    Many routes (e.g. weekday-only ones) have no stop_events on the
    system-wide latest derived date, so anchoring the route-detail header
    KPIs on that global max silently renders every such route's KPIs as
    N/A whenever the global max falls on a day the route doesn't operate
    (every weekend, Mondays before the nightly derive, or any time the DB
    lags a few days). This is the anchor `get_live_metrics_for_route_today`
    falls back to for a route with no data on the system-wide date.

    Other callers that intentionally want the system-wide anchor (e.g. the
    scorecard window end) should keep using
    `_latest_service_date_with_stop_events` directly — this variant is one
    input to `_resolve_route_anchor_date`, the route-detail live-KPI
    anchor shared by `get_live_metrics_for_route_today` and
    `get_route_period_drilldown`.
    """
    row = db.query(func.max(StopEvent.service_date)).filter(StopEvent.route_id == route_id).scalar()
    if not row:
        return None
    return datetime.strptime(row, "%Y-%m-%d").date()


def _resolve_route_anchor_date(
    db: Session, route_id: str, agency: str = "wmata"
) -> date_type | None:
    """Resolve the service_date a route's live-KPI views should anchor on.

    Shared by `get_live_metrics_for_route_today` (its `day_type_filter=all`
    path) and `get_route_period_drilldown` so the header KPIs and the
    per-time-period breakdown always reconcile to the same date (NOTES-117
    PR #199 review follow-up, finding 3 — they used to diverge because the
    drilldown called `_latest_service_date_with_stop_events` directly and
    could show a different, empty date underneath a populated header).

    Prefers the system-wide latest derived date
    (`_latest_service_date_with_stop_events`) whenever `route_id` was
    actually GTFS-scheduled that day — even with zero observed
    stop_events, which is a real service failure that should render as an
    honest 0, not be masked by silently reaching back to an earlier good
    day (finding 2). Falls back to the route's own latest date
    (`_latest_service_date_for_route`) only when the route genuinely
    wasn't scheduled on the system-wide date, e.g. a weekday-only route
    when that date is a weekend. Returns `None` only when the route has no
    stop_events anywhere yet (or no stop_events exist system-wide).

    Deliberately discriminates on GTFS schedule membership, not on
    whether the route has an entry in the cross-route live-metrics cache
    or any observed stop_events — that would make the answer depend on
    cache warmth (same request, two different verdicts) and would hide a
    total-service-failure day behind a healthy-looking earlier date.
    Membership is judged on the schedule in force on that date
    (`_gtfs_snapshot_for_live_date`), which may no longer be the live one.
    """
    system_date = _latest_service_date_with_stop_events(db)
    if system_date is None:
        return None
    snapshot_id = _gtfs_snapshot_for_live_date(db, system_date, agency)
    if route_scheduled_on_date(db, route_id, system_date, snapshot_id):
        return system_date
    return _latest_service_date_for_route(db, route_id)


# ---------------------------------------------------------------------------
# Stop-level retention (issue #265, src/retention.py)
#
# `stop_events` / `runs` are kept for a per-agency window (WMATA 100 days,
# SFMTA 35) while the daily aggregates are kept forever. Endpoints that read
# stop-level rows directly use these helpers to say so instead of returning
# silent nulls/zeros for dates beyond the window: `retention_note` for pooled
# windows (`window_truncated`), `require_detail_retained` for single-date
# views, and per-date fallbacks to `route_metrics_daily_overlay` where an
# aggregate exists.
# ---------------------------------------------------------------------------

_RETENTION_TTL_SEC = 60.0
_retention_cache: dict[str, tuple[float, dict, frozenset]] = {}
_retention_lock = Lock()


def _retention_state(db: Session, agency: str) -> tuple[dict, frozenset]:
    """Compute (and cache 60 s per database) the retention info dict and the pruned-date set.

    A date is *pruned* when its daily aggregates show it was observed
    (`system_metrics_daily` with OTP / EWT / bunching non-null or
    service-delivered > 0) but it has no `runs` any more — exactly what
    retention leaves behind. Dates retention refused to prune (partial or
    un-re-derivable) keep their rows and are not pruned, so this is a set,
    not a single cut-off. One `runs` index probe per observed date (a few
    hundred), hence the cache.
    """
    from src.agency_config import load_agency_config

    key = f"{_db_identity(db)}|{agency}"
    with _retention_lock:
        hit = _retention_cache.get(key)
        if hit is not None and time.monotonic() - hit[0] < _RETENTION_TTL_SEC:
            return hit[1], hit[2]
    policy = load_agency_config(agency).retention
    observed = [
        iso
        for (iso,) in db.query(SystemMetricsDaily.service_date).filter(
            (SystemMetricsDaily.otp_percentage.isnot(None))
            | (SystemMetricsDaily.ewt_seconds.isnot(None))
            | (SystemMetricsDaily.bunching_rate.isnot(None))
            | (SystemMetricsDaily.service_delivered_ratio > 0)
        )
    ]
    pruned = frozenset(
        date_type.fromisoformat(iso)
        for iso in observed
        if db.query(Run.id).filter(Run.service_date == iso).first() is None
    )
    earliest = db.query(func.min(Run.service_date)).scalar()
    latest = db.query(func.max(Run.service_date)).scalar()
    if pruned:
        floor = (max(pruned) + timedelta(days=1)).isoformat()
    else:
        floor = earliest
    info = {
        "agency": agency,
        "stop_level_days": policy.stop_level_days,
        "raw_days": policy.raw_days,
        # Every observed date from here on still has its stop-level rows;
        # older dates may too (kept islands) — see pruned_dates.
        "detail_retained_from": floor,
        "earliest_detail_date": earliest,
        "latest_detail_date": latest,
        "pruned_dates": len(pruned),
    }
    with _retention_lock:
        _retention_cache[key] = (time.monotonic(), info, pruned)
    return info, pruned


def get_retention_info(db: Session, agency: str = "wmata") -> dict:
    """Per-agency retention facts: configured windows, detail floor, pruned-date count."""
    return _retention_state(db, agency)[0]


def pruned_dates(db: Session, agency: str = "wmata") -> frozenset:
    """Service dates whose aggregates are kept but whose stop-level rows were pruned."""
    return _retention_state(db, agency)[1]


def retention_note(db: Session, agency: str, window_start: date_type) -> dict:
    """Retention block for a pooled stop-level window from ``window_start`` to today.

    ``window_truncated`` is true when pruned dates fall inside the window —
    the result then pools only the dates that still have detail (e.g. any
    90-day SFMTA view once its 35-day tier is applied).
    """
    info, pruned = _retention_state(db, agency)
    in_window = sorted(d for d in pruned if d >= window_start)
    return {
        **info,
        "window_start": window_start.isoformat(),
        "window_truncated": bool(in_window),
        "pruned_dates_in_window": len(in_window),
    }


class DetailNotRetainedError(LookupError):
    """A single-date stop-level view was asked for a date whose detail was pruned."""


def require_detail_retained(db: Session, agency: str, service_date: date_type) -> None:
    """Raise :class:`DetailNotRetainedError` when ``service_date``'s stop-level rows were pruned."""
    info, pruned = _retention_state(db, agency)
    if service_date in pruned:
        raise DetailNotRetainedError(
            f"Stop-level detail is not retained for {service_date.isoformat()} "
            f"(agency {agency!r} keeps it for observed dates from "
            f"{info['detail_retained_from']}; daily aggregates remain available)"
        )


def sanitize_float(value):
    """
    Convert float value to None if it's NaN or Infinity

    Args:
        value: Float value to sanitize

    Returns:
        None if value is NaN/Infinity, otherwise the float value
    """
    if value is None:
        return None
    try:
        float_value = float(value)
        if math.isnan(float_value) or math.isinf(float_value):
            return None
        return float_value
    except (ValueError, TypeError):
        return None


def _compute_live_metrics_uncached(
    db: Session, service_date, agency: str = "wmata"
) -> dict[str, dict]:
    """One-pass live compute of the four new scorecard metrics for every route.

    EWT and bunching share the scheduled-cell-hour fetch (the dominant cost,
    ~1.7s for ~422k stop_times rows), resolved against the EXACT
    `service_date` (NOTES-109, no day_type/modal layer). Service-delivered
    and OTP split are independent and cheap. Returns `{route_id:
    {service_delivered, otp_split, ewt, bunching}}` — each sub-key is the
    dict shape from the corresponding compute function, or None when the
    route has no entry in that source.

    `agency` (PR #242 review finding 5) is forwarded to
    `compute_ewt_headline_for_routes` for its cell-hour gate lookup, and sets
    the zone arrivals are bucketed in; defaults to `"wmata"`.
    """
    tz_name = _agency_timezone(agency)
    sched = fetch_scheduled_cell_hours_for_date(db, service_date)
    ewt_by_route = compute_ewt_headline_for_routes(
        db, service_date, sched_by_route_cell_hour=sched, tz_name=tz_name, agency=agency
    )
    bunching_by_route = compute_bunching_headline_for_routes(
        db, service_date, sched_by_route_cell_hour=sched, tz_name=tz_name
    )
    sd_by_route = {r["route_id"]: r for r in compute_service_delivered_for_routes(db, service_date)}
    otp_by_route = {r["route_id"]: r for r in compute_otp_split_for_routes(db, service_date)}

    all_routes = set(ewt_by_route) | set(bunching_by_route) | set(sd_by_route) | set(otp_by_route)
    return {
        route_id: {
            "service_delivered": sd_by_route.get(route_id),
            "otp_split": otp_by_route.get(route_id),
            "ewt": ewt_by_route.get(route_id),
            "bunching": bunching_by_route.get(route_id),
        }
        for route_id in all_routes
    }


def _make_otp_block(
    early_count: int,
    on_time_count: int,
    late_count: int,
    total_count: int,
    source: str | None,
) -> dict:
    """Build one OTP sub-block (origin / destination / all_timepoints).

    Single source of truth for the on-the-wire OTP block shape used by
    both the live-compute path (`_compute_live_metrics_uncached` via
    `_aggregate_otp_split_window`) and the materialized-overlay hydration
    path (`_hydrate_overlay_row`). Extracting this collapses what used to
    be two inline builders and removes the drift surface that caused the
    PR #115 near-miss bug.

    Contract:
    - When `total_count == 0`: returns `{"source": source, "n": 0}` —
      the "no data" sentinel that consumers distinguish from a real 0%
      on-time. Caller must still pass `source` so downstream consumers
      can label the empty block correctly.
    - When `total_count > 0`: returns the full shape with the three
      counts, their percentages (rounded to 2 dp), `n`, and `source`.

    `total_count` is taken from the caller (matches the NOTES-66
    signature spec) and is the authority for the empty-vs-populated
    branch — callers always compute it as `early + on_time + late`,
    so the two are interchangeable in practice.
    """
    if total_count == 0:
        return {"source": source, "n": 0}
    return {
        "source": source,
        "n": total_count,
        "early": early_count,
        "on_time": on_time_count,
        "late": late_count,
        "early_pct": round(early_count * 100 / total_count, 2),
        "on_time_pct": round(on_time_count * 100 / total_count, 2),
        "late_pct": round(late_count * 100 / total_count, 2),
    }


def aggregate_metric_window(
    daily_values: list[dict | None],
    reducer_fn: Callable[[list[dict]], dict],
) -> dict | None:
    """Shared boilerplate for per-metric window aggregators.

    Handles the three steps common to every per-metric aggregator:
    1. Filter out `None` entries (days with no data for this route).
    2. Return `None` when every day in the window was null.
    3. Call `reducer_fn` with the filtered list and inject `route_id`
       from the first entry so reducers don't repeat that threading.

    `reducer_fn` receives the non-empty, non-null list and must return a
    `dict` containing all metric-specific fields.  The `route_id` key is
    injected by this function after the reducer returns — reducers must
    NOT include `route_id` in their output (it would be silently
    overwritten).

    Usage::

        def _reduce_my_metric(daily: list[dict]) -> dict:
            total = sum(d.get("count", 0) for d in daily)
            return {"count": total}

        result = aggregate_metric_window(daily_values, _reduce_my_metric)
    """
    daily_values = [d for d in daily_values if d is not None]
    if not daily_values:
        return None
    result = reducer_fn(daily_values)
    result["route_id"] = daily_values[0].get("route_id")
    return result


def _reduce_otp_split(daily_values: list[dict]) -> dict:
    """OTP split reducer: pool origin/destination/all_timepoints sub-blocks.

    Sums `early`/`on_time`/`late` counts for each sub-block key across
    all days and recomputes percentages via `_make_otp_block`.  Days where
    a sub-block has `n == 0` contribute nothing to that block's totals.
    The `window` metadata is carried forward from the first day's entry.
    """

    def _pool_block(block_key: str) -> dict:
        """Sum one OTP sub-block (origin / destination / all_timepoints) across days."""
        early = on_time = late = 0
        source = None
        for d in daily_values:
            block = d.get(block_key) or {}
            if source is None:
                source = block.get("source")
            n = block.get("n", 0)
            if n == 0:
                continue
            early += block.get("early", 0)
            on_time += block.get("on_time", 0)
            late += block.get("late", 0)
        return _make_otp_block(early, on_time, late, early + on_time + late, source)

    first = daily_values[0]
    return {
        "window": first.get("window"),
        "origin": _pool_block("origin"),
        "destination": _pool_block("destination"),
        "all_timepoints": _pool_block("all_timepoints"),
    }


def _reduce_service_delivered(daily_values: list[dict]) -> dict:
    """Service-delivered reducer: sum trip counts and recompute ratio.

    `ratio = delivered / scheduled`, or `None` when scheduled is zero
    across the entire window (route never ran vs. wasn't supposed to run).
    """
    scheduled = sum(d.get("scheduled_trips", 0) for d in daily_values)
    delivered = sum(d.get("delivered_trips", 0) for d in daily_values)
    ratio = round(delivered / scheduled, 4) if scheduled else None
    return {
        "scheduled_trips": int(scheduled),
        "delivered_trips": int(delivered),
        "ratio": ratio,
    }


def _reduce_ewt(daily_values: list[dict]) -> dict:
    """EWT reducer: pool sufficient statistics and recompute AWT/SWT/EWT.

    Uses the algebraic identity `AWT = Σh² / (2·Σh)` so the daily
    `obs_sum_h` / `obs_sum_h_sq` (and scheduled equivalents) sum cleanly
    across the window without re-pulling raw headways.  The result is
    mathematically identical to pooling every individual headway at once.
    """
    obs_sum_h = sum(d.get("obs_sum_h", 0.0) for d in daily_values)
    obs_sum_h_sq = sum(d.get("obs_sum_h_sq", 0.0) for d in daily_values)
    sched_sum_h = sum(d.get("sched_sum_h", 0.0) for d in daily_values)
    sched_sum_h_sq = sum(d.get("sched_sum_h_sq", 0.0) for d in daily_values)
    n_observed = sum(d.get("n_observed_headways", 0) for d in daily_values)
    n_scheduled = sum(d.get("n_scheduled_headways", 0) for d in daily_values)
    return {
        **_derive_ewt_metrics(
            obs_sum_h, obs_sum_h_sq, sched_sum_h, sched_sum_h_sq, n_observed, n_scheduled
        ),
        "n_observed_headways": int(n_observed),
        "n_scheduled_headways": int(n_scheduled),
    }


def _reduce_bunching(daily_values: list[dict]) -> dict:
    """Bunching reducer: sum counts and recompute the bunching rate.

    `rate = bunched / total`, or `None` when no observed headway pairs
    exist across the window.
    """
    bunched = sum(d.get("bunching_count", 0) for d in daily_values)
    total = sum(d.get("total_headways", 0) for d in daily_values)
    return {
        "bunching_count": int(bunched),
        "total_headways": int(total),
        **_derive_bunching_metrics(int(bunched), int(total)),
    }


def _aggregate_otp_split_window(daily_otp: list[dict]) -> dict | None:
    """Pool OTP split sub-blocks across days by summing raw deviation counts.

    Each per-day result has `origin`/`destination`/`all_timepoints` blocks with
    `early`/`on_time`/`late`/`n` counts (when `n > 0`) — sum them across days
    and recompute the percentages. Empty/missing days contribute nothing.
    Returns None if no day in the window has data for any sub-block.

    Delegates shared null-filtering and route-id threading to
    `aggregate_metric_window`; metric-specific logic lives in
    `_reduce_otp_split`.
    """
    return aggregate_metric_window(daily_otp, _reduce_otp_split)


def _aggregate_service_delivered_window(daily_sd: list[dict]) -> dict | None:
    """Pool service-delivered counts across days; recompute the ratio.

    Sums `scheduled_trips` and `delivered_trips`, then `ratio =
    delivered / scheduled` (None if scheduled is zero across the window —
    same "didn't run any" vs "wasn't supposed to" distinction as the per-day
    function). Returns None if no day in the window had a result.

    Delegates shared null-filtering and route-id threading to
    `aggregate_metric_window`; metric-specific logic lives in
    `_reduce_service_delivered`.
    """
    return aggregate_metric_window(daily_sd, _reduce_service_delivered)


def _derive_ewt_metrics(
    obs_sum_h: float,
    obs_sum_h_sq: float,
    sched_sum_h: float,
    sched_sum_h_sq: float,
    n_observed: int,
    n_scheduled: int,
) -> dict:
    """Compute AWT / SWT / EWT / coverage_ratio from EWT sufficient statistics.

    `AWT = Σh² / (2·Σh)` is exact under sums, so this works for both
    single-date hydration and windowed aggregation. Each field is `None`
    when its input sum is non-positive — matches the raw-pool convention
    in `src/ewt.py`. EWT is unclamped (raw `awt - swt`) to match the
    headline live-compute path; the per-period variant in `src/ewt.py`
    clamps at 0 and is not relevant here.
    """
    awt = obs_sum_h_sq / (2.0 * obs_sum_h) if obs_sum_h > 0 else None
    swt = sched_sum_h_sq / (2.0 * sched_sum_h) if sched_sum_h > 0 else None
    ewt = (awt - swt) if (awt is not None and swt is not None) else None
    coverage = (n_observed / n_scheduled) if n_scheduled > 0 else None
    return {
        "awt_seconds": round(awt, 2) if awt is not None else None,
        "swt_seconds": round(swt, 2) if swt is not None else None,
        "ewt_seconds": round(ewt, 2) if ewt is not None else None,
        "coverage_ratio": round(coverage, 4) if coverage is not None else None,
    }


def _derive_bunching_metrics(bunching_count: int, total_headways: int) -> dict:
    """Compute bunching_rate from bunching counts.

    `rate = bunched / total`, or `None` when no observed pairs exist.
    """
    rate = round(bunching_count / total_headways, 4) if total_headways else None
    return {"bunching_rate": rate}


def _aggregate_ewt_window(daily_ewt: list[dict]) -> dict | None:
    """Pool EWT sufficient statistics across days; recompute AWT/SWT/EWT.

    Uses the algebraic identity `AWT = Σh² / (2·Σh)` so daily `obs_sum_h` /
    `obs_sum_h_sq` (and the scheduled equivalents, added in this PR) sum
    cleanly across the window without re-pulling raw headways. The result
    is mathematically identical to pooling every individual headway in
    one shot.

    Delegates shared null-filtering and route-id threading to
    `aggregate_metric_window`; metric-specific logic lives in `_reduce_ewt`.
    Days computed before and after the issue #269 long-gap cap pool together
    without distinction — see `_compute_live_metrics_for_window_uncached`.
    """
    return aggregate_metric_window(daily_ewt, _reduce_ewt)


def _aggregate_bunching_window(daily_bun: list[dict]) -> dict | None:
    """Pool bunching counts across days; recompute the rate.

    Sums `bunching_count` and `total_headways`, then `rate = bunched / total`.
    Returns None if no day had any observed pairs.

    Delegates shared null-filtering and route-id threading to
    `aggregate_metric_window`; metric-specific logic lives in
    `_reduce_bunching`.
    """
    return aggregate_metric_window(daily_bun, _reduce_bunching)


def _aggregate_live_metrics_window(
    per_date_results: list[dict[str, dict]],
) -> dict[str, dict]:
    """Combine per-date `_compute_live_metrics_uncached` outputs into a windowed dict.

    Walks every route_id that appeared on any day in the window and applies
    the per-metric aggregator. Routes that didn't run on a given day simply
    contribute nothing on that day — but the window itself is identical
    across every row, so the resulting metrics are comparable.
    """
    all_routes: set[str] = set()
    for d_result in per_date_results:
        all_routes |= set(d_result.keys())

    aggregated: dict[str, dict] = {}
    for route_id in all_routes:
        daily_otp = [d.get(route_id, {}).get("otp_split") for d in per_date_results]
        daily_sd = [d.get(route_id, {}).get("service_delivered") for d in per_date_results]
        daily_ewt = [d.get(route_id, {}).get("ewt") for d in per_date_results]
        daily_bun = [d.get(route_id, {}).get("bunching") for d in per_date_results]
        aggregated[route_id] = {
            "service_delivered": _aggregate_service_delivered_window(daily_sd),
            "otp_split": _aggregate_otp_split_window(daily_otp),
            "ewt": _aggregate_ewt_window(daily_ewt),
            "bunching": _aggregate_bunching_window(daily_bun),
        }
    return aggregated


def _hydrate_overlay_row(row: RouteMetricsDailyOverlay) -> dict:
    """Reshape one `route_metrics_daily_overlay` row into a per-date bundle.

    Output shape matches what the live single-route compute path produces:
    sufficient statistics PLUS the derived headline fields (AWT/SWT/EWT,
    coverage_ratio, bunching_rate). The window aggregator pools the
    sufficient stats across days and ignores the derived fields — those
    are recomputed at the window level from the pooled sums. The detail
    endpoint, which reads a single date from the same shared cache,
    needs the derived fields directly.

    Empty OTP sub-blocks emit `{n: 0}` — same distinction the live path
    uses between "no data" and "0% on-time."
    """

    def _otp_block(early: int, on_time: int, late: int, source: str) -> dict:
        """Thin wrapper around the module-level factory; computes total locally."""
        return _make_otp_block(early, on_time, late, early + on_time + late, source)

    return {
        "service_delivered": {
            "scheduled_trips": row.scheduled_trips,
            "delivered_trips": row.delivered_trips,
            "ratio": (
                round(row.delivered_trips / row.scheduled_trips, 4) if row.scheduled_trips else None
            ),
        },
        "otp_split": {
            "origin": _otp_block(
                row.otp_origin_early, row.otp_origin_on_time, row.otp_origin_late, "proximity"
            ),
            "destination": _otp_block(
                row.otp_destination_early,
                row.otp_destination_on_time,
                row.otp_destination_late,
                "trip_update",
            ),
            "all_timepoints": _otp_block(
                row.otp_all_early, row.otp_all_on_time, row.otp_all_late, "proximity"
            ),
        },
        "ewt": {
            "obs_sum_h": row.ewt_obs_sum_h,
            "obs_sum_h_sq": row.ewt_obs_sum_h_sq,
            "n_observed_headways": row.ewt_n_observed_headways,
            "sched_sum_h": row.ewt_sched_sum_h,
            "sched_sum_h_sq": row.ewt_sched_sum_h_sq,
            "n_scheduled_headways": row.ewt_n_scheduled_headways,
            **_derive_ewt_metrics(
                row.ewt_obs_sum_h,
                row.ewt_obs_sum_h_sq,
                row.ewt_sched_sum_h,
                row.ewt_sched_sum_h_sq,
                row.ewt_n_observed_headways,
                row.ewt_n_scheduled_headways,
            ),
        },
        "bunching": {
            "bunching_count": row.bunching_count,
            "total_headways": row.bunching_total_headways,
            **_derive_bunching_metrics(row.bunching_count, row.bunching_total_headways),
        },
    }


def _read_overlay_for_dates(db: Session, dates: list[date_type]) -> dict[str, dict[str, dict]]:
    """Read materialized overlay rows for `dates`, hydrated into per-date bundles.

    Returns `{service_date_str: {route_id: bundle}}` covering only dates
    that have at least one overlay row. Dates absent from the result are
    not materialized yet (typically today, before the daily batch runs)
    and the caller should fall back to live compute for those.

    One SQL query for the whole window, then a Python pass to reshape —
    cost is dominated by ~126 routes × N days rows being materialized
    (well under 1k for a 7-day window). Sub-100ms on a warm Postgres.

    Callers are expected to have already dropped `data_quality='partial'`
    dates from `dates` (see `_compute_live_metrics_for_window_uncached`,
    which filters via `_partial_service_dates_in_window` before calling
    this). NOTES-123 review finding 1: filtering partial rows out *here*
    instead — after the query, per-row — used to make a partial date's
    absence indistinguishable from "not materialized yet," sending it
    through the live-compute fallback (which doesn't exclude partial
    days) and pooling it right back in. Excluding it from `dates` up
    front avoids that trap entirely.
    """
    if not dates:
        return {}
    date_strs = [d.isoformat() for d in dates]
    rows = (
        db.query(RouteMetricsDailyOverlay)
        .filter(RouteMetricsDailyOverlay.service_date.in_(date_strs))
        .all()
    )
    out: dict[str, dict[str, dict]] = {}
    for row in rows:
        out.setdefault(row.service_date, {})[row.route_id] = _hydrate_overlay_row(row)
    return out


def _compute_live_metrics_for_window_uncached(
    db: Session,
    end_date: date_type,
    days: int,
    agency: str = "wmata",
) -> dict[str, dict]:
    """Pool the four scorecard metrics over `[end_date - days + 1, end_date]`.

    `agency` (PR #242 review finding 5) is forwarded to
    `compute_ewt_headline_for_routes_multi_date` for its per-route
    cell-hour gate lookup, and sets the zone arrivals are bucketed in;
    defaults to `"wmata"`.

    `data_quality='partial'` dates (NOTES-123) are dropped from the window
    up front, before any tier below is consulted — same treatment as a
    date the route didn't run on. This has to happen here, not inside the
    overlay reader: a date missing from the overlay result reads as "not
    materialized yet" and falls through to tier 3, which recomputes from
    raw `stop_events` and does NOT exclude partial days — filtering after
    the fact would silently pool the partial day right back in (NOTES-123
    review findings 1-3).

    Three-tier read path, fastest first:
      1. In-memory per-date cache (`_live_metrics_cache`, 1-hour TTL).
      2. Materialized `route_metrics_daily_overlay` rows (written by the
         daily batch — see `pipelines/upsert_route_metrics_overlay.py`).
         Sub-100ms for a 7-day window.
      3. Live compute via the multi-date helpers — used only for dates
         the daily batch hasn't materialized yet (typically today). Still
         ~35s for 7 days but normally only one date is cold at any time.

    Anything resolved from tiers 2 or 3 is stashed into the in-memory
    per-date cache, so subsequent window slides reuse it as tier 1.

    EWT method mixing (issue #269, documented, not corrected): tier 2 returns
    whatever EWT sums the overlay row holds, and rows computed before the
    120-minute long-gap cap (`src.ewt.EWT_LONG_GAP_RULE_SINCE_UTC`) hold
    uncapped sums until `scripts/recompute_ewt_aggregates.py` rewrites them;
    tier 3 always computes with the cap. A window spanning not-yet-recomputed
    dates therefore pools both methods. Re-deriving those dates live would
    cost ~35 s per 7 days and is impossible once stop-level rows are pruned,
    so the dashboard accepts the mix; the scorecard, which states a method,
    detects and discloses it instead (`src.scorecard.ewt_method_coverage`).
    """
    from src.bunching import compute_bunching_headline_for_routes_multi_date
    from src.ewt import (
        compute_ewt_headline_for_routes_multi_date,
        fetch_observed_stop_events_for_window,
    )

    db_identity = _db_identity(db)
    data_version = _current_data_version(db)
    all_dates = [end_date - timedelta(days=i) for i in range(days)]
    partial_dates = _partial_service_dates_in_window(db, end_date, days)
    dates = [d for d in all_dates if d.isoformat() not in partial_dates]
    cached_results: dict[str, dict[str, dict]] = {}
    uncached_dates: list[date_type] = []

    now = time.monotonic()
    with _live_metrics_lock:
        for d in dates:
            ds = d.isoformat()
            cached = _live_metrics_cache.get((db_identity, ds))
            if (
                cached is not None
                and cached[1] == data_version
                and (now - cached[0]) < _LIVE_METRICS_TTL_SEC
            ):
                cached_results[ds] = cached[2]
            else:
                uncached_dates.append(d)

    # Tier 2: read the overlay for everything that wasn't in-memory cached.
    # Stash hits back in the per-date cache so the next window slide reads
    # tier 1.
    cold_dates: list[date_type] = []
    if uncached_dates:
        overlay = _read_overlay_for_dates(db, uncached_dates)
        for d in uncached_dates:
            ds = d.isoformat()
            if ds in overlay:
                cached_results[ds] = overlay[ds]
                with _live_metrics_lock:
                    _live_metrics_cache[(db_identity, ds)] = (
                        time.monotonic(),
                        data_version,
                        overlay[ds],
                    )
            else:
                cold_dates.append(d)

    if cold_dates:
        # Pre-fetch schedule once per distinct EXACT date across the cold
        # dates (NOTES-109 — no day_type/modal layer); the EWT and
        # bunching multi-date computes will share the dict and avoid
        # re-fetching a date already fetched in this window.
        sched_by_date: dict[str, dict] = {}
        for d in cold_dates:
            ds = d.isoformat()
            if ds not in sched_by_date:
                sched_by_date[ds] = fetch_scheduled_cell_hours_for_date(db, d)

        # Pull observed stop_events ONCE for the window — EWT and bunching
        # share the same source filter (source='trip_update' + non-null
        # observed_arrival_ts), differing only in whether they pair across
        # non-SCHEDULED rows. Sharing the materialization saves ~9s on cold.
        observed_rows = fetch_observed_stop_events_for_window(db, cold_dates)
        tz_name = _agency_timezone(agency)

        ewt_by_date = compute_ewt_headline_for_routes_multi_date(
            db,
            cold_dates,
            sched_by_date=sched_by_date,
            observed_rows=observed_rows,
            tz_name=tz_name,
            agency=agency,
        )
        bunching_by_date = compute_bunching_headline_for_routes_multi_date(
            db,
            cold_dates,
            sched_by_date=sched_by_date,
            observed_rows=observed_rows,
            tz_name=tz_name,
        )

        # Service-delivered and OTP are still per-date — each does a small
        # per-route loop. Total cost across the window is modest compared to
        # the EWT/bunching pulls and not worth refactoring yet.
        sd_by_date: dict[str, dict[str, dict]] = {}
        otp_by_date: dict[str, dict[str, dict]] = {}
        for d in cold_dates:
            ds = d.isoformat()
            sd_by_date[ds] = {r["route_id"]: r for r in compute_service_delivered_for_routes(db, d)}
            otp_by_date[ds] = {r["route_id"]: r for r in compute_otp_split_for_routes(db, d)}

        # Stitch the four metrics into the per-date shape that
        # `_aggregate_live_metrics_window` consumes, then stash each cold
        # date in the per-date cache for future window slides to reuse.
        for d in cold_dates:
            ds = d.isoformat()
            ewt_d = ewt_by_date.get(ds, {})
            bun_d = bunching_by_date.get(ds, {})
            sd_d = sd_by_date.get(ds, {})
            otp_d = otp_by_date.get(ds, {})
            all_routes = set(ewt_d) | set(bun_d) | set(sd_d) | set(otp_d)
            per_date = {
                route_id: {
                    "service_delivered": sd_d.get(route_id),
                    "otp_split": otp_d.get(route_id),
                    "ewt": ewt_d.get(route_id),
                    "bunching": bun_d.get(route_id),
                }
                for route_id in all_routes
            }
            cached_results[ds] = per_date
            with _live_metrics_lock:
                _live_metrics_cache[(db_identity, ds)] = (time.monotonic(), data_version, per_date)

    per_date_results = [cached_results[d.isoformat()] for d in dates]
    return _aggregate_live_metrics_window(per_date_results)


def _compute_live_metrics_for_date(db: Session, service_date) -> dict[str, dict]:
    """Cached wrapper around `_compute_live_metrics_uncached` for any service_date.

    The pre-existing `get_live_metrics_for_today` cache only covers the
    latest service_date. The windowed scorecard needs cached lookup for any
    date in the window, so this helper applies the same cache + TTL logic
    keyed by `(db_identity, service_date.isoformat())` (NOTES-139 review
    finding 1 -- see `_live_metrics_cache`'s module comment).
    """
    cache_key = (_db_identity(db), service_date.isoformat())
    data_version = _current_data_version(db)
    with _live_metrics_lock:
        cached = _live_metrics_cache.get(cache_key)
        if cached is not None:
            ts, version, value = cached
            if version == data_version and (time.monotonic() - ts) < _LIVE_METRICS_TTL_SEC:
                return value
    result = _compute_live_metrics_uncached(db, service_date)
    with _live_metrics_lock:
        _live_metrics_cache[cache_key] = (time.monotonic(), data_version, result)
    return result


def get_live_metrics_for_window(
    db: Session, end_date: date_type, days: int, agency: str = "wmata"
) -> dict[str, dict]:
    """Cached-by-(end_date, days) wrapper around `_compute_live_metrics_for_window_uncached`.

    Singleflight: when one thread is computing a given (end_date, days),
    concurrent callers wait on the same Event and then read the populated
    cache — they don't each run the full ~40s compute. This is the
    difference between "first user after restart waits 40s once" vs
    "warm-up thread and first user each pay 40s in parallel."

    Cold-cache cost grows roughly linearly in `days`, but the per-date cache
    means a window-slide hits the slow path only on the newly-included date.
    Empty result dict if the window has no derived stop_events at all.

    Cache key includes `_db_identity(db)` (NOTES-139 review finding 1) so
    `?agency=sfmta` and the default WMATA request never share an entry —
    `agency` (the name string, PR #242 review finding 5) is NOT part of
    the key on top of that: it's a 1:1 function of which database `db`
    points at, so `_db_identity(db)` already disambiguates it. `agency`
    only feeds the cell-hour gate lookup inside the uncached compute.
    """
    cache_key = (_db_identity(db), end_date.isoformat(), days)
    data_version = _current_data_version(db)
    while True:
        with _window_metrics_lock:
            cached = _window_metrics_cache.get(cache_key)
            if cached is not None:
                ts, version, value = cached
                if version == data_version and (time.monotonic() - ts) < _WINDOW_METRICS_TTL_SEC:
                    return value
            inflight = _window_metrics_inflight.get(cache_key)
            if inflight is None:
                inflight = Event()
                _window_metrics_inflight[cache_key] = inflight
                we_compute = True
            else:
                we_compute = False
        if not we_compute:
            # Another thread is already computing this key — wait for it to
            # finish, then loop and read the freshly-populated cache.
            inflight.wait()
            continue
        try:
            result = _compute_live_metrics_for_window_uncached(db, end_date, days, agency=agency)
        except Exception:
            with _window_metrics_lock:
                _window_metrics_inflight.pop(cache_key, None)
            inflight.set()
            raise
        with _window_metrics_lock:
            _window_metrics_cache[cache_key] = (time.monotonic(), data_version, result)
            _window_metrics_inflight.pop(cache_key, None)
        inflight.set()
        return result


# A snapshot id no GTFS row carries: schedule queries pinned to it find nothing.
_NO_GTFS_SNAPSHOT = -1


def _agency_id_epochs(agency: str) -> tuple[date_type, ...]:
    """Service dates on which ``agency``'s feed ids were renumbered (issue #292)."""
    from src.agency_config import load_agency_config

    return load_agency_config(agency).id_epochs


def _agency_timezone(agency: str) -> str:
    """IANA zone ``agency``'s schedule is written in (issue #315).

    GTFS times are agency-local, so any compute that buckets observed arrivals
    by hour must be given this; the helpers it calls default to Eastern.
    """
    from src.agency_config import load_agency_config

    return load_agency_config(agency).timezone


def _gtfs_snapshot_for_live_date(db: Session, service_date: date_type, agency: str) -> int | None:
    """``gtfs_snapshot_id`` to compute ``service_date`` against at request time.

    None means the live schedule. The daily batch pins each date the same way
    (issue #258); request-time computes need it too, because the live schedule
    stops covering earlier dates as soon as a new feed is loaded (#313, #314).
    When no snapshot is on the date's side of an id epoch, returns an id that
    matches nothing: "no schedule" is honest, the live one would be wrong.
    """
    from src.gtfs_versioning import resolve_gtfs_snapshot_for_date

    choice = resolve_gtfs_snapshot_for_date(
        db,
        service_date,
        _agency_timezone(agency),
        id_epochs=_agency_id_epochs(agency),
    )
    return _NO_GTFS_SNAPSHOT if choice.no_eligible_snapshot else choice.override_id


def _compute_single_route_live_metrics(
    db: Session,
    route_id: str,
    service_date,
    period_key: str = ALL_HOURS,
    otp_window: str = "official",
    agency: str = "wmata",
) -> dict:
    """Single-route equivalent of `_compute_live_metrics_uncached` for one route.

    Used on RouteDetail when the all-routes scorecard cache is cold — computing
    one route directly (~150ms) is much faster than triggering the full ~3s
    scorecard build just to pluck a single entry.

    `period_key` (NOTES-41) restricts EWT / bunching / OTP to the given
    agency-local hour bucket. Service-delivered is trip-level, not stop-level,
    so the `period_key` doesn't change its value — the trip either ran or
    it didn't, regardless of which hour the rider would have been waiting.

    `otp_window` (NOTES-144) is resolved via
    `src.otp_constants.otp_window_bounds` and applied only to the OTP
    block — EWT and bunching keep the official window by design
    (`src/bunching.py` is explicitly official-window-only).

    `agency` (PR #242 review finding 5) is forwarded to
    `compute_ewt_headline_for_route`'s cell-hour gate lookup, and sets the
    zone arrivals are bucketed in.

    The schedule side of every metric is the one in force on `service_date`
    (`_gtfs_snapshot_for_live_date`), not necessarily the live one.
    """
    early_sec, late_sec = otp_window_bounds(otp_window)
    snapshot_id = _gtfs_snapshot_for_live_date(db, service_date, agency)
    tz_name = _agency_timezone(agency)
    return {
        "service_delivered": compute_service_delivered(db, route_id, service_date, snapshot_id),
        "otp_split": compute_otp_split(
            db,
            route_id,
            service_date,
            period_key=period_key,
            tz_name=tz_name,
            early_sec=early_sec,
            late_sec=late_sec,
        ),
        "ewt": compute_ewt_headline_for_route(
            db,
            route_id,
            service_date,
            period_key=period_key,
            tz_name=tz_name,
            agency=agency,
            gtfs_snapshot_id=snapshot_id,
        ),
        "bunching": compute_bunching_headline_for_route(
            db,
            route_id,
            service_date,
            period_key=period_key,
            tz_name=tz_name,
            gtfs_snapshot_id=snapshot_id,
        ),
    }


def get_live_metrics_for_route_today(
    db: Session,
    route_id: str,
    day_type_filter: str = ALL_DAY_TYPES,
    period_key: str = ALL_HOURS,
    otp_window: str = "official",
    agency: str = "wmata",
) -> tuple[dict | None, date_type | None]:
    """Latest derived service_date's live metrics for one route, cached when warm.

    `agency` (PR #242 review finding 5) is forwarded to
    `_compute_single_route_live_metrics` on the (uncached) compute path
    below; it doesn't affect the cross-route cache read above, which
    holds only official-window WMATA-computed values already isolated
    per `_db_identity(db)`.

    On a warm cache (any /api/routes call within the TTL) for a route that
    has an entry for its resolved anchor date, returns the cached bundle
    for `route_id` instantly. Otherwise computes single-route directly
    without warming the full scorecard cache — RouteDetail shouldn't pay
    the all-routes price.

    `day_type_filter` (NOTES-41) anchors on the latest service_date matching
    the day_type — so picking "Saturday" on a Tuesday surfaces last
    Saturday's metrics, not Tuesday's. `period_key` restricts the live
    compute to the given agency-local hour bucket. When `day_type_filter` is
    anything other than `all`, the cross-route cache is bypassed (it stores
    unfiltered values keyed only by service_date). Single-route compute at
    ~150ms keeps the filter interactive without a full cache rebuild per
    filter combo.

    `otp_window` (NOTES-144) is `official` or `rider`. The cross-route
    cache (`_live_metrics_cache`, shared with the `/api/routes` scorecard)
    only ever holds official-window values, so a non-official `otp_window`
    skips both the cache read and the cache write and always computes
    single-route directly — the same bypass the `day_type_filter != all`
    branch below already performs, applied here for the same reason: the
    cache has no way to represent a second window without re-keying
    infrastructure the scorecard (out of scope for NOTES-144) would then
    also pay for on every lookup.

    Returns `(metrics, anchor_date)`. `metrics` is `None` if no stop_events
    exist for the requested day_type, or for the route at all (DB freshly
    initialized). `anchor_date` is the actual service_date the metrics were
    computed (or read from cache) on, so callers can surface it — `None`
    iff `metrics` is `None`.

    NOTES-117 (PR #199, plus review-follow-up findings 1 and 2): the
    unfiltered `day_type_filter=all` path used to anchor unconditionally
    on the system-wide `MAX(service_date)` across ALL routes, and only
    that anchoring logic — not the shared resolver below — ran when
    `period_key` was left at its default. `_resolve_route_anchor_date` now
    decides the anchor once for the whole `day_type_filter=all` case,
    independent of `period_key`: it prefers the system-wide latest date
    when the route was actually GTFS-scheduled that day (so a real outage
    — scheduled but zero delivered — renders honestly instead of being
    masked by a fallback), and only falls back to the route's own latest
    date when the route wasn't scheduled on the system-wide date at all.
    """
    if day_type_filter == ALL_DAY_TYPES:
        anchor_date = _resolve_route_anchor_date(db, route_id, agency)
        if anchor_date is None:
            return None, None

        if period_key == ALL_HOURS and otp_window == "official":
            # Try the cross-route cache for the resolved anchor date first
            # — cheap warm-cache hit when a recent /api/routes scorecard
            # call already computed it. Whether that date happens to be
            # the system-wide max or this route's own earlier date, the
            # cache is keyed by literal service_date, so the lookup is
            # correct either way. `_db_identity(db)` component (NOTES-139
            # review finding 1) keeps this agency's lookup from reading
            # another agency's entry for the same date string. Only
            # entered for `otp_window == "official"` (NOTES-144) — see
            # docstring above.
            cache_key = (_db_identity(db), anchor_date.isoformat())
            with _live_metrics_lock:
                cached = _live_metrics_cache.get(cache_key)
            if (
                cached is not None
                and cached[1] == _current_data_version(db)
                and (time.monotonic() - cached[0]) < _LIVE_METRICS_TTL_SEC
            ):
                route_metrics = cached[2].get(route_id)
                if route_metrics is not None:
                    return route_metrics, anchor_date

        return (
            _compute_single_route_live_metrics(
                db,
                route_id,
                anchor_date,
                period_key=period_key,
                otp_window=otp_window,
                agency=agency,
            ),
            anchor_date,
        )

    # Filtered path — anchor on the day_type's latest matching date and skip
    # the cross-route cache (which holds unfiltered values).
    service_date = _latest_service_date_for_day_type(db, day_type_filter)
    if service_date is None:
        return None, None
    return (
        _compute_single_route_live_metrics(
            db,
            route_id,
            service_date,
            period_key=period_key,
            otp_window=otp_window,
            agency=agency,
        ),
        service_date,
    )


def get_live_metrics_for_today(db: Session) -> dict[str, dict]:
    """Cached-by-service-date wrapper around `_compute_live_metrics_uncached`.

    Anchors on the latest service_date that has stop_events (today's data may
    not yet be derived — see `_latest_service_date_with_stop_events`). Reuses
    the cached result if computed within `_LIVE_METRICS_TTL_SEC` (3600s)
    AND the data version (`_current_data_version`, issue #246) hasn't moved —
    a `bin/pull-and-derive.sh` run landing fresh data invalidates the
    entry immediately rather than waiting out the rest of the TTL.
    Cold-cache cost is the full ~3s; warm-cache cost is dict access.
    Concurrent callers may both compute on a cold miss — acceptable
    thundering-herd cost in single-process dev. Returns an empty dict if no
    stop_events exist at all.
    """
    service_date = _latest_service_date_with_stop_events(db)
    if service_date is None:
        return {}
    # `_db_identity(db)` component (NOTES-139 review finding 1) keeps this
    # agency's lookup from reading another agency's entry for the same
    # date string.
    cache_key = (_db_identity(db), service_date.isoformat())
    data_version = _current_data_version(db)

    with _live_metrics_lock:
        cached = _live_metrics_cache.get(cache_key)
        if cached is not None:
            ts, version, value = cached
            if version == data_version and (time.monotonic() - ts) < _LIVE_METRICS_TTL_SEC:
                return value

    result = _compute_live_metrics_uncached(db, service_date)

    with _live_metrics_lock:
        _live_metrics_cache[cache_key] = (time.monotonic(), data_version, result)
    return result


# --- NOTES-18 composite grade ---------------------------------------------
# Replaces the OTP-only letter grade dropped in the NOTES-19 cleanup. Inputs
# are mapped to a 0-100 scale, weighted, and bucketed into A-F. EWT is
# included only for routes where it's defined (i.e. EWT is computed at all).
#
# Weights (rationale: service_delivered is the most rider-felt failure mode;
# EWT captures unreliability for frequent service):
#   - frequent route (EWT available): OTP 30 / SD 50 / EWT 20
#   - non-frequent route (no EWT):    OTP 40 / SD 60 (renormalized)
#
# EWT-to-score mapping uses TfL's published EWT bands as the anchor:
# TfL targets EWT ≤ 60s for high-frequency routes ("good") and labels >120s
# as "poor." We need a 0 anchor too — pick 300s (5 min) as the "service
# broken" floor, linearly interpolated. Editorial choices, not strictly
# TfL-cited, but grounded in the same scale.
EWT_SCORE_TARGET_SEC = 60  # TfL "good" threshold for high-frequency service
EWT_SCORE_FLOOR_SEC = 300  # 5 min — editorial floor for "service is broken"


def _ewt_to_score(ewt_sec: float | None) -> float | None:
    """Map EWT seconds to a 0-100 score (higher is better) for grading.

    Linear interpolation between TfL's "good" target (60s = 100) and an
    editorial 5-min "broken" floor (300s = 0). Returns None when EWT is
    unavailable (caller falls back to non-frequent weights).
    """
    if ewt_sec is None:
        return None
    if ewt_sec <= EWT_SCORE_TARGET_SEC:
        return 100.0
    if ewt_sec >= EWT_SCORE_FLOOR_SEC:
        return 0.0
    return 100.0 * (EWT_SCORE_FLOOR_SEC - ewt_sec) / (EWT_SCORE_FLOOR_SEC - EWT_SCORE_TARGET_SEC)


def compute_route_grade(
    otp_pct: float | None,
    service_delivered_ratio: float | None,
    ewt_sec: float | None,
) -> str:
    """Composite letter grade (NOTES-18).

    Weighted composite of OTP, service-delivered, and EWT, bucketed:
      A ≥ 80, B ≥ 60, C ≥ 40, D ≥ 20, F otherwise.

    Returns "N/A" if either OTP or service-delivered is missing — those two
    define the non-frequent grade and are required. EWT is optional: when
    `ewt_sec` is None (route lacks frequent service the metric covers), the
    weights renormalize to OTP 40 / SD 60.

    Inputs:
      - otp_pct: 0-100 percentage (`otp_all_pct` on the live overlay)
      - service_delivered_ratio: 0-1 ratio (multiplied by 100 for scoring)
      - ewt_sec: seconds, or None for non-frequent routes
    """
    if otp_pct is None or service_delivered_ratio is None:
        return "N/A"

    sd_score = service_delivered_ratio * 100.0
    ewt_score = _ewt_to_score(ewt_sec)

    if ewt_score is not None:
        composite = otp_pct * 0.30 + sd_score * 0.50 + ewt_score * 0.20
    else:
        composite = otp_pct * 0.40 + sd_score * 0.60

    if composite >= 80:
        return "A"
    if composite >= 60:
        return "B"
    if composite >= 40:
        return "C"
    if composite >= 20:
        return "D"
    return "F"


def _live_metric_fields(metrics: dict | None) -> dict:
    """Flatten the per-route live-metrics bundle into scorecard fields.

    Used by both scorecard and detail endpoints. Returns a dict with the new
    fields all set to None when `metrics` is None — i.e. the route had no
    entry in any of the four live sources for the day.
    """
    if metrics is None:
        return {
            "service_delivered_ratio": None,
            "service_delivered_scheduled": None,
            "service_delivered_delivered": None,
            "otp_origin_pct": None,
            "otp_destination_pct": None,
            "otp_all_pct": None,
            "ewt_seconds": None,
            "ewt_n_observed": None,
            "ewt_coverage_ratio": None,
            "bunching_rate": None,
            "bunching_count": None,
            "bunching_total_headways": None,
        }
    sd = metrics.get("service_delivered") or {}
    otp = metrics.get("otp_split") or {}
    ewt = metrics.get("ewt") or {}
    bun = metrics.get("bunching") or {}
    return {
        "service_delivered_ratio": sd.get("ratio"),
        "service_delivered_scheduled": sd.get("scheduled_trips"),
        "service_delivered_delivered": sd.get("delivered_trips"),
        "otp_origin_pct": (otp.get("origin") or {}).get("on_time_pct"),
        "otp_destination_pct": (otp.get("destination") or {}).get("on_time_pct"),
        "otp_all_pct": (otp.get("all_timepoints") or {}).get("on_time_pct"),
        "ewt_seconds": ewt.get("ewt_seconds"),
        "ewt_n_observed": ewt.get("n_observed_headways"),
        # Observed-to-scheduled headway coverage for the EWT pool. Below ~0.5
        # the trip_update derivation is missing arrivals badly enough that AWT
        # is biased low — the frontend renders a "data thin" badge so the EWT
        # clamp at 0 doesn't masquerade as a healthy metric.
        "ewt_coverage_ratio": ewt.get("coverage_ratio"),
        "bunching_rate": bun.get("bunching_rate"),
        "bunching_count": bun.get("bunching_count"),
        "bunching_total_headways": bun.get("total_headways"),
    }


# ---------------------------------------------------------------------------
# Period-over-period deltas (NOTES-38): every scorecard metric carries a
# 7-day-vs-prior-7-day delta so RouteList and RouteDetail can render
# direction-of-travel arrows server-side.
#
# Sign convention (deliberate): `delta = current_window_mean - prior_window_mean`
# without flipping for lower-is-better metrics. The frontend already knows
# which direction is "good" per metric (OTP up = good, EWT up = bad), so
# flipping on the server would mean every consumer has to *un*-flip to
# recover the raw mean diff. Keeping the raw signed delta keeps the wire
# value interpretable independently of any "is this good?" lookup.
#
# Thin-data rules (suppressed via `valid: false`):
#   1. Generic: either window has fewer than DELTA_MIN_VALID_DAYS valid days.
#      A delta computed from one or two daily samples is more about which
#      days happened to land in which window than any real change in
#      service quality, and an up/down arrow on it would mislead.
#   2. EWT-specific coverage floor: the sum of observed headways across
#      the valid days in the window must reach EWT_MIN_OBS_HEADWAYS.
#      EWT itself is only meaningful where a non-trivial pool of observed
#      headways exists; without it the AWT underlying each daily value is
#      statistically thin even when the daily count passes the generic rule.
#
# Data source: `route_metrics_daily_overlay` for OTP / SD / EWT / bunching
# (one SQL pass for the 14-day window). `excess_trip_time_pct` is computed
# live from `runs` per-route per-day (not in the overlay); the 14-day set
# is cached for the same TTL as the deltas block itself.
# ---------------------------------------------------------------------------

DELTA_WINDOW_DAYS = 7
DELTA_MIN_VALID_DAYS = 3
EWT_MIN_OBS_HEADWAYS = 20  # minimum pooled observed headways per window

_DELTAS_TTL_SEC = 60.0
# Keyed `(db_identity, end_date_iso)` (NOTES-139 review finding 1) so
# `?agency=sfmta` and the default WMATA request never share an entry, and
# a newly derived date gets a fresh entry.
_deltas_cache: dict[tuple[str, str], tuple[float, dict[str, dict]]] = {}
_deltas_lock = Lock()


def _mean(values: list[float]) -> float:
    """Mean of a non-empty list of floats."""
    return sum(values) / len(values)


def _build_metric_delta(
    current_values: list[float | None],
    prior_values: list[float | None],
) -> dict:
    """Compute one delta dict from a current-window list and a prior-window list.

    Both inputs may contain None for days with no observation; nulls are
    skipped when computing each window's mean. The shape is:

        {"value": float | None, "valid": bool, "current_n": int, "prior_n": int}

    `valid` is `False` whenever either window has fewer than
    `DELTA_MIN_VALID_DAYS` non-null entries — the delta would be too noisy
    to render an arrow. EWT-specific coverage gating happens in
    `_compute_ewt_delta`, not here.
    """
    current_valid = [v for v in current_values if v is not None]
    prior_valid = [v for v in prior_values if v is not None]
    current_n = len(current_valid)
    prior_n = len(prior_valid)
    if current_n < DELTA_MIN_VALID_DAYS or prior_n < DELTA_MIN_VALID_DAYS:
        return {
            "value": None,
            "valid": False,
            "current_n": current_n,
            "prior_n": prior_n,
        }
    return {
        "value": _mean(current_valid) - _mean(prior_valid),
        "valid": True,
        "current_n": current_n,
        "prior_n": prior_n,
    }


def _compute_ewt_delta(
    current_values: list[float | None],
    prior_values: list[float | None],
    current_obs_headways: list[int],
    prior_obs_headways: list[int],
) -> dict:
    """EWT delta with an additional observed-headway coverage floor.

    Layered on top of `_build_metric_delta`: even with three valid daily
    EWT values, if the pooled observed-headway count is below
    `EWT_MIN_OBS_HEADWAYS` in either window, the metric isn't operationally
    meaningful and the delta gets `valid=False`. Sums headways only across
    days that contributed an EWT value (so a day with zero observed headways
    doesn't quietly double its weight).
    """
    base = _build_metric_delta(current_values, prior_values)
    if not base["valid"]:
        return base
    current_obs = sum(
        h
        for value, h in zip(current_values, current_obs_headways, strict=False)
        if value is not None
    )
    prior_obs = sum(
        h for value, h in zip(prior_values, prior_obs_headways, strict=False) if value is not None
    )
    if current_obs < EWT_MIN_OBS_HEADWAYS or prior_obs < EWT_MIN_OBS_HEADWAYS:
        return {
            "value": None,
            "valid": False,
            "current_n": base["current_n"],
            "prior_n": base["prior_n"],
        }
    return base


def _overlay_per_route_per_day(
    db: Session, all_dates: list[date_type]
) -> tuple[
    dict[str, dict[str, float | None]],  # otp_all_pct
    dict[str, dict[str, float | None]],  # service_delivered ratio
    dict[str, dict[str, float | None]],  # ewt_seconds
    dict[str, dict[str, int]],  # ewt n_observed_headways
    dict[str, dict[str, float | None]],  # bunching_rate
]:
    """Per-route per-day metric values derived from `route_metrics_daily_overlay`.

    One SQL pass for the full 14-day window. Derives final metric values
    from each row's sufficient statistics using the same helpers used by the
    scorecard window aggregator, so results are consistent with what the
    scorecard shows.

    Returns five dicts (OTP pct, SD ratio, EWT seconds, EWT observed
    headways, bunching rate) each keyed `{route_id: {iso_date: value}}`.
    Only rows that exist in the overlay are included — dates not yet
    materialized by the daily pipeline are simply absent. `n_observed_headways`
    is the count of observed headway pairs, used downstream for the
    EWT-specific coverage floor on deltas.
    """
    if not all_dates:
        return {}, {}, {}, {}, {}
    date_strs = [d.isoformat() for d in all_dates]
    rows = (
        db.query(RouteMetricsDailyOverlay)
        .filter(RouteMetricsDailyOverlay.service_date.in_(date_strs))
        .all()
    )
    otp_by_route: dict[str, dict[str, float | None]] = defaultdict(dict)
    sd_by_route: dict[str, dict[str, float | None]] = defaultdict(dict)
    ewt_by_route: dict[str, dict[str, float | None]] = defaultdict(dict)
    ewt_obs_by_route: dict[str, dict[str, int]] = defaultdict(dict)
    bun_by_route: dict[str, dict[str, float | None]] = defaultdict(dict)

    for row in rows:
        ds = row.service_date
        rid = row.route_id

        # Skip partial-quality rows in delta computations — metrics derived
        # from a partial collection day are misleading as delta inputs.
        # The row still exists in the DB for UI display purposes (badge).
        if row.data_quality == "partial":
            # Populate with None so the delta window treats this day as
            # missing rather than zero.
            otp_by_route[rid][ds] = None
            sd_by_route[rid][ds] = None
            ewt_by_route[rid][ds] = None
            ewt_obs_by_route[rid][ds] = 0
            bun_by_route[rid][ds] = None
            continue

        # OTP: pooled all-timepoints on_time percentage
        all_n = row.otp_all_early + row.otp_all_on_time + row.otp_all_late
        otp_by_route[rid][ds] = round(row.otp_all_on_time * 100 / all_n, 4) if all_n else None

        # Service-delivered ratio
        sd_by_route[rid][ds] = (
            round(row.delivered_trips / row.scheduled_trips, 4) if row.scheduled_trips else None
        )

        # EWT seconds from sufficient statistics
        ewt_derived = _derive_ewt_metrics(
            row.ewt_obs_sum_h,
            row.ewt_obs_sum_h_sq,
            row.ewt_sched_sum_h,
            row.ewt_sched_sum_h_sq,
            row.ewt_n_observed_headways,
            row.ewt_n_scheduled_headways,
        )
        ewt_by_route[rid][ds] = ewt_derived.get("ewt_seconds")
        ewt_obs_by_route[rid][ds] = int(row.ewt_n_observed_headways)

        # Bunching rate
        bun_by_route[rid][ds] = _derive_bunching_metrics(
            row.bunching_count, row.bunching_total_headways
        ).get("bunching_rate")

    return otp_by_route, sd_by_route, ewt_by_route, ewt_obs_by_route, bun_by_route


def _excess_per_route_per_day(
    db: Session, all_dates: list[date_type], all_route_ids: set[str]
) -> dict[str, dict[str, float | None]]:
    """Per-route per-day excess-trip-time percentages, computed live from `runs`.

    `excess_trip_time_pct` is not materialized in `route_metrics_daily_overlay`
    (it's a trip-level metric computed directly from `runs`, post NOTES-19).
    For the delta window this is one `compute_excess_trip_time` call per
    (route, date) combination — modest cost for a 14-day × N-route window
    since each call is a single narrow SELECT against `runs`. Results are
    rolled into the same deltas cache (60s TTL) so the cost is only paid
    once per anchor date.

    Returns `{route_id: {iso_date: pct_or_None}}`.
    """
    out: dict[str, dict[str, float | None]] = defaultdict(dict)
    for service_date in all_dates:
        ds = service_date.isoformat()
        for route_id in all_route_ids:
            result = compute_excess_trip_time(db, route_id, service_date)
            pct = result.get("pct_over_110")
            out[route_id][ds] = sanitize_float(pct) if result.get("n_trips", 0) > 0 else None
    return out


def _compute_route_deltas_uncached(db: Session, end_date: date_type) -> dict[str, dict]:
    """Period-over-period deltas for every route, all five scorecard metrics.

    Window: the `DELTA_WINDOW_DAYS` days ending on `end_date` (current) and
    the `DELTA_WINDOW_DAYS` days immediately preceding (prior).

    Returns `{route_id: {metric_key: delta_dict}}`. Any route present in
    the overlay for the window will appear; routes not in any source for
    the window are absent (the scorecard caller defaults them to all-suppressed
    deltas via `_empty_deltas()`).
    """
    end_current = end_date
    start_current = end_current - timedelta(days=DELTA_WINDOW_DAYS - 1)
    end_prior = start_current - timedelta(days=1)
    start_prior = end_prior - timedelta(days=DELTA_WINDOW_DAYS - 1)

    current_dates = [start_current + timedelta(days=i) for i in range(DELTA_WINDOW_DAYS)]
    prior_dates = [start_prior + timedelta(days=i) for i in range(DELTA_WINDOW_DAYS)]
    all_dates = prior_dates + current_dates

    # One SQL pass for OTP / SD / EWT / bunching from the overlay.
    otp_by_route, sd_by_route, ewt_by_route, ewt_obs_by_route, bun_by_route = (
        _overlay_per_route_per_day(db, all_dates)
    )

    # Union of all route_ids that appear in any overlay row for the window.
    route_ids = set(otp_by_route) | set(sd_by_route) | set(ewt_by_route) | set(bun_by_route)

    # Excess trip time: live compute per (route, date). Only run for routes
    # that appear in the overlay so we don't iterate the full route catalog.
    excess_by_route = _excess_per_route_per_day(db, all_dates, route_ids)

    out: dict[str, dict] = {}
    for route_id in route_ids:
        current_iso = [d.isoformat() for d in current_dates]
        prior_iso = [d.isoformat() for d in prior_dates]

        otp_map = otp_by_route.get(route_id, {})
        sd_map = sd_by_route.get(route_id, {})
        ewt_map = ewt_by_route.get(route_id, {})
        ewt_obs_map = ewt_obs_by_route.get(route_id, {})
        bun_map = bun_by_route.get(route_id, {})
        excess_map = excess_by_route.get(route_id, {})

        # SD ratio is stored 0..1 — the wire delta is also 0..1; the
        # frontend already multiplies by 100 wherever it renders SD as a
        # percentage. OTP pct and excess_trip_time_pct are in 0..100 units.
        # Bunching rate is 0..1. Mixing scales is fine because each consumer
        # knows each metric's units.
        out[route_id] = {
            "otp": _build_metric_delta(
                [otp_map.get(d) for d in current_iso],
                [otp_map.get(d) for d in prior_iso],
            ),
            "service_delivered": _build_metric_delta(
                [sd_map.get(d) for d in current_iso],
                [sd_map.get(d) for d in prior_iso],
            ),
            "ewt": _compute_ewt_delta(
                [ewt_map.get(d) for d in current_iso],
                [ewt_map.get(d) for d in prior_iso],
                [ewt_obs_map.get(d, 0) for d in current_iso],
                [ewt_obs_map.get(d, 0) for d in prior_iso],
            ),
            "bunching": _build_metric_delta(
                [bun_map.get(d) for d in current_iso],
                [bun_map.get(d) for d in prior_iso],
            ),
            "excess_trip_time_pct": _build_metric_delta(
                [excess_map.get(d) for d in current_iso],
                [excess_map.get(d) for d in prior_iso],
            ),
        }
    return out


def get_route_deltas_all(db: Session) -> dict[str, dict]:
    """Cached wrapper for the all-routes deltas computation.

    The windows end on the latest service date with stop_events, the same
    anchor as the scorecard these deltas sit beside. Refreshes are on
    demand, so anchoring on today would empty the current window (and
    suppress every delta) whenever the data is a few days behind. Falls
    back to today's Eastern date when no stop_events exist.

    Cache key is `(db_identity, end date)` so a newly derived date gets a
    fresh entry and `?agency=sfmta` never shares one with the default
    WMATA request (NOTES-139 review finding 1). TTL `_DELTAS_TTL_SEC` (60s) absorbs repeated scorecard
    polls within the same minute. Thread-safe via `_deltas_lock`.
    """
    from src.timezones import eastern_today

    end_date = _latest_service_date_with_stop_events(db) or eastern_today()
    cache_key = (_db_identity(db), end_date.isoformat())
    with _deltas_lock:
        cached = _deltas_cache.get(cache_key)
        if cached is not None:
            ts, value = cached
            if (time.monotonic() - ts) < _DELTAS_TTL_SEC:
                return value

    result = _compute_route_deltas_uncached(db, end_date)

    with _deltas_lock:
        _deltas_cache[cache_key] = (time.monotonic(), result)
    return result


def compute_route_deltas(db: Session, route_id: str) -> dict:
    """Period-over-period deltas for one route across all five scorecard metrics.

    Returns a dict shaped like::

        {
            "otp": {"value": 0.024, "valid": true, "current_n": 5, "prior_n": 6},
            "service_delivered": {...},
            "ewt": {...},
            "bunching": {...},
            "excess_trip_time_pct": {...},
        }

    Each per-metric block is `current_window_mean - prior_window_mean`
    where each window is `DELTA_WINDOW_DAYS` days and the current one ends
    on the latest derived service date. The sign is *not*
    flipped for lower-is-better metrics (EWT, bunching, excess_trip_time_pct);
    the consumer interprets direction-of-good per metric.

    `valid=False` means the delta should not be rendered as an arrow; both
    `current_n` and `prior_n` are still populated for tooltips/debugging.
    Suppression rules:
      * Either window has fewer than `DELTA_MIN_VALID_DAYS` (3) non-null
        daily samples.
      * EWT additionally suppresses when the pooled observed headways fall
        below `EWT_MIN_OBS_HEADWAYS` in either window.

    A route absent from the overlay for the window returns the same shape
    with all metrics suppressed (`valid=False`, `value=None`).
    """
    all_deltas = get_route_deltas_all(db)
    if route_id in all_deltas:
        return all_deltas[route_id]
    suppressed = {
        "value": None,
        "valid": False,
        "current_n": 0,
        "prior_n": 0,
    }
    return {
        "otp": dict(suppressed),
        "service_delivered": dict(suppressed),
        "ewt": dict(suppressed),
        "bunching": dict(suppressed),
        "excess_trip_time_pct": dict(suppressed),
    }


def _empty_deltas() -> dict:
    """All-suppressed delta block for routes with no overlay data in the window.

    Used as a default in the scorecard payload so every route row carries
    a `deltas` key even when no data was available for the 14-day window.
    """
    suppressed = {"value": None, "valid": False, "current_n": 0, "prior_n": 0}
    return {
        "otp": dict(suppressed),
        "service_delivered": dict(suppressed),
        "ewt": dict(suppressed),
        "bunching": dict(suppressed),
        "excess_trip_time_pct": dict(suppressed),
    }


def get_all_routes_scorecard(
    db: Session, days: int = _SCORECARD_WINDOW_DAYS, agency: str = "wmata"
) -> dict:
    """
    Get performance scorecard for all routes, pooled over a rolling window.

    Each metric is pooled across `[end_date - days + 1, end_date]` where
    `end_date` is the latest service_date with stop_events. Pooling uses
    sufficient statistics so the windowed values are mathematically identical
    to recomputing each metric over every raw observation in the window:
      - OTP: sum early/on_time/late counts, recompute pcts.
      - Service-delivered: sum scheduled and delivered, recompute ratio.
      - EWT: sum Σh and Σh² for observed and scheduled pools, recompute
        AWT/SWT/EWT (the formula `mean(h²)/(2·mean(h))` is exact under sums).
      - Bunching: sum bunched_count and total_headways, recompute rate.

    Why a window: prior behavior anchored on a single service_date, so any
    route that didn't run that day (Sunday-only short turns, school routes,
    layover-only routes) showed empty cells even when its weekday data was
    healthy. Every row now reflects the same calendar window — comparable
    across routes.

    Args:
        db: Database session
        days: Window length in days (default 7). The window ends on the
            latest service_date with stop_events.
        agency: Agency name (NOTES-143). Gates `is_frequent` and
            `targets` — see `src/frequent_routes.py` and
            `src/route_targets.py` for why a non-wmata agency gets an
            empty designation / system-default-only targets rather
            than WMATA's per-route config applied to the wrong routes.

    Returns:
        Dict with `window` (with `start`, `end`, `days`) and `routes` (list
        of route summaries sorted by `otp_all_pct` descending; routes
        without OTP data last). Returns an empty `routes` list when no
        derived stop_events exist yet.
    """
    if days < 1:
        days = 1

    # Get all routes (current version only)
    routes = db.query(Route).filter(Route.is_current).all()

    end_date = _latest_service_date_with_stop_events(db)
    if end_date is None:
        # No derived stop_events yet — every row gets all-None overlay; the
        # window block reports the requested length but null endpoints so
        # the frontend can still render the heading without a date range.
        live: dict[str, dict] = {}
        window_start_iso = None
        window_end_iso = None
    else:
        live = get_live_metrics_for_window(db, end_date, days, agency=agency)
        window_end_iso = end_date.isoformat()
        window_start_iso = (end_date - timedelta(days=days - 1)).isoformat()

    # Frequency class per route (GTFS-derived, ~2ms — no caching needed).
    freq_classes = compute_route_frequency_classes(db)

    # WMATA-designated frequent-service routes (NOTES-56). One mtime-cached
    # read of the YAML; the set membership check below is constant-time.
    # Empty for any non-wmata `agency` (NOTES-143).
    frequent_route_ids = load_frequent_route_ids(agency)

    # Period-over-period deltas (NOTES-38) for every metric. Cached separately
    # (60s TTL keyed by latest derived date) so cold-cache cost only hits once per
    # anchor date; subsequent scorecard builds within the TTL pull straight
    # from the cache.
    deltas = get_route_deltas_all(db)

    scorecard: list[dict] = []
    for route in routes:
        live_fields = _live_metric_fields(live.get(route.route_id))
        scorecard.append(
            {
                "route_id": route.route_id,
                "route_name": route.route_short_name,
                "route_long_name": route.route_long_name,
                "frequency_class": freq_classes.get(route.route_id),
                # NOTES-56: route-level WMATA designation (config/
                # frequent_routes.yaml). Drives headline-KPI choice on the
                # frontend — EWT becomes the headline for `True`, OTP for
                # `False`. Distinct from `frequency_class` (data-derived,
                # rough bin) and `src/ewt.py:FREQUENT_HEADWAY_MAX_SEC`
                # (per-cell-hour gate inside EWT computation).
                "is_frequent": route.route_id in frequent_route_ids,
                "grade": compute_route_grade(
                    live_fields["otp_all_pct"],
                    live_fields["service_delivered_ratio"],
                    live_fields["ewt_seconds"],
                ),
                # Per-route targets (NOTES-47). Keyed by canonical metric
                # name; values are in the same units as the corresponding
                # live fields (OTP %, service_delivered fraction, EWT
                # seconds, bunching fraction). `None` when no target is
                # configured in `config/route_targets.yaml`.
                "targets": get_targets_for_route(route.route_id, agency),
                # Period-over-period deltas (NOTES-38). Shape per metric:
                # {value, valid, current_n, prior_n}. `valid=False` means
                # thin data — don't render an arrow. Sign is raw
                # (current_mean - prior_mean), not flipped for lower-is-better.
                "deltas": deltas.get(route.route_id) or _empty_deltas(),
                **live_fields,
            }
        )

    # Sort by live OTP descending (best first); routes without an OTP
    # number sink to the bottom so the table reads top-down by signal.
    scorecard.sort(key=lambda x: (x.get("otp_all_pct") is None, -(x.get("otp_all_pct") or 0)))

    return {
        "window": {
            "start": window_start_iso,
            "end": window_end_iso,
            "days": days,
        },
        "routes": scorecard,
    }


def _excess_trip_time_fields(db: Session, route_id: str, days: int = 7) -> dict:
    """Most-recent non-zero excess-trip-time values for one route.

    Walks back day-by-day through the last `days`-day window, calling
    `compute_excess_trip_time` (NOTES-19 migration: now sourced live from
    `runs`, not from materialized `route_metrics_daily.excess_trip_time_pct`).
    Returns the first day with `n_trips > 0` — the "freshest reasonable
    signal" the KPI card and subline display, rather than a smoothed
    average over days that may have been TU-blind. Returns all fields as
    None when no day in the window has any qualifying trips.

    Cost: typically one `compute_excess_trip_time` call (the most recent
    day usually has data); worst case `days` calls. Each call is one
    SELECT against `runs` for the route+date plus a small Python pass.
    """
    from datetime import timedelta

    from src.timezones import eastern_today

    end_date = eastern_today()
    for offset in range(days + 1):
        d = end_date - timedelta(days=offset)
        result = compute_excess_trip_time(db, route_id, d)
        if result["n_trips"] > 0:
            return {
                "excess_trip_time_pct": sanitize_float(result["pct_over_110"]),
                "excess_trip_time_median_actual_sec": result["median_actual_sec"],
                "excess_trip_time_median_scheduled_sec": result["median_scheduled_sec"],
                "excess_trip_time_n_trips": result["n_trips"],
                "excess_trip_time_as_of_date": d.isoformat(),
            }
    return {
        "excess_trip_time_pct": None,
        "excess_trip_time_median_actual_sec": None,
        "excess_trip_time_median_scheduled_sec": None,
        "excess_trip_time_n_trips": None,
        "excess_trip_time_as_of_date": None,
    }


def get_route_detail_metrics(
    db: Session,
    route_id: str,
    days: int = 7,
    day_type_filter: str = ALL_DAY_TYPES,
    period_key: str = ALL_HOURS,
    otp_window: str = "official",
    agency: str = "wmata",
) -> dict:
    """
    Get detailed performance metrics for a specific route.

    Returns the live overlay metrics (OTP origin/destination split,
    service-delivered, EWT, bunching) plus the freshest excess-trip-time
    snapshot, identity fields, and frequency class.

    `day_type_filter` and `period_key` (NOTES-41) re-slice the live
    metrics by day-of-week and time-of-day. Service-delivered and
    excess-trip-time are trip-level so the period filter has no effect on
    them; the day_type filter anchors live metrics on the latest matching
    service_date. With the default `day_type_filter=all`, the live metrics
    anchor via `_resolve_route_anchor_date` (NOTES-117) regardless of
    `period_key`: the system-wide latest date when the route was actually
    scheduled that day (so a real outage renders as an honest 0, not N/A),
    otherwise the route's own latest date — a weekday-only route no longer
    renders N/A just because the system-wide latest derived day happens to
    be a weekend.

    `otp_window` (NOTES-144) is `official` or `rider`; it is forwarded to
    `get_live_metrics_for_route_today`, so it affects `otp_all_pct` /
    `otp_origin_pct` / `otp_destination_pct` (in `live_fields` below) and
    therefore also `grade`, which scores on `otp_all_pct`. It does NOT
    affect `deltas` — the period-over-period delta block is sourced from
    the precomputed `route_metrics_daily_overlay` (always the official
    window; see `compute_route_deltas`), which is out of scope for the
    live, request-time rider window this parameter controls. The response
    always echoes `deltas_otp_window: "official"` alongside the requested
    `otp_window` so the frontend has a machine-readable signal to label or
    hide the OTP delta arrow when `otp_window="rider"` rather than
    silently rendering an official-window delta next to a rider-window
    value.

    Args:
        db: Database session
        route_id: Route identifier (e.g., 'C51')
        days: Window for the excess-trip-time freshest-day lookup
        day_type_filter: One of `all` / `weekday` / `saturday` / `sunday`
        period_key: One of `all` / `am_peak` / `midday` / `pm_peak` /
            `evening` / `late`
        otp_window: One of `official` (default) / `rider`.
        agency: Agency name (NOTES-143). Gates `is_frequent` and
            `targets` — see `get_all_routes_scorecard` and
            `src/frequent_routes.py` / `src/route_targets.py`.

    Returns:
        Dictionary with detailed route metrics; echoes the active filter
        values so the frontend can render the chip without a round-trip
        to its own state. `live_metrics_as_of_date` (NOTES-117) is the
        service_date the live KPI block is actually anchored on, so the
        frontend can label it — `None` only when the route has no
        stop_events at all yet.
    """
    # Get route info (current version only)
    route = db.query(Route).filter(Route.route_id == route_id, Route.is_current).first()
    if not route:
        return {"error": f"Route {route_id} not found"}

    # Live metrics for today (single-route compute on cache miss). Anchored
    # on the route's own latest service_date when day_type_filter=all
    # (NOTES-117) — see `get_live_metrics_for_route_today` for why that
    # differs from the system-wide anchor other endpoints use.
    live_metrics, live_metrics_as_of_date = get_live_metrics_for_route_today(
        db,
        route_id,
        day_type_filter=day_type_filter,
        period_key=period_key,
        otp_window=otp_window,
        agency=agency,
    )
    live_fields = _live_metric_fields(live_metrics)

    # Excess trip time (NOTES-43): freshest non-zero value within the window,
    # computed live per-day from `runs` (NOTES-19 migration). Trip-level
    # metric — period filter doesn't decompose into it (the trip spans
    # hours). The day_type filter is also not threaded through here: the
    # freshest-non-zero lookup over a 7-day window already collapses across
    # day_types in practice.
    excess_fields = _excess_trip_time_fields(db, route_id, days=days)

    # Period-over-period deltas (NOTES-38). Server-computed so RouteList and
    # RouteDetail see the same values. RouteDetail's KPI cards consume these
    # directly; the trend block keeps its own client-side deltas because they
    # pair with the sparkline render (different code path, same 7-day window).
    # Always the official window (NOTES-144) — see docstring above.
    route_deltas = compute_route_deltas(db, route_id)

    # Frequency class — single-route lookup against route_service_profile.
    headways = [
        h
        for (h,) in db.query(RouteServiceProfile.mean_headway_min)
        .filter(
            RouteServiceProfile.route_id == route_id,
            RouteServiceProfile.day_type == "weekday",
            RouteServiceProfile.mean_headway_min.isnot(None),
        )
        .all()
    ]
    frequency_class = classify_route_frequency(headways, route_id)

    return {
        "route_id": route.route_id,
        "route_name": route.route_short_name,
        "route_long_name": route.route_long_name,
        "time_period_days": days,
        "day_type_filter": day_type_filter,
        "period_key": period_key,
        "otp_window": otp_window,
        # NOTES-144: `deltas` (below) is always computed from the official
        # window regardless of `otp_window` — see docstring above. This
        # constant marker lets the frontend detect the mismatch when
        # otp_window="rider" without hardcoding the "official" literal
        # itself.
        "deltas_otp_window": "official",
        # NOTES-117: the service_date the live KPIs below are anchored on
        # (the route's own latest, not necessarily the system-wide latest).
        # `None` only when the route has no stop_events at all yet.
        "live_metrics_as_of_date": (
            live_metrics_as_of_date.isoformat() if live_metrics_as_of_date else None
        ),
        "frequency_class": frequency_class,
        # NOTES-56: WMATA-designated frequent-service routes get EWT as
        # the headline KPI on the frontend; standard routes keep OTP.
        # Same source-of-truth as the all-routes scorecard.
        "is_frequent": route_id in load_frequent_route_ids(agency),
        "grade": compute_route_grade(
            live_fields["otp_all_pct"],
            live_fields["service_delivered_ratio"],
            live_fields["ewt_seconds"],
        ),
        # Per-route targets (NOTES-47). See `get_all_routes_scorecard`
        # for the shape — keyed by canonical metric name in canonical
        # units. The frontend renders them next to each KPI card.
        "targets": get_targets_for_route(route_id, agency),
        # Period-over-period deltas (NOTES-38). Shape per metric:
        # {value, valid, current_n, prior_n}. `valid=False` means
        # thin data — don't render an arrow. Sign is raw
        # (current_mean - prior_mean), not flipped for lower-is-better.
        "deltas": route_deltas,
        **live_fields,
        **excess_fields,
    }


def _compute_otp_per_day_with_filters(
    db: Session,
    route_id: str,
    start_date: date_type,
    end_date: date_type,
    period_key: str,
    early_sec: int = OTP_EARLY_SEC,
    late_sec: int = OTP_LATE_SEC,
    tz_name: str = "America/New_York",
) -> dict[str, float | None]:
    """Per-service-date OTP for one route, computed live from stop_events.

    Mirrors `compute_otp_split`'s `all_timepoints` semantics: source =
    proximity (position-derived, every observed stop), bucketed by
    local hour (`tz_name`) of `observed_arrival_ts` and filtered by `period_key`.
    Returns `{date_str: percentage_or_None}` for every date in the window
    — `None` when no qualifying stops exist on that date.

    Hour filter is applied in Python to keep test parity with SQLite
    (which can't `EXTRACT(HOUR FROM ... AT TIME ZONE ...)`).
    `is_hour_in_period(_, ALL_HOURS)` returns True for every hour, so
    passing `ALL_HOURS` produces the unfiltered daily aggregate.

    `early_sec` / `late_sec` (NOTES-144) are the on-time window bounds — a
    deviation is on-time when `early_sec <= dev <= late_sec`. Default to
    the official WMATA window; callers that support the rider-experience
    window (see `src/otp_constants.py:otp_window_bounds`) pass the
    resolved bounds explicitly. Out-of-scope callers (e.g. the
    contributors envelope's `_route_otp_window_mean`) leave these at
    their default and are unaffected.
    """
    start_iso = start_date.isoformat()
    end_iso = end_date.isoformat()
    rows = (
        db.query(
            StopEvent.service_date,
            StopEvent.deviation_sec,
            StopEvent.observed_arrival_ts,
        )
        .filter(
            StopEvent.route_id == route_id,
            StopEvent.service_date >= start_iso,
            StopEvent.service_date <= end_iso,
            StopEvent.source == "proximity",
            StopEvent.deviation_sec.isnot(None),
        )
        .all()
    )

    # Local hour-of-day, same naive-UTC → local convention used elsewhere
    # (DST-aware via zoneinfo). Hoisted once outside the loop rather than
    # reconstructed (and re-imported) per row.
    tz = ZoneInfo(tz_name)
    counts: dict[str, list[int]] = defaultdict(lambda: [0, 0])  # [on_time, total]
    for service_date, dev, ts in rows:
        if ts is None:
            continue
        h = _hour_in_zone(ts, tz)
        if not is_hour_in_period(h, period_key):
            continue
        counts[service_date][1] += 1
        if early_sec <= dev <= late_sec:
            counts[service_date][0] += 1

    out: dict[str, float | None] = {}
    current = start_date
    while current <= end_date:
        d_iso = current.isoformat()
        on_time, total = counts.get(d_iso, [0, 0])
        out[d_iso] = (on_time / total * 100.0) if total > 0 else None
        current = current + timedelta(days=1)
    return out


def get_route_trend_data(
    db: Session,
    route_id: str,
    metric: str = "otp",
    days: int = 30,
    day_type_filter: str = ALL_DAY_TYPES,
    period_key: str = ALL_HOURS,
    otp_window: str = "official",
    agency: str = "wmata",
) -> dict:
    """
    Get time-series trend data for a specific route metric.

    Retention (issue #265): dates whose stop-level rows were pruned
    (`pruned_dates`: aggregates kept, no `runs`) are not computed live. They fall back to the
    route's `route_metrics_daily_overlay` row where one can answer the
    question -- `otp` (official window, all hours) and `service_delivered`
    -- marked `"source": "daily_aggregate"`; otherwise the value is null
    with `"detail_retained": false` (`excess_trip_time`, a period filter,
    or the rider window). The response carries a top-level `retention`
    block (`retention_note`).

    Computes daily values for OTP, headway, speed, or service-delivered over the
    specified time period. Used for trend charts on the route detail page.

    `service_delivered` reads the trip counts stored in
    `route_metrics_daily_overlay`, which were computed against the schedule in
    force on each date (issue #314). A date with runs but no stored row is
    computed live against that date's schedule.

    `day_type_filter` (NOTES-41) drops dates whose day-of-week doesn't match
    (weekday / saturday / sunday); the row's value is set to `None` so the
    sparkline draws gaps cleanly rather than collapsing the time axis.
    `period_key` is meaningful only for the `otp` metric — OTP is computed
    per-day from `stop_events` with the hour filter applied. For non-otp
    metrics, `period_key` is ignored: excess_trip_time and service_delivered
    are trip-level (the trip spans hours), and headway / speed legacy fields
    aren't grouped by hour. Document mismatch the frontend chip with a
    "filter applies to OTP only" note when both are set on a non-otp metric.

    Args:
        db: Database session
        route_id: Route identifier (e.g., 'C51')
        metric: Metric to analyze ('otp', 'early', 'late', 'headway',
            'headway_std_dev', 'speed', 'service_delivered',
            'excess_trip_time')
        days: Number of days to analyze (default: 30)
        day_type_filter: One of `all` / `weekday` / `saturday` / `sunday`
        period_key: One of `all` / `am_peak` / `midday` / `pm_peak` /
            `evening` / `late`. Only `otp` recomputes by hour; other
            metrics ignore it.
        otp_window: One of `official` / `rider` (NOTES-144). Resolved via
            `src.otp_constants.otp_window_bounds` into the on-time
            deviation bounds passed to `_compute_otp_per_day_with_filters`.
            Only `otp` uses it; other metrics ignore it (still echoed on
            the response for a consistent shape).

    Returns:
        Time-series data for the specified metric
    """
    from datetime import timedelta

    from src.timezones import eastern_today

    # Resolved up front (NOTES-144 review) — matches
    # `compute_route_stop_diagnostics`'s pattern — even though only the
    # `otp` branch below consumes it; raises the same `ValueError` for an
    # invalid name regardless of which metric branch would otherwise run.
    early_sec, late_sec = otp_window_bounds(otp_window)

    # Calculate date range in Eastern (the WMATA service date)
    end_date = eastern_today()
    start_date = end_date - timedelta(days=days)
    pruned = {d for d in pruned_dates(db, agency) if start_date <= d <= end_date}
    retention = retention_note(db, agency, start_date)
    overlay_by_date: dict[str, RouteMetricsDailyOverlay] = {}
    if pruned or metric == "service_delivered":
        overlay_by_date = {
            row.service_date: row
            for row in db.query(RouteMetricsDailyOverlay).filter(
                RouteMetricsDailyOverlay.route_id == route_id,
                RouteMetricsDailyOverlay.service_date >= start_date.isoformat(),
                RouteMetricsDailyOverlay.service_date <= end_date.isoformat(),
            )
        }

    def _pruned(d: date_type) -> bool:
        """True when ``d``'s stop-level rows were pruned (aggregates kept)."""
        return d in pruned

    def _aggregate_value(d: date_type, metric_name: str) -> float | None:
        """Overlay-backed value for a pruned date, or None when no aggregate answers it."""
        row = overlay_by_date.get(d.isoformat())
        if row is None:
            return None
        if metric_name == "otp":
            if period_key != ALL_HOURS or otp_window != "official":
                return None
            n = row.otp_all_early + row.otp_all_on_time + row.otp_all_late
            return row.otp_all_on_time / n * 100.0 if n else None
        if metric_name == "service_delivered":
            if not row.scheduled_trips or not row.delivered_trips:
                return None  # same no-observation rule as the live path
            return row.delivered_trips / row.scheduled_trips
        return None

    def _pruned_row(d: date_type, key: str, metric_name: str, **extra) -> dict:
        """Trend row for a date beyond retention (aggregate fallback or explicit null)."""
        value = _aggregate_value(d, metric_name) if _matches_day_type(d) else None
        return {
            "date": d.isoformat(),
            key: value,
            **extra,
            "detail_retained": False,
            "source": "daily_aggregate" if value is not None else None,
        }

    def _matches_day_type(d: date_type) -> bool:
        """True iff `d` matches the active day_type filter (or filter is `all`)."""
        if day_type_filter == ALL_DAY_TYPES:
            return True
        return _day_type_for(d) == day_type_filter

    # service_delivered: stored trip counts per day (see docstring). Emit one
    # row per service date in the window; days with no observations carry
    # `service_delivered_ratio: null` so the frontend can distinguish "no
    # data" from "ran zero trips" and skip the point in both the sparkline
    # and the 7-vs-prior-7-day delta. The discriminator is `Run` existence
    # — if no runs exist for the route on that date, we have no
    # observations regardless of what the schedule says. If runs exist but
    # `delivered_trips == 0`, that's a real 0% (every trip was too thin to
    # count as delivered).
    if metric == "service_delivered":
        dates_with_runs = {
            iso
            for (iso,) in db.query(Run.service_date)
            .filter(
                Run.route_id == route_id,
                Run.service_date >= start_date.isoformat(),
                Run.service_date <= end_date.isoformat(),
            )
            .distinct()
        }
        trend_data = []
        current = start_date
        while current <= end_date:
            if _pruned(current):
                row = overlay_by_date.get(current.isoformat())
                trend_data.append(
                    _pruned_row(
                        current,
                        "service_delivered_ratio",
                        "service_delivered",
                        scheduled_trips=row.scheduled_trips if row else 0,
                        delivered_trips=row.delivered_trips if row else 0,
                    )
                )
                current = current + timedelta(days=1)
                continue
            # Day-type filter: skip dates that don't match (emit null so the
            # sparkline draws a gap rather than a phantom 0%).
            if not _matches_day_type(current):
                trend_data.append(
                    {
                        "date": current.isoformat(),
                        "service_delivered_ratio": None,
                        "scheduled_trips": 0,
                        "delivered_trips": 0,
                    }
                )
                current = current + timedelta(days=1)
                continue
            row = overlay_by_date.get(current.isoformat())
            has_runs = current.isoformat() in dates_with_runs
            if row is not None:
                scheduled, delivered = row.scheduled_trips, row.delivered_trips
            elif has_runs:
                sd = compute_service_delivered(
                    db,
                    route_id,
                    current,
                    _gtfs_snapshot_for_live_date(db, current, agency),
                )
                scheduled, delivered = sd["scheduled_trips"], sd["delivered_trips"]
            else:
                scheduled = delivered = 0
            # Null when the route wasn't scheduled, or nothing was observed at
            # all: a phantom 0% would dominate the chart.
            ratio = round(delivered / scheduled, 4) if scheduled and has_runs else None
            trend_data.append(
                {
                    "date": current.isoformat(),
                    "service_delivered_ratio": ratio,
                    "scheduled_trips": scheduled,
                    "delivered_trips": delivered,
                }
            )
            current = current + timedelta(days=1)
        return {
            "route_id": route_id,
            "metric": metric,
            "days": days,
            "day_type_filter": day_type_filter,
            "period_key": period_key,
            "otp_window": otp_window,
            "trend_data": trend_data,
            "retention": retention,
        }

    # excess_trip_time series — computed live per-day from `runs`
    # (NOTES-19 migration). Trip-level metric so `period_key` doesn't
    # decompose into it. Days with no qualifying trips emit `null` so the
    # frontend can distinguish "no observations" from a real zero — same
    # null-gap convention OTP and service_delivered use.
    if metric == "excess_trip_time":
        trend_data = []
        current = start_date
        while current <= end_date:
            d_iso = current.isoformat()
            value: float | None
            if _pruned(current):
                trend_data.append(_pruned_row(current, "excess_trip_time_pct", "excess_trip_time"))
                current = current + timedelta(days=1)
                continue
            if not _matches_day_type(current):
                value = None
            else:
                result = compute_excess_trip_time(db, route_id, current)
                value = sanitize_float(result["pct_over_110"]) if result["n_trips"] > 0 else None
            trend_data.append({"date": d_iso, "excess_trip_time_pct": value})
            current = current + timedelta(days=1)
        return {
            "route_id": route_id,
            "metric": metric,
            "days": days,
            "day_type_filter": day_type_filter,
            "period_key": period_key,
            "otp_window": otp_window,
            "trend_data": trend_data,
            "retention": retention,
        }

    # OTP series — proximity stop_events are the canonical source
    # (NOTES-19 migration). The same helper handles both the no-filter and
    # period-filtered cases — `is_hour_in_period(_, ALL_HOURS)` returns True
    # for every hour, so ALL_HOURS produces the unfiltered daily aggregate
    # the legacy `route_metrics_daily.otp_percentage` field used to carry.
    # OTP is the only remaining trend metric; the legacy `early/late/
    # headway/headway_std_dev/speed` metrics were dropped in NOTES-19
    # alongside the source table. `otp_window` (NOTES-144) was resolved to
    # explicit bounds above so the rider-experience window doesn't touch
    # the default official comparison other callers of the helper rely on.
    otp_by_date = _compute_otp_per_day_with_filters(
        db,
        route_id,
        start_date,
        end_date,
        period_key,
        early_sec=early_sec,
        late_sec=late_sec,
        tz_name=_agency_timezone(agency),
    )
    trend_data = []
    current = start_date
    while current <= end_date:
        d_iso = current.isoformat()
        value: float | None
        if _pruned(current):
            trend_data.append(_pruned_row(current, "otp_percentage", "otp"))
            current = current + timedelta(days=1)
            continue
        if not _matches_day_type(current):
            value = None
        else:
            value = otp_by_date.get(d_iso)
        trend_data.append({"date": d_iso, "otp_percentage": value})
        current = current + timedelta(days=1)
    return {
        "route_id": route_id,
        "metric": metric,
        "days": days,
        "day_type_filter": day_type_filter,
        "period_key": period_key,
        "otp_window": otp_window,
        "trend_data": trend_data,
        "retention": retention,
    }


# ---------------------------------------------------------------------------
# System trend (system trend rollup; see docs/DEPLOYMENT.md): rollup across all
# routes for the home-page strip.
#
# The trend payload covers a 60-day span (current `days` + the immediately
# prior `days` window) so a 30-vs-prior-30 delta can be computed entirely
# server-side. Returning `prior_window_value` as a single per-metric scalar
# keeps the wire shape parallel to the per-route trend (one row per service
# date in the visible window, plus a small companion field) and avoids
# double-counting concerns on the frontend.
#
# Hybrid serve path: history (every date strictly before today's Eastern
# service date) is served from the materialized `system_metrics_daily`
# table populated by `pipelines/upsert_system_metrics_daily.py` (run once
# per service date by the daily batch). Today is computed live via
# `compute_system_metrics_for_date` because the batch runs once per day
# and won't have written today's row yet — keeps the strip current
# without paying the 60-day cold-cache cost the original fully-live path
# incurred. The `_SYSTEM_TREND_TTL_SEC` cache now mostly absorbs today's
# single-day compute on rapid refreshes; the historical read is
# sub-50ms either way.
# ---------------------------------------------------------------------------

_SYSTEM_TREND_TTL_SEC = 60.0
# Keyed `(db_identity, metric, days, today_iso)` (NOTES-139 review finding
# 1) so `?agency=sfmta` and the default WMATA request never share an entry.
_system_trend_cache: dict[tuple[str, str, int, str], tuple[float, dict]] = {}
_system_trend_lock = Lock()


def _system_otp_series(db: Session, dates: list[date_type]) -> dict[str, float | None]:
    """System-level OTP per service_date, derived directly from `stop_events`.

    Pools every proximity stop_event with a non-null `deviation_sec` across
    all routes for each date and returns `on_time_count / total_count * 100`,
    where on-time is `OTP_EARLY_SEC <= deviation_sec <= OTP_LATE_SEC` (the
    WMATA -2/+7 window). Pooling is mathematically equivalent to weighting
    each route's OTP by its observation count — the rider-weighted aggregate.

    Source filter is `proximity` to match `compute_otp_split`'s
    `all_timepoints` block (position-derived, every observed stop).

    Days with zero qualifying stop_events return `None` so the frontend
    plots a gap.
    """
    if not dates:
        return {}
    start_iso = min(dates).isoformat()
    end_iso = max(dates).isoformat()
    on_time_expr = case(
        (
            (StopEvent.deviation_sec >= OTP_EARLY_SEC) & (StopEvent.deviation_sec <= OTP_LATE_SEC),
            1,
        ),
        else_=0,
    )
    rows = (
        db.query(
            StopEvent.service_date,
            func.sum(on_time_expr).label("on_time"),
            func.count(StopEvent.id).label("total"),
        )
        .filter(
            StopEvent.service_date >= start_iso,
            StopEvent.service_date <= end_iso,
            StopEvent.source == "proximity",
            StopEvent.deviation_sec.isnot(None),
        )
        .group_by(StopEvent.service_date)
        .all()
    )
    by_date: dict[str, float | None] = {}
    for date_str, on_time, total in rows:
        if total and total > 0:
            by_date[date_str] = (float(on_time) / float(total)) * 100.0
        else:
            by_date[date_str] = None
    return {d.isoformat(): by_date.get(d.isoformat()) for d in dates}


def _system_service_delivered_series(
    db: Session,
    dates: list[date_type],
    gtfs_snapshot_id: int | None = None,
) -> dict[str, float | None]:
    """System-level service-delivered per service_date.

    Aggregated as `sum(delivered_trips) / sum(scheduled_trips)` across every
    route on the date — the natural rider/trip-weighted aggregate. Equivalent
    to "what fraction of all scheduled trips on the system were delivered."

    Run existence is the discriminator (mirrors the per-route rule from
    PR #77): if no `runs` rows exist on a date, return `None` rather than
    `0.0`. Without Run data we can't observe delivery at all, and a literal
    zero would falsely advertise "complete failure" on dates the collector
    simply wasn't recording. Days with runs but zero scheduled trips also
    return `None` (no signal). Computed live per-day via
    `compute_service_delivered_for_routes`.
    """
    if not dates:
        return {}
    date_strs = [d.isoformat() for d in dates]
    dates_with_runs = {
        s
        for (s,) in db.query(Run.service_date)
        .filter(Run.service_date.in_(date_strs))
        .distinct()
        .all()
    }

    out: dict[str, float | None] = {}
    for d in dates:
        d_iso = d.isoformat()
        if d_iso not in dates_with_runs:
            out[d_iso] = None
            continue
        rows = compute_service_delivered_for_routes(db, d, gtfs_snapshot_id=gtfs_snapshot_id)
        scheduled = 0
        delivered = 0
        for r in rows:
            sched = r.get("scheduled_trips") or 0
            deliv = r.get("delivered_trips") or 0
            scheduled += sched
            delivered += deliv
        out[d_iso] = (delivered / scheduled) if scheduled > 0 else None
    return out


def _system_ewt_and_bunching_for_date(
    db: Session,
    service_date: date_type,
    sched_by_date: dict[str, dict],
    gtfs_snapshot_id: int | None = None,
    tz_name: str = "America/New_York",
    agency: str = "wmata",
) -> tuple[float | None, float | None, float | None]:
    """Pooled EWT, SWT, and bunching across all bus routes for one service date.

    `agency` (PR #242 review finding 5) is forwarded to `get_cell_hour_gate_sec`
    for the per-route cell-hour gate — this system-level rollup is reached
    on the SFMTA path via both the "today" hybrid-serve row
    (`get_system_trend_data`) and the daily batch
    (`pipelines/upsert_system_metrics_daily.py --agency sfmta`), and a
    same-numbered SFMTA route must never inherit WMATA's medium-freq
    20-min gate. Defaults to `"wmata"` so every caller that doesn't pass
    it yet keeps today's behavior.

    EWT is computed over the union of every route's frequent (direction,
    stop, hour) cell-hours — pooling all observed and scheduled headways into
    a single rider-weighted AWT/SWT pair. Mathematically equivalent to "EWT
    across the whole system at every cell where service is actually frequent
    on this date." Average-of-route-EWTs is wrong (averaging AWTs is wrong);
    pooling is the only correct cross-route aggregation. Observed pairing is
    the shared `src.ewt.pair_observed_headways`, and headways over 120 min
    are dropped from both the observed and scheduled pools (issue #269 —
    see the "Long-gap cap" section of `src/ewt.py`), exactly as the
    per-route paths do.

    Bunching uses the same pool of routes' (direction, stop, hour) cells;
    `bunched / total` is naturally pair-weighted, so the per-route headline
    formula extends directly to the system-level union.

    The pool is filtered to `route_type=3` (bus) via `src.ewt.bus_route_ids`
    before pooling (the bus-only comparison filtering, PR #201): a
    mode-mixed feed (SFMTA carries Muni Metro light rail and cable car
    alongside bus) would otherwise skew this
    system-level rollup — which feeds `system_metrics_daily`, and in turn
    the agency-comparison page — away from a bus-to-bus comparison. WMATA's
    feed is verified 100% route_type 3, so the filter is a no-op there.

    The scheduled pool resolves against the EXACT `service_date`
    (NOTES-109, no day_type/modal layer) via
    `src.ewt.fetch_scheduled_cell_hours_for_date`. `sched_by_date` is a
    memoized fetch of per-route schedule data keyed by
    `service_date.isoformat()` so the schedule cost is amortized across
    many days in a window. Caller-provided invariant: because the
    bus-route filter above is only applied on this function's own
    cache-miss fill (the `if service_date_str not in sched_by_date`
    branch below), any dict passed in here must either be empty/fresh or
    already bus-filtered by a prior call to this same function -- do not
    share this dict with `_compute_live_metrics_for_window_uncached`'s
    identically-named `sched_by_date` local, which fills it unfiltered
    for the per-route headline path and does not need bus filtering.
    `tz_name` (NOTES-103 multi-agency) buckets the observed side by the
    agency's own local hour so it agrees with the scheduled side's
    (always agency-local, GTFS clock-time) hour key; defaults to Eastern.

    Returns `(ewt_seconds, swt_seconds, bunching_rate)`. SWT is
    schedule-side only — it's computed from the frequent scheduled cell-hour
    pool alone, so it's still populated even on a date with zero observed
    stop_events (unlike `ewt_seconds`, which needs the observed pool too).
    Any of the three may be `None` when its underlying pool is empty.
    """
    service_date_str = service_date.isoformat()
    if service_date_str not in sched_by_date:
        all_sched = fetch_scheduled_cell_hours_for_date(
            db, service_date, gtfs_snapshot_id=gtfs_snapshot_id
        )
        bus_ids = bus_route_ids(db, gtfs_snapshot_id=gtfs_snapshot_id)
        sched_by_date[service_date_str] = {
            route_id: cells for route_id, cells in all_sched.items() if route_id in bus_ids
        }
    sched_by_route = sched_by_date[service_date_str]

    obs_q = (
        db.query(
            StopEvent.route_id,
            StopEvent.direction_id,
            StopEvent.stop_id,
            StopEvent.observed_arrival_ts,
            StopEvent.schedule_relationship,
        )
        .filter(
            StopEvent.service_date == service_date_str,
            StopEvent.source == "trip_update",
            StopEvent.observed_arrival_ts.isnot(None),
        )
        .order_by(
            StopEvent.route_id,
            StopEvent.direction_id,
            StopEvent.stop_id,
            StopEvent.observed_arrival_ts,
        )
    )

    # Two parallel observed pools per (route, direction, stop, hour):
    #   - ewt: every observed pair, via the shared `src.ewt.pair_observed_headways`
    #     (which also drops pairs over 120 min, issue #269)
    #   - bun: only schedule_relationship='SCHEDULED' (matches src/bunching.py)
    tz = ZoneInfo(tz_name)
    obs_rows = obs_q.all()
    obs_ewt = pair_observed_headways(
        (
            (route_id, direction_id, stop_id, ts)
            for route_id, direction_id, stop_id, ts, _sr in obs_rows
        ),
        tz,
    )
    obs_bun: dict[tuple[str, int, str, int], list[float]] = defaultdict(list)

    prev_key_bun: tuple[str, int, str] | None = None
    prev_ts_bun: datetime | None = None

    for route_id, direction_id, stop_id, ts, sched_rel in obs_rows:
        key = (route_id, direction_id, stop_id)
        # Bunching pool: SCHEDULED only — keeps its own consecutive-arrival walk so
        # an ADDED row between two SCHEDULED rows doesn't fabricate a phantom pair.
        if sched_rel == "SCHEDULED":
            if prev_key_bun == key and prev_ts_bun is not None:
                delta_b = (ts - prev_ts_bun).total_seconds()
                if delta_b > 0:
                    obs_bun[
                        (route_id, direction_id, stop_id, _hour_in_zone(prev_ts_bun, tz))
                    ].append(delta_b)
            prev_key_bun = key
            prev_ts_bun = ts

    # System-level EWT: pool every frequent cell-hour across every route.
    # Each route's cell-hour gate matches its tier (15-min for high-freq /
    # undesignated, 20-min for medium-freq) — see src/frequent_routes.py.
    obs_pool: list[float] = []
    sched_pool: list[float] = []
    for route_id, sched_cells in sched_by_route.items():
        gate_sec = get_cell_hour_gate_sec(route_id, agency)
        for cell_hour, sched_headways in sched_cells.items():
            if not _is_cell_hour_frequent(sched_headways, gate_sec):
                continue
            sched_pool.extend(_capped_scheduled(sched_headways))
            obs_pool.extend(obs_ewt.get(route_id, {}).get(cell_hour, []))
    awt = compute_awt(obs_pool)
    swt = compute_awt(sched_pool)
    if awt is not None and swt is not None:
        ewt_seconds: float | None = max(0.0, awt - swt)
    else:
        ewt_seconds = None

    # System-level bunching: pool every cell-hour with a defined threshold.
    bunched = 0
    total = 0
    for route_id, sched_cells in sched_by_route.items():
        for cell_hour, sched_headways in sched_cells.items():
            if not sched_headways:
                continue
            mean_sched = sum(sched_headways) / len(sched_headways)
            threshold = max(BUNCHING_RATIO * mean_sched, BUNCHING_ABSOLUTE_FLOOR_SEC)
            obs_key = (route_id, *cell_hour)
            for headway in obs_bun.get(obs_key, []):
                if headway > MAX_OBSERVED_HEADWAY_SEC:
                    continue
                total += 1
                if headway < threshold:
                    bunched += 1
    bunching_rate = (bunched / total) if total > 0 else None

    return ewt_seconds, swt, bunching_rate


def _mean_skip_null(values: list[float | None]) -> float | None:
    """Mean of a list, skipping null entries. Returns None if no valid entries."""
    valid = [v for v in values if v is not None]
    if not valid:
        return None
    return sum(valid) / len(valid)


_METRIC_TO_COLUMN: dict[str, str] = {
    "otp": "otp_percentage",
    "service_delivered": "service_delivered_ratio",
    "ewt": "ewt_seconds",
    "swt": "swt_seconds",
    "bunching": "bunching_rate",
}


def _read_system_metrics_history(
    db: Session, dates: list[date_type], metric_key: str
) -> dict[str, dict]:
    """Read the materialized `system_metrics_daily` rows for `dates`.

    Returns a dict keyed by ISO date string; every requested date appears
    in the dict, even if the row doesn't exist (value is ``None``). Tests
    that don't seed the table will get all-null history, which is exactly
    the right behavior for the empty-DB envelope assertions.

    Each value is a dict with keys ``value`` (the metric float or None),
    ``data_quality`` (``'complete'`` | ``'partial'`` | ``None`` for absent
    rows), and ``coverage_pct`` (float or None). The ``None`` sentinel for
    absent rows lets callers distinguish "no row" from "partial row".
    """
    if not dates:
        return {}
    start_iso = min(dates).isoformat()
    end_iso = max(dates).isoformat()
    rows = (
        db.query(SystemMetricsDaily)
        .filter(
            SystemMetricsDaily.service_date >= start_iso,
            SystemMetricsDaily.service_date <= end_iso,
        )
        .all()
    )
    by_date: dict[str, dict] = {
        row.service_date: {
            "value": getattr(row, metric_key),
            "data_quality": row.data_quality,
            "coverage_pct": row.coverage_pct,
        }
        for row in rows
    }
    absent: dict = {"value": None, "data_quality": None, "coverage_pct": None}
    return {d.isoformat(): by_date.get(d.isoformat(), absent) for d in dates}


def _system_trend_uncached(db: Session, metric: str, days: int, agency: str = "wmata") -> dict:
    """Compute a system-trend payload for one metric over `days + prior days`.

    `agency` (PR #242 review finding 5) is forwarded to
    `compute_system_metrics_for_date` for today's live-computed row.

    Hybrid path: prior dates and visible-but-not-today dates come from the
    materialized `system_metrics_daily` table; today's row is computed
    live via `compute_system_metrics_for_date` since the daily pipeline
    has not yet written it. Falls back to `None` for any date without a
    materialized row, matching the empty-DB envelope tests rely on.

    Returns ``{metric, days, trend_data, prior_window_value}`` where
    ``trend_data`` is one row per service date in the *current* window
    (days+1 inclusive points; ``value: null`` for days with no data) and
    ``prior_window_value`` is the simple mean of the prior-window values
    (skipping null and partial days). The 30-vs-prior-30 delta is then
    ``mean(trend_data) - prior_window_value`` on the frontend.

    Each ``trend_data`` entry includes a ``data_quality`` field
    (``'complete'``, ``'partial'``, or ``None`` for absent rows) so the
    frontend can render a distinct visual style for partial days instead
    of treating the gap as unexplained missing data.

    Partial days are excluded from ``prior_window_value`` for symmetry
    with the delta filter on the current window.
    """
    # Local import: src.system_metrics imports back into api.aggregations
    # for the per-date helpers, so a top-level import would cycle.
    from src.system_metrics import compute_system_metrics_for_date
    from src.timezones import eastern_today

    if metric not in _METRIC_TO_COLUMN:
        raise ValueError(f"Unsupported system-trend metric: {metric}")
    response_key = _METRIC_TO_COLUMN[metric]

    today = eastern_today()
    end_date = today
    start_current = end_date - timedelta(days=days)
    # Prior window is the `days` days immediately before the current window
    # — exclusive of the current window's start so the two don't overlap.
    end_prior = start_current - timedelta(days=1)
    start_prior = end_prior - timedelta(days=days - 1)

    current_dates = [
        start_current + timedelta(days=i) for i in range((end_date - start_current).days + 1)
    ]
    prior_dates = [
        start_prior + timedelta(days=i) for i in range((end_prior - start_prior).days + 1)
    ]

    # Read every materialized row in one query. Today's row will usually be
    # absent (overwritten below by the live compute) but reading it is
    # cheap and lets the table act as a backstop if the live compute fails.
    history = _read_system_metrics_history(db, prior_dates + current_dates, response_key)

    # Compute today live — single-date cost, ~1-2s rather than 60×.
    try:
        today_metrics = compute_system_metrics_for_date(
            db, today, tz_name=_agency_timezone(agency), agency=agency
        )
        # Today is always live-computed and therefore considered complete
        # for the trend strip (the live compute doesn't have a quality flag).
        history[today.isoformat()] = {
            "value": today_metrics.get(response_key),
            "data_quality": "complete",
            "coverage_pct": None,
        }
    except Exception:
        # Live compute failure should not blow up the endpoint; fall back
        # to whatever the table currently holds for today (likely None).
        pass

    trend_data = [
        {
            "date": d.isoformat(),
            response_key: history.get(d.isoformat(), {}).get("value"),
            "data_quality": history.get(d.isoformat(), {}).get("data_quality"),
            "coverage_pct": history.get(d.isoformat(), {}).get("coverage_pct"),
        }
        for d in current_dates
    ]

    # Exclude partial days from the prior-window mean for symmetry with the
    # current-window delta treatment (partial days have None metric values
    # for the mean, so they're naturally skipped — but rows with data_quality
    # 'partial' may have non-null values because the AM portion was computed).
    # Explicitly filter them out so both windows treat partial days uniformly.
    prior_values = [
        history.get(d.isoformat(), {}).get("value")
        for d in prior_dates
        if history.get(d.isoformat(), {}).get("data_quality") != "partial"
    ]
    prior_window_value = _mean_skip_null(prior_values)

    # System-default target for this metric (NOTES-47). Surfaces as a
    # reference line / "vs target" badge on the system trend strip.
    # `None` when the YAML omits the metric — the frontend hides the
    # badge in that case rather than rendering a placeholder.
    target_value = get_system_targets().get(metric)

    return {
        "metric": metric,
        "days": days,
        "trend_data": trend_data,
        "prior_window_value": prior_window_value,
        "target_value": target_value,
    }


def get_system_trend_data(
    db: Session, metric: str = "otp", days: int = 30, agency: str = "wmata"
) -> dict:
    """System-level trend rollup for the home-page trend strip (home-page system trend strip).

    `agency` (PR #242 review finding 5) is forwarded to `_system_trend_uncached`
    for its "today" hybrid-serve row's cell-hour gate lookup; not part of
    `cache_key` below since it's a 1:1 function of `_db_identity(db)`,
    which the key already includes.

    Returns 30 days (or `days`) of system-level values for one of OTP /
    service-delivered / EWT / bunching, plus a single `prior_window_value`
    summarizing the immediately prior `days` window so the frontend can
    render a 30-vs-prior-30 delta without fetching twice.

    Cached per `(metric, days, today)` for `_SYSTEM_TREND_TTL_SEC` (60s) so
    the home page doesn't pay the full rollup cost on every poll. The cache
    key includes today's Eastern date so the cache rolls naturally at the
    service-day boundary.

    Args:
        db: Database session
        metric: One of `otp`, `service_delivered`, `ewt`, `swt`,
            `bunching` -- see `_METRIC_TO_COLUMN`. `swt` is accepted and
            resolves to `swt_seconds`, but the home-page trend strip
            (the only caller of this function) doesn't render it yet;
            it's exercised here for API-level consistency with the
            agency-comparison endpoint's `swt` metric.
        days: Length of the visible window in days (default: 30)

    Returns:
        Dict with `metric`, `days`, `trend_data` (list of `{date, <metric_key>}`),
        and `prior_window_value` (float or null).
    """
    from src.timezones import eastern_today

    cache_key = (_db_identity(db), metric, days, eastern_today().isoformat())
    with _system_trend_lock:
        cached = _system_trend_cache.get(cache_key)
        if cached is not None:
            ts, value = cached
            if (time.monotonic() - ts) < _SYSTEM_TREND_TTL_SEC:
                return value

    result = _system_trend_uncached(db, metric, days, agency=agency)

    with _system_trend_lock:
        _system_trend_cache[cache_key] = (time.monotonic(), result)
    return result


# ---------------------------------------------------------------------------
# Agency comparison page (PR #198 -- "the north star"): WMATA vs SFMTA
# headline KPIs over the matched window, read straight from each agency's
# own materialized `system_metrics_daily` table. Multi-agency here means
# one physical database per agency (src/agency_config.py), not an
# `agency_id` column, so this function -- unlike the rest of this module --
# takes a dict of already-open sessions rather than a single `db: Session`.
# The caller (api/main.py) owns opening one session per agency (skipping
# any whose database URL isn't configured) and closing them afterward.
# ---------------------------------------------------------------------------

AGENCY_COMPARISON_METRICS = ("otp", "service_delivered", "swt", "ewt", "bunching")

# Metrics whose stored values changed method with the 120-minute long-headway
# cap (issue #269). Bunching already had the same filter before it, so its
# stored days are all one method.
_CAP_SENSITIVE_METRICS = frozenset({"swt", "ewt"})

# SFMTA GTFS-RT collection began 2026-07-22; 2026-07-23 is the first fully
# collected service day (see the item body folded into PR #198, scope
# decision 2026-08-09).
# Fixed rather than derived from "today" so the matched window only grows.
AGENCY_COMPARISON_WINDOW_START = date_type(2026, 7, 23)

AGENCY_COMPARISON_CAVEATS = [
    "On-time means 2 minutes early to 7 minutes late at every stop, for both "
    "agencies. Neither agency reports it this way (WMATA counts only its "
    "timepoints; Muni uses its own standard), so these won't match their "
    "published figures.",
    "On-time performance and service delivered cover every route in each feed. "
    "Muni's therefore include light rail and cable cars; WMATA's are bus only. "
    "Wait, bunching and service-level figures are bus only for both.",
    "Wait figures count only the hours when a route is scheduled "
    "frequently: every 15 minutes or better, or 20 for routes WMATA "
    "publishes as medium-frequency. Bunching counts all hours.",
    "Scheduled wait plus excess wait is the actual average wait, assuming riders arrive at random.",
    "Daytime service level comes from today's current weekday schedule, "
    "7:00–19:00 local, not the schedule in force during the window. It is "
    "trip-weighted, so frequent routes count for more.",
    "Route distributions count every route equally, however many riders it "
    "carries; we have no ridership data. The 75% and 95% thresholds are "
    "WMATA's targets, applied to both agencies.",
    "Days flagged partial are incomplete: data collection had a gap or, for "
    "Muni's newest day, late-night trips aren't processed yet. They are "
    "included, with lower confidence.",
    "Muni's data comes from 511.org, which sometimes repeats a stop within a "
    "trip. Treat Muni figures as directionally reliable, not exact.",
]


# ---------------------------------------------------------------------------
# Route-level distributions (NOTES-141): the headline above collapses each
# metric to one window-mean per agency, which hides the spread -- two
# agencies with identical mean OTP can have very different shares of bad
# routes. This block adds a per-agency, per-metric distribution over the
# SAME matched window and the SAME day-set the headline already uses.
#
# Day-set (review finding 1): the headline `window_mean` above includes
# `data_quality='partial'` days -- they're a confidence flag, not an
# exclusion (see `get_agency_comparison_data`'s docstring and the
# `AGENCY_COMPARISON_CAVEATS` entry on the partial-quality flag). Until
# the completeness signal learned to see trip-update polls (PR #244),
# SFMTA's ENTIRE matched window was partial-flagged, so any partial-day
# exclusion here zeroed SFMTA out completely -- verified live at the
# time: 39 of 41 SFMTA dates partial, 0 of 68 routes scored. The
# include-partial policy stays regardless: it is the honest-comparability
# floor for any agency whose data arrives by replay. Both
# sub-metrics below are therefore computed with their own dedicated bulk
# helpers (`_bulk_route_otp_daily_percentages`,
# `_bulk_route_service_delivered_window`) rather than going through
# `_route_otp_window_mean` / `get_live_metrics_for_window` -- both of
# which drop partial days by design for their actual callers
# (contributors, the scorecard). Both bulk helpers read the materialized
# `route_metrics_daily_overlay` table (`_read_overlay_for_dates`, one
# bulk query for the whole window) as their fast path and fall back to a
# live `stop_events` / `runs` read only for dates not yet materialized
# (normally just today) -- see each helper's own docstring for why the
# overlay path is load-bearing for cold latency, not just an
# optimization. Do not swap either sub-metric back to the shared helpers
# above without re-solving the partial-day problem.
#
# Scope: OTP and service_delivered only. Both are computed for every
# current route regardless of frequency; EWT/bunching/SWT are frequent-
# route-gated (a data-driven per-cell-hour gate, not every route), so a
# route-level distribution there would silently exclude every
# non-frequent route -- a different, more complicated disclosure than
# this wave covers.
#
# Equal weighting and the "route counts differ" caveat above are the
# scope decision: there is no ridership/APC data to weight by, so a
# per-route mean is the only available reading, and it is disclosed
# rather than presented as ridership-representative.
#
# Threshold: `config/route_targets.yaml`'s `system_default` -- WMATA's own
# system-wide OTP (75%) / service-delivered (95%) commitments, the same
# ones the contributors view and RouteDetail already treat as "the"
# targets (NOTES-47) -- applied identically to both agencies' route sets
# for one shared yardstick, rather than inventing a second threshold or
# using SFMTA's own (there isn't a published one to use).
#
# Histogram buckets (review finding 4): buckets are identical for both
# AGENCIES but NOT shared between the two metrics -- service_delivered
# clusters tightly near 90-100% (WMATA's observed IQR is roughly
# 0.90-0.94), so reusing OTP's <60/60-70/70-80/80-90/>=90 edges dumped
# ~97% of routes into the single ">=90" bucket. Each metric gets its own
# fixed percentage-scale edges (`_ROUTE_DISTRIBUTION_BUCKETS`), chosen so
# the metric's own 75%/95% target sits ON a bucket boundary; both
# agencies always bucket against the same edges for a given metric.
#
# Performance + caching (review findings 3 and its delta-review follow-up):
# the OTP sub-metric originally called `_route_otp_window_mean` once per
# route (~128 queries on WMATA, ~58 on SFMTA), each re-scanning
# `stop_events` for its own route_id -- measured ~86s cold for one
# `/api/agency-comparison` request. Replacing that with a single grouped
# `stop_events` query per agency over the whole window (no per-route
# fan-out) was still the dominant cold cost once the sibling
# service_delivered fix started reading the materialized overlay --
# measured 33.1s WMATA + 7.8s SFMTA, endpoint ~43s vs. `main`'s ~5s.
# `_bulk_route_otp_daily_percentages` now reads the SAME overlay
# `_bulk_route_service_delivered_window` already reads for the sibling
# metric (one bulk query for the whole window, ~0.16s/0.08s, verified to
# match the scan exactly), falling back to a live grouped scan
# (`_grouped_otp_scan_for_dates`) only for the handful of dates not yet
# materialized. The finished `route_distribution` block is additionally
# cached for `_ROUTE_DISTRIBUTION_TTL_SEC` per `(agency_name, db
# identity, window_start, window_end)` via `_get_route_distribution_cached`
# -- a dedicated cache, not a reuse of `_live_metrics_cache` /
# `_window_metrics_cache`. Those two had a real cross-agency collision bug
# (keyed only by date/window, no database-identity component), fixed in
# PR #236; this feature never shared them to begin with once the bulk
# rewrite above dropped its only call into that machinery.
# ---------------------------------------------------------------------------

ROUTE_DISTRIBUTION_METRICS = ("otp", "service_delivered")

# Per-metric fixed histogram edges, percentage scale (service_delivered's
# 0-1 ratio is rescaled to 0-100 via `_route_distribution_to_pct` before
# bucketing). Identical across agencies; NOT identical across metrics --
# see the module comment above.
_ROUTE_DISTRIBUTION_BUCKETS: dict[str, tuple[tuple[float, ...], tuple[str, ...]]] = {
    "otp": (
        (0.0, 60.0, 70.0, 80.0, 90.0, 100.0),
        ("<60", "60-70", "70-80", "80-90", "90+"),
    ),
    "service_delivered": (
        (0.0, 85.0, 90.0, 92.5, 95.0, 100.0),
        ("<85", "85-90", "90-92.5", "92.5-95", "95+"),
    ),
}

_ROUTE_DISTRIBUTION_TTL_SEC = 300.0
_route_distribution_cache: dict[tuple[str, str, str, str], tuple[float, dict]] = {}
_route_distribution_lock = Lock()


def _route_distribution_bucket_index(metric: str, pct: float) -> int:
    """Index into `metric`'s bucket labels for a percentage-scale value.

    Buckets are right-open except the last, which catches everything from
    its lower edge up (including any value over 100 from a bad upstream
    read -- clamped into the top bucket rather than raising).

    Args:
        metric: One of `ROUTE_DISTRIBUTION_METRICS` -- selects which edge
            set from `_ROUTE_DISTRIBUTION_BUCKETS` to use.
        pct: A value already on the 0-100 percentage scale (see
            `_route_distribution_to_pct`).

    Returns:
        The bucket index into that metric's edges/labels tuple.
    """
    edges, _labels = _ROUTE_DISTRIBUTION_BUCKETS[metric]
    last = len(edges) - 2
    for i in range(last):
        if pct < edges[i + 1]:
            return i
    return last


def _route_distribution_to_pct(metric: str, value: float) -> float:
    """Rescale one route's canonical-units value onto the 0-100 histogram axis.

    OTP is already 0-100. `service_delivered` is a 0-1 ratio
    (`service_delivered_ratio` throughout this module) and is scaled up
    by 100 so it lands on percentage-scale bucket edges.

    Args:
        metric: One of `ROUTE_DISTRIBUTION_METRICS`.
        value: The route's value in its own canonical units.

    Returns:
        The value rescaled onto 0-100.
    """
    return value if metric == "otp" else value * 100.0


def _summarize_route_distribution(
    route_values: dict[str, float | None], metric: str, threshold: float | None
) -> dict:
    """Median/IQR/histogram/threshold-share summary of one metric's per-route values.

    `route_values` -- one value per route, or `None` where the route has
    no qualifying data in the window -- comes from this module's bulk
    per-route window helpers (`_bulk_route_otp_daily_percentages` for OTP,
    `_bulk_route_service_delivered_window` for service_delivered), which,
    unlike the contributors view's per-route helpers, do NOT drop
    `data_quality='partial'` days (see the module comment above). Routes
    with a `None` value are excluded from every statistic here, matching
    how the contributors view drops unscoreable routes rather than
    treating "no data" as zero.

    Reuses the module's existing `_percentile` (linear interpolation,
    same formula `compute_route_stop_diagnostics` uses for deviation
    percentiles) rather than a second implementation.

    Args:
        route_values: `{route_id: value_or_None}` in the metric's
            canonical units (0-100 for OTP, 0-1 ratio for
            service_delivered).
        metric: One of `ROUTE_DISTRIBUTION_METRICS`.
        threshold: The value (canonical units) `share_at_or_above_threshold`
            is measured against, or `None` when no target is configured.

    Returns:
        Dict with `route_count`, `median`, `p25`, `p75` (all in the
        metric's own canonical units, `None` when `route_count` is 0),
        `histogram` (a list of `{label, count}` in that metric's own
        bucket order), `threshold`, and `share_at_or_above_threshold`
        (fraction 0-1, or `None` when there are no routes with data or no
        threshold).
    """
    values = sorted(v for v in route_values.values() if v is not None)
    n = len(values)
    _edges, labels = _ROUTE_DISTRIBUTION_BUCKETS[metric]

    histogram_counts = [0] * len(labels)
    for v in values:
        idx = _route_distribution_bucket_index(metric, _route_distribution_to_pct(metric, v))
        histogram_counts[idx] += 1

    return {
        "route_count": n,
        # `_percentile` (defined below, shared with the stop-diagnostics
        # deviation percentiles) already returns None for an empty list
        # and mutates its argument via sort -- `values` is already sorted
        # and safe to pass repeatedly (re-sorting a sorted list is a no-op).
        "median": _percentile(values, 50),
        "p25": _percentile(values, 25),
        "p75": _percentile(values, 75),
        "histogram": [
            {"label": label, "count": count}
            for label, count in zip(labels, histogram_counts, strict=True)
        ],
        "threshold": threshold,
        "share_at_or_above_threshold": (
            sum(1 for v in values if v >= threshold) / n if n and threshold is not None else None
        ),
    }


def _grouped_otp_scan_for_dates(db: Session, dates: list[date_type]) -> dict[str, dict[str, float]]:
    """Live grouped-query OTP scan for specific dates, ONE query for every route (NOTES-141 delta review).

    Same on-time definition as `_compute_otp_per_day_with_filters` under
    `ALL_HOURS` (the only period this view needs -- ALL_HOURS makes that
    function's hour-of-day filter a no-op): source `proximity`,
    `deviation_sec` and `observed_arrival_ts` both non-null, on-time iff
    `OTP_EARLY_SEC <= deviation_sec <= OTP_LATE_SEC`. Equivalence with
    that per-route helper is asserted directly, on the same fixture, by
    `TestBulkRouteOtpMatchesPerRouteHelper` in
    `tests/test_agency_comparison_route_distribution.py`.

    Fallback tier only -- see `_bulk_route_otp_daily_percentages`, which
    calls this ONLY for dates missing from the materialized overlay
    (normally just today). `dates` need not be contiguous.

    Returns `{service_date_iso: {route_id: pct}}` -- a (route, date) pair
    with zero qualifying stop_events is simply absent.
    """
    if not dates:
        return {}
    date_strs = [d.isoformat() for d in dates]
    on_time_expr = case(
        (
            (StopEvent.deviation_sec >= OTP_EARLY_SEC) & (StopEvent.deviation_sec <= OTP_LATE_SEC),
            1,
        ),
        else_=0,
    )
    rows = (
        db.query(
            StopEvent.route_id,
            StopEvent.service_date,
            func.sum(on_time_expr).label("on_time"),
            func.count(StopEvent.id).label("total"),
        )
        .filter(
            StopEvent.service_date.in_(date_strs),
            StopEvent.source == "proximity",
            StopEvent.deviation_sec.isnot(None),
            StopEvent.observed_arrival_ts.isnot(None),
        )
        .group_by(StopEvent.route_id, StopEvent.service_date)
        .all()
    )
    out: dict[str, dict[str, float]] = defaultdict(dict)
    for route_id, service_date, on_time, total in rows:
        if total and total > 0:
            out[service_date][route_id] = (float(on_time) / float(total)) * 100.0
    return out


def _bulk_route_otp_daily_percentages(
    db: Session, start_date: date_type, end_date: date_type
) -> dict[str, float | None]:
    """Per-route OTP window mean, reading the materialized overlay first (NOTES-141 delta review).

    Reads `route_metrics_daily_overlay`'s `otp_all_early` /
    `otp_all_on_time` / `otp_all_late` counts -- written by
    `src/route_metrics_overlay.py` from `compute_otp_split_for_routes`,
    the exact same all_timepoints/proximity/-2/+7 definition
    `_compute_otp_per_day_with_filters` uses -- via `_read_overlay_for_dates`,
    one bulk query for the whole window. This is the SAME fast path
    `_bulk_route_service_delivered_window` already uses for the sibling
    metric in the same request, so both sub-metrics now share one overlay
    read's worth of cost instead of each paying their own. Falls back to
    `_grouped_otp_scan_for_dates` -- a live grouped `stop_events` scan --
    ONLY for dates not yet materialized (normally just today, since the
    nightly batch runs once per service day).

    An earlier version of this function unconditionally scanned every
    route's `stop_events` for the whole window -- correct, but measured
    as the dominant cold cost once the sibling service_delivered fix
    already made the overlay read the fast path for that metric (33.1s
    WMATA + 7.8s SFMTA; the endpoint went from ~5s on `main` to ~43s on
    this branch). The overlay read for the same dates costs ~0.16s /
    0.08s and matches the scan exactly (live-verified: 361/361 WMATA and
    196/196 route-days for SFMTA, zero route-days missing from the
    overlay). Do not go back to scanning the whole window unconditionally
    without re-solving that regression.

    Deliberately does NOT exclude `data_quality='partial'` dates -- see
    the module comment above; nothing here reads or checks that column.

    Mean-of-daily-percentages (not pooled), same as `_route_otp_window_mean`,
    so this stays comparable to the system baseline in
    `_system_baseline_for_window`.

    Returns `{route_id: mean_pct_or_None}` for every route_id with at
    least one qualifying observation anywhere in the window; a route
    absent from the result had none (caller should default it to `None`).
    """
    all_dates: list[date_type] = []
    current = start_date
    while current <= end_date:
        all_dates.append(current)
        current = current + timedelta(days=1)

    overlay_by_date = _read_overlay_for_dates(db, all_dates)
    missing_dates = [d for d in all_dates if d.isoformat() not in overlay_by_date]
    scanned_by_date = _grouped_otp_scan_for_dates(db, missing_dates) if missing_dates else {}

    daily_pct_by_route: dict[str, list[float]] = defaultdict(list)
    for d in all_dates:
        ds = d.isoformat()
        if ds in overlay_by_date:
            for route_id, bundle in overlay_by_date[ds].items():
                all_block = bundle["otp_split"]["all_timepoints"]
                if all_block.get("n", 0) > 0:
                    daily_pct_by_route[route_id].append(all_block["on_time_pct"])
        else:
            for route_id, pct in scanned_by_date.get(ds, {}).items():
                daily_pct_by_route[route_id].append(pct)

    return {route_id: _mean_skip_null(pcts) for route_id, pcts in daily_pct_by_route.items()}


def _bulk_route_service_delivered_window(
    db: Session, start_date: date_type, end_date: date_type
) -> dict[str, float | None]:
    """Per-route service_delivered ratio pooled over the window, INCLUDING partial-quality dates.

    Reads the SAME materialized `route_metrics_daily_overlay` table the
    scorecard's warm path uses (`_read_overlay_for_dates`, one bulk query
    for every date in the window) -- but WITHOUT
    `_compute_live_metrics_for_window_uncached`'s partial-day
    pre-filtering, which this function must not apply (see the module
    comment above: SFMTA's entire matched window is partial-flagged, so
    excluding those days would zero it out completely). Falls back to
    `compute_service_delivered_for_routes` -- a live per-date, every-route
    compute -- only for the handful of dates the nightly batch hasn't
    materialized into the overlay yet (normally just today, since the
    batch runs once per service day); those dates are never partial-
    excluded either, live compute doesn't know or care about
    `data_quality`.

    An earlier version of this function called the live per-date compute
    unconditionally for every date in the window -- correct, but it never
    got to use the overlay's one-query-for-the-whole-window fast path, so
    it paid the full ~route x date live-compute cost on every request
    (measured ~318s cold vs. ~86s before this PR's OTP fix alone -- a
    severe regression this rewrite fixes). Do not go back to a per-date
    live-compute loop without re-solving that.

    Pools with `_aggregate_service_delivered_window` (sum
    scheduled/delivered, recompute the ratio -- the same formula used
    everywhere else in this module). Returns `{route_id:
    pooled_ratio_or_None}` for every route_id that appeared on any date
    in the window.
    """
    all_dates: list[date_type] = []
    current = start_date
    while current <= end_date:
        all_dates.append(current)
        current = current + timedelta(days=1)

    overlay_by_date = _read_overlay_for_dates(db, all_dates)

    per_date: dict[str, dict[str, dict]] = {}
    for d in all_dates:
        ds = d.isoformat()
        if ds in overlay_by_date:
            per_date[ds] = {
                route_id: bundle["service_delivered"]
                for route_id, bundle in overlay_by_date[ds].items()
            }
        else:
            rows = compute_service_delivered_for_routes(db, d)
            per_date[ds] = {r["route_id"]: r for r in rows}

    all_routes: set[str] = set()
    for by_route in per_date.values():
        all_routes |= set(by_route)

    out: dict[str, float | None] = {}
    for route_id in all_routes:
        daily = [by_route.get(route_id) for by_route in per_date.values()]
        pooled = _aggregate_service_delivered_window(daily)
        out[route_id] = pooled["ratio"] if pooled else None
    return out


def _route_distribution_for_agency(db: Session, end_date: date_type, days: int) -> dict[str, dict]:
    """Per-route OTP and service_delivered distributions for one agency's matched window.

    Uses this module's own bulk window helpers
    (`_bulk_route_otp_daily_percentages`, `_bulk_route_service_delivered_window`)
    rather than the shared per-route/windowed helpers the contributors
    view uses -- both of those exclude `data_quality='partial'` dates,
    which would zero out any agency whose whole window is partial-flagged
    (as SFMTA's was before PR #244 fixed the completeness signal). See
    the module comment above.

    Args:
        db: One agency's own open session.
        end_date: The shared matched-window anchor (the earlier of the
            two agencies' latest available dates).
        days: Window length in days, `(end_date - window_start).days + 1`.

    Returns:
        Dict keyed by `ROUTE_DISTRIBUTION_METRICS`, each a
        `_summarize_route_distribution` result.
    """
    system_targets = get_system_targets()
    start_date = end_date - timedelta(days=days - 1)
    routes = db.query(Route).filter(Route.is_current).all()

    otp_by_route = _bulk_route_otp_daily_percentages(db, start_date, end_date)
    otp_values: dict[str, float | None] = {r.route_id: otp_by_route.get(r.route_id) for r in routes}

    sd_by_route = _bulk_route_service_delivered_window(db, start_date, end_date)
    sd_values: dict[str, float | None] = {r.route_id: sd_by_route.get(r.route_id) for r in routes}

    return {
        "otp": _summarize_route_distribution(otp_values, "otp", system_targets.get("otp")),
        "service_delivered": _summarize_route_distribution(
            sd_values, "service_delivered", system_targets.get("service_delivered")
        ),
    }


def _empty_route_distribution() -> dict[str, dict]:
    """Null-window `route_distribution` block for an agency with no data in the matched window.

    Used when the comparison has no shared anchor at all (neither agency
    has any `system_metrics_daily` row in the window yet) -- there is no
    date to compute a per-route window mean over. Still carries the real
    configured threshold per metric (rather than `None`) so the frontend
    can render "target: 75%" even with zero routes scored.
    """
    system_targets = get_system_targets()
    return {
        metric: _summarize_route_distribution({}, metric, system_targets.get(metric))
        for metric in ROUTE_DISTRIBUTION_METRICS
    }


def _get_route_distribution_cached(
    db: Session, agency_name: str, window_start_iso: str, end_date: date_type, days: int
) -> dict[str, dict]:
    """TTL-cached wrapper around `_route_distribution_for_agency` (NOTES-141 review finding 3b).

    Keyed by `(agency_name, db identity, window_start, window_end)` --
    `db identity` via `src.ewt._db_identity` per the review's ask, PLUS
    `agency_name` as an additional disambiguator. A NEW, dedicated cache
    (`_route_distribution_cache`), not a reuse of `_live_metrics_cache` /
    `_window_metrics_cache`. Those two were the subject of a real
    cross-agency collision (two different database sessions sharing a
    cache keyed only by date/window, with no database-identity
    component), fixed in PR #236; this feature doesn't touch either of
    those two shared caches anywhere in its call graph.

    `agency_name` is not redundant with `db identity` in production --
    two real agencies always point at two distinct Postgres URLs -- but
    `_db_identity` renders EVERY SQLite `:memory:` engine as the literal
    string `"sqlite:///:memory:"` (verified directly), so two independent
    in-memory test databases standing in for "wmata" and "sfmta" collide
    on `db identity` alone. This repo's own test suite already documents
    that exact `_db_identity` limitation for other caches keyed the same
    way (see `tests/conftest.py`'s `_reset_ewt_schedule_caches`); rather
    than add a matching autouse reset fixture here, `agency_name` in the
    key sidesteps the collision at the source and stays correct for a
    hypothetical future misconfiguration where two real agencies
    genuinely share one physical database.

    Args:
        db: One agency's own open session.
        agency_name: The agency key (`"wmata"` / `"sfmta"`) this session
            belongs to.
        window_start_iso: ISO date string, the matched window's start
            (fixed per `AGENCY_COMPARISON_WINDOW_START`, included in the
            key mostly for clarity/future-proofing since it never
            actually varies today).
        end_date: The shared matched-window anchor.
        days: Window length in days.

    Returns:
        The same shape `_route_distribution_for_agency` returns.
    """
    cache_key = (agency_name, _db_identity(db), window_start_iso, end_date.isoformat())
    with _route_distribution_lock:
        cached = _route_distribution_cache.get(cache_key)
        if cached is not None:
            ts, value = cached
            if (time.monotonic() - ts) < _ROUTE_DISTRIBUTION_TTL_SEC:
                return value

    result = _route_distribution_for_agency(db, end_date, days)

    with _route_distribution_lock:
        _route_distribution_cache[cache_key] = (time.monotonic(), result)
    return result


def _old_method_wait_caveat(old_by_agency: dict[str, set[str]]) -> str:
    """Caveat naming the days the wait figures leave out, and whose they are (issue #312).

    Args:
        old_by_agency: Display name -> that agency's old-method ISO dates;
            at least one set is non-empty.
    """
    dates = sorted(set().union(*old_by_agency.values()))
    names = " and ".join(name for name, old in old_by_agency.items() if old)
    n = len(dates)
    span = f"on {dates[0]}" if n == 1 else f"between {dates[0]} and {dates[-1]}"
    return (
        f"Scheduled and excess wait leave out {n} day{'' if n == 1 else 's'} {span}, for every "
        f"agency shown. The stored wait figures for {names} on those days still count gaps "
        "longer than 120 minutes, which newer figures drop, so averaging them in would mix two "
        "methods."
    )


def get_agency_comparison_data(sessions: dict[str, Session]) -> dict:
    """Matched-window headline KPI comparison across agencies (PR #198).

    Reads each agency's own materialized `system_metrics_daily` table over
    the matched window [`AGENCY_COMPARISON_WINDOW_START`, today] and
    summarizes the five headline metrics (OTP, service-delivered, SWT,
    EWT, bunching) as a window mean plus a week-over-week delta.

    All agencies share one comparison anchor -- the *earlier* of the
    agencies' latest available dates -- so both columns are always
    comparing the same calendar days even when one agency's nightly batch
    is further behind than the other's. `wow_delta` is the mean of the 7
    days ending at the anchor minus the mean of the 7 days before that;
    it stays `None` until the matched window holds a full 14 days (the
    "deltas where the window allows" scope decision).

    Partial-quality days (see `AGENCY_COMPARISON_CAVEATS`) still
    contribute their real computed value to `window_mean` -- they are a
    confidence flag, not a null. `partial_days` reports the count so the
    frontend/caveats can disclose it.

    SWT and EWT use only days stored under the 120-minute headway cap
    (`src.ewt.ewt_old_method_dates`, issue #312). A day that is old-method
    for one agency is left out for all of them, so the columns still cover
    the same calendar days; `method_excluded_days` reports the count and a
    caveat names the dates. This includes `wow_delta`.

    Args:
        sessions: Mapping of agency name (matching a
            `config/agencies/<name>.yaml`) to an open SQLAlchemy Session
            bound to that agency's own database. Agencies the caller
            couldn't open a session for (e.g. no `SFMTA_DATABASE_URL` in
            a fresh dev environment) are simply absent from this dict --
            the function degrades to whatever agencies it was given.

    Returns:
        Dict with `window_start` (ISO date), `window_end` (ISO date of
        the shared anchor, or `None` if no agency has any data in the
        window), `agencies` (list of `{agency, display_name, metrics,
        service_level, route_distribution}` -- `metrics` keyed by
        `AGENCY_COMPARISON_METRICS` with `{window_mean, wow_delta,
        days_included, partial_days, method_excluded_days}` each,
        including the `swt` key
        (the scheduled-wait counterpart to `ewt`); `service_level` a
        `{median_headway_seconds, pct_at_most_15min, n_headways}` dict
        from `src.service_level.service_level_for_agency`, degraded to
        all-null/zero on fetch failure; `route_distribution` (NOTES-141)
        keyed by `ROUTE_DISTRIBUTION_METRICS` -- see that constant's
        module comment for shape -- or bare `None` on an unexpected
        compute failure, same failure-isolation contract as
        `service_level`. Like `window_mean`, `route_distribution`
        INCLUDES partial-quality days -- see the module comment above
        `ROUTE_DISTRIBUTION_METRICS`), and `caveats` (list of caveat
        strings for the UI footnotes).
    """
    from src.agency_config import load_agency_config
    from src.timezones import eastern_today

    today = eastern_today()
    start = AGENCY_COMPARISON_WINDOW_START
    start_iso = start.isoformat()
    today_iso = today.isoformat()

    rows_by_agency: dict[str, dict[str, SystemMetricsDaily]] = {}
    latest_dates: list[str] = []
    for agency_name, db in sessions.items():
        rows = (
            db.query(SystemMetricsDaily)
            .filter(
                SystemMetricsDaily.service_date >= start_iso,
                SystemMetricsDaily.service_date <= today_iso,
            )
            .all()
        )
        by_date = {row.service_date: row for row in rows}
        rows_by_agency[agency_name] = by_date
        if by_date:
            latest_dates.append(max(by_date))

    # Shared anchor: the earlier of the agencies' latest available dates,
    # so a lagging nightly batch on one agency doesn't pull the other
    # agency's week-over-week window off the shared calendar days.
    anchor_iso = min(latest_dates) if latest_dates else None
    anchor = date_type.fromisoformat(anchor_iso) if anchor_iso else None

    # Days whose stored wait figures predate the headway cap, per agency
    # (keyed by display name for the caveat) and pooled across agencies.
    old_by_agency = {
        load_agency_config(agency_name).display_name: ewt_old_method_dates(
            sessions[agency_name],
            {
                d: row.computed_at
                for d, row in by_date.items()
                if d <= anchor_iso and (row.ewt_seconds is not None or row.swt_seconds is not None)
            },
        )
        for agency_name, by_date in rows_by_agency.items()
        if anchor_iso is not None
    }
    old_method_dates = set().union(*old_by_agency.values())

    agencies_out = []
    for agency_name, by_date in rows_by_agency.items():
        cfg = load_agency_config(agency_name)
        # Clip to the shared anchor: `by_date` can hold rows past it
        # whenever this agency's own nightly batch ran further ahead than
        # the laggard that set the anchor. Every per-metric aggregate
        # below (window_mean, days_included, partial_days) must iterate
        # only the clipped set -- otherwise the two agencies silently
        # average different calendar day sets while `window_end` (and the
        # page header built from it) claims a single matched window.
        clipped_dates = [d for d in by_date if anchor_iso is not None and d <= anchor_iso]
        metrics_out = {}
        for metric in AGENCY_COMPARISON_METRICS:
            column = _METRIC_TO_COLUMN[metric]
            excluded = old_method_dates if metric in _CAP_SENSITIVE_METRICS else set()
            metric_dates = [d for d in clipped_dates if d not in excluded]
            values = [getattr(by_date[d], column) for d in metric_dates]
            partial_days = sum(
                1
                for d in metric_dates
                if getattr(by_date[d], column) is not None and by_date[d].data_quality == "partial"
            )

            wow_delta = None
            if anchor is not None:
                current_slice = [anchor - timedelta(days=i) for i in range(7)]
                prior_slice = [anchor - timedelta(days=i) for i in range(7, 14)]
                # Only compute a delta once the full 14-day comparison
                # sits inside the matched window -- otherwise the "prior"
                # slice would reach before data collection began.
                if prior_slice[-1] >= start:
                    current_values = [
                        getattr(by_date[d.isoformat()], column)
                        for d in current_slice
                        if d.isoformat() in by_date and d.isoformat() not in excluded
                    ]
                    prior_values = [
                        getattr(by_date[d.isoformat()], column)
                        for d in prior_slice
                        if d.isoformat() in by_date and d.isoformat() not in excluded
                    ]
                    current_mean = _mean_skip_null(current_values)
                    prior_mean = _mean_skip_null(prior_values)
                    if current_mean is not None and prior_mean is not None:
                        wow_delta = current_mean - prior_mean

            metrics_out[metric] = {
                "window_mean": _mean_skip_null(values),
                "wow_delta": wow_delta,
                "days_included": sum(1 for v in values if v is not None),
                "partial_days": partial_days,
                "method_excluded_days": sum(
                    1
                    for d in clipped_dates
                    if d in excluded and getattr(by_date[d], column) is not None
                ),
            }

        # Daytime service level (NOTES-115): live from current GTFS via the
        # module-cached schedule fetch. Degrade to a null block on any
        # failure (e.g. a dev DB with no GTFS loaded) rather than failing
        # the whole comparison payload.
        try:
            from src.service_level import service_level_for_agency

            service_level = service_level_for_agency(sessions[agency_name])
        except Exception:
            service_level = {
                "median_headway_seconds": None,
                "pct_at_most_15min": None,
                "n_headways": 0,
            }

        # Route-level OTP / service_delivered distributions (NOTES-141),
        # additive to the existing envelope -- see the module comment
        # above `ROUTE_DISTRIBUTION_METRICS` for the scope/threshold/
        # bucket rationale. Computed over the same shared anchor as every
        # other figure on this page; degrades to the null block (real
        # thresholds, zero routes) when there's no shared anchor at all,
        # and to a bare `None` on any unexpected compute failure -- the
        # same failure-isolation contract `service_level` above uses: a
        # distribution bug must not 500 the whole `/api/agency-comparison`
        # response, which `CompareStrip.jsx` on the Overview page also
        # calls.
        if anchor is not None:
            window_days = (anchor - start).days + 1
            try:
                route_distribution = _get_route_distribution_cached(
                    sessions[agency_name], agency_name, start_iso, anchor, window_days
                )
            except Exception:
                route_distribution = None
        else:
            route_distribution = _empty_route_distribution()

        agencies_out.append(
            {
                "agency": agency_name,
                "display_name": cfg.display_name,
                "metrics": metrics_out,
                "service_level": service_level,
                "route_distribution": route_distribution,
            }
        )

    return {
        "window_start": start_iso,
        "window_end": anchor_iso,
        "agencies": agencies_out,
        "caveats": list(AGENCY_COMPARISON_CAVEATS)
        + ([_old_method_wait_caveat(old_by_agency)] if old_method_dates else []),
    }


# ---------------------------------------------------------------------------
# Biggest contributors view (NOTES-39): rank routes by absolute impact on
# system underperformance, not by raw worst percentage.
#
# Contribution formula (from NOTES-39):
#     contribution_score = (baseline - actual) * scheduled_trips
# for higher-is-better metrics (OTP, service-delivered) — sign-flipped for
# lower-is-better metrics (EWT, bunching) so a positive score always means
# "this route is dragging the system down."
#
# Reference value is the route's configured target from
# `config/route_targets.yaml` when set (PR #99), otherwise the system's
# window-mean from `system_metrics_daily` (`baseline_value`). Each row
# reports `reference_source` so the frontend can disclose which was used.
#
# `scheduled_trips_in_window` is computed from GTFS `trips` joined to
# `calendar` for the route's day_type, then weighted by the count of days of
# that day_type in the window. We deliberately do NOT use
# `route_service_profile.scheduled_trips`: that field stores trunk-stop
# arrivals at a single unidirectional stop, useful for headway/frequency
# classification but ~half the actual trip count on bidirectional routes
# (would inflate the volume proxy by ~2x). Same reasoning as
# `src/service_delivered.py`.
#
# Window semantics for `route_value` (NOTES-123 — all four metrics are
# genuine `days`-window figures, not single-day snapshots):
#   - OTP: window-mean computed live from `stop_events` via
#     `_route_otp_window_mean` (one per-day OTP per date in the window,
#     averaged with null-skip).
#   - service_delivered / EWT / bunching: pooled sufficient statistics
#     across the window via `get_live_metrics_for_window` (the same
#     machinery the 7-day scorecard uses).
#
# `baseline_value`, `days_included`, and both `route_value` paths all
# anchor on the same date, `_latest_service_date_with_stop_events`
# (falling back to `eastern_today()` only when no stop_events exist
# anywhere yet). A prior version anchored the OTP/baseline/days_included
# trio on `eastern_today()` while the pooled path anchored on the latest
# derived service_date — two "30-day" windows that didn't even cover the
# same 30 calendar days (NOTES-123 review finding 4).
#
# Every path excludes dates flagged `data_quality='partial'` in
# `system_metrics_daily` — a collection-outage day's thin sample would
# otherwise stand in for (OTP's single-day case) or disproportionately
# swing (EWT's squared-gap formula) an entire window of signal.
# `_partial_service_dates_in_window` is the shared source of truth;
# `_compute_live_metrics_for_window_uncached` applies it to `dates` up
# front, before any read tier (cache / overlay / live compute) is
# consulted — NOT inside `_read_overlay_for_dates`, which would make a
# partial date's absence indistinguishable from "not materialized yet"
# and send it through the live-compute fallback instead (review findings
# 1-3).
#
# `baseline_value` always uses the window-mean from `system_metrics_daily`
# regardless of metric, since that table holds all four metrics per day —
# same exclusion and now the same anchor, so `route_value` and
# `baseline_value` are genuinely symmetric window figures for every
# metric. `days_included` on the response is the count of dates that
# actually fed `baseline_value` (`_system_baseline_for_window`'s real
# denominator), not `days` minus the partial-flagged count (review
# finding 5).
# ---------------------------------------------------------------------------

_CONTRIBUTORS_TTL_SEC = 60.0
# Keyed `(db_identity, metric, days, anchor_key)` (NOTES-139 review
# finding 1) so `?agency=sfmta` and the default WMATA request never
# share an entry.
_contributors_cache: dict[tuple[str, str, int, str], tuple[float, dict]] = {}
_contributors_lock = Lock()

# `metric → (column-on-system-table, higher_is_better)`. The frontend uses
# `metric` as the toggle value; the backend uses both fields here.
_CONTRIBUTORS_METRIC_CONFIG: dict[str, tuple[str, bool]] = {
    "otp": ("otp_percentage", True),
    "service_delivered": ("service_delivered_ratio", True),
    "ewt": ("ewt_seconds", False),
    "bunching": ("bunching_rate", False),
}


def _system_baseline_for_window(
    db: Session, metric_column: str, end_date: date_type, days: int
) -> tuple[float | None, int]:
    """Mean of `system_metrics_daily.<metric_column>` over the past `days` days.

    Skips null rows and partial-quality rows (days with no data or partial
    ingest) so a single incomplete day doesn't poison the mean. Returns
    `(None, 0)` when no rows in the window have a non-null value (fresh
    DB, or the materialization pipeline hasn't run).

    Returns `(mean, count)` — `count` is the number of dates that actually
    fed the mean (`data_quality='complete'` with a non-null value), the
    same set the query filters to. The contributors envelope's
    `days_included` field reuses this count (NOTES-123 review finding 5)
    instead of `days` minus the partial-flagged count, which silently
    treated every date with no `system_metrics_daily` row at all — not
    just partial ones — as "included."
    """
    start_iso = (end_date - timedelta(days=days - 1)).isoformat()
    end_iso = end_date.isoformat()
    rows = (
        db.query(getattr(SystemMetricsDaily, metric_column))
        .filter(
            SystemMetricsDaily.service_date >= start_iso,
            SystemMetricsDaily.service_date <= end_iso,
            getattr(SystemMetricsDaily, metric_column).isnot(None),
            SystemMetricsDaily.data_quality == "complete",
        )
        .all()
    )
    values = [row[0] for row in rows if row[0] is not None]
    if not values:
        return None, 0
    return sum(values) / len(values), len(values)


def _partial_service_dates_in_window(db: Session, end_date: date_type, days: int) -> set[str]:
    """ISO service dates in `[end_date-days+1, end_date]` flagged `data_quality='partial'`.

    Reads `system_metrics_daily` — the same day-set `get_system_trend_data`
    excludes from its prior-window mean. Shared by the per-route window
    means below and the contributors envelope's `days_included` field
    (NOTES-123) so every window-mean consumer treats a thin-collection day
    the same way.
    """
    start_iso = (end_date - timedelta(days=days - 1)).isoformat()
    end_iso = end_date.isoformat()
    rows = (
        db.query(SystemMetricsDaily.service_date)
        .filter(
            SystemMetricsDaily.service_date >= start_iso,
            SystemMetricsDaily.service_date <= end_iso,
            SystemMetricsDaily.data_quality == "partial",
        )
        .all()
    )
    return {row[0] for row in rows}


def _route_otp_window_mean(
    db: Session,
    route_id: str,
    end_date: date_type,
    days: int,
    partial_dates: set[str] | None = None,
) -> float | None:
    """Mean of per-day OTP for one route over the window.

    Skips dates with no observations so a single empty day doesn't
    poison the mean, and skips dates flagged `data_quality='partial'`
    in `system_metrics_daily` (NOTES-123) so a collection-outage day's
    thin, unrepresentative daily rate doesn't skew the mean either.
    Returns None when no day in the window has any qualifying proximity
    stop_events — the route either didn't run or the derivation pipeline
    hasn't materialized events yet.

    Source is proximity `stop_events.deviation_sec` bucketed via the WMATA
    OTP window — same path as `_compute_otp_per_day_with_filters` and
    `_system_otp_series`. Mean-of-daily-percentages (not pooled) so the
    route value stays comparable to the system baseline computed by
    `_system_baseline_for_window`, which also averages per-day rates.

    `partial_dates` — precomputed via `_partial_service_dates_in_window` —
    lets a caller iterating every route share one query across the whole
    call instead of each route re-querying the identical window (NOTES-123
    review finding 8: this was ~126 identical queries per OTP contributors
    build). Computed internally when not supplied, for standalone callers.
    """
    start_date = end_date - timedelta(days=days - 1)
    by_date = _compute_otp_per_day_with_filters(db, route_id, start_date, end_date, ALL_HOURS)
    if partial_dates is None:
        partial_dates = _partial_service_dates_in_window(db, end_date, days)
    values = [v for d, v in by_date.items() if v is not None and d not in partial_dates]
    if not values:
        return None
    return sum(values) / len(values)


def _scheduled_trips_per_service_id(db: Session) -> dict[tuple[str, str], int]:
    """Distinct current-snapshot trip_ids per `(route_id, service_id)`.

    One grouped query; callers pair it with the per-date service-id sets
    from `scheduled_service_ids_for_date` to total scheduled trips.
    Counts both directions - a delivered round-trip is two trips.
    """
    rows = (
        db.query(Trip.route_id, Trip.service_id, func.count(func.distinct(Trip.trip_id)))
        .filter(Trip.is_current)
        .group_by(Trip.route_id, Trip.service_id)
        .all()
    )
    return {(route_id, service_id): int(count or 0) for route_id, service_id, count in rows}


def _scheduled_trips_in_window_by_route(
    db: Session, end_date: date_type, days: int
) -> dict[str, int]:
    """Total scheduled trips per route over the past `days` days.

    Date-aware (issue #293): for each date in the window the active
    service_ids come from `src/gtfs_calendar.py:scheduled_service_ids_for_date`
    (calendar flag + validity window + calendar_dates exceptions), so a
    feed carrying two schedule periods counts each date against only the
    period in force, and calendar_dates-only feeds (SFMTA) resolve
    correctly. Service-id sets are resolved once per distinct date (not
    per route) and the trip counts come from a single grouped query.
    """
    trips_by_route_service = _scheduled_trips_per_service_id(db)
    services_by_route: dict[str, dict[str, int]] = defaultdict(dict)
    for (route_id, service_id), count in trips_by_route_service.items():
        services_by_route[route_id][service_id] = count

    # How many window dates each service_id is active on.
    service_day_counts: dict[str, int] = defaultdict(int)
    start_date = end_date - timedelta(days=days - 1)
    cur = start_date
    while cur <= end_date:
        for service_id in scheduled_service_ids_for_date(db, cur):
            service_day_counts[service_id] += 1
        cur += timedelta(days=1)

    out: dict[str, int] = {}
    for route_id, services in services_by_route.items():
        total = sum(count * service_day_counts.get(sid, 0) for sid, count in services.items())
        if total:
            out[route_id] = total
    return out


def _contributors_uncached(
    db: Session,
    metric: str,
    days: int,
    as_of_date: date_type | None = None,
    agency: str = "wmata",
) -> dict:
    """Compute the contributors payload for one metric / window.

    `agency` (PR #242 review finding 6) is forwarded to `get_live_metrics_for_window`
    (EWT's cell-hour gate lookup) and to `get_target` below (the per-route
    override, which must never apply a WMATA route_id's override to a
    same-numbered route on another agency — mirrors the `/api/routes` /
    `/api/routes/{id}` fix in `src/route_targets.py`).

    `route_value` is a genuine `days`-window figure for every metric: OTP
    averages per-day percentages (`_route_otp_window_mean`); service_delivered,
    EWT, and bunching pool sufficient statistics across the window
    (`get_live_metrics_for_window`) the same way the scorecard does. Every
    window figure here — `baseline_value`, `days_included`, and both
    `route_value` paths — anchors on the same date: `as_of_date` when given,
    otherwise `_latest_service_date_with_stop_events` (falling back to
    `eastern_today()` only when no stop_events exist anywhere yet, in
    which case the pooled SD/EWT/bunching call is skipped entirely rather
    than paying for a live compute over nothing). `as_of_date` (PR #219
    review finding 1) lets a caller anchor on a specific date instead of
    always "the latest week" — the system weekly narrative script uses it
    so its contributors sections describe the same window as the
    narrative's `--as-of` summary rather than silently drifting to
    whatever `stop_events` extends to. NOTES-123 review finding
    4: before this, `baseline_value`/`days_included`/OTP anchored on
    `eastern_today()` while the pooled path anchored on the latest
    service_date with stop_events — two 30-day windows that could share as
    few as 25 of their 30 calendar days. All four also exclude dates
    flagged `data_quality='partial'` in `system_metrics_daily`
    (`_partial_service_dates_in_window`) — a collection-outage day's thin
    observation count would otherwise stand in for (OTP) or
    disproportionately swing (EWT's squared-gap formula) an entire
    window's worth of signal.

    Returns `{metric, days, days_included, baseline_value, contributors}`
    where `contributors` is a list ranked by `contribution_score` desc
    (most-dragging routes first). Routes without enough data to score
    (route_value or baseline missing) are dropped, not listed.
    `days_included` is the count of dates that actually fed
    `baseline_value` — `data_quality='complete'` rows with a non-null
    value for this metric (NOTES-123 review finding 5) — not `days` minus
    the partial-flagged count, which silently counted every date with no
    `system_metrics_daily` row at all (not just partial ones) as
    included. This is the same "days that actually contributed a value"
    meaning as `days_included` on the agency-comparison payload (review
    finding 9), though the eligibility differs by design: agency
    comparison keeps partial days in its mean (flagged separately via
    `partial_days`) while this endpoint excludes them outright.
    """
    if metric not in _CONTRIBUTORS_METRIC_CONFIG:
        raise ValueError(f"Unsupported contributors metric: {metric}")
    metric_column, higher_is_better = _CONTRIBUTORS_METRIC_CONFIG[metric]

    from src.timezones import eastern_today

    anchor_date = _latest_service_date_with_stop_events(db)
    if as_of_date is not None:
        end_date = as_of_date
    else:
        end_date = anchor_date or eastern_today()

    # System window-mean baseline. Per-row reference comes from either
    # the route's configured target (PR #99) or this baseline as fallback.
    baseline_value, days_included = _system_baseline_for_window(db, metric_column, end_date, days)

    # Partial-flagged dates in the window (NOTES-123) -- computed once and
    # shared across every route's OTP call below instead of each route
    # re-querying the identical window (review finding 8).
    partial_dates = _partial_service_dates_in_window(db, end_date, days)

    # Volume proxy: total scheduled trips per route over the window.
    sched_trips_by_route = _scheduled_trips_in_window_by_route(db, end_date, days)

    # Per-route metric values, all genuine `days`-window figures (see
    # docstring above for the two computation paths).
    routes = db.query(Route).filter(Route.is_current).all()
    route_short_names = {r.route_id: r.route_short_name for r in routes}
    route_long_names = {r.route_id: r.route_long_name for r in routes}

    route_values: dict[str, float | None] = {}
    if metric == "otp":
        for r in routes:
            route_values[r.route_id] = _route_otp_window_mean(
                db, r.route_id, end_date, days, partial_dates=partial_dates
            )
    else:
        # service_delivered / EWT / bunching: pooled over the window,
        # same anchor as above. Skipped entirely (not a live compute over
        # an empty DB) when there are no stop_events anywhere yet.
        windowed = (
            get_live_metrics_for_window(db, end_date, days, agency=agency) if anchor_date else {}
        )
        for r in routes:
            metrics_bundle = windowed.get(r.route_id)
            fields = _live_metric_fields(metrics_bundle)
            if metric == "service_delivered":
                route_values[r.route_id] = fields.get("service_delivered_ratio")
            elif metric == "ewt":
                route_values[r.route_id] = fields.get("ewt_seconds")
            elif metric == "bunching":
                route_values[r.route_id] = fields.get("bunching_rate")

    # NOTES-47: per-route target replaces the system baseline as the
    # comparison reference whenever one is configured. The `reference_value`
    # field on each row is the value actually used to compute the gap —
    # equal to the route's target if set, otherwise the system baseline.
    # `baseline_value` on the envelope stays the system window mean so the
    # frontend can still render the "system baseline" annotation.
    contributors: list[dict] = []
    # Score against a row's effective reference (target or baseline). If
    # neither is available we drop the row — there's nothing to compare to.
    for route_id, route_value in route_values.items():
        if route_value is None:
            continue
        scheduled_trips = sched_trips_by_route.get(route_id, 0)
        if scheduled_trips <= 0:
            # No GTFS schedule for the window → no volume to weight by.
            # Drop rather than list with a 0 score; surfacing it would
            # rank it dead-last for every metric and add visual noise.
            continue
        per_route_target = get_target(route_id, metric, agency)
        if per_route_target is not None:
            reference_value = per_route_target
            reference_source = "target"
        elif baseline_value is not None:
            reference_value = baseline_value
            reference_source = "baseline"
        else:
            # Neither a target nor a baseline — skip rather than score
            # against nothing.
            continue
        gap = reference_value - route_value
        # Sign convention: positive `contribution_score` = "dragging the
        # system down." For higher-is-better metrics, that's when route
        # is below the reference (gap > 0). For lower-is-better metrics,
        # that's when route is above the reference (gap < 0), so we flip.
        score = gap * scheduled_trips if higher_is_better else (-gap) * scheduled_trips
        contributors.append(
            {
                "route_id": route_id,
                "route_short_name": route_short_names.get(route_id),
                "route_long_name": route_long_names.get(route_id),
                "metric": metric,
                "baseline_value": baseline_value,
                "target_value": per_route_target,
                "reference_value": reference_value,
                "reference_source": reference_source,
                "route_value": route_value,
                "scheduled_trips": scheduled_trips,
                "contribution_score": score,
            }
        )

    # Sort by contribution_score desc — biggest draggers first. Negative
    # scores (route is *better* than baseline) sort below zero-volume drops.
    contributors.sort(key=lambda c: c["contribution_score"], reverse=True)

    # System-default target (NOTES-47) for this metric — the frontend
    # surfaces it as the reference annotation alongside `baseline_value`.
    # Per-row `target_value` may differ if a route has an override.
    system_target_value = get_system_targets().get(metric)

    return {
        "metric": metric,
        "days": days,
        "days_included": days_included,
        "baseline_value": baseline_value,
        "system_target_value": system_target_value,
        "higher_is_better": higher_is_better,
        "contributors": contributors,
    }


def get_route_contributors(
    db: Session,
    metric: str = "otp",
    days: int = 30,
    as_of_date: date_type | None = None,
    agency: str = "wmata",
) -> dict:
    """Cached-by-(metric, days, anchor) wrapper for the contributors view.

    `agency` (PR #242 review finding 6) is forwarded to `_contributors_uncached`
    on a cache miss — not part of `cache_key` below since it's a 1:1
    function of `_db_identity(db)`, which the key already includes.

    See module comment above for the contribution formula and baseline
    semantics. Cache key includes the window's anchor so the cache rolls
    naturally at the service-day boundary for the default (`None`) anchor.
    The default and explicit-`as_of_date` branches are keyed with distinct
    prefixes (`"latest:..."` vs the bare date string) even though both hold
    an ISO date — a bare `eastern_today().isoformat()` key would otherwise
    collide with an explicit `as_of_date` equal to today, even though the
    two compute different `end_date`s (`_latest_service_date_with_stop_events`
    vs `today`) whenever stop_events lags today, which is the normal case
    (PR #219 review finding 1). Every entry, default or explicit, still
    expires after `_CONTRIBUTORS_TTL_SEC`.

    Args:
        db: Database session.
        metric: One of `otp`, `service_delivered`, `ewt`, `bunching`.
        days: Length of the window in days (default: 30).
        as_of_date: Optional explicit window end date. When omitted
            (default), anchors on `_latest_service_date_with_stop_events` —
            existing callers see no behavior change. Pass this to anchor
            the window on a specific date instead (PR #219 review finding
            1 — the system weekly narrative script needs contributors
            anchored on its own `--as-of` window, not always "the latest
            week").

    Returns:
        Dict with `metric`, `days`, `baseline_value`, `higher_is_better`,
        and `contributors` (list ranked by `contribution_score` desc).
    """
    from src.timezones import eastern_today

    if as_of_date is not None:
        anchor_key = as_of_date.isoformat()
    else:
        anchor_key = f"latest:{eastern_today().isoformat()}"
    cache_key = (_db_identity(db), metric, days, anchor_key)
    with _contributors_lock:
        cached = _contributors_cache.get(cache_key)
        if cached is not None:
            ts, value = cached
            if (time.monotonic() - ts) < _CONTRIBUTORS_TTL_SEC:
                return value

    result = _contributors_uncached(db, metric, days, as_of_date=as_of_date, agency=agency)

    with _contributors_lock:
        _contributors_cache[cache_key] = (time.monotonic(), result)
    return result


def get_route_period_drilldown(db: Session, route_id: str, agency: str = "wmata") -> dict:
    """Per-time-period EWT and bunching for one route on its resolved anchor date.

    Surfaces the AM peak vs evening variance the headline scorecard collapses.
    Anchors via `_resolve_route_anchor_date` — the same route-scoped resolver
    `get_live_metrics_for_route_today` uses for the header KPIs (NOTES-117
    PR #199 review follow-up, finding 3) — so the drilldown's `service_date`
    always matches the header's `live_metrics_as_of_date` instead of
    independently anchoring on the system-wide latest date and potentially
    showing an empty breakdown under a populated header.

    Returns `{"error": ...}` if the route is missing. Returns empty `ewt` /
    `bunching` lists when the route has no stop_events anywhere yet.

    `agency` (PR #242 review finding 5) is forwarded to
    `compute_ewt_for_route_date`'s cell-hour gate lookup, and sets the zone
    arrivals are bucketed in. The schedule side is the one in force on the
    anchor date, as for the header KPIs.
    """
    route = db.query(Route).filter(Route.route_id == route_id, Route.is_current).first()
    if not route:
        return {"error": f"Route {route_id} not found"}

    service_date = _resolve_route_anchor_date(db, route_id, agency)
    if service_date is None:
        return {
            "route_id": route_id,
            "service_date": None,
            "day_type": None,
            "ewt": [],
            "bunching": [],
        }

    snapshot_id = _gtfs_snapshot_for_live_date(db, service_date, agency)
    tz_name = _agency_timezone(agency)
    ewt_rows = compute_ewt_for_route_date(
        db, route_id, service_date, tz_name=tz_name, agency=agency, gtfs_snapshot_id=snapshot_id
    )
    bunching_rows = compute_bunching_for_route_date(
        db, route_id, service_date, tz_name=tz_name, gtfs_snapshot_id=snapshot_id
    )

    return {
        "route_id": route_id,
        "service_date": service_date.isoformat(),
        "day_type": _day_type_for(service_date),
        "ewt": [
            {
                "time_period": r["time_period"],
                "ewt_seconds": sanitize_float(r["ewt_seconds"]),
                "awt_seconds": sanitize_float(r["awt_seconds"]),
                "swt_seconds": sanitize_float(r["swt_seconds"]),
                "n_observed_headways": r["n_observed_headways"],
                "n_scheduled_headways": r["n_scheduled_headways"],
                "coverage_ratio": sanitize_float(r["coverage_ratio"]),
                "frequent_cell_hours": r["frequent_cell_hours"],
            }
            for r in ewt_rows
        ],
        "bunching": [
            {
                "time_period": r["time_period"],
                "bunching_rate": sanitize_float(r["bunching_rate"]),
                "bunching_count": r["bunching_count"],
                "total_headways": r["total_headways"],
            }
            for r in bunching_rows
        ],
    }


def get_route_time_period_summary(db: Session, route_id: str, days: int = 7) -> dict:
    """
    Get performance metrics by time of day

    Returns OTP and headway broken down by time periods (AM Peak, Midday, PM Peak, etc.)
    for display on the route detail page.

    Currently unwired: no caller imports this from `api/main.py` — the
    corresponding `GET /api/routes/{route_id}/time-periods` route is
    guarded to always raise `HTTPException(501)` instead (see PR #197,
    NOTES-114). Do not re-wire it without first fixing the underlying
    issue: it drives `calculate_time_period_otp`, which runs an
    uncapped multi-day `VehiclePosition` query with per-row Python
    loops directly inside this synchronous call path; invoking that
    from an `async def` handler blocks the API event loop.

    Args:
        db: Database session
        route_id: Route identifier (e.g., 'C51')
        days: Number of days to analyze (default: 7)

    Returns:
        Performance metrics grouped by time period
    """
    end_time = utcnow_naive()
    start_time = end_time - timedelta(days=days)

    # Use existing time period OTP function
    result = calculate_time_period_otp(db, route_id, start_time=start_time, end_time=end_time)

    return {
        "route_id": route_id,
        "days": days,
        "periods": result.get("periods", {}),
        "thresholds": result.get("thresholds", {}),
    }


def _utc_naive_to_local_iso(value, tz_name: str):
    """Convert a naive-UTC datetime to an ISO8601 string in ``tz_name`` local time.

    Reads as a naive UTC value (the storage convention from `src/timezones.py`),
    converts to the agency's zone, then drops the tzinfo so the serialized
    string is "YYYY-MM-DDTHH:MM:SS" in local time. Returns None if `value` is
    None.
    """
    if value is None:
        return None
    from src.timezones import UTC

    aware_utc = value.replace(tzinfo=UTC)
    return aware_utc.astimezone(ZoneInfo(tz_name)).replace(tzinfo=None).isoformat()


def _utc_naive_to_local_hhmm(value, tz_name: str):
    """Convert a naive-UTC datetime to a HH:MM string in ``tz_name`` local time.

    Used for the recent-runs row summaries where seconds are noise. Returns
    None if `value` is None.
    """
    if value is None:
        return None
    from src.timezones import UTC

    aware_utc = value.replace(tzinfo=UTC)
    return aware_utc.astimezone(ZoneInfo(tz_name)).strftime("%H:%M")


def get_run_deviations(db: Session, run_id: int, tz_name: str) -> dict | None:
    """Return one run's per-stop schedule deviations, joined with stop names.

    The list is one row per scheduled stop on the run's trip, ordered by
    stop_sequence. Actual / deviation are populated where a `stop_events` row
    exists for (service_date, trip_id, stop_sequence) on the run's source;
    otherwise they're null so the chart can render gaps cleanly.

    Reads from `stop_events` directly — this is a per-row read, not a metric
    computation, so the pre-aggregation rule in CLAUDE.md doesn't apply.

    Times are serialized in ``tz_name``, the agency's zone; it has no default
    so a caller can't show another agency's runs in Eastern by omission.

    Returns None if the run_id is not found.
    """
    run = db.query(Run).filter(Run.id == run_id).first()
    if run is None:
        return None

    # Pull the trip's scheduled stops from current GTFS as the spine. Trip
    # is direction-anchored to the run, so joining stops by stop_id is safe
    # (the stop_id-not-direction-unique gotcha doesn't bite here).
    sched_rows = (
        db.query(
            StopTime.stop_sequence,
            StopTime.stop_id,
            Stop.stop_name,
            StopTime.arrival_time,
        )
        .join(Stop, (Stop.stop_id == StopTime.stop_id) & Stop.is_current)
        .filter(StopTime.trip_id == run.trip_id, StopTime.is_current)
        .order_by(StopTime.stop_sequence)
        .all()
    )

    # Pull the run's observed stop_events keyed by stop_sequence. Filter by
    # source so we don't blend trip_update and proximity rows for the same
    # (run, stop) — Run rows are per-source, so the right source is the run's.
    event_rows = (
        db.query(StopEvent)
        .filter(
            StopEvent.service_date == run.service_date,
            StopEvent.trip_id == run.trip_id,
            StopEvent.source == run.source,
        )
        .all()
    )
    events_by_seq = {e.stop_sequence: e for e in event_rows}

    # Headsign for the header — pulled live from current GTFS Trip.
    trip = db.query(Trip).filter(Trip.trip_id == run.trip_id, Trip.is_current).first()

    deviations = []
    for stop_sequence, stop_id, stop_name, _arrival_time in sched_rows:
        event = events_by_seq.get(stop_sequence)
        scheduled_iso = (
            _utc_naive_to_local_iso(event.scheduled_arrival_ts, tz_name)
            if event is not None
            else None
        )
        actual_iso = (
            _utc_naive_to_local_iso(event.observed_arrival_ts, tz_name)
            if event is not None
            else None
        )
        deviation_sec = event.deviation_sec if event is not None else None
        deviations.append(
            {
                "stop_sequence": stop_sequence,
                "stop_id": stop_id,
                "stop_name": stop_name,
                "scheduled": scheduled_iso,
                "actual": actual_iso,
                "deviation_sec": deviation_sec,
            }
        )

    return {
        "run_id": run.id,
        "service_date": run.service_date,
        "trip_id": run.trip_id,
        "route_id": run.route_id,
        "direction_id": run.direction_id,
        "source": run.source,
        "vehicle_id": run.vehicle_id,
        "trip_headsign": trip.trip_headsign if trip else None,
        # block_id (NOTES-45) — surface so the per-run page can link to the
        # block timeline (`/blocks/:blockId`) for cascade-vs-incidental
        # context. Null when the trip predates the current GTFS snapshot or
        # has no block assigned.
        "block_id": trip.block_id if trip else None,
        "stops_scheduled": run.stops_scheduled,
        # stops_observable is the per-source structural ceiling — see
        # `Run.stops_observable` doc. Surfaced alongside stops_scheduled so
        # UI completeness checks can avoid the trip_update 1-stop bias.
        "stops_observable": run.stops_observable,
        "stops_observed": run.stops_observed,
        "first_obs_ts": _utc_naive_to_local_iso(run.first_obs_ts, tz_name),
        "last_obs_ts": _utc_naive_to_local_iso(run.last_obs_ts, tz_name),
        "dev_p50_sec": run.dev_p50_sec,
        "dev_p95_sec": run.dev_p95_sec,
        "deviations": deviations,
    }


def _route_recent_runs_service_date(db: Session, route_id: str):
    """Pick the service_date for the recent-runs list.

    Today's runs if any exist (early-day or just-aggregated case), otherwise
    the latest service_date that has runs for the route. Returns None when
    the route has no aggregated runs at all.
    """
    from src.timezones import eastern_today

    today_iso = eastern_today().isoformat()
    today_count = (
        db.query(func.count(Run.id))
        .filter(Run.route_id == route_id, Run.service_date == today_iso)
        .scalar()
    )
    if today_count and today_count > 0:
        return today_iso

    latest = db.query(func.max(Run.service_date)).filter(Run.route_id == route_id).scalar()
    return latest


def get_route_recent_runs(db: Session, route_id: str, tz_name: str, limit: int = 25) -> dict:
    """Return up to `limit` recent runs for a route on its latest run-bearing date.

    "Latest run-bearing date" is today if there are runs for today, else the
    most recent service_date with any runs for the route — so the list is
    populated from page-load on a fresh service day even when today's
    aggregation hasn't run yet. Each row carries the per-trip headsign (joined
    from current GTFS) and the run-summary fields stored on the `runs` table.
    Start/end times are HH:MM in ``tz_name``, the agency's zone.

    Returns `{"error": ...}` if the route is not found.
    """
    route = db.query(Route).filter(Route.route_id == route_id, Route.is_current).first()
    if not route:
        return {"error": f"Route {route_id} not found"}

    service_date = _route_recent_runs_service_date(db, route_id)
    if service_date is None:
        return {
            "route_id": route_id,
            "service_date": None,
            "runs": [],
        }

    # When both proximity and trip_update runs exist for the same (date, trip),
    # collapse to one row per trip — the user wants "trips run today", not
    # "source-rows derived". Prefer trip_update because its destination
    # observation rate is materially higher (see Run docstring "Source
    # asymmetry") which means run summaries are more complete.
    rows = (
        db.query(Run)
        .filter(Run.route_id == route_id, Run.service_date == service_date)
        .order_by(Run.first_obs_ts.desc().nullslast(), Run.id.desc())
        .all()
    )

    by_trip: dict[str, Run] = {}
    for r in rows:
        existing = by_trip.get(r.trip_id)
        if existing is None:
            by_trip[r.trip_id] = r
            continue
        # Keep the trip_update one if both sources have a row.
        if r.source == "trip_update" and existing.source != "trip_update":
            by_trip[r.trip_id] = r

    chosen_runs = list(by_trip.values())
    chosen_runs.sort(
        key=lambda r: (r.first_obs_ts is None, r.first_obs_ts),
        reverse=True,
    )
    chosen_runs = chosen_runs[:limit]

    # Batch-fetch headsigns + block_ids for the relevant trips. `block_id` is
    # surfaced (NOTES-45) so the recent-runs row can hyperlink to the block
    # timeline view (`/blocks/:blockId`), where a run's lateness is shown
    # alongside the chained sibling trips on the same vehicle.
    trip_ids = [r.trip_id for r in chosen_runs]
    headsigns: dict[str, str] = {}
    block_ids: dict[str, str | None] = {}
    if trip_ids:
        for trip in (
            db.query(Trip.trip_id, Trip.trip_headsign, Trip.block_id)
            .filter(Trip.trip_id.in_(trip_ids), Trip.is_current)
            .all()
        ):
            headsigns[trip.trip_id] = trip.trip_headsign
            block_ids[trip.trip_id] = trip.block_id

    return {
        "route_id": route_id,
        "service_date": service_date,
        "runs": [
            {
                "run_id": r.id,
                "trip_id": r.trip_id,
                "direction_id": r.direction_id,
                "source": r.source,
                "vehicle_id": r.vehicle_id,
                "headsign": headsigns.get(r.trip_id),
                "block_id": block_ids.get(r.trip_id),
                "start_time": _utc_naive_to_local_hhmm(r.first_obs_ts, tz_name),
                "end_time": _utc_naive_to_local_hhmm(r.last_obs_ts, tz_name),
                "stops_scheduled": r.stops_scheduled,
                "stops_observable": r.stops_observable,
                "stops_observed": r.stops_observed,
                "dev_p50_sec": r.dev_p50_sec,
                "dev_p95_sec": r.dev_p95_sec,
                "origin_dev_sec": r.origin_dev_sec,
                "destination_dev_sec": r.destination_dev_sec,
            }
            for r in chosen_runs
        ],
    }


# ---------------------------------------------------------------------------
# Stop-level diagnostic (NOTES-40)
#
# `compute_route_stop_diagnostics` answers the "where on the route do trips
# slip?" question by aggregating `stop_events` per (direction_id, stop_id)
# along the route's canonical stop sequence. Output is a list of stops
# ordered (direction_id ASC, stop_sequence ASC) — origin-to-destination per
# direction — with median/p95 deviation, OTP%, skip%, observation counts.
#
# --- (route_id, direction_id, stop_id) grouping rule (load-bearing) ---
# Per the CLAUDE.md gotcha: most WMATA stops are split by direction (NB and
# SB are different stop_ids on opposite sides of a street), but termini,
# layover bays, and some hubs serve both directions under one stop_id.
# Grouping by (route_id, stop_id) alone silently double-counts at those
# shared stops and produces metrics that look ~2x too tight. The query
# groups strictly by (direction_id, stop_id), and the canonical-sequence
# resolver below also keys on (direction_id, stop_sequence) so a shared
# terminus appears once per direction in the output, never collapsed.
#
# --- Canonical stop sequence picker ---
# Routes vary in trip length — express variants, short-turn patterns, and
# branches all show up as different `stop_times` sequences for the same
# (route_id, direction_id). For the strip chart we want one sequence per
# direction that the user can read as "origin → destination" without
# missing stops. Heuristic: pick the trip with the most stops in each
# direction (the longest superset). This surfaces every stop the longest
# variant serves and lets short-turn variants register their per-stop
# metrics against the long sequence's positions.
#
# --- Skip-rate denominator ---
# `schedule_relationship='SKIPPED'` rows count toward the numerator. The
# denominator is the count of stop_events rows for the (direction, stop)
# combination — i.e., the number of trips for which the trip_update feed
# evaluated this stop and emitted a SCHEDULED, SKIPPED, or NO_DATA row.
# Source is restricted to `trip_update` because proximity never emits
# SKIPPED (the bus is either close enough or it isn't). NO_DATA rows are
# included in the denominator because the trip *was* scheduled to serve
# the stop — the absence of a confirmed arrival is itself diagnostic.
#
# --- day_type / period filter (PR #83 / NOTES-41 integration) ---
# `day_type` filters service_dates by day-of-week (matches `_day_type_for`).
# `period` filters by agency-local hour of `observed_arrival_ts`. SKIPPED rows
# have null `observed_arrival_ts` and survive the period filter (we treat
# the SKIPPED event as belonging to its scheduled hour bucket via
# `scheduled_arrival_ts`); without that fallback, period-filtered skip
# rates would always read 0 because skipped rows have no observed time.
# ---------------------------------------------------------------------------

_STOP_DIAGNOSTICS_TTL_SEC = 60.0
# Keyed `(db_identity, route_id, days, day_type, period, direction_id,
# otp_window, today_iso)` (NOTES-139 review finding 1; `otp_window` added
# NOTES-144) so `?agency=sfmta` and the default WMATA request never share
# an entry, and neither do `otp_window=official` / `otp_window=rider`.
_stop_diagnostics_cache: dict[
    tuple[str, str, int, str, str, int | None, str, str], tuple[float, dict]
] = {}
_stop_diagnostics_lock = Lock()


def _canonical_stop_sequences_for_route(
    db: Session, route_id: str
) -> dict[int, list[tuple[str, int, str]]]:
    """Return the canonical (direction_id → [(stop_id, stop_sequence, stop_name), ...]) sequence.

    For each direction served by the route, picks the trip with the most
    stops as the canonical sequence (the longest superset). Reads
    `stops × stop_times × trips` filtered to `is_current=True` per the
    CLAUDE.md GTFS rule. The output preserves stop_sequence ordering so
    callers can render origin-to-destination directly.

    Returns an empty dict when the route has no current trips. Returns a
    direction-keyed dict where each value is a list of (stop_id,
    stop_sequence, stop_name) tuples ordered by stop_sequence.
    """
    # Step 1: pick the longest trip per direction. We count stop_times rows
    # per trip and pick the trip_id with the max count for each direction.
    # Note we don't tiebreak — any trip tied for max will work (they have
    # identical stop counts, which usually means they're the same pattern).
    trip_counts = (
        db.query(
            Trip.trip_id,
            Trip.direction_id,
            func.count(StopTime.id).label("n_stops"),
        )
        .join(StopTime, StopTime.trip_id == Trip.trip_id)
        .filter(
            Trip.route_id == route_id,
            Trip.is_current,
            StopTime.is_current,
        )
        .group_by(Trip.trip_id, Trip.direction_id)
        .all()
    )

    longest_trip_by_dir: dict[int, tuple[str, int]] = {}
    for trip_id, direction_id, n_stops in trip_counts:
        if direction_id is None:
            continue
        existing = longest_trip_by_dir.get(direction_id)
        if existing is None or n_stops > existing[1]:
            longest_trip_by_dir[direction_id] = (trip_id, n_stops)

    if not longest_trip_by_dir:
        return {}

    # Step 2: load stop_times + stop names for each chosen trip, ordered.
    out: dict[int, list[tuple[str, int, str]]] = {}
    for direction_id, (trip_id, _n) in longest_trip_by_dir.items():
        rows = (
            db.query(StopTime.stop_id, StopTime.stop_sequence, Stop.stop_name)
            .join(Stop, Stop.stop_id == StopTime.stop_id)
            .filter(
                StopTime.trip_id == trip_id,
                StopTime.is_current,
                Stop.is_current,
            )
            .order_by(StopTime.stop_sequence.asc())
            .all()
        )
        # De-dup on (stop_id, stop_sequence) — the Stop join can produce
        # multiple rows per stop_id if `is_current` filtering misses a
        # stale duplicate (defensive; production data should have one
        # current row per stop_id).
        seen: set[tuple[str, int]] = set()
        seq: list[tuple[str, int, str]] = []
        for stop_id, stop_sequence, stop_name in rows:
            key = (stop_id, stop_sequence)
            if key in seen:
                continue
            seen.add(key)
            seq.append((stop_id, stop_sequence, stop_name))
        out[direction_id] = seq
    return out


def _percentile(values: list[float], pct: float) -> float | None:
    """Return the `pct`-th percentile (0..100) using linear interpolation.

    Uses the same NIST nearest-rank-with-interpolation semantics as
    `numpy.percentile(..., interpolation='linear')` so callers get stable
    values without pulling numpy as an API-layer dep. Returns None for an
    empty list. `values` is mutated by the sort — callers should pass a
    list they don't need preserved. Also used by the agency-comparison
    route_distribution's median/p25/p75 (NOTES-141), which passes floats
    (OTP percentages, service_delivered ratios), not just the deviation-
    second ints this was originally written for.
    """
    if not values:
        return None
    values.sort()
    if len(values) == 1:
        return float(values[0])
    rank = (pct / 100.0) * (len(values) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(values) - 1)
    frac = rank - lo
    return values[lo] + (values[hi] - values[lo]) * frac


def compute_route_stop_diagnostics(
    db: Session,
    route_id: str,
    days: int = 30,
    day_type: str = ALL_DAY_TYPES,
    period: str = ALL_HOURS,
    direction_id: int | None = None,
    otp_window: str = "official",
    id_epochs: tuple[date_type, ...] = (),
    tz_name: str = "America/New_York",
) -> dict:
    """Compute per-stop diagnostic metrics for one route over a time window.

    Returns one row per (direction_id, stop_id) along the route's canonical
    stop sequence (the longest trip per direction — see module-level docstring
    for the canonical-sequence rationale). Each row carries median/p95
    deviation, OTP%, skip%, and observation counts.

    --- Grouping (load-bearing) ---
    Aggregation groups strictly by (route_id, direction_id, stop_id) per
    the CLAUDE.md `stop_id` direction rule. Termini and shared bays serve
    both directions under one stop_id; grouping without direction silently
    double-counts and produces metrics that look ~2x too tight. The
    canonical sequence is keyed on direction too, so a shared terminus
    surfaces twice (once per direction) — never collapsed.

    --- Skip-rate denominator ---
    Numerator is `count(schedule_relationship='SKIPPED')`. Denominator is
    the total stop_events rows for the (direction, stop) — i.e., the
    number of trips for which the trip_update feed emitted a
    SCHEDULED/SKIPPED/NO_DATA row. Source restricted to `trip_update`
    because proximity never emits SKIPPED (the bus is either close
    enough or it isn't). NO_DATA stays in the denominator because the
    trip was scheduled — the absence of a confirmed arrival is itself
    diagnostic.

    --- day_type / period filter ---
    `day_type` filters by `_day_type_for(service_date)`. `period` filters
    by local hour (`tz_name`) of `observed_arrival_ts` (or `scheduled_arrival_ts`
    for SKIPPED rows that have null observed timestamps). Filtering
    happens in Python after the row fetch — keeps test parity with
    SQLite, mirrors the same approach `compute_otp_split` uses.

    Args:
        db: SQLAlchemy session.
        route_id: Route identifier (e.g., 'C51').
        days: Window length in days (default 30).
        day_type: One of `all` / `weekday` / `saturday` / `sunday`.
        period: One of `all` / `am_peak` / `midday` / `pm_peak` /
            `evening` / `late`.
        direction_id: Optional — restrict output to one direction. When
            None, both directions are returned interleaved by
            (direction_id, stop_sequence).
        otp_window: One of `official` / `rider` (NOTES-144). Resolved via
            `src.otp_constants.otp_window_bounds` into the on-time
            deviation bounds used for `otp_pct` below — the rest of the
            row (median/p95 deviation, skip%) is unaffected by the window.
        id_epochs: The agency's id-epoch dates (``AgencyConfig.id_epochs``).
            The window start is clamped forward to the latest epoch on or
            before today (issue #294): stop ids differ across an epoch, so
            pooling both eras would drop one of them.
        tz_name: The agency's zone, for the `period` filter.

    Returns:
        Dict with `route_id`, `days`, `day_type`, `period`, `otp_window`,
        and `stops` (list ordered by direction_id ASC then stop_sequence
        ASC).
    """
    from src.id_epochs import clamp_window_start
    from src.timezones import eastern_today

    early_sec, late_sec = otp_window_bounds(otp_window)
    end_date = eastern_today()
    start_date, _ = clamp_window_start(id_epochs, end_date - timedelta(days=days), end_date)
    start_iso = start_date.isoformat()
    end_iso = end_date.isoformat()

    no_period_filter = period == ALL_HOURS
    no_day_type_filter = day_type == ALL_DAY_TYPES

    # Step 1: canonical sequence per direction. Doubles as the output shape —
    # any (direction, stop) not in the sequence is dropped from the response
    # so partial-route variants (express trips, short-turns) don't add
    # duplicate rows for stops the canonical longest pattern doesn't serve.
    seq_by_direction = _canonical_stop_sequences_for_route(db, route_id)
    if not seq_by_direction:
        return {
            "route_id": route_id,
            "days": days,
            "day_type": day_type,
            "period": period,
            "otp_window": otp_window,
            "stops": [],
        }

    # Apply direction filter to the sequence keys early — no point fetching
    # stop_events for directions we'll filter out.
    if direction_id is not None:
        seq_by_direction = {d: stops for d, stops in seq_by_direction.items() if d == direction_id}
        if not seq_by_direction:
            return {
                "route_id": route_id,
                "days": days,
                "day_type": day_type,
                "period": period,
                "otp_window": otp_window,
                "stops": [],
            }

    # Step 2: pull stop_events for the route over the window. We pull
    # trip_update rows for skip/observation counts and proximity rows for
    # OTP deviation (same source as the headline OTP, so the per-stop
    # rollup reconciles with the headline number). Both sources go
    # through the same direction/stop grouping.
    rows = (
        db.query(
            StopEvent.direction_id,
            StopEvent.stop_id,
            StopEvent.deviation_sec,
            StopEvent.observed_arrival_ts,
            StopEvent.scheduled_arrival_ts,
            StopEvent.schedule_relationship,
            StopEvent.source,
            StopEvent.service_date,
        )
        .filter(
            StopEvent.route_id == route_id,
            StopEvent.service_date >= start_iso,
            StopEvent.service_date <= end_iso,
        )
        .all()
    )

    # Index aggregations by (direction_id, stop_id). Each cell holds:
    #   devs: list of proximity deviation_sec values (for OTP / median / p95)
    #   tu_total: count of trip_update rows (skip-rate denominator)
    #   tu_skipped: count of trip_update SKIPPED rows (skip-rate numerator)
    cells: dict[tuple[int, str], dict] = defaultdict(
        lambda: {"devs": [], "tu_total": 0, "tu_skipped": 0}
    )

    # Pre-compute valid (direction, stop_id) keys from the sequence — anything
    # outside this set is dropped (variant-only stops, off-route data drift).
    valid_keys: set[tuple[int, str]] = set()
    for d, stops in seq_by_direction.items():
        for stop_id, _seq, _name in stops:
            valid_keys.add((d, stop_id))

    # Hoisted once outside the loop rather than reconstructed per row.
    tz = ZoneInfo(tz_name)

    for (
        d_id,
        s_id,
        dev,
        obs_ts,
        sched_ts,
        sched_rel,
        source,
        service_date,
    ) in rows:
        key = (d_id, s_id)
        if key not in valid_keys:
            continue

        # day_type filter
        if not no_day_type_filter:
            try:
                d = datetime.strptime(service_date, "%Y-%m-%d").date()
            except (ValueError, TypeError):
                continue
            if _day_type_for(d) != day_type:
                continue

        # period filter — apply to the row's effective hour. For observed
        # rows that's observed_arrival_ts; for SKIPPED rows (no observed
        # timestamp) we fall back to scheduled_arrival_ts so the row is
        # still attributable to its scheduled hour bucket. Without this
        # fallback, period-filtered skip rates would read 0% because
        # SKIPPED rows would all drop out of the denominator.
        if not no_period_filter:
            ref_ts = obs_ts if obs_ts is not None else sched_ts
            if ref_ts is None:
                continue
            h = _hour_in_zone(ref_ts, tz)
            if not is_hour_in_period(h, period):
                continue

        if source == "proximity":
            if dev is not None:
                cells[key]["devs"].append(int(dev))
        elif source == "trip_update":
            cells[key]["tu_total"] += 1
            if sched_rel == "SKIPPED":
                cells[key]["tu_skipped"] += 1

    # Step 3: emit one row per (direction, sequence-stop), ordered. This
    # preserves direction ASC then stop_sequence ASC — origin-to-destination
    # within each direction.
    out_stops: list[dict] = []
    for d in sorted(seq_by_direction.keys()):
        for stop_id, stop_sequence, stop_name in seq_by_direction[d]:
            cell = cells.get((d, stop_id))
            if cell is None:
                # No data for this stop in the window — surface as a row
                # with null metrics so the strip chart still shows the
                # stop's position (gaps are diagnostic in their own right).
                out_stops.append(
                    {
                        "direction_id": d,
                        "stop_id": stop_id,
                        "stop_name": stop_name,
                        "stop_sequence": stop_sequence,
                        "median_deviation_sec": None,
                        "p95_deviation_sec": None,
                        "otp_pct": None,
                        "skip_pct": None,
                        "n_observations": 0,
                        "n_scheduled": 0,
                    }
                )
                continue

            devs = cell["devs"]
            n_obs = len(devs)
            tu_total = cell["tu_total"]
            tu_skipped = cell["tu_skipped"]

            if n_obs == 0:
                median = None
                p95 = None
                otp_pct = None
            else:
                # Copy before _percentile mutates via sort (we need devs
                # twice — once for median, once for p95).
                median = _percentile(list(devs), 50.0)
                p95 = _percentile(list(devs), 95.0)
                on_time = sum(1 for x in devs if early_sec <= x <= late_sec)
                otp_pct = round(on_time / n_obs, 4)

            skip_pct = round(tu_skipped / tu_total, 4) if tu_total > 0 else None

            out_stops.append(
                {
                    "direction_id": d,
                    "stop_id": stop_id,
                    "stop_name": stop_name,
                    "stop_sequence": stop_sequence,
                    "median_deviation_sec": int(round(median)) if median is not None else None,
                    "p95_deviation_sec": int(round(p95)) if p95 is not None else None,
                    "otp_pct": otp_pct,
                    "skip_pct": skip_pct,
                    "n_observations": n_obs,
                    "n_scheduled": tu_total,
                }
            )

    return {
        "route_id": route_id,
        "days": days,
        "day_type": day_type,
        "period": period,
        "otp_window": otp_window,
        "stops": out_stops,
    }


def get_route_stop_diagnostics(
    db: Session,
    route_id: str,
    days: int = 30,
    day_type: str = ALL_DAY_TYPES,
    period: str = ALL_HOURS,
    direction_id: int | None = None,
    otp_window: str = "official",
    id_epochs: tuple[date_type, ...] = (),
    tz_name: str = "America/New_York",
) -> dict:
    """Cached wrapper around `compute_route_stop_diagnostics`.

    60-second TTL keyed by (route_id, days, day_type, period, direction_id,
    otp_window, today_iso). `otp_window` (NOTES-144) is part of the cache
    key so a `rider`-window request never reads back an `official`-window
    entry (or vice versa) — see `compute_route_stop_diagnostics` for what
    the window affects. Cache key includes today's Eastern date so the
    cache rolls naturally at the service-day boundary (matches the
    system-trend and contributors caches above).

    Args:
        db: SQLAlchemy session.
        route_id: Route identifier.
        days: Window length in days (default 30).
        day_type: One of `all` / `weekday` / `saturday` / `sunday`.
        period: One of `all` / `am_peak` / `midday` / `pm_peak` /
            `evening` / `late`.
        direction_id: Optional direction filter.
        otp_window: One of `official` / `rider` (NOTES-144).
        id_epochs: The agency's id-epoch dates; the window start is clamped
            at the latest one (issue #294). Not part of the cache key: the
            cache is already per database, and each database is one agency.
        tz_name: The agency's zone, for the `period` filter. Not part of the
            cache key, for the same reason.

    Returns:
        Dict with `route_id`, `days`, `day_type`, `period`, `otp_window`,
        and `stops` (list ordered by direction_id ASC then stop_sequence
        ASC).
    """
    from src.timezones import eastern_today

    cache_key = (
        _db_identity(db),
        route_id,
        days,
        day_type,
        period,
        direction_id,
        otp_window,
        eastern_today().isoformat(),
    )
    with _stop_diagnostics_lock:
        cached = _stop_diagnostics_cache.get(cache_key)
        if cached is not None:
            ts, value = cached
            if (time.monotonic() - ts) < _STOP_DIAGNOSTICS_TTL_SEC:
                return value

    result = compute_route_stop_diagnostics(
        db,
        route_id,
        days=days,
        day_type=day_type,
        period=period,
        direction_id=direction_id,
        otp_window=otp_window,
        id_epochs=id_epochs,
        tz_name=tz_name,
    )

    with _stop_diagnostics_lock:
        _stop_diagnostics_cache[cache_key] = (time.monotonic(), result)
    return result


# ---------------------------------------------------------------------------
# Bunching cause breakdown (NOTES-42)
#
# Wraps `src.bunching.compute_bunching_cause_breakdown` with the standard
# 60-second TTL keyed by (route_id, days, day_type, period, today_iso) —
# matches the contributors / system-trend / stop-diagnostics endpoint
# pattern. The breakdown live-computes from `stop_events`; pulling all
# bunched pairs over a 30-day window is cheap once `compute_bunching_for_route_date`
# already runs in <1s on the headline path, but the cache keeps repeated
# page loads from re-computing within the polling window.
#
# Surfaced on `PeriodDrilldown` per the NOTES-42 spec. The frontend
# carries `dayType` / `period` from RouteDetail's filter (PR #83) so the
# breakdown re-slices the same way as the rest of the route surface.
# ---------------------------------------------------------------------------

_BUNCHING_CAUSES_TTL_SEC = 60.0
# Keyed `(db_identity, route_id, days, day_type, period, today_iso)`
# (NOTES-139 review finding 1) so `?agency=sfmta` and the default WMATA
# request never share an entry.
_bunching_causes_cache: dict[tuple[str, str, int, str, str, str], tuple[float, dict]] = {}
_bunching_causes_lock = Lock()


def get_route_bunching_causes(
    db: Session,
    route_id: str,
    days: int = 30,
    day_type: str = ALL_DAY_TYPES,
    period: str = ALL_HOURS,
    id_epochs: tuple[date_type, ...] = (),
    tz_name: str = "America/New_York",
) -> dict:
    """Cached wrapper around `compute_bunching_cause_breakdown` (NOTES-42).

    60-second TTL keyed by (route_id, days, day_type, period, today_iso).
    Cache key includes today's Eastern date so the cache rolls naturally
    at the service-day boundary (matches the contributors / stop-diagnostics
    caches above).

    The mechanism (late leaders pick up more passengers, trailers run
    light) is well-established in the bus-bunching literature; the
    five-bucket presentation is internal to this dashboard. See
    `src.bunching.compute_bunching_cause_breakdown` and the section
    comment in that module for the framing rationale.

    Args:
        db: SQLAlchemy session.
        route_id: Route identifier (e.g., 'C51').
        days: Window length in days (default 30).
        day_type: One of `all` / `weekday` / `saturday` / `sunday`.
        period: One of `all` / `am_peak` / `midday` / `pm_peak` /
            `evening` / `late`.
        id_epochs: The agency's id-epoch dates; the window start is clamped
            at the latest one (issue #294). Not part of the cache key (the
            cache is per database, i.e. per agency).
        tz_name: The agency's zone, for hour bucketing. Not part of the cache
            key, for the same reason.

    Returns:
        Dict with `route_id`, `days`, `day_type`, `period`,
        `n_bunched_pairs`, and `breakdown` (per-category count + pct).
    """
    from src.timezones import eastern_today

    cache_key = (_db_identity(db), route_id, days, day_type, period, eastern_today().isoformat())
    with _bunching_causes_lock:
        cached = _bunching_causes_cache.get(cache_key)
        if cached is not None:
            ts, value = cached
            if (time.monotonic() - ts) < _BUNCHING_CAUSES_TTL_SEC:
                return value

    result = compute_bunching_cause_breakdown(
        db,
        route_id,
        days=days,
        day_type=day_type,
        period=period,
        id_epochs=id_epochs,
        tz_name=tz_name,
    )

    with _bunching_causes_lock:
        _bunching_causes_cache[cache_key] = (time.monotonic(), result)
    return result


# ---------------------------------------------------------------------------
# Block-level cascade view (NOTES-45)
#
# A `block_id` chains a vehicle's consecutive trips during a service day —
# when one trip falls behind, the next trip on the same block inherits the
# lateness unless a recovery layover absorbs it. The cascade view surfaces
# that chain so a GM can tell a single-root-cause four-bad-trips story
# apart from four independent misses.
#
# --- Scheduled chain, not observed chain ---
# A block timeline is the scheduled chain: all trips with the same
# (block_id, service_date) ordered by GTFS scheduled start time. Vehicle
# swaps mid-day (dispatcher pulls a bus for maintenance, drops another
# in) appear as `observed_vehicle_id` changing between adjacent cards;
# the timeline does NOT slice the chain by vehicle_id because the back
# half on a different bus is still riding the front half's schedule
# slip until a layover or holding adjusts it.
#
# --- Origin/destination deviation sourcing ---
# Same source-asymmetry rule as `src/otp_metrics.py`: origin_dev_sec
# comes from a trip's `proximity` Run row; destination_dev_sec comes
# from its `trip_update` Run row. A trip with only one source observed
# still yields a partial card (e.g., only origin known). Both null →
# "not_observed" status, scheduled chain still rendered for the planning
# context.
#
# --- GTFS time → wall-clock datetime ---
# GTFS `stop_times.arrival_time` is HH:MM:SS with hour possibly ≥ 24
# (post-midnight service on the same service day). The scheduled start
# of a trip is the MIN parsed arrival_time across its stop_times rows;
# scheduled end is the MAX. Translating those to Eastern wall-clock
# requires anchoring on the service_date's Eastern midnight then adding
# the seconds offset (DST-safe via `eastern_midnight_as_utc`).
#
# --- Calendar / service_id filtering ---
# A `block_id` is reused across calendar variants (weekday / saturday /
# sunday / federal holidays). Naively pulling every Trip with the block_id
# would surface 90+ rows for a block that only chains ~24 trips on any
# real-world day. We resolve which service_ids actually run on the
# given service_date via the GTFS calendar / calendar_dates rules
# (same logic `src/service_delivered.py` uses) and restrict the trip
# pull to those.
# ---------------------------------------------------------------------------


def _gtfs_seconds_to_eastern_iso(seconds: int | None, service_date: date_type) -> str | None:
    """Convert GTFS seconds-since-service-day-start to an Eastern ISO timestamp.

    Anchors on Eastern midnight for `service_date` and adds the seconds
    offset. `seconds` can exceed 86400 for post-midnight service that's still
    part of the prior service day (a 25:30:00 GTFS time on 2026-05-10 is
    1:30am Eastern on 2026-05-11). Returns None if `seconds` is None.

    The result is a naive ISO string in Eastern local time (no offset
    suffix) to match the rest of the API's serialization convention.
    """
    if seconds is None:
        return None
    from src.timezones import EASTERN, UTC, eastern_midnight_as_utc

    midnight_utc = eastern_midnight_as_utc(service_date)
    aware_utc = midnight_utc.replace(tzinfo=UTC)
    target = aware_utc + timedelta(seconds=seconds)
    eastern = target.astimezone(EASTERN).replace(tzinfo=None)
    return eastern.isoformat()


def _scheduled_endpoints_for_trips(
    db: Session, trip_ids: list[str]
) -> dict[str, tuple[int | None, int | None]]:
    """Return {trip_id: (start_seconds, end_seconds)} from current GTFS.

    Reads `stop_times` filtered to `is_current=True`, parses each
    arrival_time to integer seconds (GTFS strings are unpadded — see
    CLAUDE.md gotcha), takes the min/max per trip. Trips with no current
    stop_times rows map to (None, None).
    """
    from src.service_profile import _parse_gtfs_time_to_seconds

    if not trip_ids:
        return {}
    rows = (
        db.query(StopTime.trip_id, StopTime.arrival_time)
        .filter(StopTime.trip_id.in_(trip_ids), StopTime.is_current)
        .all()
    )
    by_trip: dict[str, list[int]] = defaultdict(list)
    for tid, arr in rows:
        if arr is None:
            continue
        try:
            by_trip[tid].append(_parse_gtfs_time_to_seconds(arr))
        except (ValueError, AttributeError):
            # Malformed GTFS time — skip rather than crash. The trip will
            # show with null scheduled times, which renders fine downstream.
            continue
    return {tid: (min(secs), max(secs)) if secs else (None, None) for tid, secs in by_trip.items()}


def _runs_by_trip_for_block(
    db: Session, trip_ids: list[str], service_date: str
) -> dict[str, dict[str, Run]]:
    """Return {trip_id: {source: Run}} for the given trips on one service date.

    A trip can have 0, 1, or 2 Run rows (one per source). Used by the
    block timeline to pull origin_dev_sec from `proximity` and
    destination_dev_sec from `trip_update` per the source-asymmetry rule.
    """
    if not trip_ids:
        return {}
    rows = db.query(Run).filter(Run.trip_id.in_(trip_ids), Run.service_date == service_date).all()
    out: dict[str, dict[str, Run]] = defaultdict(dict)
    for r in rows:
        out[r.trip_id][r.source] = r
    return out


def _observed_vehicle_for_trip(runs_for_trip: dict[str, Run]) -> str | None:
    """Pick the observed vehicle_id from a trip's Run rows.

    Prefer `trip_update` (its vehicle.id field is the AVL log-in record and
    is what the dispatcher considers authoritative); fall back to
    `proximity` (vehicle_id is derived from the matched VehiclePosition
    rows). Either may be null even when its Run exists — TU only carries
    vehicle.id ~40% of the time. Returns None if neither source has a
    vehicle_id.
    """
    for src in ("trip_update", "proximity"):
        run = runs_for_trip.get(src)
        if run is not None and run.vehicle_id:
            return run.vehicle_id
    return None


def _trip_status(
    runs_for_trip: dict[str, Run], origin_dev: int | None, destination_dev: int | None
) -> str:
    """Classify a trip's observation status for the timeline.

    - "complete" when both endpoint deviations are populated
    - "partial" when at least one Run row exists (any observation) but
      not both endpoint deviations
    - "not_observed" when no Run rows exist for this trip
    """
    if origin_dev is not None and destination_dev is not None:
        return "complete"
    if runs_for_trip:
        return "partial"
    return "not_observed"


def compute_block_timeline(db: Session, block_id: str, service_date: date_type) -> dict | None:
    """Build the timeline payload for one block on one service date.

    Returns the scheduled chain of trips for `(block_id, service_date)`
    in order, each annotated with the observed vehicle_id (if any),
    origin/destination deviation in seconds, and a coarse status. Returns
    None when the block has no trips on that date's active services in the
    current GTFS snapshot (unknown block_id, no scheduled service that
    date, or the block's trips run on other services) — the caller
    should 404. Returns the chain (with empty
    observations) when trips exist but no Runs do — the planning view
    is still useful when no buses have run yet.

    The chain is scheduled-block, not observed-block: dispatcher
    vehicle swaps mid-day appear as `observed_vehicle_id` changing
    between adjacent trips, and the frontend flags them as swap points.
    """
    # Pull trips for this block from the current GTFS snapshot, restricted
    # to service_ids that actually run on `service_date`. Without this
    # filter the same block_id pulls 90+ trips because the static feed
    # carries weekday / Saturday / Sunday / holiday variants under the
    # same block_id — a real-world block on any one day chains ~24.
    active_service_ids = scheduled_service_ids_for_date(db, service_date)
    base_q = db.query(Trip).filter(Trip.block_id == block_id, Trip.is_current)
    # An empty active set means no service that day (not "no filter").
    trips = (
        base_q.filter(Trip.service_id.in_(active_service_ids)).all() if active_service_ids else []
    )
    if not trips:
        return None

    trip_ids = [t.trip_id for t in trips]
    sched_endpoints = _scheduled_endpoints_for_trips(db, trip_ids)
    runs_by_trip = _runs_by_trip_for_block(db, trip_ids, service_date.isoformat())

    timeline = []
    for trip in trips:
        start_sec, end_sec = sched_endpoints.get(trip.trip_id, (None, None))
        runs_for_trip = runs_by_trip.get(trip.trip_id, {})
        proximity_run = runs_for_trip.get("proximity")
        tu_run = runs_for_trip.get("trip_update")
        origin_dev = proximity_run.origin_dev_sec if proximity_run else None
        destination_dev = tu_run.destination_dev_sec if tu_run else None
        # Surface the run_id for click-through to the per-run deviation
        # chart. Prefer trip_update (its destination observation rate is
        # materially higher, so the chart looks more complete); fall back
        # to proximity. Null when no Run exists.
        run_id = None
        if tu_run is not None:
            run_id = tu_run.id
        elif proximity_run is not None:
            run_id = proximity_run.id
        timeline.append(
            {
                "trip_id": trip.trip_id,
                "route_id": trip.route_id,
                "direction_id": trip.direction_id,
                "trip_headsign": trip.trip_headsign,
                "scheduled_start": _gtfs_seconds_to_eastern_iso(start_sec, service_date),
                "scheduled_end": _gtfs_seconds_to_eastern_iso(end_sec, service_date),
                "scheduled_start_sec": start_sec,
                "scheduled_end_sec": end_sec,
                "observed_vehicle_id": _observed_vehicle_for_trip(runs_for_trip),
                "origin_deviation_seconds": origin_dev,
                "destination_deviation_seconds": destination_dev,
                "trip_status": _trip_status(runs_for_trip, origin_dev, destination_dev),
                "run_id": run_id,
            }
        )

    # Order by scheduled start; trips with no parseable start sink to the
    # end so the chain still renders. Tie-break on trip_id for determinism.
    timeline.sort(
        key=lambda row: (
            row["scheduled_start_sec"] is None,
            row["scheduled_start_sec"] if row["scheduled_start_sec"] is not None else 0,
            row["trip_id"],
        )
    )

    return {
        "block_id": block_id,
        "service_date": service_date.isoformat(),
        "trips": timeline,
    }


def get_route_blocks(db: Session, route_id: str, service_date: date_type) -> dict:
    """List blocks that touch one route on one service date.

    Populates the "Blocks" tab on RouteDetail. For each distinct block_id
    among current trips on the route, returns the block's origin start
    time (Eastern), the number of trips chained on it, the worst
    per-trip absolute deviation observed (max(|origin_dev|,
    |destination_dev|) across the chain's Runs), and the count of trips
    on this route in the block (so blocks that mix multiple routes show
    their route share). Returns `{"error": ...}` for unknown routes.

    The list is ordered by the block's earliest scheduled start so the
    UI reads as "first block out → last block out."
    """
    route = db.query(Route).filter(Route.route_id == route_id, Route.is_current).first()
    if not route:
        return {"error": f"Route {route_id} not found"}

    # Pull every block_id that touches the route in current GTFS, along
    # with the trips on this route per block. Trips on other routes that
    # share the block still appear in the block timeline; this list just
    # answers "which blocks touch this route?" Restrict to service_ids
    # active on `service_date` so the list matches the day's real
    # dispatch (without this filter, weekday/saturday/sunday variants of
    # the same block all show up regardless of the picked date).
    active_service_ids = scheduled_service_ids_for_date(db, service_date)
    route_trips_q = db.query(Trip.trip_id, Trip.block_id).filter(
        Trip.route_id == route_id, Trip.is_current, Trip.block_id.isnot(None)
    )
    route_trips_q = route_trips_q.filter(Trip.service_id.in_(active_service_ids))
    route_trips = route_trips_q.all()
    if not route_trips:
        return {
            "route_id": route_id,
            "service_date": service_date.isoformat(),
            "blocks": [],
        }

    trips_by_block: dict[str, list[str]] = defaultdict(list)
    for tid, bid in route_trips:
        trips_by_block[bid].append(tid)

    block_ids = list(trips_by_block.keys())
    # Pull the full trip set per block (including trips on OTHER routes
    # that share the block) so the count + scheduled-start columns
    # reflect the real chain, not just this route's slice. Apply the same
    # service_id filter so the chain matches the day's running schedule.
    all_block_trips_q = db.query(Trip.trip_id, Trip.block_id).filter(
        Trip.block_id.in_(block_ids), Trip.is_current
    )
    all_block_trips_q = all_block_trips_q.filter(Trip.service_id.in_(active_service_ids))
    all_block_trips = all_block_trips_q.all()
    full_trips_by_block: dict[str, list[str]] = defaultdict(list)
    for tid, bid in all_block_trips:
        full_trips_by_block[bid].append(tid)

    all_trip_ids = [tid for tids in full_trips_by_block.values() for tid in tids]
    sched_endpoints = _scheduled_endpoints_for_trips(db, all_trip_ids)
    runs_by_trip = _runs_by_trip_for_block(db, all_trip_ids, service_date.isoformat())

    rows = []
    for bid, full_tids in full_trips_by_block.items():
        starts = [
            sched_endpoints.get(tid, (None, None))[0]
            for tid in full_tids
            if sched_endpoints.get(tid, (None, None))[0] is not None
        ]
        block_start_sec = min(starts) if starts else None

        worst_dev_abs = None
        for tid in full_tids:
            runs_for_trip = runs_by_trip.get(tid, {})
            prox = runs_for_trip.get("proximity")
            tu = runs_for_trip.get("trip_update")
            candidates = []
            if prox is not None and prox.origin_dev_sec is not None:
                candidates.append(abs(prox.origin_dev_sec))
            if tu is not None and tu.destination_dev_sec is not None:
                candidates.append(abs(tu.destination_dev_sec))
            if candidates:
                trip_worst = max(candidates)
                if worst_dev_abs is None or trip_worst > worst_dev_abs:
                    worst_dev_abs = trip_worst

        any_observed = any(tid in runs_by_trip and runs_by_trip[tid] for tid in full_tids)

        rows.append(
            {
                "block_id": bid,
                "trip_count": len(full_tids),
                "trips_on_route": len(trips_by_block[bid]),
                "scheduled_start": _gtfs_seconds_to_eastern_iso(block_start_sec, service_date),
                "scheduled_start_sec": block_start_sec,
                "worst_deviation_seconds": worst_dev_abs,
                "any_observed": any_observed,
            }
        )

    rows.sort(
        key=lambda r: (
            r["scheduled_start_sec"] is None,
            r["scheduled_start_sec"] if r["scheduled_start_sec"] is not None else 0,
            r["block_id"],
        )
    )

    return {
        "route_id": route_id,
        "service_date": service_date.isoformat(),
        "blocks": rows,
    }


def get_active_blocks(db: Session, service_date: date_type, limit: int = 100) -> dict:
    """List blocks active on `service_date`, ranked by trip count and worst observed deviation.

    Powers the system-level `/blocks` index page (PR #105). Mirrors
    `get_route_blocks` but unscoped to a single route — every block whose
    GTFS trips run on `service_date` is returned, with `routes` (the list
    of route_ids the block touches), `trip_count`, scheduled origin time,
    and the worst per-trip absolute origin/destination deviation observed
    across the chain.

    Ordering is `trip_count` descending then `worst_deviation_seconds`
    descending so the longest, most cascade-prone blocks land at the top
    — the operator question this view answers is "which dispatched
    chains are biggest or hurting most right now?" `limit` caps the
    response size; default 100 is enough headroom for WMATA's ~600
    weekday active blocks while keeping the table scannable.

    Routes with no current trips on `service_date` (off-day variants)
    are filtered out by the active-service-id intersection, matching the
    per-route version's behavior.
    """
    if limit < 1:
        limit = 1
    if limit > 500:
        limit = 500

    active_service_ids = scheduled_service_ids_for_date(db, service_date)
    trips_q = db.query(Trip.trip_id, Trip.block_id, Trip.route_id).filter(
        Trip.is_current, Trip.block_id.isnot(None)
    )
    trips_q = trips_q.filter(Trip.service_id.in_(active_service_ids))
    trips = trips_q.all()

    if not trips:
        return {
            "service_date": service_date.isoformat(),
            "blocks": [],
        }

    trips_by_block: dict[str, list[str]] = defaultdict(list)
    routes_by_block: dict[str, set[str]] = defaultdict(set)
    for tid, bid, rid in trips:
        trips_by_block[bid].append(tid)
        routes_by_block[bid].add(rid)

    all_trip_ids = [tid for tids in trips_by_block.values() for tid in tids]
    sched_endpoints = _scheduled_endpoints_for_trips(db, all_trip_ids)
    runs_by_trip = _runs_by_trip_for_block(db, all_trip_ids, service_date.isoformat())

    rows = []
    for bid, tids in trips_by_block.items():
        starts = [
            sched_endpoints.get(tid, (None, None))[0]
            for tid in tids
            if sched_endpoints.get(tid, (None, None))[0] is not None
        ]
        block_start_sec = min(starts) if starts else None

        worst_dev_abs = None
        for tid in tids:
            runs_for_trip = runs_by_trip.get(tid, {})
            prox = runs_for_trip.get("proximity")
            tu = runs_for_trip.get("trip_update")
            candidates = []
            if prox is not None and prox.origin_dev_sec is not None:
                candidates.append(abs(prox.origin_dev_sec))
            if tu is not None and tu.destination_dev_sec is not None:
                candidates.append(abs(tu.destination_dev_sec))
            if candidates:
                trip_worst = max(candidates)
                if worst_dev_abs is None or trip_worst > worst_dev_abs:
                    worst_dev_abs = trip_worst

        any_observed = any(tid in runs_by_trip and runs_by_trip[tid] for tid in tids)

        rows.append(
            {
                "block_id": bid,
                "trip_count": len(tids),
                "routes": sorted(routes_by_block[bid]),
                "scheduled_start": _gtfs_seconds_to_eastern_iso(block_start_sec, service_date),
                "scheduled_start_sec": block_start_sec,
                "worst_deviation_seconds": worst_dev_abs,
                "any_observed": any_observed,
            }
        )

    # Rank by trip_count desc, then worst observed deviation desc — the
    # twin "biggest" / "worst" sort surfaces dispatch chains that have
    # the largest cascade footprint. Tie-breaks on block_id so output is
    # stable across calls.
    rows.sort(
        key=lambda r: (
            -r["trip_count"],
            -(r["worst_deviation_seconds"] or 0),
            r["block_id"],
        )
    )

    return {
        "service_date": service_date.isoformat(),
        "blocks": rows[:limit],
    }


# ---------------------------------------------------------------------------
# Schedule audit (NOTES-60)
# ---------------------------------------------------------------------------
#
# System-wide table of under-padded / over-padded segments — direct input
# to schedule-revision work. Reads `route_diagnostic_segment` rows
# materialized nightly by `pipelines/refresh_route_diagnostic_profile.py`
# (PR #107), so this endpoint is an O(1) read of pre-aggregated rows
# rather than an ad-hoc scan of `stop_events`.
#
# Sign convention (mirrors `src/route_diagnostics.py:compute_segment_slip`):
#   mean_slip_sec = AVG(observed_gap_sec − scheduled_gap_sec)
#   positive  → observed > scheduled → bus took longer than the schedule
#               allots → schedule is UNDER-padded for the segment
#   negative  → observed < scheduled → bus ran faster than the schedule
#               allots → schedule is OVER-padded for the segment
#
# Lookback window used by the materialization is hard-coded to 30 days
# in `pipelines/refresh_route_diagnostic_profile.py:main`; we mirror it
# here so the daily-trip-count estimate (n_observations / lookback_days)
# stays calibrated. If the pipeline default ever changes, update both.

# Default lookback window for the diagnostic materialization. Matches
# `pipelines/refresh_route_diagnostic_profile.py:main` default. Used to
# convert `n_observations` (sum across the window) into a daily-trip
# estimate so the "would save X min/day" column reads as a per-day value.
SCHEDULE_AUDIT_LOOKBACK_DAYS = DIAGNOSTIC_LOOKBACK_DAYS


def get_schedule_audit(
    db: Session,
    *,
    route_id: str | None = None,
    direction_id: int | None = None,
    period: str = "all",
    sign: str = "all",
    limit: int = 100,
    id_epochs: tuple[date_type, ...] = (),
) -> dict:
    """Return ranked under-/over-padded segments from the diagnostic table.

    ``id_epochs`` (issue #294): rows older than the newest refresh's id era are
    ignored, and ``daily_trip_count`` divides by the refresh's real (clamped)
    window length rather than a fixed 30 days.

    Reads `route_diagnostic_segment` rows for the requested filters and
    returns one row per (route_id, direction_id, period, from_stop_id,
    to_stop_id) segment, with the from-/to-stop names joined via the
    current GTFS `stops` snapshot (`is_current=True`). Ranking is by
    absolute mean slip weighted by daily trip count — the same
    "biggest leverage first" sort schedule planners want when triaging
    where to add or recover padding.

    Per CLAUDE.md:
      - Segment aggregation already groups by `(route_id, direction_id,
        from_stop_id, to_stop_id)` via the diagnostic table's unique
        constraint — we preserve that grouping by reading the rows
        unchanged.
      - The `stops` join filters `is_current=True`.

    Args:
        route_id: If set, restrict to one route_id.
        direction_id: If set (0 or 1), restrict to one direction.
        period: One of `all` / `am_peak` / `midday` / `pm_peak` /
            `evening` / `late` — matches the period values in the
            diagnostic table.
        sign: One of `all` / `under` / `over`. `under` returns only
            segments where `mean_slip_sec > 0` (bus is slower than
            scheduled — under-padded); `over` returns only
            `mean_slip_sec < 0` (bus is faster than scheduled —
            over-padded).
        limit: Cap on returned rows (default 100, max 500).

    Returns:
        Dict with `period`, `sign`, `lookback_days`, `n_rows`, and
        `segments` (ranked list, each row carries route_id,
        route_short_name, direction_id, from_stop_id, from_stop_name,
        to_stop_id, to_stop_name, mean_slip_sec, daily_trip_count,
        and minutes_per_day).
    """
    if limit < 1:
        limit = 1
    if limit > 500:
        limit = 500

    # Read every segment row for the requested filter. The table is bounded
    # (one row per route × direction × period × segment ≈ a few hundred per
    # route × six periods), so an unfiltered scan stays in the tens of
    # thousands of rows even at full WMATA scale — cheap to pull and sort
    # in Python. Heavier filtering happens at row-emission time after the
    # join with stops + routes so column-projection stays simple.
    q = db.query(RouteDiagnosticSegment).filter(
        RouteDiagnosticSegment.period == period,
    )
    cutoff, lookback_days = _diagnostic_scope(db, id_epochs, SCHEDULE_AUDIT_LOOKBACK_DAYS)
    if cutoff is not None:
        q = q.filter(RouteDiagnosticSegment.computed_at >= cutoff)
    if route_id is not None:
        q = q.filter(RouteDiagnosticSegment.route_id == route_id)
    if direction_id is not None:
        q = q.filter(RouteDiagnosticSegment.direction_id == direction_id)
    if sign == "under":
        q = q.filter(RouteDiagnosticSegment.mean_slip_sec > 0)
    elif sign == "over":
        q = q.filter(RouteDiagnosticSegment.mean_slip_sec < 0)

    seg_rows = q.all()
    if not seg_rows:
        return {
            "period": period,
            "sign": sign,
            "lookback_days": lookback_days,
            "n_rows": 0,
            "segments": [],
        }

    # Bulk-load the route_short_name and stop_name maps so per-row joins
    # don't N+1 the DB. `is_current=True` per CLAUDE.md.
    route_ids = {r.route_id for r in seg_rows}
    stop_ids = {r.from_stop_id for r in seg_rows} | {r.to_stop_id for r in seg_rows}

    route_name_map = {
        rid: (rsn, rln)
        for rid, rsn, rln in (
            db.query(Route.route_id, Route.route_short_name, Route.route_long_name)
            .filter(Route.route_id.in_(route_ids), Route.is_current)
            .all()
        )
    }
    stop_name_map = dict(
        db.query(Stop.stop_id, Stop.stop_name)
        .filter(Stop.stop_id.in_(stop_ids), Stop.is_current)
        .all()
    )

    out_rows: list[dict] = []
    for r in seg_rows:
        # Daily trip count estimate — n_observations is the count across
        # the materialization lookback window, so divide by the window
        # length to get a per-day trip count. Float math (not integer)
        # because routes that don't run every weekday still produce
        # fractional daily averages.
        daily_trip_count = r.n_observations / lookback_days
        # Minutes saved per day if the segment's mean slip were eliminated:
        # per-trip saving (sec) × trips/day ÷ 60. Signed — under-padded
        # rows save positive minutes (eliminating positive slip = less
        # delay); over-padded rows save negative minutes (eliminating
        # negative slip = less excess padding, i.e., recoverable
        # service-hours).
        minutes_per_day = r.mean_slip_sec * daily_trip_count / 60.0
        rsn, rln = route_name_map.get(r.route_id, (None, None))
        out_rows.append(
            {
                "route_id": r.route_id,
                "route_short_name": rsn,
                "route_long_name": rln,
                "direction_id": r.direction_id,
                "from_stop_id": r.from_stop_id,
                "from_stop_name": stop_name_map.get(r.from_stop_id),
                "to_stop_id": r.to_stop_id,
                "to_stop_name": stop_name_map.get(r.to_stop_id),
                "from_seq": r.from_seq,
                "to_seq": r.to_seq,
                "period": r.period,
                "mean_slip_sec": r.mean_slip_sec,
                "n_observations": r.n_observations,
                "daily_trip_count": daily_trip_count,
                "minutes_per_day": minutes_per_day,
                "is_timepoint": r.is_timepoint,
            }
        )

    # Default sort: absolute slip magnitude weighted by trip volume — i.e.,
    # the absolute value of `minutes_per_day`. This puts the biggest
    # leverage segments first regardless of sign; the `sign` filter is the
    # mechanism for picking only over- or under-padded.
    out_rows.sort(
        key=lambda r: (
            -abs(r["minutes_per_day"]),
            r["route_id"],
            r["direction_id"],
            r["from_seq"],
        )
    )

    return {
        "period": period,
        "sign": sign,
        "lookback_days": lookback_days,
        "n_rows": len(out_rows),
        "segments": out_rows[:limit],
    }


# ---------------------------------------------------------------------------
# Route diagnostic profile (RouteDetail diagnosis panel, PR #124)
# ---------------------------------------------------------------------------


def diagnostic_window_note(
    db: Session, id_epochs: tuple[date_type, ...], route_id: str | None = None
) -> dict | None:
    """Id-epoch note for the stored ``route_diagnostic_*`` window (issue #294).

    The refresh (``pipelines/refresh_route_diagnostic_profile.py``) stores no
    window dates, so the window is re-derived (``src.id_epochs.diagnostic_window``)
    from the newest ``route_diagnostic_segment.computed_at`` (for ``route_id``
    when given, else table-wide; the cross-route and corridor rollups are built
    from the same rows). Returns the note block when that window was clamped at
    an id epoch, else ``None`` (also ``None`` when nothing is materialized).

    Known limits of deriving instead of storing: a hand-run non-default
    ``--lookback-days`` is assumed to be the default 30; a ``--route X`` refresh
    moves the table-wide newest ``computed_at`` to that one route's stamp. (A
    run that crosses Eastern midnight is not a limit: the refresh stamps every
    row with one timestamp taken at start.)
    """
    from src.id_epochs import diagnostic_window

    q = db.query(func.max(RouteDiagnosticSegment.computed_at))
    if route_id is not None:
        q = q.filter(RouteDiagnosticSegment.route_id == route_id)
    computed_at = q.scalar()
    if computed_at is None:
        return None
    return diagnostic_window(id_epochs, computed_at).note()


def _diagnostic_scope(
    db: Session, id_epochs: tuple[date_type, ...], default_days: int
) -> tuple[datetime | None, int]:
    """Return ``(cutoff, effective_days)`` for readers that aggregate across routes.

    ``cutoff`` (``src.id_epochs.diagnostic_era_cutoff``) is the earliest
    ``computed_at`` still in the newest refresh's id era (``None`` = keep all);
    ``effective_days`` is the real length of that refresh's window, which is
    shorter than ``default_days`` when it was clamped at an id epoch.

    The divisor is the *newest* refresh's window length. A route whose rows come
    from an earlier post-epoch refresh (it failed in the newest one) is therefore
    divided by a slightly wrong number of days during the 30 days after an epoch.
    """
    from src.id_epochs import diagnostic_era_cutoff, diagnostic_window

    cutoff, _ = diagnostic_era_cutoff(db, id_epochs, count_stale=False)
    newest = db.query(func.max(RouteDiagnosticSegment.computed_at)).scalar()
    if newest is None:
        return cutoff, default_days
    w = diagnostic_window(id_epochs, newest)
    return cutoff, (w.days if w.epoch is not None else default_days)


def get_route_diagnostic_profile(
    db: Session,
    route_id: str,
    period: str = "all",
) -> dict:
    """Return the full diagnostic profile for one route and period.

    Reads the three materialized diagnostic tables for one (route_id, period)
    combination and returns them as three parallel lists: ``segments`` (per-
    segment slip + cumulative slip), ``timepoints`` (per-timepoint behavior
    classification), and ``direction_asymmetry`` (per-direction early%/late%).

    Segment rows include ``from_stop_name`` and ``to_stop_name`` joined from
    the current GTFS ``stops`` snapshot so the frontend can label axes and
    timepoint markers without a separate fetch.

    Timepoint rows include the stop name for display in the behavior table.

    Args:
        db: Active SQLAlchemy session.
        route_id: Route identifier (e.g. ``'D80'``).
        period: One of ``all`` / ``am_peak`` / ``midday`` / ``pm_peak`` /
            ``evening`` / ``late``. Defaults to ``all``.

    Returns:
        Dict with ``route_id``, ``period``, ``segments``, ``timepoints``, and
        ``direction_asymmetry``. Each list is ordered by
        ``(direction_id, from_seq)`` / ``(direction_id, timepoint_stop_id)`` /
        ``direction_id`` respectively. Returns empty lists when no
        materialized data exists for the route+period combination.
    """
    seg_rows = (
        db.query(RouteDiagnosticSegment)
        .filter(
            RouteDiagnosticSegment.route_id == route_id,
            RouteDiagnosticSegment.period == period,
        )
        .order_by(RouteDiagnosticSegment.direction_id, RouteDiagnosticSegment.from_seq)
        .all()
    )

    tp_rows = (
        db.query(RouteDiagnosticTimepoint)
        .filter(
            RouteDiagnosticTimepoint.route_id == route_id,
            RouteDiagnosticTimepoint.period == period,
        )
        .order_by(RouteDiagnosticTimepoint.direction_id, RouteDiagnosticTimepoint.timepoint_stop_id)
        .all()
    )

    dir_rows = (
        db.query(RouteDiagnosticDirection)
        .filter(
            RouteDiagnosticDirection.route_id == route_id,
            RouteDiagnosticDirection.period == period,
        )
        .order_by(RouteDiagnosticDirection.direction_id)
        .all()
    )

    # Bulk-load stop names so the frontend doesn't need a second trip.
    # is_current=True per CLAUDE.md.
    stop_ids: set[str] = set()
    for r in seg_rows:
        stop_ids.add(r.from_stop_id)
        stop_ids.add(r.to_stop_id)
    for r in tp_rows:
        stop_ids.add(r.timepoint_stop_id)

    stop_name_map: dict[str, str] = {}
    if stop_ids:
        stop_name_map = dict(
            db.query(Stop.stop_id, Stop.stop_name)
            .filter(Stop.stop_id.in_(stop_ids), Stop.is_current)
            .all()
        )

    segments = [
        {
            "direction_id": r.direction_id,
            "from_seq": r.from_seq,
            "from_stop_id": r.from_stop_id,
            "from_stop_name": stop_name_map.get(r.from_stop_id),
            "to_seq": r.to_seq,
            "to_stop_id": r.to_stop_id,
            "to_stop_name": stop_name_map.get(r.to_stop_id),
            "mean_slip_sec": r.mean_slip_sec,
            "cum_slip_sec": r.cum_slip_sec,
            "n_observations": r.n_observations,
            "is_timepoint": r.is_timepoint,
        }
        for r in seg_rows
    ]

    timepoints = [
        {
            "direction_id": r.direction_id,
            "timepoint_stop_id": r.timepoint_stop_id,
            "stop_name": stop_name_map.get(r.timepoint_stop_id),
            "classification": r.classification,
            "median_dev_entering": r.median_dev_entering,
            "median_dev_leaving": r.median_dev_leaving,
            "p10_dev_entering": r.p10_dev_entering,
            "p10_dev_leaving": r.p10_dev_leaving,
            "n_observations": r.n_observations,
        }
        for r in tp_rows
    ]

    direction_asymmetry = [
        {
            "direction_id": r.direction_id,
            "early_pct": r.early_pct,
            "late_pct": r.late_pct,
            "signature": r.signature,
            "n_observations": r.n_observations,
        }
        for r in dir_rows
    ]

    return {
        "route_id": route_id,
        "period": period,
        "segments": segments,
        "timepoints": timepoints,
        "direction_asymmetry": direction_asymmetry,
    }


# ---------------------------------------------------------------------------
# LLM-generated route diagnosis narrative (PR #141)
# ---------------------------------------------------------------------------


def get_route_diagnosis(
    db: Session,
    route_id: str,
    period: str = "all",
) -> dict | None:
    """Return the cached LLM narrative for one route and period.

    Reads from ``route_diagnosis_narrative`` (written offline by
    ``scripts/generate_route_diagnosis.py``; Claude is NEVER called here).
    Detects staleness by comparing the stored ``profile_snapshot_hash``
    against a freshly-computed hash of the current ``route_diagnostic_*``
    rows for the same ``(route_id, period)``.

    Args:
        db: Active SQLAlchemy session.
        route_id: Route identifier (e.g. ``'D80'``).
        period: One of ``all`` / ``am_peak`` / ``midday`` / ``pm_peak`` /
            ``evening`` / ``late``. Defaults to ``all``.

    Returns:
        Dict with ``narrative``, ``generated_at`` (ISO-8601 UTC), ``model_id``,
        ``prompt_version``, and ``is_stale`` (bool). Returns ``None`` when no
        cached narrative exists for the requested ``(route_id, period)``.
    """
    row = (
        db.query(RouteDiagnosisNarrative)
        .filter(
            RouteDiagnosisNarrative.route_id == route_id,
            RouteDiagnosisNarrative.period == period,
        )
        .first()
    )
    if row is None:
        return None

    # Re-compute the current profile hash for staleness detection.
    seg_rows = (
        db.query(RouteDiagnosticSegment)
        .filter(
            RouteDiagnosticSegment.route_id == route_id,
            RouteDiagnosticSegment.period == period,
        )
        .all()
    )
    tp_rows = (
        db.query(RouteDiagnosticTimepoint)
        .filter(
            RouteDiagnosticTimepoint.route_id == route_id,
            RouteDiagnosticTimepoint.period == period,
        )
        .all()
    )
    seg_dicts = [
        {
            "direction_id": r.direction_id,
            "from_seq": r.from_seq,
            "from_stop_id": r.from_stop_id,
            "to_seq": r.to_seq,
            "to_stop_id": r.to_stop_id,
            "mean_slip_sec": r.mean_slip_sec,
            "cum_slip_sec": r.cum_slip_sec,
            "n_observations": r.n_observations,
            "is_timepoint": r.is_timepoint,
        }
        for r in seg_rows
    ]
    tp_dicts = [
        {
            "direction_id": r.direction_id,
            "timepoint_stop_id": r.timepoint_stop_id,
            "classification": r.classification,
            "median_dev_entering": r.median_dev_entering,
            "median_dev_leaving": r.median_dev_leaving,
            "p10_dev_entering": r.p10_dev_entering,
            "p10_dev_leaving": r.p10_dev_leaving,
            "n_observations": r.n_observations,
        }
        for r in tp_rows
    ]
    current_hash = compute_profile_hash(seg_dicts, tp_dicts)
    is_stale = current_hash != row.profile_snapshot_hash

    return {
        "narrative": row.narrative,
        "generated_at": row.generated_at.isoformat() if row.generated_at else None,
        "model_id": row.model_id,
        "prompt_version": row.prompt_version,
        "is_stale": is_stale,
    }


# ---------------------------------------------------------------------------
# LLM-generated system-level weekly narrative (system weekly narrative,
# PR #219). Sibling to the route diagnosis narrative above (PR #141).
# ---------------------------------------------------------------------------

_SYSTEM_NARRATIVE_WEEK_DAYS = 7


def _system_metrics_week_dicts(db: Session, end_date: date_type, days: int) -> list[dict]:
    """Canonicalized ``system_metrics_daily`` rows for the `days`-day window
    ending at (and including) ``end_date``, for staleness-hash recomputation.

    Field set matches ``src.diagnosis_hash._canonical_system_metrics_row``.
    Mirrors ``scripts/generate_system_weekly_narrative.py:_fetch_week_rows``
    so writer and reader compute the identical hash from the same DB state —
    the same writer/reader duplication convention as the route diagnosis
    narrative's seg_dicts/tp_dicts construction above.
    """
    start_iso = (end_date - timedelta(days=days - 1)).isoformat()
    end_iso = end_date.isoformat()
    rows = (
        db.query(SystemMetricsDaily)
        .filter(
            SystemMetricsDaily.service_date >= start_iso,
            SystemMetricsDaily.service_date <= end_iso,
        )
        .order_by(SystemMetricsDaily.service_date)
        .all()
    )
    return [
        {
            "service_date": r.service_date,
            "otp_percentage": r.otp_percentage,
            "service_delivered_ratio": r.service_delivered_ratio,
            "ewt_seconds": r.ewt_seconds,
            "swt_seconds": r.swt_seconds,
            "bunching_rate": r.bunching_rate,
            "data_quality": r.data_quality,
        }
        for r in rows
    ]


def get_system_weekly_narrative(db: Session) -> dict | None:
    """Return the cached LLM weekly narrative for the most recently generated week.

    Reads from ``system_weekly_narrative`` (written offline by
    ``scripts/generate_system_weekly_narrative.py``; Claude is NEVER called
    here) and serves the row with the highest ``as_of_date`` — there is no
    period selector on this endpoint, unlike the per-route diagnosis.

    Staleness (``is_stale=True``) is set in either of two cases:

    - A genuinely newer *week* of data is available: ``system_metrics_daily``
      now extends at least ``_SYSTEM_NARRATIVE_WEEK_DAYS`` days past the
      cached row's ``as_of_date``, i.e. regenerating today would summarize
      an entirely different window — the hash isn't even recomputed in this
      case. This is deliberately not "any newer row at all": the nightly
      batch inserts a ``system_metrics_daily`` row every day while
      generation is manual, so a same-window comparison (``!=`` /
      day-granularity ``>``) would flag stale every single day regardless
      of whether a new week has actually landed. It also must not compare
      in the wrong direction: a scratch/dev DB that simply lags the
      narrative's own generation environment (``latest_available <
      row.as_of_date``) is not "a newer week has landed" and falls through
      to the hash check below instead of being forced stale outright.
    - The cached row's own window hasn't been superseded by a newer week,
      but the current + prior 7-day ``system_metrics_daily`` snapshot for
      that window no longer matches the hash stored at generation time
      (e.g. a late backfill revised a day's numbers, or — per the point
      above — a lagging DB is simply missing rows the narrative was
      generated from).

    Args:
        db: Active SQLAlchemy session.

    Returns:
        Dict with ``as_of_date``, ``narrative``, ``generated_at`` (ISO-8601
        UTC), ``model_id``, ``prompt_version``, and ``is_stale`` (bool).
        Returns ``None`` when no narrative has been generated yet.
    """
    row = db.query(SystemWeeklyNarrative).order_by(SystemWeeklyNarrative.as_of_date.desc()).first()
    if row is None:
        return None

    latest_available = db.query(func.max(SystemMetricsDaily.service_date)).scalar()
    as_of_date = date_type.fromisoformat(row.as_of_date)

    is_stale = False
    if latest_available is not None:
        latest_available_date = date_type.fromisoformat(latest_available)
        if latest_available_date >= as_of_date + timedelta(days=_SYSTEM_NARRATIVE_WEEK_DAYS):
            is_stale = True

    if not is_stale:
        current_week_rows = _system_metrics_week_dicts(db, as_of_date, _SYSTEM_NARRATIVE_WEEK_DAYS)
        prior_week_rows = _system_metrics_week_dicts(
            db,
            as_of_date - timedelta(days=_SYSTEM_NARRATIVE_WEEK_DAYS),
            _SYSTEM_NARRATIVE_WEEK_DAYS,
        )
        current_hash = compute_system_snapshot_hash(current_week_rows, prior_week_rows)
        is_stale = current_hash != row.metrics_snapshot_hash

    return {
        "as_of_date": row.as_of_date,
        "narrative": row.narrative,
        "generated_at": row.generated_at.isoformat() if row.generated_at else None,
        "model_id": row.model_id,
        "prompt_version": row.prompt_version,
        "is_stale": is_stale,
    }


# ---------------------------------------------------------------------------
# Cross-route segment diagnostic (NOTES-59)
# ---------------------------------------------------------------------------
#
# Reads `cross_route_segment_rollup` rows materialized nightly by
# `pipelines/refresh_cross_route_segments.py` (NOTES-59). Returns a ranked
# list of stop-pairs that appear on ≥2 routes, ordered by total
# trip-volume-weighted slip descending.

# Default lookback for the diagnostic materialization — mirrors the 30-day
# window used by `refresh_route_diagnostic_profile.py`. Used to convert
# n_total_observations into a per-day trip count estimate.
CROSS_ROUTE_SEGMENT_LOOKBACK_DAYS = DIAGNOSTIC_LOOKBACK_DAYS


def get_cross_route_segments(
    db: Session,
    *,
    period: str = "all",
    limit: int = 100,
    id_epochs: tuple[date_type, ...] = (),
) -> dict:
    """Return the ranked cross-route segment diagnostic for the given period.

    ``lookback_days`` reports the real window length: shorter than 30 when the
    stored refresh was clamped at an id epoch in ``id_epochs`` (issue #294).

    Reads ``cross_route_segment_rollup`` rows materialized nightly by
    ``pipelines/refresh_cross_route_segments.py``.  Each row represents a
    ``(from_stop_id, to_stop_id)`` stop-pair that is traversed by at least
    2 distinct routes.  Rows are ordered by ``total_weighted_slip_sec``
    descending — the infrastructure-investment ranked list.

    ``slip_min_per_trip`` is ``total_weighted_slip_sec / n_total_observations
    / 60`` — the average per-trip slip in minutes across all routes and
    directions that traverse the pair.  A positive value means buses are
    slower than scheduled on this segment on average; a high magnitude with
    many routes indicates a shared chokepoint.

    ``peak_period`` is populated on ``period='all'`` rows only (the named
    period with highest weighted slip for the pair).

    The ``contributing_routes`` field is the deserialized JSON array from
    the rollup table — a list of per-route breakdown rows sorted by trip
    volume.

    Per CLAUDE.md: ``stops`` join uses ``is_current=True``.

    Args:
        db: SQLAlchemy session.
        period: One of ``all`` / ``am_peak`` / ``midday`` / ``pm_peak`` /
            ``evening`` / ``late`` — must match the materialized period set.
        limit: Cap on returned rows (default 100, max 500).

    Returns:
        Dict with ``period``, ``lookback_days``, ``n_rows``, and ``segments``
        (ranked list, each row carries from/to stop ids + names, route count,
        route names summary, total weighted slip, slip_min_per_trip, peak_period,
        and contributing_routes drilldown).
    """
    import json as _json

    if limit < 1:
        limit = 1
    if limit > 500:
        limit = 500

    _, lookback_days = _diagnostic_scope(db, id_epochs, CROSS_ROUTE_SEGMENT_LOOKBACK_DAYS)
    rollup_rows = (
        db.query(CrossRouteSegmentRollup)
        .filter(CrossRouteSegmentRollup.period == period)
        .order_by(CrossRouteSegmentRollup.total_weighted_slip_sec.desc())
        .limit(limit)
        .all()
    )

    if not rollup_rows:
        return {
            "period": period,
            "lookback_days": lookback_days,
            "n_rows": 0,
            "segments": [],
        }

    # Bulk-load stop names for all from/to stop_ids.
    stop_ids = {r.from_stop_id for r in rollup_rows} | {r.to_stop_id for r in rollup_rows}
    stop_name_map: dict[str, str | None] = dict(
        db.query(Stop.stop_id, Stop.stop_name)
        .filter(Stop.stop_id.in_(stop_ids), Stop.is_current)
        .all()
    )

    out: list[dict] = []
    for r in rollup_rows:
        contributing = _json.loads(r.contributing_routes_json)
        # Average per-trip slip across all contributing routes.
        slip_min_per_trip = (
            (r.total_weighted_slip_sec / r.n_total_observations / 60.0)
            if r.n_total_observations > 0
            else 0.0
        )
        # Compact route names list for the "Contributing routes" column.
        route_short_names = sorted({c["route_short_name"] or c["route_id"] for c in contributing})
        out.append(
            {
                "from_stop_id": r.from_stop_id,
                "from_stop_name": stop_name_map.get(r.from_stop_id),
                "to_stop_id": r.to_stop_id,
                "to_stop_name": stop_name_map.get(r.to_stop_id),
                "n_routes": r.n_routes,
                "route_short_names": route_short_names,
                "total_weighted_slip_sec": r.total_weighted_slip_sec,
                "slip_min_per_trip": slip_min_per_trip,
                "n_total_observations": r.n_total_observations,
                "peak_period": r.peak_period,
                "contributing_routes": contributing,
            }
        )

    return {
        "period": period,
        "lookback_days": lookback_days,
        "n_rows": len(out),
        "segments": out,
    }


def get_corridor_rollup(
    db: Session,
    *,
    period: str = "all",
    limit: int = 100,
) -> dict:
    """Return ranked corridor rollup rows for the given period (NOTES-62).

    Joins ``corridor_slip_rollup`` against ``corridors`` and bulk-loads
    ``corridor_route_membership`` so each row carries its contributing
    routes for the drill-down panel. Ordering: ``total_weighted_slip_sec``
    desc — the infrastructure-investment ranking.

    The payload includes ``geometry_wkt`` (LINESTRING) so the frontend
    can render the corridor on a Leaflet map without an extra round-trip.

    Args:
        db: SQLAlchemy session.
        period: One of ``all`` / ``am_peak`` / ``midday`` / ``pm_peak`` /
            ``evening`` / ``late``.
        limit: Cap on returned rows (default 100, clamped to [1, 500]).

    Returns:
        Dict with ``level='corridor'``, ``period``, ``n_rows``, and
        ``corridors`` (ranked list of corridor rollup rows, each with
        start/end stop names, geometry, slip stats, and
        ``contributing_routes`` breakdown).
    """
    if limit < 1:
        limit = 1
    if limit > 500:
        limit = 500

    rows = (
        db.query(CorridorSlipRollup, Corridor)
        .join(Corridor, Corridor.corridor_id == CorridorSlipRollup.corridor_id)
        .filter(CorridorSlipRollup.period == period)
        .order_by(CorridorSlipRollup.total_weighted_slip_sec.desc())
        .limit(limit)
        .all()
    )

    if not rows:
        return {
            "level": "corridor",
            "period": period,
            "n_rows": 0,
            "corridors": [],
        }

    corridor_ids = [c.corridor_id for (_, c) in rows]

    memberships = (
        db.query(CorridorRouteMembership)
        .filter(CorridorRouteMembership.corridor_id.in_(corridor_ids))
        .all()
    )
    by_corridor: dict[int, list[CorridorRouteMembership]] = {}
    for m in memberships:
        by_corridor.setdefault(m.corridor_id, []).append(m)

    stop_ids = {c.start_stop_id for (_, c) in rows} | {c.end_stop_id for (_, c) in rows}
    stop_name_map: dict[str, str | None] = dict(
        db.query(Stop.stop_id, Stop.stop_name)
        .filter(Stop.stop_id.in_(stop_ids), Stop.is_current)
        .all()
    )

    corridors_payload: list[dict] = []
    for slip, corridor in rows:
        contributing = [
            {
                "route_id": m.route_id,
                "direction_id": m.direction_id,
                "canonical_shape_id": m.canonical_shape_id,
                "start_stop_sequence": m.start_stop_sequence,
                "end_stop_sequence": m.end_stop_sequence,
            }
            for m in by_corridor.get(corridor.corridor_id, [])
        ]
        corridors_payload.append(
            {
                "corridor_id": corridor.corridor_id,
                "display_name": corridor.display_name,
                "direction_cardinal": corridor.direction_cardinal,
                "start_stop_id": corridor.start_stop_id,
                "start_stop_name": stop_name_map.get(corridor.start_stop_id),
                "end_stop_id": corridor.end_stop_id,
                "end_stop_name": stop_name_map.get(corridor.end_stop_id),
                "length_m": corridor.length_m,
                "n_routes": corridor.n_routes,
                "route_set": corridor.route_set,
                "geometry_wkt": corridor.geometry_wkt,
                "n_route_directions": slip.n_route_directions,
                "n_observed_segments": slip.n_observed_segments,
                "n_total_observations": slip.n_total_observations,
                "total_weighted_slip_sec": slip.total_weighted_slip_sec,
                "mean_slip_per_segment_sec": slip.mean_slip_per_segment_sec,
                "mean_slip_per_observation_sec": slip.mean_slip_per_observation_sec,
                "peak_period": slip.peak_period,
                "contributing_routes": contributing,
            }
        )

    return {
        "level": "corridor",
        "period": period,
        "n_rows": len(corridors_payload),
        "corridors": corridors_payload,
    }


def get_corridor_constituent_segments(
    db: Session,
    *,
    corridor_id: int,
    period: str = "all",
    id_epochs: tuple[date_type, ...] = (),
) -> dict:
    """Return per-route stop-pair segments inside a single corridor (NOTES-62).

    ``id_epochs`` (issue #294): rows older than the newest refresh's id era are
    ignored (a route the refresh dropped keeps old-era stop ids).

    For each contributing route in ``corridor_route_membership``, fetches
    the ``route_diagnostic_segment`` rows for that ``(route_id,
    direction_id)`` whose ``(from_seq, to_seq)`` falls inside the
    membership's ``[start_stop_sequence, end_stop_sequence]`` window —
    matching the same boundary the slip rollup pipeline uses
    (``pipelines/refresh_corridor_slip.py``). Results are joined with
    ``stops`` for human-readable from/to stop names and ordered by
    ``mean_slip_sec`` desc so the worst constituent shows up first in
    the drill-down panel.

    Caller is responsible for verifying ``corridor_id`` exists; this
    function returns an empty ``segments`` list (not 404) when the
    membership table has nothing for the corridor.

    Args:
        db: SQLAlchemy session.
        corridor_id: ID from ``corridors.corridor_id``.
        period: One of ``all`` / ``am_peak`` / ``midday`` / ``pm_peak`` /
            ``evening`` / ``late``.

    Returns:
        Dict with ``corridor_id``, ``period``, and ``segments`` (each
        carrying route + direction + from/to stop ids and names +
        mean_slip_sec + n_observations).
    """
    from sqlalchemy import and_, or_

    membership = (
        db.query(CorridorRouteMembership)
        .filter(CorridorRouteMembership.corridor_id == corridor_id)
        .all()
    )
    if not membership:
        return {"corridor_id": corridor_id, "period": period, "segments": []}

    route_conditions = [
        and_(
            RouteDiagnosticSegment.route_id == m.route_id,
            RouteDiagnosticSegment.direction_id == m.direction_id,
            RouteDiagnosticSegment.from_seq >= m.start_stop_sequence,
            RouteDiagnosticSegment.to_seq <= m.end_stop_sequence,
        )
        for m in membership
    ]

    q = db.query(RouteDiagnosticSegment).filter(
        RouteDiagnosticSegment.period == period,
        or_(*route_conditions),
    )
    cutoff, _ = _diagnostic_scope(db, id_epochs, CROSS_ROUTE_SEGMENT_LOOKBACK_DAYS)
    if cutoff is not None:
        q = q.filter(RouteDiagnosticSegment.computed_at >= cutoff)
    rows = q.order_by(RouteDiagnosticSegment.mean_slip_sec.desc()).all()

    if not rows:
        return {"corridor_id": corridor_id, "period": period, "segments": []}

    stop_ids = {r.from_stop_id for r in rows} | {r.to_stop_id for r in rows}
    stop_name_map: dict[str, str | None] = dict(
        db.query(Stop.stop_id, Stop.stop_name)
        .filter(Stop.stop_id.in_(stop_ids), Stop.is_current)
        .all()
    )

    segments_payload = [
        {
            "route_id": r.route_id,
            "direction_id": r.direction_id,
            "from_stop_id": r.from_stop_id,
            "from_stop_name": stop_name_map.get(r.from_stop_id),
            "from_seq": r.from_seq,
            "to_stop_id": r.to_stop_id,
            "to_stop_name": stop_name_map.get(r.to_stop_id),
            "to_seq": r.to_seq,
            "mean_slip_sec": r.mean_slip_sec,
            "n_observations": r.n_observations,
        }
        for r in rows
    ]
    return {
        "corridor_id": corridor_id,
        "period": period,
        "segments": segments_payload,
    }


# Bulk system-map shapes (NOTES-84). One representative simplified polyline
# per current route. Keyed by `db_identity` (NOTES-139 review finding 1)
# because the payload only changes on GTFS reload OF A GIVEN DATABASE --
# without the db-identity component, `?agency=sfmta` and the default
# WMATA request would share the single "system" slot and serve each
# other's shapes; the short TTL exists to pick a reload up without a
# restart.
_SHAPES_TTL_SEC = 60.0
_shapes_cache: dict[str, tuple[float, dict]] = {}


def get_system_shapes(db: Session) -> dict:
    """All current routes' representative polylines for the Overview system map.

    For each route with at least one ``is_current`` trip, elects the
    ``shape_id`` serving the most current trips (ties broken by shape_id for
    determinism) and returns its points, Douglas-Peucker-simplified, as
    compact ``[lat, lon]`` pair-arrays.

    Returns:
        ``{"routes": [{"route_id": ..., "points": [[lat, lon], ...]}, ...]}``
        sorted by route_id. Routes whose elected shape has < 2 points are
        omitted (nothing drawable).

    Cached for ``_SHAPES_TTL_SEC`` under `db_identity(db)` — the payload
    is a pure function of the current GTFS snapshot IN THAT DATABASE
    (NOTES-139 review finding 1).
    """
    cache_key = _db_identity(db)
    cached = _shapes_cache.get(cache_key)
    if cached is not None and (time.monotonic() - cached[0]) < _SHAPES_TTL_SEC:
        return cached[1]

    trip_counts = (
        db.query(Trip.route_id, Trip.shape_id, func.count(Trip.id).label("n"))
        .filter(Trip.is_current.is_(True), Trip.shape_id.isnot(None))
        .group_by(Trip.route_id, Trip.shape_id)
        .all()
    )
    best: dict[str, tuple[int, str]] = {}
    for route_id, shape_id, n in trip_counts:
        candidate = (n, shape_id)
        if route_id not in best or candidate > best[route_id]:
            best[route_id] = candidate

    shape_ids = {shape_id for (_, shape_id) in best.values()}
    points_by_shape: dict[str, list[tuple[float, float]]] = {s: [] for s in shape_ids}
    if shape_ids:
        rows = (
            db.query(Shape.shape_id, Shape.shape_pt_lat, Shape.shape_pt_lon)
            .filter(Shape.shape_id.in_(shape_ids))
            .order_by(Shape.shape_id, Shape.shape_pt_sequence)
            .all()
        )
        for shape_id, lat, lon in rows:
            points_by_shape[shape_id].append((lat, lon))

    routes = []
    for route_id in sorted(best):
        _, shape_id = best[route_id]
        simplified = simplify_polyline(points_by_shape.get(shape_id, []))
        if len(simplified) >= 2:
            routes.append({"route_id": route_id, "points": [[lat, lon] for lat, lon in simplified]})

    result = {"routes": routes}
    _shapes_cache[cache_key] = (time.monotonic(), result)
    return result

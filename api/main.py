"""
FastAPI application for WMATA Performance Dashboard API

This API serves pre-computed transit performance metrics for the web dashboard.
Endpoints provide route-level OTP, headway, and speed data.
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from functools import cache

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text
from sqlalchemy.exc import OperationalError, ProgrammingError

from api.aggregations import (
    DetailNotRetainedError,
    _latest_service_date_with_stop_events,
    compute_block_timeline,
    diagnostic_window_note,
    get_active_blocks,
    get_agency_comparison_data,
    get_all_routes_scorecard,
    get_corridor_constituent_segments,
    get_corridor_rollup,
    get_cross_route_segments,
    get_live_metrics_for_window,
    get_retention_info,
    get_route_blocks,
    get_route_bunching_causes,
    get_route_contributors,
    get_route_detail_metrics,
    get_route_diagnosis,
    get_route_diagnostic_profile,
    get_route_period_drilldown,
    get_route_recent_runs,
    get_route_stop_diagnostics,
    get_route_trend_data,
    get_run_deviations,
    get_schedule_audit,
    get_system_shapes,
    get_system_trend_data,
    get_system_weekly_narrative,
    require_detail_retained,
    retention_note,
)
from api.config import settings
from src.database import get_session
from src.id_epochs import clamp_window_start, epoch_note
from src.models import Corridor, FeedInfo, GTFSSnapshot, VehiclePosition
from src.route_diagnostics import ALL_PERIODS as DIAGNOSTIC_PERIODS
from src.time_periods import (
    ALL_DAY_TYPES,
    ALL_HOURS,
    VALID_DAY_TYPES,
    VALID_PERIOD_KEYS,
)
from src.timezones import eastern_today, utcnow_naive

logger = logging.getLogger(__name__)

_AGENCY_QUERY_DESCRIPTION = (
    "Agency name matching config/agencies/<name>.yaml. Defaults to wmata, "
    "reproducing pre-NOTES-139 behavior exactly."
)


def _valid_agency_names() -> list[str]:
    """List agency names with a config/agencies/<name>.yaml file, sorted.

    Backs the 404 detail message in `_session_for_agency` so an unknown
    agency name comes back with the list of names that would have worked.
    Also doubles as the allowlist `_session_for_agency` checks an `agency`
    value against BEFORE touching the filesystem with it (NOTES-139 review
    finding 2) — this glob only ever reads the fixed `config/agencies/`
    directory, never a caller-controlled path.

    Returns:
        Sorted list of agency name strings (yaml stems).
    """
    from src.agency_config import CONFIG_DIR

    return sorted(p.stem for p in CONFIG_DIR.glob("*.yaml"))


@cache
def _load_agency_config_cached(agency: str):
    """Memoized `load_agency_config(agency)` (NOTES-139 review finding 8).

    The yaml is static for the life of the process (there's no hot-reload
    path for `config/agencies/*.yaml`), so re-parsing it from disk on
    every request is pure waste — every DB-backed endpoint now calls
    `_session_for_agency` once per request. Deliberately caches only the
    parsed `AgencyConfig`, NOT the resolved database URL: env-var
    resolution (`resolve_agency_db_url`) still happens fresh on every call
    in `_session_for_agency`, so tests that monkeypatch e.g.
    `SFMTA_DATABASE_URL` between requests keep working. `agency` is
    validated against `_valid_agency_names()` before this is ever called,
    so the only way it can raise is a malformed-but-present yaml file
    (missing key / bad auth style) or a TOCTOU race (file removed between
    the allowlist check and this load) -- `functools.cache` never
    caches a raised exception, so both cases are simply retried, and
    correctly re-fail, on the next request.

    Args:
        agency: Agency name, already validated against
            `_valid_agency_names()`.

    Returns:
        The `AgencyConfig` for `agency`.
    """
    from src.agency_config import load_agency_config

    return load_agency_config(agency)


def _session_for_agency(agency: str):
    """Resolve an `agency` query-param value to an open DB session.

    Every endpoint below except `/`, `/health`, and `/api/agency-comparison`
    accepts an `agency` query parameter (NOTES-139, wave 1 of the 2026-09 UX
    program) and opens its session through this helper instead of a bare
    `get_session()`. `agency="wmata"` (the default) reproduces the
    pre-NOTES-139 behavior exactly: `config/agencies/wmata.yaml`'s
    `database.url_env` IS `DATABASE_URL`, the same env var
    `get_session(db_url=None)` already reads.

    `agency` is checked against `_valid_agency_names()` BEFORE any
    filesystem access with the raw value (NOTES-139 review finding 2) --
    otherwise `agency` flows straight into `CONFIG_DIR / f"{agency}.yaml"`
    inside `load_agency_config`, and a value like `../frequent_routes`
    would resolve to a real file elsewhere under `config/` and 500 with a
    confusing `KeyError` instead of a clean 404, which also makes
    404-vs-500 an oracle for which files exist on disk. An unknown name
    404s with the list of valid names. A present-but-malformed config
    (missing key, bad `auth` style, invalid yaml) 500s with a generic
    message rather than leaking the parse error. A known agency whose
    database URL env var isn't set (e.g. a fresh dev box without
    `SFMTA_DATABASE_URL`) 503s naming the missing env var. This is a
    read-only GET path, so it degrades loudly with a clear client-facing
    status rather than either silently falling back to `DATABASE_URL`
    (see `MissingAgencyDatabaseUrlError`) or 500ing uninformatively.

    Args:
        agency: Agency name, expected to match a
            `config/agencies/<agency>.yaml` file.

    Returns:
        An open SQLAlchemy `Session` for the resolved agency database.
        Caller owns closing it, matching every handler's existing
        `try/finally: db.close()` pattern.
    """
    import yaml

    from src.agency_config import MissingAgencyDatabaseUrlError, resolve_agency_db_url

    valid = _valid_agency_names()
    if agency not in valid:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown agency {agency!r}. Valid agencies: {', '.join(valid)}",
        )

    try:
        cfg = _load_agency_config_cached(agency)
    except (KeyError, ValueError, yaml.YAMLError):
        logger.exception("Malformed agency config for agency=%r", agency)
        raise HTTPException(
            status_code=500,
            detail=f"Agency {agency!r} is misconfigured; check the server logs.",
        ) from None
    except FileNotFoundError:
        # TOCTOU: the yaml existed for `_valid_agency_names()`'s glob but
        # is gone by the time we load it. Same client-facing outcome as
        # never having been valid.
        raise HTTPException(
            status_code=404,
            detail=f"Unknown agency {agency!r}. Valid agencies: {', '.join(valid)}",
        ) from None

    try:
        db_url = resolve_agency_db_url(cfg)
    except MissingAgencyDatabaseUrlError:
        # Deliberately not `str(exc)`: that message is written for
        # pipeline callers ("...could write into the wrong database") --
        # misleading language on this read-only GET path, which never
        # writes anything.
        raise HTTPException(
            status_code=503,
            detail=(
                f"Agency {agency!r} has no database configured: {cfg.database_url_env} is not set."
            ),
        ) from None

    return get_session(db_url)


def _warm_scorecard_cache_sync():
    """Compute the windowed scorecard once so the first user request finds a warm cache.

    Runs in a background thread at app startup. The cold compute is ~30-40s
    for the 7-day window (7 days x per-date EWT/bunching/SD/OTP); paying it
    once at boot beats making the first user wait. Subsequent requests
    within the 1-hour per-date TTL hit dict-lookup speed.

    Warms both the 7-day and 30-day windows for wmata (NOTES-143): the
    frontend's default window moved to 30 days (PR #239), so warming only
    7 would leave every first 30-day request -- the common case now --
    paying the cold-compute cost anyway. Cold-cache cost grows roughly
    linearly in `days` (see `get_live_metrics_for_window`'s docstring), so
    the 30-day window costs roughly 4x the 7-day figure above (~120-160s)
    on top of it -- warming both here roughly quintuples this function's
    total startup cost versus the original 7-day-only warm-up, not the
    ~2x a naive "one more window" read might suggest. Still worth paying
    once at boot rather than on the first 30-day request. Deliberately
    does NOT warm sfmta: it's a secondary agency with much lighter
    traffic, so pre-warming it would add roughly as much again to startup
    for a page that's rarely the first hit.
    """
    try:
        db = get_session()
        try:
            end_date = _latest_service_date_with_stop_events(db)
            if end_date is None:
                logger.info("Scorecard warm-up skipped: no derived stop_events yet")
                return
            get_live_metrics_for_window(db, end_date, 7)
            get_live_metrics_for_window(db, end_date, 30)
            get_system_shapes(db)
            logger.info("System shapes cache warmed")
            logger.info("Scorecard cache warmed for window ending %s (7d + 30d)", end_date)
        finally:
            db.close()
    except Exception:
        # Warming is best-effort — never let it crash startup. A failure
        # here just means the first user request pays the cold cost.
        logger.exception("Scorecard cache warm-up failed")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Kick off background cache warming at startup, no-op on shutdown."""
    asyncio.create_task(asyncio.to_thread(_warm_scorecard_cache_sync))
    yield


# Create FastAPI app
app = FastAPI(
    title="WMATA Performance API",
    description="REST API for WMATA transit performance metrics",
    version="1.0.0",
    lifespan=lifespan,
)

# Enable CORS for frontend development
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_allow_origins,  # dev: ["*"]; prod: set CORS_ALLOW_ORIGINS
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root():
    """API root - health check"""
    return {"status": "ok", "name": "WMATA Performance API", "version": "1.0.0", "docs": "/docs"}


@app.get("/health")
async def health_check():
    """
    Comprehensive health check endpoint for monitoring

    Checks:
    - API service status
    - Database connectivity
    - Recent data collection activity

    Returns:
        Health status with component details and timestamps
    """
    health_status = {
        "status": "healthy",
        "timestamp": utcnow_naive().isoformat(),
        "service": "wmata-dashboard-api",
        "version": "1.0.0",
        "checks": {},
    }

    # Check database connectivity
    try:
        db = get_session()
        try:
            # Test database connection with a simple query
            db.execute(text("SELECT 1")).scalar()
            health_status["checks"]["database"] = {
                "status": "healthy",
                "message": "Database connection successful",
            }

            # Check for recent data collection (last 5 minutes)
            five_minutes_ago = utcnow_naive() - timedelta(minutes=5)
            recent_data_count = (
                db.query(VehiclePosition)
                .filter(VehiclePosition.timestamp >= five_minutes_ago)
                .count()
            )

            if recent_data_count > 0:
                health_status["checks"]["data_collection"] = {
                    "status": "healthy",
                    "message": f"Recent data: {recent_data_count} vehicle positions in last 5 min",
                }
            else:
                health_status["checks"]["data_collection"] = {
                    "status": "warning",
                    "message": "No recent data collected in last 5 minutes",
                }
                health_status["status"] = "degraded"
        finally:
            db.close()
    except Exception as e:
        health_status["status"] = "unhealthy"
        health_status["checks"]["database"] = {
            "status": "unhealthy",
            "message": f"Database connection failed: {str(e)}",
        }

    return health_status


def _feed_expiry_status(feed_end_date: str | None) -> str | None:
    """Classify a GTFS `feed_end_date` (YYYYMMDD string) against Eastern today.

    Returns `"expired"` when the date has already passed, `"expiring_soon"`
    when it falls within the next 7 days inclusive (0-7 days out, so a feed
    valid only through today is already flagged), `"ok"` when it's more than
    7 days out, or `None` when there's no feed_end_date to classify (fresh
    DB, no reload yet — distinct from "ok" so the UI doesn't imply health
    it hasn't verified).

    `feed_end_date` is zero-padded 8-char YYYYMMDD per the GTFS spec (unlike
    the unpadded `arrival_time` gotcha), so a direct `strptime` is normally
    safe — but the column is written straight from an unvalidated CSV field
    (`scripts/reload_gtfs_complete.py`, `scripts/init_database.py`), so a
    malformed value is treated the same as a missing one rather than
    raising and 500ing the endpoint.
    """
    if not feed_end_date:
        return None
    try:
        end_date = datetime.strptime(feed_end_date, "%Y%m%d").date()
    except (ValueError, TypeError):
        return None
    today = eastern_today()
    if end_date < today:
        return "expired"
    if end_date <= today + timedelta(days=7):
        return "expiring_soon"
    return "ok"


@app.get("/api/gtfs/freshness")
async def get_gtfs_freshness(agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION)):
    """
    Return metadata for the most recent GTFS snapshot, plus a feed-expiry alarm.

    Thin observability endpoint so the dashboard can surface a "schedule
    current as of …" indicator and a stale schedule is visible instead of
    silent (NOTES-90). Returns the newest row from `gtfs_snapshots` (by
    `snapshot_date`, falling back to `created_at` for tie-breaks) plus the
    newest `feed_info` row for the `feed_end_date` / `feed_start_date`
    expiry check — `feed_info` is truncated and reinserted on every GTFS
    reload (`scripts/reload_gtfs_complete.py`), so there's normally exactly
    one row, but we still order defensively. When either table is empty
    (fresh DB, no reload yet) the corresponding fields are null.

    Returns:
        Dict with `snapshot_date`, `created_at`, `feed_version`, the
        per-table counts at load time, `feed_start_date`, `feed_end_date`
        (raw YYYYMMDD strings), and `status` — one of `expired` /
        `expiring_soon` (within 7 days inclusive) / `ok`, or null when
        `feed_end_date` is unavailable. Datetimes are ISO8601 strings
        (naive UTC, matching storage convention); the frontend converts to
        Eastern for display.
    """
    db = _session_for_agency(agency)
    try:
        snapshot = (
            db.query(GTFSSnapshot)
            .order_by(GTFSSnapshot.snapshot_date.desc(), GTFSSnapshot.created_at.desc())
            .first()
        )
        feed_info = (
            db.query(FeedInfo).order_by(FeedInfo.created_at.desc(), FeedInfo.id.desc()).first()
        )
        feed_end_date = feed_info.feed_end_date if feed_info else None
        feed_start_date = feed_info.feed_start_date if feed_info else None

        result = {
            "snapshot_date": None,
            "created_at": None,
            "feed_version": None,
            "routes_count": None,
            "stops_count": None,
            "trips_count": None,
            "feed_start_date": feed_start_date,
            "feed_end_date": feed_end_date,
            "status": _feed_expiry_status(feed_end_date),
        }
        if snapshot is not None:
            result.update(
                {
                    "snapshot_date": snapshot.snapshot_date.isoformat()
                    if snapshot.snapshot_date
                    else None,
                    "created_at": snapshot.created_at.isoformat() if snapshot.created_at else None,
                    "feed_version": snapshot.feed_version,
                    "routes_count": snapshot.routes_count,
                    "stops_count": snapshot.stops_count,
                    "trips_count": snapshot.trips_count,
                }
            )
        return result
    finally:
        db.close()


@app.get("/api/routes")
async def get_routes(
    days: int = 7, agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION)
):
    """
    Get performance scorecard for all routes, pooled over a rolling window.

    Each metric is pooled across `[end_date - days + 1, end_date]` where
    `end_date` is the latest service_date with derived stop_events. Returns
    `{window: {start, end, days}, routes: [...]}` so the frontend can label
    the visible date range. Used by the dashboard landing page.

    Args:
        days: Window length in days (default: 7, capped at 30 to bound the
            cold-cache cost)

    Returns:
        Dict with `window` and `routes` (route summaries sorted by OTP desc).
    """
    if days < 1:
        days = 1
    if days > 30:
        days = 30
    db = _session_for_agency(agency)
    try:
        # `is_frequent` / `targets` are agency-aware inside the scorecard
        # builder itself (NOTES-143, the agency switch UI PR) — a non-wmata
        # agency gets an empty frequent-route designation and system-
        # default-only targets rather than WMATA's per-route config
        # applied to the wrong routes. See `src/frequent_routes.py` /
        # `src/route_targets.py`.
        result = get_all_routes_scorecard(db, days=days, agency=agency)
        # Scorecard metrics come from the daily overlay (kept forever); the
        # block flags the pieces still pooled live from runs/stop_events
        # (excess-trip-time, dates with no overlay row) when dates in the
        # window were pruned.
        return _with_retention(result, db, agency, _agency_today(agency) - timedelta(days=days))
    finally:
        db.close()


@app.get("/api/routes/contributors")
async def get_routes_contributors(
    metric: str = "otp",
    days: int = 30,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Routes ranked by their contribution to system underperformance (NOTES-39).

    For each route, contribution is `(reference - route_value) * scheduled_trips`
    for higher-is-better metrics (OTP, service-delivered) — sign-flipped for
    lower-is-better metrics (EWT, bunching) so a positive score always means
    "this route is dragging the system down." The reference is the route's
    configured target from `config/route_targets.yaml` when set (PR #99),
    otherwise the system 30-day window mean from `system_metrics_daily`
    (`baseline_value`). Each row reports `reference_source` so the frontend
    can disclose which was used. Scheduled-trip count over the window is
    the only volume proxy in the data — ridership is not available — so
    the score answers "where would moving the needle move the system
    most?" rather than just "which route looks worst."

    `route_value` is a genuine `days`-window figure for every metric
    (NOTES-123): OTP averages per-day percentages; service-delivered, EWT,
    and bunching pool sufficient statistics across the window (the same
    machinery the routes scorecard uses). Both paths, and the baseline
    window mean, anchor on the same date (the latest service_date with any
    derived stop_events) and exclude dates flagged `data_quality='partial'`
    in `system_metrics_daily` so a collection-outage day doesn't stand in
    for (or disproportionately swing) an entire window's worth of signal.
    `days_included` reports how many dates in the window actually fed
    `baseline_value` — not just `days` minus the partial-flagged count, so
    a stretch of not-yet-materialized trailing days also shows up as a
    thinner window.

    Args:
        metric: One of `otp`, `service_delivered`, `ewt`, `bunching`
        days: Window length in days (default: 30, capped at 90)

    Returns:
        Dict with `metric`, `days`, `days_included`, `baseline_value`,
        `higher_is_better`, and `contributors` (list ranked by
        `contribution_score` desc).
    """
    valid_metrics = ["otp", "service_delivered", "ewt", "bunching"]
    if metric not in valid_metrics:
        raise HTTPException(
            status_code=400, detail=f"Invalid metric. Must be one of: {', '.join(valid_metrics)}"
        )
    if days < 1:
        days = 1
    if days > 90:
        days = 90

    db = _session_for_agency(agency)
    try:
        result = get_route_contributors(db, metric=metric, days=days, agency=agency)
        latest = get_retention_info(db, agency)["latest_detail_date"]
        anchor = datetime.strptime(latest, "%Y-%m-%d").date() if latest else eastern_today()
        return {
            **result,
            "retention": retention_note(db, agency, anchor - timedelta(days=days - 1)),
        }
    finally:
        db.close()


@app.get("/api/routes/{route_id}")
async def get_route(
    route_id: str,
    days: int = 7,
    day_type: str = ALL_DAY_TYPES,
    period: str = ALL_HOURS,
    otp_window: str = Query("official", pattern="^(official|rider)$"),
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Get detailed metrics for a specific route

    Returns current performance metrics and metadata for a route.
    Used by the route detail page header.

    `day_type` and `period` (NOTES-41) re-slice the live KPIs (OTP split,
    EWT, bunching) by day-of-week and agency-local time of day.
    Excess-trip-time and service-delivered are trip-level so `period`
    doesn't change their values; `day_type` does, by anchoring on the
    latest matching service_date.

    `otp_window` (NOTES-144) picks the on-time deviation bounds for the
    OTP fields (`otp_all_pct` / `otp_origin_pct` / `otp_destination_pct`)
    and therefore also `grade` (scored on `otp_all_pct`): `official`
    (default, WMATA scorecard -2min/+7min) or `rider` (stricter
    rider-experience -1min/+3min, see issue #252). It does not
    affect `deltas`, which is sourced from the precomputed daily overlay
    and stays official-window regardless.

    Args:
        route_id: Route identifier (e.g., 'C51')
        days: Window for the excess-trip-time freshest-day lookup
        day_type: One of `all` (default), `weekday`, `saturday`, `sunday`
        period: One of `all` (default), `am_peak`, `midday`, `pm_peak`,
            `evening`, `late`
        otp_window: One of `official` (default) or `rider`.

    Returns:
        Detailed route metrics — live OTP/EWT/bunching, service-delivered,
        excess-trip-time, frequency class. Echoes `day_type_filter` and
        `period_key` so the UI can render the active-filter chip without
        holding extra state.
    """
    if day_type not in VALID_DAY_TYPES:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid day_type. Must be one of: {', '.join(VALID_DAY_TYPES)}",
        )
    if period not in VALID_PERIOD_KEYS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid period. Must be one of: {', '.join(VALID_PERIOD_KEYS)}",
        )

    db = _session_for_agency(agency)
    try:
        # `is_frequent` / `targets` are agency-aware inside the metrics
        # builder itself (NOTES-143) — see the matching comment in
        # `get_routes` above.
        result = get_route_detail_metrics(
            db,
            route_id,
            days=days,
            day_type_filter=day_type,
            period_key=period,
            otp_window=otp_window,
            agency=agency,
        )
        if result.get("error"):
            raise HTTPException(status_code=404, detail=result["error"])
        return _with_retention(result, db, agency, _agency_today(agency) - timedelta(days=days))
    finally:
        db.close()


@app.get("/api/routes/{route_id}/trend")
async def get_route_trend(
    route_id: str,
    metric: str = "otp",
    days: int = 30,
    day_type: str = ALL_DAY_TYPES,
    period: str = ALL_HOURS,
    otp_window: str = Query("official", pattern="^(official|rider)$"),
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Get time-series trend data for a specific route metric

    Returns daily values for a metric over time, used for trend charts.

    `day_type` (NOTES-41) emits null on dates whose day-of-week doesn't
    match (sparkline draws gaps cleanly rather than collapsing the time
    axis). `period` is meaningful only for `metric=otp` — when set, OTP
    is recomputed per-day from `stop_events` with the hour filter applied.
    `service_delivered` and `excess_trip_time` are trip-level and ignore
    `period`.

    `otp_window` (NOTES-144) picks the on-time deviation bounds for
    `metric=otp`: `official` (default, WMATA scorecard -2min/+7min, keeps
    today's numbers) or `rider` (stricter rider-experience -1min/+3min,
    see issue #252). Ignored for other metrics.

    Args:
        route_id: Route identifier (e.g., 'C51')
        metric: Metric to analyze ('otp', 'service_delivered',
            'excess_trip_time')
        days: Number of days to analyze (default: 30)
        day_type: One of `all` (default), `weekday`, `saturday`, `sunday`
        period: One of `all` (default), `am_peak`, `midday`, `pm_peak`,
            `evening`, `late`. Only applies to `metric=otp`.
        otp_window: One of `official` (default) or `rider`. Only applies
            to `metric=otp`.

    Returns:
        Time-series data with daily values for the specified metric
    """
    valid_metrics = [
        "otp",
        "service_delivered",
        "excess_trip_time",
    ]
    if metric not in valid_metrics:
        raise HTTPException(
            status_code=400, detail=f"Invalid metric. Must be one of: {', '.join(valid_metrics)}"
        )
    if day_type not in VALID_DAY_TYPES:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid day_type. Must be one of: {', '.join(VALID_DAY_TYPES)}",
        )
    if period not in VALID_PERIOD_KEYS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid period. Must be one of: {', '.join(VALID_PERIOD_KEYS)}",
        )

    # Bounded (issue #265): the per-day loop used to accept any `days`.
    days = max(1, min(days, 400))
    db = _session_for_agency(agency)
    try:
        result = get_route_trend_data(
            db,
            route_id,
            metric=metric,
            days=days,
            day_type_filter=day_type,
            period_key=period,
            otp_window=otp_window,
            agency=agency,
        )
        if result.get("error"):
            raise HTTPException(status_code=404, detail=result["error"])
        return result
    finally:
        db.close()


@app.get("/api/system/trend")
async def get_system_trend(
    metric: str = "otp",
    days: int = 30,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    System-level trend rollup for the home-page trend strip (home-page system trend strip).

    Returns 30 days (or `days`) of one system metric — OTP / service-delivered
    / EWT / bunching — plus a `prior_window_value` summarizing the immediately
    prior `days` window so the frontend can render a 30-vs-prior-30 delta.

    Args:
        metric: One of `otp`, `service_delivered`, `ewt`, `bunching`
        days: Length of the visible window in days (default: 30, capped at 90
            to bound the EWT/bunching cold-cache cost)

    Returns:
        Dict with `metric`, `days`, `trend_data` (list of `{date, <metric_key>}`),
        and `prior_window_value` (float or null).
    """
    valid_metrics = ["otp", "service_delivered", "ewt", "bunching"]
    if metric not in valid_metrics:
        raise HTTPException(
            status_code=400, detail=f"Invalid metric. Must be one of: {', '.join(valid_metrics)}"
        )
    if days < 1:
        days = 1
    if days > 90:
        days = 90

    db = _session_for_agency(agency)
    try:
        return get_system_trend_data(db, metric=metric, days=days, agency=agency)
    finally:
        db.close()


@app.get("/api/system/weekly-narrative")
async def get_system_weekly_narrative_endpoint(
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Cached LLM narrative summarizing the most recent week of system-wide
    performance (system weekly narrative, PR #219).

    Reads from ``system_weekly_narrative`` — a cache table written offline
    by ``scripts/generate_system_weekly_narrative.py``. This endpoint NEVER
    calls Claude; it only serves the row already in the cache, mirroring
    ``GET /api/routes/{route_id}/diagnosis`` (PR #141). Unlike that
    endpoint there is no period selector — this always serves the most
    recently generated week. The ``is_stale`` field signals either that a
    newer week's data has landed since generation, or that the underlying
    system_metrics_daily numbers for the cached week were revised, so the
    frontend can show a regeneration prompt.

    Returns 404 when no narrative has been generated yet, or when the
    ``system_weekly_narrative`` table doesn't exist yet at all — nothing
    creates it at API startup, so between a merge that adds this endpoint
    and the one-time run of
    ``scripts/migrate_create_system_weekly_narrative.py`` (which the
    generation script also runs idempotently) a bare Overview load would
    otherwise 500 with UndefinedTable instead of the 404 this docstring
    documents.

    Returns:
        Dict with ``as_of_date`` (the last day of the summarized week),
        ``narrative`` (string), ``generated_at`` (ISO-8601 UTC), ``model_id``
        (string), ``prompt_version`` (string), and ``is_stale`` (bool).
    """
    missing_table_detail = (
        "system_weekly_narrative table does not exist yet. "
        "Run: scripts/migrate_create_system_weekly_narrative.py "
        "then scripts/generate_system_weekly_narrative.py"
    )

    db = _session_for_agency(agency)
    try:
        try:
            result = get_system_weekly_narrative(db)
        except ProgrammingError:
            # system_weekly_narrative doesn't exist yet (PR #219 review
            # finding 4) -- Postgres raises UndefinedTable wrapped as
            # ProgrammingError. This means "nothing generated yet," just
            # one step earlier than the no-rows case below.
            raise HTTPException(status_code=404, detail=missing_table_detail) from None
        except OperationalError as exc:
            # SQLite has no distinct "missing table" exception class the
            # way Postgres does -- it also raises OperationalError for
            # "no such table". But OperationalError is also what a genuine
            # connection failure (refused / pool exhausted) surfaces as on
            # Postgres, so catching it unconditionally would misreport a
            # downed DB as "table doesn't exist yet" (PR #219 review
            # finding 2). Narrow to the message so only the actual
            # missing-table case is caught; anything else re-raises to the
            # default 500.
            if "no such table" not in str(exc).lower():
                raise
            raise HTTPException(status_code=404, detail=missing_table_detail) from None
        if result is None:
            raise HTTPException(
                status_code=404,
                detail=(
                    "No system weekly narrative cached yet. "
                    "Run: scripts/generate_system_weekly_narrative.py"
                ),
            )
        return result
    finally:
        db.close()


def _open_agency_sessions(agency_names: list[str]) -> dict:
    """Open one DB session per agency, skipping any without a configured URL.

    Multi-agency is one physical database per agency (src/agency_config.py:
    `AgencyConfig.database_url_env`), so serving a cross-agency endpoint
    means opening a session per agency rather than filtering one session
    by an `agency_id` column. Unlike a pipeline -- which must fail loudly
    rather than silently write into the wrong database (see
    `MissingAgencyDatabaseUrlError`) -- this read-only path degrades
    gracefully: an agency whose database URL isn't configured (e.g. a
    fresh dev environment without `SFMTA_DATABASE_URL` set) is simply
    omitted from the result instead of failing the whole request.

    Args:
        agency_names: Names matching `config/agencies/<name>.yaml`.

    Returns:
        Dict of agency name -> open Session, for every agency whose URL
        resolved. Caller owns closing each session.
    """
    from src.agency_config import (
        MissingAgencyDatabaseUrlError,
        load_agency_config,
        resolve_agency_db_url,
    )

    sessions = {}
    for name in agency_names:
        cfg = load_agency_config(name)
        try:
            db_url = resolve_agency_db_url(cfg)
        except MissingAgencyDatabaseUrlError:
            continue
        sessions[name] = get_session(db_url)
    return sessions


@app.get("/api/agency-comparison")
def get_agency_comparison_endpoint():
    """
    Agency comparison page data (PR #198 -- "the north star").

    Plain `def`, not `async def` (NOTES-143 review): the handler body
    (`_open_agency_sessions` + `get_agency_comparison_data`) is a
    synchronous, CPU/DB-bound aggregation across two agencies' databases
    with no `await` anywhere in it. FastAPI/Starlette runs a plain `def`
    endpoint in a worker threadpool automatically; an `async def` with a
    blocking body instead runs straight on the single event loop thread,
    so this call's ~seconds-long aggregation would stall every other
    in-flight request on the server for its duration. `async def` was
    the wrong shape from PR #198 -- this endpoint never awaited
    anything.

    Headline OTP / service-delivered / scheduled wait (SWT) / EWT /
    bunching for WMATA and SFMTA side by side over the matched window
    (SFMTA collection began 2026-07-22; the matched window starts
    2026-07-23), each computed from that agency's own materialized
    `system_metrics_daily` table. Also includes a per-agency
    `service_level` block -- schedule-derived daytime headway stats
    (median headway, share at <=15 min) computed live from each agency's
    current GTFS, independent of the matched window (NOTES-115; see
    `src.service_level.service_level_for_agency`). See
    `get_agency_comparison_data` for the window-mean / week-over-week
    delta / service-level / caveats contract.

    An agency without a configured database URL (e.g. `SFMTA_DATABASE_URL`
    unset) is simply absent from `agencies` rather than failing the
    request -- see `_open_agency_sessions`.

    Returns:
        Dict with `window_start`, `window_end`, `agencies` (each entry
        including a `service_level` block), and `caveats`.
    """
    sessions = _open_agency_sessions(["wmata", "sfmta"])
    try:
        result = get_agency_comparison_data(sessions)
        # route_distribution pools live from stop_events over the matched
        # window; say per agency when part of it was pruned.
        start = datetime.strptime(result["window_start"], "%Y-%m-%d").date()
        for entry in result.get("agencies", []):
            db = sessions.get(entry.get("agency"))
            if db is not None:
                try:
                    entry["retention"] = retention_note(db, entry["agency"], start)
                except Exception:  # an additive signal must never break the comparison
                    logger.exception("retention note failed for agency=%r", entry["agency"])
                    entry["retention"] = None
        return result
    finally:
        for db in sessions.values():
            db.close()


@app.get("/api/routes/{route_id}/time-periods")
async def get_route_time_periods(route_id: str, days: int = 7):
    """
    Deprecated, unimplemented legacy time-period OTP endpoint.

    This path historically computed OTP-by-time-of-day from raw
    VehiclePosition rows (`calculate_time_period_otp` /
    `get_route_time_period_summary`), which predates the stop_events/runs
    architecture that is now the source of truth for per-route metrics
    (see CLAUDE.md). The underlying query is an uncapped 7-day
    `get_vehicle_positions` pull with per-row Python loops running
    directly on this `async def` handler, which would block the API
    event loop if invoked. Rather than resurrect that path, this handler
    now returns 501 until a stop_events-based replacement is built.

    Args:
        route_id: Route identifier (e.g., 'C51')
        days: Number of days to analyze (default: 7) -- unused, endpoint
            is not implemented

    Returns:
        Never returns; always raises HTTPException(501).
    """
    raise HTTPException(
        status_code=501,
        detail=(
            "The legacy VehiclePosition-based time-period OTP endpoint is "
            "deprecated and unimplemented. GTFS/stop_events-based OTP is "
            "primary; this path is pending a stop_events-based replacement "
            "(see NOTES-114)."
        ),
    )


@app.get("/api/routes/{route_id}/period-drilldown")
async def get_route_period_drilldown_endpoint(
    route_id: str,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Per-time-period EWT and bunching for one route on the latest service_date.

    Returns the AM peak / midday / PM peak / evening / night breakdown that
    the headline scorecard fields (`ewt_seconds`, `bunching_rate`) collapse.
    Anchors via the same route-scoped resolver as `/api/routes/{route_id}`'s
    `live_metrics_as_of_date` (NOTES-117), so this endpoint's `service_date`
    always reconciles with the header.

    Args:
        route_id: Route identifier (e.g., 'C51')

    Returns:
        EWT and bunching rows keyed by time_period, plus the anchor service_date.
    """
    db = _session_for_agency(agency)
    try:
        result = get_route_period_drilldown(db, route_id, agency=agency)
        if result.get("error"):
            raise HTTPException(status_code=404, detail=result["error"])
        return result
    finally:
        db.close()


@app.get("/api/routes/{route_id}/stops")
async def get_route_stop_diagnostics_endpoint(
    route_id: str,
    days: int = 30,
    day_type: str = ALL_DAY_TYPES,
    period: str = ALL_HOURS,
    direction_id: int | None = None,
    otp_window: str = Query("official", pattern="^(official|rider)$"),
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Stop-level diagnostic metrics for one route over a window (NOTES-40).

    Returns per-(direction_id, stop_id) median/p95 deviation, OTP%, skip%,
    and observation counts along the route's canonical stop sequence —
    the answer to "where on the route do trips slip?" Output is ordered
    by direction_id ASC then stop_sequence ASC, surfaceable as a strip
    chart from origin to destination per direction.

    Per the CLAUDE.md `stop_id` direction rule, aggregation groups
    strictly by (route_id, direction_id, stop_id) — termini and shared
    bays serve both directions under one stop_id and double-count
    without it. The canonical sequence is the longest trip per direction
    (handles partial / express variants by surfacing the longest superset).

    `day_type` and `period` (NOTES-41) re-slice the per-stop aggregations:
    `day_type` filters by service-day-of-week, `period` filters by
    agency-local hour of `observed_arrival_ts` (or `scheduled_arrival_ts` for SKIPPED
    rows that have no observed timestamp). Skip-rate denominator is the
    count of trip_update rows for the stop — proximity never emits
    SKIPPED, so it doesn't contribute to either numerator or denominator.

    `otp_window` (NOTES-144) picks the on-time deviation bounds for
    `otp_pct`: `official` (default, WMATA scorecard -2min/+7min) or
    `rider` (stricter rider-experience -1min/+3min, see
    issue #252). Only affects `otp_pct` — median/p95 deviation and
    skip_pct are unchanged.

    Args:
        route_id: Route identifier (e.g., 'C51').
        days: Window length in days (default: 30).
        day_type: One of `all` (default), `weekday`, `saturday`, `sunday`.
        period: One of `all` (default), `am_peak`, `midday`, `pm_peak`,
            `evening`, `late`.
        direction_id: Optional — restrict output to one direction (0 or 1).
        otp_window: One of `official` (default) or `rider`.

    Returns:
        Dict with `route_id`, `days`, `day_type`, `period`, `otp_window`,
        and `stops` (list ordered by direction_id ASC then stop_sequence
        ASC).
    """
    if day_type not in VALID_DAY_TYPES:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid day_type. Must be one of: {', '.join(VALID_DAY_TYPES)}",
        )
    if period not in VALID_PERIOD_KEYS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid period. Must be one of: {', '.join(VALID_PERIOD_KEYS)}",
        )
    if days < 1:
        days = 1
    if days > 90:
        days = 90
    if direction_id is not None and direction_id not in (0, 1):
        raise HTTPException(
            status_code=400,
            detail="Invalid direction_id. Must be 0 or 1 if provided.",
        )

    id_epochs = _id_epochs(agency)
    window_end = eastern_today()
    window_start = window_end - timedelta(days=days)
    db = _session_for_agency(agency)
    try:
        result = get_route_stop_diagnostics(
            db,
            route_id,
            days=days,
            day_type=day_type,
            period=period,
            direction_id=direction_id,
            otp_window=otp_window,
            id_epochs=id_epochs,
            tz_name=_load_agency_config_cached(agency).timezone,
        )
        note = epoch_note(id_epochs, window_start, window_end)
        window_start = clamp_window_start(id_epochs, window_start, window_end)[0]
        return _with_id_epoch(_with_retention(result, db, agency, window_start), note)
    finally:
        db.close()


@app.get("/api/routes/{route_id}/bunching-causes")
async def get_route_bunching_causes_endpoint(
    route_id: str,
    days: int = 30,
    day_type: str = ALL_DAY_TYPES,
    period: str = ALL_HOURS,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Bunching cause decomposition for one route over a window (NOTES-42).

    For every bunched pair on the route, classify by leader/trailer schedule
    deviation against the WMATA OTP window (-2/+7 min):

    - `leader_late_only`: running-time / recovery problem (leader fell
      behind, trailer wasn't early — gap closed because the leader
      couldn't recover)
    - `trailer_early_only`: dispatch / departure-discipline problem
      (leader on schedule, trailer rolled out early and caught up)
    - `both_off`: compounding (both interventions apply)
    - `neither_off`: both within the OTP window — the trailer compressed
      running time without crossing the early threshold; documented but
      not operationally featured
    - `unknown`: at least one side has no schedule match

    The mechanism is textbook bus-bunching theory (late leaders pick up
    more passengers, extending dwell; trailers run light and catch up;
    Wikipedia "Bus bunching"; Tandfonline 2024 review of bunching control
    strategies). The five-bucket decomposition surfaced here is internal
    to this dashboard — useful diagnostic, not an industry-standard or
    transit-agency-published metric.

    `day_type` and `period` (NOTES-41) re-slice the same way as the rest
    of the per-route surface: `day_type` filters by service-day-of-week,
    `period` filters by agency-local hour of the leader's observed arrival.

    Args:
        route_id: Route identifier (e.g., 'C51').
        days: Window length in days (default: 30).
        day_type: One of `all` (default), `weekday`, `saturday`, `sunday`.
        period: One of `all` (default), `am_peak`, `midday`, `pm_peak`,
            `evening`, `late`.

    Returns:
        Dict with `route_id`, `days`, `day_type`, `period`,
        `n_bunched_pairs`, and `breakdown` (per-category count + pct).
    """
    if day_type not in VALID_DAY_TYPES:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid day_type. Must be one of: {', '.join(VALID_DAY_TYPES)}",
        )
    if period not in VALID_PERIOD_KEYS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid period. Must be one of: {', '.join(VALID_PERIOD_KEYS)}",
        )
    if days < 1:
        days = 1
    if days > 90:
        days = 90

    id_epochs = _id_epochs(agency)
    window_end = eastern_today()
    window_start = window_end - timedelta(days=days)
    db = _session_for_agency(agency)
    try:
        result = get_route_bunching_causes(
            db,
            route_id,
            days=days,
            day_type=day_type,
            period=period,
            id_epochs=id_epochs,
            tz_name=_load_agency_config_cached(agency).timezone,
        )
        note = epoch_note(id_epochs, window_start, window_end)
        window_start = clamp_window_start(id_epochs, window_start, window_end)[0]
        return _with_id_epoch(_with_retention(result, db, agency, window_start), note)
    finally:
        db.close()


@app.get("/api/shapes")
async def get_system_shapes_endpoint(
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """All current routes' representative simplified polylines, in one payload.

    Feeds the Overview system map (NOTES-84): the frontend joins these
    polylines to `/api/routes` metrics by route_id for coloring. Cached
    server-side (60s TTL; effectively always hot — the payload only changes
    on GTFS reload).
    """
    db = _session_for_agency(agency)
    try:
        return get_system_shapes(db)
    finally:
        db.close()


@app.get("/api/routes/{route_id}/shapes")
async def get_route_shapes(
    route_id: str,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Get GTFS shapes data for a route

    Returns geographic coordinates for drawing the route on a map.

    Args:
        route_id: Route identifier (e.g., 'C51')

    Returns:
        List of shape variants with coordinate arrays
    """
    from src.models import Shape, Trip

    db = _session_for_agency(agency)
    try:
        # Get distinct shape_ids for this route
        shape_ids = db.query(Trip.shape_id).filter(Trip.route_id == route_id).distinct().all()

        if not shape_ids:
            raise HTTPException(status_code=404, detail=f"No shapes found for route {route_id}")

        shapes_data = []
        for (shape_id,) in shape_ids:
            if not shape_id:
                continue

            # Get all points for this shape, ordered by sequence
            points = (
                db.query(Shape)
                .filter(Shape.shape_id == shape_id)
                .order_by(Shape.shape_pt_sequence)
                .all()
            )

            if points:
                shapes_data.append(
                    {
                        "shape_id": shape_id,
                        "points": [{"lat": p.shape_pt_lat, "lon": p.shape_pt_lon} for p in points],
                    }
                )

        return {"route_id": route_id, "shapes": shapes_data}
    finally:
        db.close()


@app.get("/api/routes/{route_id}/recent-runs")
async def get_route_recent_runs_endpoint(
    route_id: str,
    limit: int = 25,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Recent runs for a route — populates the RouteDetail "Recent runs" list.

    Returns up to `limit` runs from the latest service_date that has runs for
    this route (today if available, otherwise the most recent date with any
    runs). Each row carries the run-summary fields needed for the list view
    plus the headsign and start/end times in agency-local HH:MM. The chart is
    fetched on-demand from `/api/runs/{run_id}/deviations` when a row is
    clicked.

    Args:
        route_id: Route identifier (e.g., 'C51')
        limit: Max number of runs to return (default: 25, capped here too)

    Returns:
        Recent-runs envelope with the chosen service_date and the run list.
    """
    if limit < 1:
        limit = 1
    if limit > 100:
        limit = 100

    db = _session_for_agency(agency)
    try:
        result = get_route_recent_runs(
            db, route_id, tz_name=_load_agency_config_cached(agency).timezone, limit=limit
        )
        if isinstance(result, dict) and result.get("error"):
            raise HTTPException(status_code=404, detail=result["error"])
        return result
    finally:
        db.close()


@app.get("/api/runs/{run_id}/deviations")
async def get_run_deviations_endpoint(
    run_id: int,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Per-stop schedule deviations for one run — feeds the per-run drift chart.

    The list is one row per scheduled stop on the run's trip ordered by
    stop_sequence; rows for stops without an observed `stop_event` carry null
    `actual` / `deviation_sec` so the chart renders gaps cleanly. Times are
    serialized as ISO8601 strings already in agency-local time (the storage
    convention is naive UTC; conversion happens at the API boundary).

    Args:
        run_id: Internal `runs.id` (autoincrement int from the runs table)

    Returns:
        Run summary plus a `deviations` list with stop_sequence, stop_id,
        stop_name, scheduled, actual, and deviation_sec per stop.
    """
    db = _session_for_agency(agency)
    try:
        result = get_run_deviations(db, run_id, tz_name=_load_agency_config_cached(agency).timezone)
        if result is None:
            info = get_retention_info(db, agency)
            note = (
                f" (stop-level detail is retained for observed dates from "
                f"{info['detail_retained_from']}; older runs may have been pruned)"
                if info["pruned_dates"]
                else ""
            )
            raise HTTPException(status_code=404, detail=f"Run {run_id} not found{note}")
        return result
    finally:
        db.close()


def _parse_service_date_param(service_date: str | None):
    """Parse a YYYY-MM-DD query string to a `date`, defaulting to Eastern today.

    Centralized so the block endpoints share one parsing path. Raises
    HTTPException(400) for malformed input — pulling this into the
    endpoints keeps them slim.
    """
    from datetime import date as date_type

    if service_date is None or service_date == "":
        return eastern_today()
    try:
        return date_type.fromisoformat(service_date)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid service_date {service_date!r}; expected YYYY-MM-DD",
        ) from exc


def _agency_today(agency: str):
    """The agency's own service-day "today" (Pacific for SFMTA, Eastern for WMATA)."""
    from src.timezones import local_today

    return local_today(_load_agency_config_cached(agency).timezone)


def _id_epochs(agency: str) -> tuple:
    """The agency's id-epoch dates (``AgencyConfig.id_epochs``; empty = no clamping, issue #294)."""
    return _load_agency_config_cached(agency).id_epochs


def _with_id_epoch(result: dict, note: dict | None) -> dict:
    """Return ``result`` plus an ``id_epoch`` block (``None`` when the window was not clamped)."""
    return {**result, "id_epoch": note}


def _with_retention(result: dict, db, agency: str, window_start) -> dict:
    """Return ``result`` plus a ``retention`` block; on any failure log it and omit the block.

    The block is an additive signal (issue #265) — it must never turn a
    working endpoint into a 500.
    """
    try:
        return {**result, "retention": retention_note(db, agency, window_start)}
    except Exception:
        logger.exception("retention note failed for agency=%r", agency)
        return result


def _require_detail_or_410(db, agency: str, service_date) -> None:
    """HTTP 410 for a single-date stop-level view older than the retained detail.

    Block views mark trips observed/missed from `runs`; for a pruned date
    every trip would read as "not observed" — a confident wrong answer.
    410 Gone (with the floor in the message) says the detail existed and
    was retired; the daily aggregates remain.
    """
    try:
        require_detail_retained(db, agency, service_date)
    except DetailNotRetainedError as exc:
        raise HTTPException(status_code=410, detail=str(exc)) from exc


@app.get("/api/retention")
async def get_retention_endpoint(
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Stop-level retention facts for one agency (issue #265).

    Returns the configured windows (`stop_level_days`, `raw_days` from
    `config/agencies/<agency>.yaml`), `detail_retained_from` (every
    observed date from there on still has its stop-level rows; older kept
    "islands" may too), `earliest_detail_date` / `latest_detail_date`
    (min/max `runs` date) and `pruned_dates` (dates whose aggregates are
    kept but whose stop-level rows are gone). Daily aggregates
    (`/api/system/trend`, the scorecard overlay) are kept forever; views
    that read stop-level rows report `retention.window_truncated` or return
    410 for a pruned date.
    """
    db = _session_for_agency(agency)
    try:
        return get_retention_info(db, agency)
    finally:
        db.close()


@app.get("/api/routes/{route_id}/blocks")
async def get_route_blocks_endpoint(
    route_id: str,
    service_date: str | None = None,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    List blocks that touch one route on one service date (NOTES-45).

    Populates the "Blocks" tab on RouteDetail. Each row carries the block_id,
    the trip count chained on the block (across all routes the block serves),
    how many of those trips are on this route, the scheduled origin time in
    Eastern, and the worst per-trip absolute deviation observed.

    Args:
        route_id: Route identifier (e.g., 'C51').
        service_date: YYYY-MM-DD Eastern date. Defaults to today (Eastern).

    Returns:
        Dict with `route_id`, `service_date`, and `blocks` (ordered by the
        block's earliest scheduled start).
    """
    sd = _parse_service_date_param(service_date)
    db = _session_for_agency(agency)
    try:
        _require_detail_or_410(db, agency, sd)
        result = get_route_blocks(db, route_id, sd)
        if result.get("error"):
            raise HTTPException(status_code=404, detail=result["error"])
        return result
    finally:
        db.close()


@app.get("/api/blocks/active")
async def get_active_blocks_endpoint(
    service_date: str | None = None,
    limit: int = 100,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    System-level list of active blocks for one service date (PR #105).

    Powers the `/blocks` index page in the dashboard. Returns every block
    whose GTFS trips run on `service_date`, ranked by trip count desc
    then worst observed origin/destination deviation desc — the longest,
    most cascade-prone dispatch chains land at the top. Each row carries
    the block_id, the trips chained on it, the routes the block touches,
    its scheduled origin time in Eastern, and the worst absolute
    deviation observed across the chain.

    Args:
        service_date: YYYY-MM-DD Eastern date. Defaults to today (Eastern).
        limit: Cap on the number of returned blocks (default 100, max 500).

    Returns:
        Dict with `service_date` and `blocks` (ranked list).
    """
    sd = _parse_service_date_param(service_date)
    db = _session_for_agency(agency)
    try:
        _require_detail_or_410(db, agency, sd)
        return get_active_blocks(db, sd, limit=limit)
    finally:
        db.close()


@app.get("/api/targets")
async def get_targets_endpoint():
    """
    Return the full per-route + system-default targets payload (PR #105).

    Reads `config/route_targets.yaml` via `src/route_targets.py` (which
    reloads lazily on file mtime change). Powers the `/targets` page in
    the dashboard, which renders the system defaults plus per-route
    overrides read-only — editing stays git-only.

    Returns:
        Dict with `system_default` (mapping of metric -> canonical-units
        value), `routes` (mapping of route_id -> per-metric overrides),
        and `metrics` (the list of canonical metric keys the schema knows
        about). Canonical units are OTP percent, service_delivered
        fraction, EWT seconds, bunching fraction. Missing per-route
        metrics inherit the system default — the frontend can compute
        the effective value with `route_value ?? system_default`.
    """
    from src.route_targets import get_all_targets

    return get_all_targets()


@app.get("/api/blocks/{block_id}")
async def get_block_timeline_endpoint(
    block_id: str,
    service_date: str | None = None,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Block timeline for one block on one service date (NOTES-45).

    Returns the scheduled chain of trips for `(block_id, service_date)`,
    each annotated with origin/destination deviation (per the
    `src/otp_metrics.py` source-asymmetry rule — origin from proximity,
    destination from trip_update), the observed vehicle_id, and a coarse
    status. Trips with no observations on the day still appear in the
    chain so the planning context is visible; the frontend renders them
    greyed out.

    Args:
        block_id: GTFS block_id (e.g., '3').
        service_date: YYYY-MM-DD Eastern date. Defaults to today (Eastern).

    Returns:
        Dict with `block_id`, `service_date`, and `trips` (ordered by
        scheduled start).
    """
    sd = _parse_service_date_param(service_date)
    db = _session_for_agency(agency)
    try:
        _require_detail_or_410(db, agency, sd)
        result = compute_block_timeline(db, block_id, sd)
        if result is None:
            raise HTTPException(
                status_code=404,
                detail=f"Block {block_id} not found, or has no scheduled service on {service_date} in the current GTFS",
            )
        return result
    finally:
        db.close()


@app.get("/api/routes/{route_id}/diagnostic_profile")
async def get_route_diagnostic_profile_endpoint(
    route_id: str,
    period: str = "all",
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Pre-materialized diagnostic profile for one route and time-of-day period (PR #124).

    Reads the three ``route_diagnostic_*`` tables materialized nightly by
    ``pipelines/refresh_route_diagnostic_profile.py`` (PR #107) and returns
    them in one response so the RouteDetail diagnosis panel can populate the
    slip-trajectory chart and timepoint-behavior table in a single fetch.

    Returns three parallel lists:

    - ``segments`` — per-segment mean slip and cumulative slip ordered by
      ``(direction_id, from_seq)``. Each row carries ``from_stop_name`` and
      ``to_stop_name`` (joined from current GTFS) and ``is_timepoint`` so
      the chart can mark schedule-checkpoints on the trajectory line without
      a separate fetch. Slip sign convention: positive = bus ran slower than
      scheduled (under-padded); negative = faster (over-padded / recovery).
    - ``timepoints`` — per-timepoint behavior classification ordered by
      ``(direction_id, timepoint_stop_id)``. Includes ``stop_name`` and the
      four distribution summaries that justify the classification badge
      (``median_dev_entering``, ``median_dev_leaving``, ``p10_dev_entering``,
      ``p10_dev_leaving``).
    - ``direction_asymmetry`` — per-direction early%/late%/signature ordered
      by ``direction_id``.

    Returns empty lists for each surface when no materialized data exists
    for the route+period. This is the normal state before the pipeline has
    run or for routes with insufficient stop_events coverage.

    Args:
        route_id: Route identifier (e.g., ``'D80'``).
        period: One of ``all`` (default), ``am_peak``, ``midday``,
            ``pm_peak``, ``evening``, ``late``.

    Returns:
        Dict with ``route_id``, ``period``, ``segments``, ``timepoints``,
        and ``direction_asymmetry``.
    """
    if period not in DIAGNOSTIC_PERIODS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid period. Must be one of: {', '.join(DIAGNOSTIC_PERIODS)}",
        )

    db = _session_for_agency(agency)
    try:
        return _with_id_epoch(
            get_route_diagnostic_profile(db, route_id, period=period),
            diagnostic_window_note(db, _id_epochs(agency), route_id=route_id),
        )
    finally:
        db.close()


@app.get("/api/routes/{route_id}/diagnosis")
async def get_route_diagnosis_endpoint(
    route_id: str,
    period: str = "all",
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Cached LLM narrative for one route's diagnostic profile (PR #141).

    Reads from ``route_diagnosis_narrative`` — a cache table written offline
    by ``scripts/generate_route_diagnosis.py``. This endpoint NEVER calls
    Claude; it only serves rows already in the cache. The ``is_stale`` field
    signals when the underlying diagnostic profile has changed since the
    narrative was generated so the frontend can show a regeneration prompt.

    Returns 404 when no narrative has been generated yet for this
    ``(route_id, period)`` combination.

    Args:
        route_id: Route identifier (e.g., ``'D80'``).
        period: One of ``all`` (default), ``am_peak``, ``midday``,
            ``pm_peak``, ``evening``, ``late``.

    Returns:
        Dict with ``narrative`` (string), ``generated_at`` (ISO-8601 UTC),
        ``model_id`` (string), ``prompt_version`` (string), and ``is_stale``
        (bool — ``True`` when the diagnostic profile changed after the
        narrative was generated).
    """
    if period not in DIAGNOSTIC_PERIODS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid period. Must be one of: {', '.join(DIAGNOSTIC_PERIODS)}",
        )

    db = _session_for_agency(agency)
    try:
        result = get_route_diagnosis(db, route_id, period=period)
        if result is None:
            raise HTTPException(
                status_code=404,
                detail=(
                    f"No diagnosis narrative cached for route {route_id!r}, "
                    f"period {period!r}. "
                    f"Run: scripts/generate_route_diagnosis.py --route {route_id}"
                ),
            )
        return result
    finally:
        db.close()


_SCHEDULE_AUDIT_SIGNS: tuple[str, ...] = ("all", "under", "over")


@app.get("/api/schedule-audit")
async def get_schedule_audit_endpoint(
    route_id: str | None = None,
    direction_id: int | None = None,
    period: str = "all",
    sign: str = "all",
    limit: int = 100,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    System-wide under-/over-padded segment audit (NOTES-60).

    Reads `route_diagnostic_segment` rows materialized nightly by
    `pipelines/refresh_route_diagnostic_profile.py` (PR #107) and returns
    one row per (route, direction, period, from-stop, to-stop) segment
    ranked by absolute slip magnitude × daily trip volume — the schedule
    planner's "biggest leverage first" cut. Filter by route, direction,
    time-of-day period, and slip sign (under-padded / over-padded / all).

    Sign convention (mirrors `src/route_diagnostics.py`):

    - `mean_slip_sec > 0`: observed segment travel time exceeds the
      schedule's segment travel time on average → the schedule is
      UNDER-padded for the segment (bus arrives late at the next stop).
    - `mean_slip_sec < 0`: observed time is faster than scheduled →
      OVER-padded (recoverable service-hours).

    `minutes_per_day` is `mean_slip_sec × n_observations / lookback_days
    / 60` — the per-day minutes that would be saved (or recovered) if
    the segment's mean slip were eliminated. Signed: positive = delay
    that revisions could shave, negative = excess padding revisions
    could trim. Lookback days mirror the materialization default (30).

    Args:
        route_id: If set, restrict to one route_id.
        direction_id: If set (0 or 1), restrict to one direction.
        period: One of `all` (default), `am_peak`, `midday`, `pm_peak`,
            `evening`, `late` — must match the materialized period set.
        sign: One of `all` (default), `under`, `over`.
        limit: Max rows to return (default 100, max 500).

    Returns:
        Dict with `period`, `sign`, `lookback_days`, `n_rows`, and
        `segments` (ranked list of per-segment audit rows).
    """
    if period not in DIAGNOSTIC_PERIODS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid period. Must be one of: {', '.join(DIAGNOSTIC_PERIODS)}",
        )
    if sign not in _SCHEDULE_AUDIT_SIGNS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid sign. Must be one of: {', '.join(_SCHEDULE_AUDIT_SIGNS)}",
        )
    if direction_id is not None and direction_id not in (0, 1):
        raise HTTPException(
            status_code=400,
            detail="Invalid direction_id. Must be 0 or 1 if provided.",
        )

    db = _session_for_agency(agency)
    try:
        id_epochs = _id_epochs(agency)
        result = get_schedule_audit(
            db,
            route_id=route_id,
            direction_id=direction_id,
            period=period,
            sign=sign,
            limit=limit,
            id_epochs=id_epochs,
        )
        return _with_id_epoch(result, diagnostic_window_note(db, id_epochs))
    finally:
        db.close()


@app.get("/api/segments")
async def get_segments(
    level: str = "segment",
    period: str = "all",
    limit: int = 100,
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """
    Ranked cross-route diagnostic — either stop-pair (NOTES-59) or
    shape-anchored corridor (NOTES-62) view.

    ``level='segment'`` (default; PR #140 contract) reads
    ``cross_route_segment_rollup`` and returns a ranked list of stop-pairs
    that appear on ≥2 routes, ordered by total trip-volume-weighted slip
    descending. Two routes count as sharing a segment only when they
    traverse the same ``(from_stop_id, to_stop_id)`` pair.

    ``level='corridor'`` reads ``corridor_slip_rollup`` joined with
    ``corridors`` and ``corridor_route_membership`` and returns a ranked
    list of shape-anchored corridors — contiguous stretches of street
    where ≥2 routes' canonical shapes run within 15m and 30° of each
    other. Catches the cross-route slip that the stop-pair view misses
    when routes share infrastructure with different stop_ids (typical at
    near-side / far-side stops on the same intersection).

    ``slip_min_per_trip`` (segment mode) is the average per-trip slip in
    minutes across contributing routes/directions. ``peak_period``
    (populated on ``period='all'`` rows only) names the time-of-day band
    with the highest shared slip.

    ``contributing_routes`` is the per-route breakdown for the drill-down
    panel: trip volume in segment mode; per-(route, direction) stop-range
    membership in corridor mode. Corridor mode also carries
    ``geometry_wkt`` so the frontend can render the corridor's LineString
    on Leaflet without a follow-up request.

    Args:
        level: ``segment`` (default) or ``corridor``.
        period: One of ``all`` (default), ``am_peak``, ``midday``,
            ``pm_peak``, ``evening``, ``late``.
        limit: Max rows to return (default 100, max 500).

    Returns:
        ``level='segment'`` → dict with ``period``, ``lookback_days``,
        ``n_rows``, ``segments``.
        ``level='corridor'`` → dict with ``level``, ``period``, ``n_rows``,
        ``corridors``.
    """
    if level not in ("segment", "corridor"):
        raise HTTPException(
            status_code=400,
            detail="level must be 'segment' or 'corridor'",
        )
    if period not in DIAGNOSTIC_PERIODS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid period. Must be one of: {', '.join(DIAGNOSTIC_PERIODS)}",
        )
    if limit < 1:
        limit = 1
    if limit > 500:
        limit = 500

    db = _session_for_agency(agency)
    try:
        note = diagnostic_window_note(db, _id_epochs(agency))
        if level == "corridor":
            return _with_id_epoch(get_corridor_rollup(db, period=period, limit=limit), note)
        return _with_id_epoch(
            get_cross_route_segments(db, period=period, limit=limit, id_epochs=_id_epochs(agency)),
            note,
        )
    finally:
        db.close()


@app.get("/api/corridors/{corridor_id}/segments")
async def get_corridor_segments(
    corridor_id: int,
    period: str = "all",
    agency: str = Query("wmata", description=_AGENCY_QUERY_DESCRIPTION),
):
    """Drill-down: per-route stop-pair segments inside a single corridor (NOTES-62).

    Companion to ``GET /api/segments?level=corridor``. For each
    contributing route in the corridor's membership, returns the
    ``route_diagnostic_segment`` rows whose stop_sequence range falls
    inside the corridor — matching the same join the slip rollup
    pipeline uses so the row-level breakdown reconciles with the
    headline ``total_weighted_slip_sec``.

    Args:
        corridor_id: Path parameter from ``corridors.corridor_id``.
        period: One of ``all`` (default), ``am_peak``, ``midday``,
            ``pm_peak``, ``evening``, ``late``.

    Returns:
        Dict with ``corridor_id``, ``period``, and ``segments``
        (ordered by mean_slip_sec descending; each row carries route +
        direction + from/to stop ids and names + mean_slip_sec +
        n_observations).
    """
    if period not in DIAGNOSTIC_PERIODS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid period. Must be one of: {', '.join(DIAGNOSTIC_PERIODS)}",
        )

    db = _session_for_agency(agency)
    try:
        if not db.query(Corridor).filter_by(corridor_id=corridor_id).first():
            raise HTTPException(status_code=404, detail="Corridor not found")
        return _with_id_epoch(
            get_corridor_constituent_segments(
                db, corridor_id=corridor_id, period=period, id_epochs=_id_epochs(agency)
            ),
            diagnostic_window_note(db, _id_epochs(agency)),
        )
    finally:
        db.close()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)

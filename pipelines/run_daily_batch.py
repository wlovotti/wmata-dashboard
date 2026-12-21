"""
Daily metrics batch with catch-up. The launchd-scheduled entry point that
keeps `stop_events`, `runs`, and `route_bunching_periods` populated for
every active route on every recent service date.

Closes NOTES-28. Before this, the metrics-redesign pipelines —
`derive_stop_events`, `derive_stop_events_from_state`, `aggregate_runs`,
`compute_bunching` — were manual CLIs with no orchestrator. NOTES-26
showed the failure mode: only 6 routes had been aggregated for
2026-05-03, and the headline service-delivered metric silently read 0%
for everything else. This wrapper closes that gap by:

1. Always processing yesterday's Eastern service date (the freshly-
   complete day).
2. Looking back ~7 days and re-processing any service date that has
   zero rows in `runs`. Catches scheduler outages without manual
   intervention.
3. Running all per-date pipelines in dependency order:
   derive_stop_events (proximity source) + derive_stop_events_from_state
   (trip_update source, reads `trip_update_state`) first — both write
   `stop_events`, both independent — then aggregate_runs (reads
   stop_events → writes runs), then compute_bunching (reads runs).
4. Failing soft per (pipeline, date): if one of the derivation steps
   crashes for one date, the wrapper logs and continues with the next
   date. If a hard-dependency pipeline fails for a date
   (stop_events → aggregate_runs, runs → compute_bunching), the
   downstream pipelines for that date are skipped.

The pipelines themselves use Postgres ON CONFLICT upserts, so re-running
this wrapper is safe — the catch-up branch will replace any partial rows
with a clean re-derivation.

Logs land in `logs/daily_batch_<YYYY-MM-DD>.log` (Eastern date the batch
ran on, not the service date) — or `logs/daily_batch_<agency>_<date>.log`
for a non-default `--agency`, so a concurrent SFMTA run doesn't
interleave with the WMATA log. The `logs/` dir is gitignored (see
.gitignore line 41) and is the same convention the continuous collector
uses.

Multi-agency (NOTES-100): pass `--agency` (matching a
`config/agencies/<agency>.yaml`) to run the per-date pipeline chain
(derive_stop_events*, aggregate_runs, compute_bunching,
upsert_system_metrics_daily, upsert_route_metrics_overlay) against a
non-WMATA database with the correct service-date timezone. The
non-date-scoped HOUSEKEEPING_PIPELINES below are skipped entirely for
any agency other than the default: three of the four
(refresh_route_diagnostic_profile, refresh_cross_route_segments,
refresh_corridor_slip) are NOT agency-aware and always target
`DATABASE_URL` (WMATA); the fourth, `cleanup_trip_update_state.py`, IS
agency-aware but runs separately from this loop rather than here --
for sfmta, `bin/pull-and-derive.sh` invokes
`cleanup_trip_update_state.py --agency sfmta` as its own step after a
successful SFMTA derive (PR #229); any other non-default agency needs
its own invocation. `run_batch` skips the whole HOUSEKEEPING_PIPELINES
group rather than a non-WMATA run silently touching the WMATA
database. Omitting `--agency` keeps today's WMATA/Eastern behavior,
including housekeeping, unchanged.

The six per-date pipelines above bucket `ewt_seconds` and `bunching_rate`
by the agency's own local hour-of-day (the agency-local hour bucketing
fix, PR #190) — `otp_percentage` and `service_delivered_ratio` never
needed this since they don't bucket by hour. `run_daily_batch.py --agency
sfmta` now writes correct EWT/bunching numbers alongside OTP/service-
delivered.

Per-date GTFS snapshot (issue #258): every per-date pipeline is pinned to
the GTFS snapshot resolved for *that* service date by
`src/gtfs_versioning.py:resolve_gtfs_snapshot_for_date` (the newest
snapshot whose calendar covers the date; see its docstring for the
fallback). Before this, every date was derived against `is_current`, so a
reload that landed a feed starting "today" before "yesterday" was derived
collapsed yesterday's trip match to 0% (WMATA 2026-09-12). When the
resolved snapshot IS the current one, no `--gtfs-snapshot-id` is passed —
the steady-state command lines are unchanged. Each choice is logged as a
`gtfs_snapshot:` line per date.

Usage:
  uv run python pipelines/run_daily_batch.py
  uv run python pipelines/run_daily_batch.py --lookback-days 14   # wider catch-up
  uv run python pipelines/run_daily_batch.py --dry-run            # print plan, don't execute
  uv run python pipelines/run_daily_batch.py --agency sfmta       # SFMTA sidecar DB
  uv run python pipelines/run_daily_batch.py --date 2026-10-03 --skip-housekeeping
  uv run python pipelines/run_daily_batch.py --housekeeping-only  # WMATA housekeeping alone

`--date` / `--skip-housekeeping` / `--housekeeping-only` exist for the
day-at-a-time refresh (`pipelines/refresh_by_day.py`, issue #261), which
derives exactly one service date per call and runs housekeeping once at
the end of the whole run.
"""

import argparse
import re
import subprocess
import sys
import time
from collections import defaultdict
from collections.abc import Callable
from datetime import date as date_type
from datetime import timedelta
from pathlib import Path

from dotenv import load_dotenv

from src.agency_config import load_agency_config, resolve_agency_db_url
from src.database import get_session
from src.date_ranges import iter_eastern_dates
from src.gtfs_versioning import (
    REASON_RESOLUTION_ERROR,
    SnapshotChoice,
    resolve_gtfs_snapshot_for_date,
)
from src.models import Route, Run
from src.timezones import eastern_today, local_today
from src.trip_match_rate import DEFAULT_THRESHOLD, TripMatchResult, compute_trip_match_rate

REPO_ROOT = Path(__file__).resolve().parent.parent
LOGS_DIR = REPO_ROOT / "logs"
DEFAULT_AGENCY = "wmata"

# PR #193 review: the derive_stop_events* pipelines print this marker (see
# their main()s) reporting every distinct service_date they actually wrote —
# usually just the requested date, but the resolver's owl-route anchor
# correction (NOTES-110) can additionally write service_date - 1. Matched
# against the log file slice this run's subprocess appended (see
# `run_pipeline`).
_SERVICE_DATES_WRITTEN_RE = re.compile(r"^SERVICE_DATES_WRITTEN:(\S*)$", re.MULTILINE)


def _parse_service_dates_written(output: str) -> set[date_type]:
    """Parse a derive pipeline's "SERVICE_DATES_WRITTEN: ..." marker line.

    Returns the set of service dates the subprocess reported writing
    stop_events rows under. Only the derive_stop_events* pipelines print
    this marker; other pipelines' output has no match and this returns an
    empty set. Malformed tokens (should never happen — the marker is
    machine-generated) are skipped rather than raising, since a parse
    hiccup here shouldn't take down the whole batch.
    """
    match = _SERVICE_DATES_WRITTEN_RE.search(output or "")
    if not match or not match.group(1):
        return set()
    dates: set[date_type] = set()
    for token in match.group(1).split(","):
        token = token.strip()
        if not token:
            continue
        try:
            dates.add(date_type.fromisoformat(token))
        except ValueError:
            continue
    return dates


# Order matters. The first two are independent (both write stop_events from
# different sources). aggregate_runs reads stop_events. compute_bunching
# reads runs. The "depends_on" key is the pipeline whose successful run is
# a precondition; None means independent.
PIPELINES: list[dict] = [
    {
        "name": "derive_stop_events",
        "module": "pipelines.derive_stop_events",
        "depends_on": None,
    },
    {
        # NOTES-72 Phase E.1 switched the primary trip_update derivation to
        # derive_stop_events_from_state (reads trip_update_state). Phase E.2
        # stopped the collector's snapshot dual-write. Phase F (the
        # trip-update-state retirement, PR #155) deleted the old pipeline and
        # its archive job; trip_update_snapshots is dropped via the manual
        # runbook in migrate_drop_phase_f.py.
        "name": "derive_stop_events_from_state",
        "module": "pipelines.derive_stop_events_from_state",
        "depends_on": None,
    },
    {
        "name": "aggregate_runs",
        "module": "pipelines.aggregate_runs",
        # Either of the two derivation pipelines is sufficient — aggregate_runs
        # works off whichever stop_events rows exist.
        "depends_on": "derive_stop_events",
    },
    {
        "name": "compute_bunching",
        "module": "pipelines.compute_bunching",
        "depends_on": "aggregate_runs",
    },
    {
        # Per-date system-level rollup written to `system_metrics_daily`.
        # Depends on aggregate_runs (for service_delivered) and stop_events
        # (for OTP / EWT / bunching). compute_bunching is the strongest
        # transitive dep — if it succeeded, the inputs this pipeline needs
        # are all current.
        "name": "upsert_system_metrics_daily",
        "module": "pipelines.upsert_system_metrics_daily",
        "depends_on": "compute_bunching",
    },
    {
        # Per-(route, service_date) sufficient-statistics overlay written
        # to `route_metrics_daily_overlay`. Lets the windowed scorecard
        # endpoint read materialized rows instead of recomputing ~35s of
        # live aggregation on every cold cache hit. Same upstream deps as
        # `upsert_system_metrics_daily` — both consume the per-date
        # stop_events + runs the prior pipelines produced.
        "name": "upsert_route_metrics_overlay",
        "module": "pipelines.upsert_route_metrics_overlay",
        "depends_on": "compute_bunching",
    },
]

# Housekeeping pipelines that aren't date-scoped — they operate on the global
# table (or other shared state) rather than a per-(route, date) subset. Run
# ONCE per batch invocation, after all per-date pipelines have completed.
# Failures here log but don't block the run — these are housekeeping, not
# the metrics critical path.
HOUSEKEEPING_PIPELINES: list[dict] = [
    {
        # Refresh `route_diagnostic_segment/_timepoint/_direction` from the
        # last 30 days of stop_events (NOTES-57). The diagnostic surfaces
        # are windowed pooled samples — re-running them per service date
        # would re-compute the same window N times. Once per batch is
        # right; runs after the per-date pipelines have committed so the
        # latest day is included.
        "name": "refresh_route_diagnostic_profile",
        "module": "pipelines.refresh_route_diagnostic_profile",
    },
    {
        # Two-pass cleanup of trip_update_state: deletes rows that were
        # derived more than 2 days ago (normal lifecycle), and as a
        # safety net deletes any un-derived rows older than 7 days.
        # Keeps the state table bounded so it can't grow unbounded
        # if a trip is never anchored to a service_date.
        "name": "cleanup_trip_update_state",
        "module": "pipelines.cleanup_trip_update_state",
    },
    {
        # Refresh `cross_route_segment_rollup` from `route_diagnostic_segment`
        # (NOTES-59). Must run AFTER `refresh_route_diagnostic_profile` so the
        # source table is current. Aggregates per-stop-pair slip across all
        # routes for the cross-route segment diagnostic /segments page.
        "name": "refresh_cross_route_segments",
        "module": "pipelines.refresh_cross_route_segments",
    },
    {
        # Refresh `corridor_slip_rollup` from `route_diagnostic_segment` via
        # `corridor_route_membership` (NOTES-62). Must also run AFTER
        # `refresh_route_diagnostic_profile` (shared source). Aggregates
        # per-corridor slip — the shape-aware V2 of the stop-pair rollup,
        # backing the level=corridor view on /segments.
        "name": "refresh_corridor_slip",
        "module": "pipelines.refresh_corridor_slip",
    },
]


def determine_target_dates(lookback_days: int = 7, agency: str = DEFAULT_AGENCY) -> list[date_type]:
    """Return the service dates this batch should process.

    Always includes yesterday (agency-local; Eastern for the default
    `wmata` agency). Additionally scans the prior `lookback_days` service
    dates and includes any that have ZERO rows in `runs` — those are
    catch-up targets where the scheduler missed a day. The scan never
    reaches past the agency's stop-level retention window
    (`retention.stop_level_days`), where zero runs can mean "pruned".

    Service dates are returned in ascending order (oldest first) so the
    catch-up pipelines see data in chronological order, matching how a
    human would re-run them.

    Args:
        lookback_days: How far back to scan for catch-up dates.
        agency: Agency name matching `config/agencies/<agency>.yaml`
            (NOTES-100 multi-agency; default `"wmata"`). Selects the
            timezone used for "today"/"yesterday" and the database
            queried for the catch-up scan.
    """
    cfg = load_agency_config(agency)
    today = local_today(cfg.timezone)
    yesterday = today - timedelta(days=1)

    catch_up_window: list[date_type] = []
    db = get_session(db_url=resolve_agency_db_url(cfg))
    try:
        # Scan from (today - lookback_days) up to (today - 2 == yesterday - 1).
        # Yesterday itself is always processed; skip it in the catch-up
        # branch to avoid double-listing. iter_eastern_dates yields
        # ascending; that matches the existing oldest-first sort below.
        catch_up_start = today - timedelta(days=lookback_days)
        # Never reach past the stop-level retention window: an older date
        # with zero runs may have been pruned on purpose (aggregates kept;
        # src/retention.py) and is re-derived only when named with --date.
        window_start = today - timedelta(days=cfg.retention.stop_level_days)
        if catch_up_start < window_start:
            print(
                f"run_daily_batch: catch-up scan starts at {window_start} (stop-level "
                f"retention window), not {catch_up_start}"
            )
            catch_up_start = window_start
        catch_up_end = today - timedelta(days=2)
        for candidate in iter_eastern_dates(catch_up_start, catch_up_end):
            count = db.query(Run).filter(Run.service_date == candidate.isoformat()).count()
            if count == 0:
                catch_up_window.append(candidate)
    finally:
        db.close()

    targets = sorted(set(catch_up_window + [yesterday]))
    return targets


def list_active_route_ids(agency: str = DEFAULT_AGENCY) -> list[str]:
    """Return the route_ids of every current GTFS route, sorted.

    `is_current=True` is the project-wide GTFS versioning filter.

    Args:
        agency: Agency name matching `config/agencies/<agency>.yaml`
            (NOTES-100 multi-agency; default `"wmata"`). Selects the
            database queried.
    """
    cfg = load_agency_config(agency)
    db = get_session(db_url=resolve_agency_db_url(cfg))
    try:
        rows = db.query(Route.route_id).filter(Route.is_current).order_by(Route.route_id).all()
        return [r[0] for r in rows]
    finally:
        db.close()


def make_snapshot_resolver(
    agency: str = DEFAULT_AGENCY,
) -> Callable[[date_type], SnapshotChoice | None]:
    """Build a cached ``service_date -> SnapshotChoice`` resolver for one agency.

    Each date is resolved once per batch (a few small queries against
    ``calendar`` / ``calendar_dates`` / ``gtfs_snapshots``) on a
    short-lived session against the agency's own database, in its own
    timezone.
    """
    cfg = load_agency_config(agency)
    cache: dict[date_type, SnapshotChoice] = {}

    def _resolve(service_date: date_type) -> SnapshotChoice:
        """Resolve (and memoize) the snapshot for ``service_date``."""
        if service_date not in cache:
            db = get_session(db_url=resolve_agency_db_url(cfg))
            try:
                cache[service_date] = resolve_gtfs_snapshot_for_date(
                    db, service_date, cfg.timezone, id_epochs=cfg.id_epochs
                )
            finally:
                db.close()
        return cache[service_date]

    return _resolve


def _choice_note(choice: SnapshotChoice) -> str:
    """Log suffix for a resolved choice (never touches ``override_id`` of a held one)."""
    if choice.no_eligible_snapshot:
        return " (NO ELIGIBLE SNAPSHOT: id epoch — date held)"
    return "" if choice.override_id is None else " (PINNED to non-current snapshot)"


def resolve_choice_logged(
    resolver: Callable[[date_type], SnapshotChoice | None],
    service_date: date_type,
    log_handle,
    hold_on_error: bool = False,
) -> SnapshotChoice | None:
    """Resolve one date's GTFS snapshot via ``resolver`` and log the choice.

    By default a resolver error is logged loudly and returns None, which
    means "fall back to ``is_current``" — the pre-#258 behaviour — rather
    than aborting the date; the per-date match-rate guard in `run_batch`
    still catches the collapse a wrong schedule would produce. With
    ``hold_on_error`` (agencies with GTFS id epochs, issue #292) that
    fallback is unsafe — ``is_current`` may be on the wrong side of an
    epoch and could pair real-time ids with the wrong static feed — so the
    error instead returns a ``REASON_RESOLUTION_ERROR`` choice, which
    `run_batch` never derives or aggregates (in either phase), reports as a
    resolver error (a pipeline failure, so the date is retried), and which
    can never be turned into "no override" (``SnapshotChoice.override_id``
    raises for it).
    """
    try:
        choice = resolver(service_date)
    except Exception as exc:
        log_handle.write(
            f"WARN gtfs_snapshot: resolution failed for {service_date.isoformat()} "
            f"({exc!r}) — "
            f"{'not deriving/aggregating it and counting it as a failure so it is retried (agency has GTFS id epochs)' if hold_on_error else 'falling back to is_current'}\n"
        )
        log_handle.flush()
        if hold_on_error:
            return SnapshotChoice(None, None, REASON_RESOLUTION_ERROR)
        return None
    if choice is None:
        return None
    log_handle.write(
        f"gtfs_snapshot: service_date={service_date.isoformat()} "
        f"snapshot_id={choice.snapshot_id} reason={choice.reason} "
        f"current={choice.current_snapshot_id}"
        f"{_choice_note(choice)}\n"
    )
    log_handle.flush()
    return choice


def snapshot_args(choice: SnapshotChoice | None) -> list[str]:
    """Return the ``--gtfs-snapshot-id`` CLI args for a resolved choice.

    Empty when there is no choice or it is the current snapshot, so
    steady-state commands are unchanged. Raises ValueError for a no-eligible
    (id-epoch) choice: such a date must be held, never given "no override".
    """
    if choice is None or choice.override_id is None:
        return []
    return ["--gtfs-snapshot-id", str(choice.override_id)]


# SnapshotChoice.reason used when resolution failed and pipelines fall back
# to is_current (no --gtfs-snapshot-id).
IS_CURRENT_FALLBACK_REASON = "is_current_after_resolution_error"

# run_daily_batch.py exit code when the only problem was guard-skipped dates
# (no pipeline failed). bin/pull-and-derive.sh treats it as "derived, with
# dates held back" — see `main`.
EXIT_GUARD_SKIPS_ONLY = 3

# run_daily_batch.py exit code when every pipeline succeeded and nothing was
# held back, but the match-rate guard itself could not run for >=1 date
# (that date was derived unchecked). The per-day refresh reports it the way
# the retired canary's rc=2 was reported.
EXIT_GUARD_ERROR = 4

# run_daily_batch.py exit code when the only problem was dates held by the
# GTFS id-epoch guard (issue #292: no loaded snapshot on the date's side of an
# epoch) — no pipeline failed and no match-rate guard skip. Same "held,
# rerunnable" meaning as EXIT_GUARD_SKIPS_ONLY, distinct so the reason
# travels to `refresh_by_day` and the operator. If a match-rate skip AND an
# epoch hold occur in one run, the code is EXIT_GUARD_SKIPS_ONLY (3) and the
# stdout summary lists both.
EXIT_EPOCH_HELD_ONLY = 5


def make_has_runs(agency: str = DEFAULT_AGENCY) -> Callable[[date_type], bool]:
    """Build a ``service_date -> bool`` "does this date have any runs rows" lookup.

    Used by `run_batch` to refuse aggregating a day-shifted, non-target
    date that was never derived on its own (see its docstring).
    """
    cfg = load_agency_config(agency)

    def _has_runs(service_date: date_type) -> bool:
        """True when ``runs`` holds at least one row for ``service_date``."""
        db = get_session(db_url=resolve_agency_db_url(cfg))
        try:
            return (
                db.query(Run.id).filter(Run.service_date == service_date.isoformat()).first()
                is not None
            )
        finally:
            db.close()

    return _has_runs


def make_match_guard(
    agency: str = DEFAULT_AGENCY,
) -> Callable[[date_type, SnapshotChoice | None], TripMatchResult]:
    """Build the per-date pre-derive match-rate check for one agency.

    Returns ``(service_date, snapshot_choice) -> TripMatchResult``: the
    same observed-vs-scheduled trip_id intersection the post-replay canary
    computes, against the snapshot this date will be derived with.
    """
    cfg = load_agency_config(agency)

    def _guard(service_date: date_type, choice: SnapshotChoice | None) -> TripMatchResult:
        """Compute ``service_date``'s match rate on a short-lived session.

        ``choice=None`` means `run_batch`'s resolution failed and the derive
        will run against ``is_current`` — so check against exactly that
        (an explicit no-override choice), never a fresh re-resolution that
        could land on a different snapshot than the derive uses.
        """
        if choice is None:
            choice = SnapshotChoice(None, None, IS_CURRENT_FALLBACK_REASON)
        db = get_session(db_url=resolve_agency_db_url(cfg))
        try:
            return compute_trip_match_rate(
                db, service_date, cfg.timezone, snapshot_choice=choice, id_epochs=cfg.id_epochs
            )
        finally:
            db.close()

    return _guard


def run_housekeeping_pipeline(
    module: str,
    log_handle,
) -> tuple[int, float]:
    """Run a single non-date-scoped housekeeping pipeline.

    Same subprocess pattern as `run_pipeline`, minus `--all-routes`/`--date`
    args — housekeeping pipelines like `cleanup_trip_update_state`
    operate on the global table, not a per-(route, date) subset.
    """
    cmd = [sys.executable, "-m", module]
    log_handle.write(f"\n$ {' '.join(cmd)}\n")
    log_handle.flush()
    start = time.time()
    proc = subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        check=False,
    )
    elapsed = time.time() - start
    log_handle.write(f"[exit {proc.returncode}, {elapsed:.1f}s]\n")
    log_handle.flush()
    return proc.returncode, elapsed


def run_pipeline(
    module: str,
    service_date: date_type,
    log_handle,
    extra_args: list[str] | None = None,
    agency: str = DEFAULT_AGENCY,
) -> tuple[int, float, set[date_type]]:
    """Run a single pipeline module via `python -m ...` for one service date.

    Uses `--all-routes` (the wrapper's design contract is "cover everything")
    and `--date YYYY-MM-DD`. Pipeline stdout/stderr is appended to
    `log_handle`; the return code, elapsed wall time, and (PR #193 review)
    the set of service_dates the pipeline reported writing (parsed from its
    SERVICE_DATES_WRITTEN marker — empty for pipelines that don't print
    one) are returned.

    ``extra_args`` is appended after ``--all-routes --date X``. `run_batch`
    uses it for the per-date ``--gtfs-snapshot-id N`` (issue #258) when a
    date resolves to a non-current snapshot, plus any per-pipeline
    ``extra_args`` configured in ``PIPELINES``.

    ``agency`` (NOTES-100 multi-agency) is always appended as
    `--agency <agency>` — every per-date pipeline this wrapper drives
    (derive_stop_events*, aggregate_runs, compute_bunching,
    upsert_system_metrics_daily, upsert_route_metrics_overlay) accepts
    it and defaults to `"wmata"` itself, so this is explicit rather than
    a behavior change for the default case.

    Subprocess is the chosen integration mechanism: the four pipelines are
    already CLI scripts and the user's manual workflow is `uv run python
    pipelines/...`. Wrapping them as a library would be a bigger change
    out of scope for this orchestration PR.

    Invokes `sys.executable` directly rather than `uv run python` because the
    outer entry (the plist or a manual `uv run python pipelines/run_daily_batch.py`)
    has already activated the venv — `sys.executable` points at the venv's
    Python. Re-resolving via `uv` per subprocess would also fail under launchd,
    which strips PATH down to a minimal set that doesn't include Homebrew.

    Output streaming (PR #193 review round 2, finding 2): stdout/stderr are
    redirected straight to `log_handle` (same real-time-tailing pattern as
    `run_housekeeping_pipeline`), not captured via `subprocess.PIPE` — a
    prior revision buffered the whole subprocess's output and wrote it only
    after exit, which meant a hung derive emitted nothing at all to the log
    while it hung. Per-route progress lines streaming live is exactly what
    diagnosed the 2026-06/07 nightly-batch slow-seq-scan outage referenced
    below. The SERVICE_DATES_WRITTEN marker is recovered by re-reading the
    slice of the log file this call appended (from the byte offset recorded
    just before the subprocess starts, to EOF) once the subprocess exits,
    rather than from captured stdout.
    """
    cmd = [
        sys.executable,
        "-m",
        module,
        "--all-routes",
        "--date",
        service_date.isoformat(),
    ]
    if extra_args:
        cmd.extend(extra_args)
    cmd.extend(["--agency", agency])
    log_handle.write(f"\n$ {' '.join(cmd)}\n")
    log_handle.flush()
    log_path = Path(log_handle.name)
    marker_start_pos = log_path.stat().st_size
    start = time.time()
    proc = subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        check=False,
    )
    elapsed = time.time() - start
    log_handle.write(f"[exit {proc.returncode}, {elapsed:.1f}s]\n")
    log_handle.flush()
    with log_path.open("r") as f:
        f.seek(marker_start_pos)
        output = f.read()
    return proc.returncode, elapsed, _parse_service_dates_written(output)


def run_batch(
    target_dates: list[date_type],
    log_handle,
    dry_run: bool = False,
    agency: str = DEFAULT_AGENCY,
    snapshot_resolver: Callable[[date_type], SnapshotChoice | None] | None = None,
    match_guard: Callable[[date_type, SnapshotChoice | None], TripMatchResult | None] | None = None,
    guard_skipped: set[date_type] | None = None,
    housekeeping: bool = True,
    exclude_dates: set[date_type] | None = None,
    has_runs: Callable[[date_type], bool] | None = None,
    guard_errors: set[date_type] | None = None,
    epoch_held: set[date_type] | None = None,
    epoch_shifted: set[date_type] | None = None,
) -> int:
    """Drive all per-date pipelines across every (pipeline, target_date) cell.

    ``snapshot_resolver`` maps a service date to its GTFS snapshot (issue
    #258); default is `make_snapshot_resolver(agency)`. Every per-date
    pipeline for a date — derive, aggregate, bunching, both rollups —
    gets the same ``--gtfs-snapshot-id`` so the stop_events, the runs,
    and the scheduled side of service-delivered all read one schedule.

    ``match_guard`` (default `make_match_guard`) runs before each target
    date's derive: if that date's observed trip_ids match less than
    ``DEFAULT_THRESHOLD`` of the resolved snapshot's trips, the date is
    skipped loudly (reported separately, see below) instead of writing a near-empty
    day. That near-empty day is worse than a gap: its `runs` rows display
    as a real 0% and stop `determine_target_dates` from ever revisiting
    the date (WMATA 2026-09-12, catch-up-derived on 9/29 against the wrong
    snapshot: 14 stop_events, OTP 0.0% — issue #258 comment). The
    post-replay canary only checks "yesterday"; this covers catch-up
    dates too. No observed trip_ids at all (rate None) is not a collapse —
    the date derives as before. Skipped dates are NOT counted in the
    returned failure count; they are added to ``guard_skipped`` (when the
    caller passes a set) so `main` can report them separately, and they are
    excluded from Phase 2 even if another date's derive reports writing
    rows under them (owl correction onto N-1). A guard error is logged, the
    date proceeds, and the date is added to ``guard_errors`` (when passed) so
    `main` can exit 4 instead of 0. Not run under ``dry_run``.

    Resolver errors (issue #292): for an agency with id epochs a resolver
    exception yields a ``REASON_RESOLUTION_ERROR`` choice. It is never
    derived or aggregated against ``is_current``; a target or day-shifted
    date with one counts as a pipeline FAILURE (exit 1), so
    ``refresh_by_day`` records the target ``failed`` and retries it, which
    re-derives it and re-folds the shifted date. Agencies without epochs
    keep the ``is_current`` fallback.

    Id-epoch holds (issue #292): a date whose resolved choice is
    ``REASON_NO_EPOCH_ELIGIBLE`` (no loaded snapshot on its side of an id
    epoch) is never derived
    or aggregated — as a target in Phase 1, or as a day-shifted date in
    Phase 2 — but only a held *target* is added to ``epoch_held`` (when
    passed); it alone drives exit 5. A held day-shifted date is just
    logged and added to ``epoch_shifted`` (when passed): its own derive
    will hold it, and it must not make a cleanly derived target look held.
    Both are kept separately
    from ``guard_skipped`` so the reason is reported as an epoch hold, not
    a match-rate collapse. Not counted as failures.

    Cross-invocation protection (PR #264 review): ``guard_skipped`` only
    knows about dates held in *this* invocation, but the day-at-a-time
    refresh calls this once per date — so a date held (or failed) by an
    earlier call would be aggregated from the handful of owl-corrected rows
    the next date's derive writes under it. Two rules close that, both for
    dates that are NOT targets of this call (a day-shifted date):

    - ``exclude_dates`` (CLI ``--exclude-date``; the refresh passes every
      date its progress file has as held/failed) are never derived or
      aggregated;
    - a non-target date with no ``runs`` rows of its own (``has_runs``,
      default a DB lookup; skipped under ``dry_run``) is not aggregated —
      it was never derived (held, failed before aggregate_runs, or simply
      not reached yet), and its owl-corrected stop_events stay in place for
      when it is derived as a target itself.

    Half-derived day shift (issue #304): when any derive step of a target
    fails, the non-target dates it shifted rows onto are not aggregated, or
    a partly written tail could be stamped ``complete``. Limit: a shifted
    date that is also a target of this batch is still aggregated, with
    whatever part of the tail was written, until the failed date is retried.

    Returns the number of (pipeline, date) combinations that failed —
    callers turn a non-zero into a non-zero process exit so launchd can
    surface it.

    ``agency`` (NOTES-100 multi-agency) is forwarded to every per-date
    pipeline invocation as `--agency <agency>`. HOUSEKEEPING_PIPELINES
    are skipped entirely for any non-default agency: they're global
    (not per-route/per-date); three of the four aren't agency-aware and
    always target `DATABASE_URL` (WMATA) — running them under `--agency
    sfmta` would silently operate on the wrong database rather than the
    SFMTA sidecar the caller intended. The fourth,
    `cleanup_trip_update_state.py`, IS agency-aware but is deliberately
    not invoked from this loop for a non-default agency either — see the
    skip-message text this function emits for why. This isn't counted
    as a failure.

    PR #193 review: derive and aggregate are run in two separate phases rather
    than interleaved per date. Phase 1 runs both derive_stop_events*
    pipelines across every target date, collecting the union of
    `target_dates` and any adjacent service_date the resolver's
    owl-route anchor correction (NOTES-110) wrote rows under (via each
    subprocess's SERVICE_DATES_WRITTEN marker — see `run_pipeline`).
    Phase 2 runs aggregate_runs/compute_bunching/the rollups across that
    full union, in ascending date order. Without this split, a date-N
    derive that corrects a row onto date N-1 would run after N-1's own
    aggregation already completed (target_dates are processed oldest
    first) and the row would never be aggregated.

    ``housekeeping=False`` (CLI ``--skip-housekeeping``) stops after the
    per-date phases: the day-at-a-time refresh
    (``pipelines/refresh_by_day.py``) derives one date per call and runs
    housekeeping once at the end (``--housekeeping-only``) — per date it
    would re-run the ~1.5 h diagnostic-profile refresh, and
    ``cleanup_trip_update_state`` between dates buys nothing.
    """
    failure_count = 0
    # results[date][pipeline_name] = exit_code, used for skipping downstream
    # pipelines whose hard dependency just failed. defaultdict so a date
    # that only appears via a day-shifted write (not in target_dates) gets
    # an empty dict on first access — dep-check below then treats it as
    # "no failure recorded" (matching the pre-existing default-0 semantics)
    # rather than raising KeyError.
    results: dict[date_type, dict[str, int]] = defaultdict(dict)

    derive_pipelines = [p for p in PIPELINES if p["depends_on"] is None]
    downstream_pipelines = [p for p in PIPELINES if p["depends_on"] is not None]

    if snapshot_resolver is None:
        snapshot_resolver = make_snapshot_resolver(agency)
    if match_guard is None and not dry_run:
        match_guard = make_match_guard(agency)
    hold_on_error = bool(load_agency_config(agency).id_epochs)
    choices: dict[date_type, SnapshotChoice | None] = {}

    def _choice_for(service_date: date_type) -> SnapshotChoice | None:
        """Resolve (once per batch) and log the date's GTFS snapshot."""
        if service_date not in choices:
            choices[service_date] = resolve_choice_logged(
                snapshot_resolver, service_date, log_handle, hold_on_error=hold_on_error
            )
        return choices[service_date]

    def _args_for(pipeline: dict, service_date: date_type) -> list[str]:
        """Per-pipeline extra args plus the date's resolved snapshot args."""
        return list(pipeline.get("extra_args") or []) + snapshot_args(_choice_for(service_date))

    def _epoch_held(service_date: date_type) -> bool:
        """True when no loaded snapshot is on this date's side of an id epoch (#292).

        False for a resolver error (see ``_resolver_error``): a different cause.

        Such a date must never reach ``snapshot_args`` / ``is_current``.
        """
        choice = _choice_for(service_date)
        return choice is not None and choice.no_eligible_snapshot and not choice.resolution_error

    def _resolver_error(service_date: date_type) -> bool:
        """True when the date's resolution raised and ``hold_on_error`` held it (#292)."""
        choice = _choice_for(service_date)
        return choice is not None and choice.resolution_error

    def _epoch_hold_message(service_date: date_type) -> str:
        """The reason text for an epoch-held date (names the agency's epochs)."""
        epochs = ", ".join(e.isoformat() for e in load_agency_config(agency).id_epochs)
        return (
            f"no GTFS snapshot on {service_date.isoformat()}'s side of the id epoch "
            f"({epochs or 'config/agencies/<agency>.yaml id_epochs'}) — load the matching "
            "feed (docs/DEPLOYMENT.md, per-date GTFS snapshot; issue #292)"
        )

    def _collapsed(service_date: date_type) -> bool:
        """Run the pre-derive match-rate guard; True means skip this date."""
        if dry_run or match_guard is None:
            return False
        choice = _choice_for(service_date)
        try:
            result = match_guard(service_date, choice)
        except Exception as exc:
            log_handle.write(
                f"WARN match_guard: could not check {service_date.isoformat()} ({exc!r}) "
                "— deriving anyway\n"
            )
            log_handle.flush()
            if guard_errors is not None:
                guard_errors.add(service_date)
            return False
        if result is None or result.rate is None:
            return False
        log_handle.write(
            f"match_guard: service_date={service_date.isoformat()} "
            f"{result.matched_count}/{result.observed_count} observed trip_ids in snapshot "
            f"{result.gtfs_snapshot_id} ({result.rate * 100:.1f}%)\n"
        )
        log_handle.flush()
        return result.rate < DEFAULT_THRESHOLD

    # Phase 1: derive_stop_events* for every target date, collecting the
    # full set of service dates (target dates plus any day-shifted dates)
    # before any aggregation runs.
    all_service_dates: set[date_type] = set(target_dates)
    excluded = set(exclude_dates or ())
    skipped_dates: set[date_type] = set(excluded)
    epoch_held_dates: set[date_type] = set()
    epoch_shifted_dates: set[date_type] = set()
    # Day-shifted date -> the source date whose derive failed (issue #304).
    half_shifted: dict[date_type, date_type] = {}
    for service_date in target_dates:
        log_handle.write(f"\n=== derive: service_date={service_date.isoformat()} ===\n")
        log_handle.flush()
        if service_date in excluded:
            log_handle.write(f"SKIP all pipelines for {service_date.isoformat()} — excluded\n")
            log_handle.flush()
            continue
        if _resolver_error(service_date):
            # Retryable: a failure (exit 1) so the refresh records the date failed
            # and re-selects it next run. Never derived against is_current.
            log_handle.write(
                f"FAIL gtfs_snapshot resolver error: SKIP all pipelines for "
                f"{service_date.isoformat()} — the snapshot could not be resolved for an "
                "agency with GTFS id epochs, so the date is not derived (retried next run)\n"
            )
            log_handle.flush()
            skipped_dates.add(service_date)
            failure_count += 1
            continue
        if _epoch_held(service_date):
            log_handle.write(
                f"SKIP all pipelines for {service_date.isoformat()} — "
                f"{_epoch_hold_message(service_date)}\n"
            )
            log_handle.flush()
            skipped_dates.add(service_date)
            epoch_held_dates.add(service_date)
            continue
        if _collapsed(service_date):
            log_handle.write(
                f"SKIP all pipelines for {service_date.isoformat()} — observed trip_ids "
                f"match < {DEFAULT_THRESHOLD * 100:.0f}% of the resolved GTFS snapshot's "
                "trips; deriving would write a near-empty day that reads as a real 0% "
                "and blocks the zero-runs auto-revisit. See docs/DEPLOYMENT.md 12.1.\n"
            )
            log_handle.flush()
            skipped_dates.add(service_date)
            if guard_skipped is not None:
                guard_skipped.add(service_date)
            continue
        shifted: set[date_type] = set()
        derive_failed = False
        for pipeline in derive_pipelines:
            extra_args = _args_for(pipeline, service_date)
            if dry_run:
                extra_str = " ".join(extra_args)
                log_handle.write(
                    f"DRY-RUN would run {pipeline['module']} "
                    f"--all-routes --date {service_date.isoformat()}"
                    f"{(' ' + extra_str) if extra_str else ''} --agency {agency}\n"
                )
                results[service_date][pipeline["name"]] = 0
                continue

            rc, elapsed, extra_dates = run_pipeline(
                pipeline["module"],
                service_date,
                log_handle,
                extra_args=extra_args,
                agency=agency,
            )
            results[service_date][pipeline["name"]] = rc
            all_service_dates.update(extra_dates)
            shifted |= extra_dates - {service_date}
            if rc != 0:
                derive_failed = True
                failure_count += 1
                log_handle.write(
                    f"FAIL {pipeline['name']} for {service_date.isoformat()}: "
                    f"exit {rc} after {elapsed:.1f}s\n"
                )
            else:
                log_handle.write(
                    f"OK   {pipeline['name']} for {service_date.isoformat()}: {elapsed:.1f}s\n"
                )
            log_handle.flush()
        if derive_failed:
            half_shifted.update(dict.fromkeys(shifted, service_date))

    # Phase 2: aggregate_runs + downstream across the full union, ascending.
    # A guard-skipped date stays skipped even if a later date's derive wrote a
    # day-shifted row under it: aggregating it from that handful of trips
    # would write exactly the near-empty day the guard exists to prevent.
    if has_runs is None and not dry_run:
        has_runs = make_has_runs(agency)
    target_set = set(target_dates)
    for d in sorted(all_service_dates & excluded - target_set):
        log_handle.write(
            f"\nSKIP aggregate for {d.isoformat()} — day-shifted rows landed under an "
            "excluded (held/failed) date; it is aggregated only when derived as a target\n"
        )

    def _shifted_date_unaggregatable(service_date: date_type) -> bool:
        """True for a non-target date with no runs of its own (lookup errors count as True)."""
        if service_date in target_set or has_runs is None:
            return False
        try:
            return not has_runs(service_date)
        except Exception as exc:
            log_handle.write(
                f"WARN has_runs: lookup failed for {service_date.isoformat()} ({exc!r}) — "
                "not aggregating that day-shifted date\n"
            )
            return True

    for service_date in sorted(all_service_dates - skipped_dates):
        if service_date in half_shifted and service_date not in target_set:
            log_handle.write(
                f"\nSKIP aggregate for {service_date.isoformat()} — a derive step of "
                f"{half_shifted[service_date].isoformat()}, which writes its day-shifted rows, "
                "failed; the retry of that date aggregates it\n"
            )
            log_handle.flush()
            continue
        if _shifted_date_unaggregatable(service_date):
            log_handle.write(
                f"\nSKIP aggregate for {service_date.isoformat()} — not a target of this "
                "batch and has no runs of its own (never derived, held, or failed); its "
                "day-shifted stop_events wait for its own derive\n"
            )
            log_handle.flush()
            continue
        # Below the has-runs skip on purpose: a date with no runs of its own is
        # skipped quietly and aggregated later as its own target, resolver or not.
        if _resolver_error(service_date):
            # A shifted date (owl correction onto N-1) that cannot be re-aggregated
            # would keep aggregates lacking the new rows, and its own progress is
            # already done, so nothing would revisit it. Fail the run for the
            # target: the refresh retries it, re-deriving and re-folding this date.
            log_handle.write(
                f"\nFAIL aggregate for {service_date.isoformat()} — resolver error on a "
                "day-shifted date for an agency with GTFS id epochs; not aggregated against "
                "is_current. Failing the batch so the target is retried.\n"
            )
            log_handle.flush()
            failure_count += 1
            continue
        if _epoch_held(service_date):
            # A day-shifted date (owl correction onto N-1) the id-epoch guard
            # leaves with no eligible snapshot: aggregating it would read is_current.
            log_handle.write(
                f"\nSKIP aggregate for {service_date.isoformat()} — "
                f"{_epoch_hold_message(service_date)}\n"
            )
            log_handle.flush()
            epoch_shifted_dates.add(service_date)
            continue
        log_handle.write(f"\n=== aggregate: service_date={service_date.isoformat()} ===\n")
        log_handle.flush()
        for pipeline in downstream_pipelines:
            dep = pipeline["depends_on"]
            if dep is not None and results[service_date].get(dep, 0) != 0:
                msg = (
                    f"SKIP {pipeline['name']} for {service_date.isoformat()} — "
                    f"hard dependency {dep} failed (exit "
                    f"{results[service_date].get(dep)})\n"
                )
                log_handle.write(msg)
                log_handle.flush()
                failure_count += 1
                results[service_date][pipeline["name"]] = -1
                continue

            extra_args = _args_for(pipeline, service_date)
            if dry_run:
                extra_str = " ".join(extra_args)
                log_handle.write(
                    f"DRY-RUN would run {pipeline['module']} "
                    f"--all-routes --date {service_date.isoformat()}"
                    f"{(' ' + extra_str) if extra_str else ''} --agency {agency}\n"
                )
                results[service_date][pipeline["name"]] = 0
                continue

            rc, elapsed, _extra_dates = run_pipeline(
                pipeline["module"],
                service_date,
                log_handle,
                extra_args=extra_args,
                agency=agency,
            )
            results[service_date][pipeline["name"]] = rc
            if rc != 0:
                failure_count += 1
                log_handle.write(
                    f"FAIL {pipeline['name']} for {service_date.isoformat()}: "
                    f"exit {rc} after {elapsed:.1f}s\n"
                )
            else:
                log_handle.write(
                    f"OK   {pipeline['name']} for {service_date.isoformat()}: {elapsed:.1f}s\n"
                )
            log_handle.flush()

    if epoch_held is not None:
        epoch_held.update(epoch_held_dates)
    if epoch_shifted is not None:
        epoch_shifted.update(epoch_shifted_dates)

    if not housekeeping:
        log_handle.write("\nSKIP housekeeping (--skip-housekeeping)\n")
        log_handle.flush()
        return failure_count

    # Housekeeping runs ONCE per batch, after all per-date pipelines. Failures
    # log but do not increment the metrics-critical failure count; the caller
    # surfaces housekeeping outcomes through the same exit code so launchd
    # still notices, but a metrics-redesign pipeline failure is the priority
    # signal.
    #
    # NOTES-100: the WHOLE loop below is skipped for non-default agencies,
    # not run with a substituted --agency. Three of the four housekeeping
    # pipelines (refresh_route_diagnostic_profile,
    # refresh_cross_route_segments, refresh_corridor_slip) aren't
    # agency-aware and always target DATABASE_URL. The fourth,
    # cleanup_trip_update_state.py, IS agency-aware (accepts --agency) --
    # for the default agency it still runs below via
    # run_housekeeping_pipeline (which passes no --agency flag, so it
    # keeps defaulting to wmata, unchanged). For a non-default agency it's
    # NOT invoked here at all: for sfmta, bin/pull-and-derive.sh now runs
    # `cleanup_trip_update_state.py --agency sfmta` as its own step after
    # a successful SFMTA derive (PR #229, gated so it does NOT run when
    # that derive was skipped or failed); any other non-default agency
    # still needs its own `--agency <agency>` invocation (never the
    # default -- that would prune WMATA's table, not the agency's own) so
    # that agency's trip_update_state table stays bounded.
    if agency != DEFAULT_AGENCY:
        log_handle.write(
            f"\nSKIP housekeeping for agency={agency!r} — refresh_route_diagnostic_profile / "
            "refresh_cross_route_segments / refresh_corridor_slip are not agency-aware yet "
            f"(would target DATABASE_URL/{DEFAULT_AGENCY} regardless of --agency). "
            "cleanup_trip_update_state.py IS agency-aware but is not invoked from here for a "
            f"non-default agency -- for agency={agency!r} == 'sfmta', "
            "bin/pull-and-derive.sh now runs `cleanup_trip_update_state.py --agency sfmta` "
            "as its own step after a successful SFMTA derive (PR #229); any other "
            f"non-default agency still needs its own `cleanup_trip_update_state.py --agency "
            f"{agency}` invocation to keep that agency's trip_update_state table bounded.\n"
        )
        log_handle.flush()
        return failure_count

    for hk in HOUSEKEEPING_PIPELINES:
        log_handle.write(f"\n=== housekeeping: {hk['name']} ===\n")
        log_handle.flush()
        if dry_run:
            log_handle.write(f"DRY-RUN would run {hk['module']}\n")
            continue
        rc, elapsed = run_housekeeping_pipeline(hk["module"], log_handle)
        if rc != 0:
            # Soft-failure: log it, count it (so the wrapper exits non-zero),
            # but don't let it block anything (no downstream depends on it).
            failure_count += 1
            log_handle.write(
                f"FAIL housekeeping {hk['name']}: exit {rc} after {elapsed:.1f}s (non-blocking)\n"
            )
        else:
            log_handle.write(f"OK   housekeeping {hk['name']}: {elapsed:.1f}s\n")
        log_handle.flush()

    return failure_count


def main() -> int:
    """CLI entry point — opens the day's log file and drives the batch."""
    parser = argparse.ArgumentParser(
        description=(
            "Run all per-date metrics pipelines for yesterday plus any "
            "recent service date that's missing from `runs`."
        )
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=7,
        help="How far back to scan for catch-up dates (default: 7).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the plan without invoking subprocesses.",
    )
    parser.add_argument(
        "--agency",
        default=DEFAULT_AGENCY,
        help=(
            f"Agency name matching config/agencies/<agency>.yaml (default: "
            f"{DEFAULT_AGENCY!r}). Runs the per-date pipeline chain against "
            "that agency's database and timezone; HOUSEKEEPING_PIPELINES are "
            "skipped for any non-default agency — see module docstring."
        ),
    )
    parser.add_argument(
        "--date",
        action="append",
        type=date_type.fromisoformat,
        default=None,
        help=(
            "Process exactly this service date (repeatable) instead of yesterday + "
            "zero-runs catch-up dates; --lookback-days is ignored."
        ),
    )
    parser.add_argument(
        "--skip-housekeeping",
        action="store_true",
        help="Run only the per-date pipelines (the day-at-a-time refresh runs housekeeping once).",
    )
    parser.add_argument(
        "--housekeeping-only",
        action="store_true",
        help="Run only HOUSEKEEPING_PIPELINES (default agency only), no per-date pipelines.",
    )
    parser.add_argument(
        "--exclude-date",
        action="append",
        type=date_type.fromisoformat,
        default=None,
        help=(
            "Never derive or aggregate this date (repeatable) — the per-day refresh "
            "passes its held/failed dates so a neighbour's owl-corrected rows can't "
            "aggregate them."
        ),
    )
    args = parser.parse_args()
    if args.housekeeping_only and (args.date or args.skip_housekeeping):
        parser.error("--housekeeping-only cannot be combined with --date or --skip-housekeeping")
    if args.housekeeping_only and args.agency != DEFAULT_AGENCY:
        parser.error(
            f"--housekeeping-only runs only for the default agency ({DEFAULT_AGENCY}); its "
            "housekeeping modules are not agency-aware. For "
            f"{args.agency}, run `pipelines/cleanup_trip_update_state.py --agency {args.agency}`."
        )

    load_dotenv()
    LOGS_DIR.mkdir(exist_ok=True)
    # Log filename uses wall-clock Eastern regardless of --agency (it's when
    # the operator ran the batch, not a service-date concept) but is
    # agency-suffixed so a concurrent SFMTA run doesn't interleave with the
    # WMATA log in the same file.
    today = eastern_today()
    log_suffix = "" if args.agency == DEFAULT_AGENCY else f"_{args.agency}"
    log_path = LOGS_DIR / f"daily_batch{log_suffix}_{today.isoformat()}.log"

    if args.housekeeping_only:
        target_dates = []
    elif args.date:
        target_dates = sorted(set(args.date))
    else:
        target_dates = determine_target_dates(lookback_days=args.lookback_days, agency=args.agency)
    route_ids = list_active_route_ids(agency=args.agency)

    with log_path.open("a") as log_handle:
        log_handle.write(
            f"\n========== run_daily_batch start {today.isoformat()} "
            f"agency={args.agency} ({len(route_ids)} active routes) ==========\n"
        )
        log_handle.write(f"target_dates: {[d.isoformat() for d in target_dates]}\n")
        if args.dry_run:
            log_handle.write("(dry-run mode — no subprocesses will be invoked)\n")
        log_handle.flush()
        # Mirror the header to stdout too — useful when launchd captures stdout
        # to a separate file or when running by hand.
        print(f"run_daily_batch: log={log_path}")
        print(f"run_daily_batch: target_dates={[d.isoformat() for d in target_dates]}")

        guard_skipped: set[date_type] = set()
        guard_errors: set[date_type] = set()
        epoch_held: set[date_type] = set()
        epoch_shifted: set[date_type] = set()
        failure_count = run_batch(
            target_dates,
            log_handle,
            dry_run=args.dry_run,
            agency=args.agency,
            guard_skipped=guard_skipped,
            housekeeping=not args.skip_housekeeping,
            exclude_dates=set(args.exclude_date or ()),
            guard_errors=guard_errors,
            epoch_held=epoch_held,
            epoch_shifted=epoch_shifted,
        )
        shifted_str = ",".join(d.isoformat() for d in sorted(epoch_shifted)) or "none"
        epoch_str = ",".join(d.isoformat() for d in sorted(epoch_held)) or "none"
        skipped_str = ",".join(d.isoformat() for d in sorted(guard_skipped)) or "none"
        errors_str = ",".join(d.isoformat() for d in sorted(guard_errors)) or "none"

        log_handle.write(
            f"\n========== run_daily_batch done — "
            f"{failure_count} (pipeline, date) failures; "
            f"guard-skipped dates: {skipped_str}; epoch-held dates: {epoch_str} ==========\n"
        )

    print(f"run_daily_batch: {failure_count} (pipeline, date) failures")
    print(f"run_daily_batch: guard-skipped dates (match-rate collapse, not derived): {skipped_str}")
    print(
        "run_daily_batch: epoch-held dates (no GTFS snapshot on this side of the id epoch — "
        f"load the matching feed, not derived): {epoch_str}"
    )
    print(
        "run_daily_batch: shifted date not aggregated: id epoch (day-shifted, not a target; "
        f"no exit-code effect): {shifted_str}"
    )
    print(
        f"run_daily_batch: guard-error dates (check could not run, derived unchecked): {errors_str}"
    )
    # Exit codes, in precedence order: 1 any pipeline failure (including, for an
    # agency with id epochs, a snapshot RESOLVER ERROR on a target or day-shifted
    # date: not derived/aggregated, retried next run, never paired with is_current); 3 (below) any
    # match-rate-held date; 5 (EXIT_EPOCH_HELD_ONLY, issue #292) any id-epoch-held
    # TARGET date (a held day-shifted date never counts: it is logged and listed
    # in the summary only); 4 (EXIT_GUARD_ERROR) the match-rate guard could not
    # run for >=1 date; else 0. A held date outranks 4 because it was not derived.
    # Details: EXIT_GUARD_SKIPS_ONLY (3)
    # when every pipeline that ran succeeded but >=1 date was held back by
    # the match-rate guard. The distinct code lets bin/pull-and-derive.sh
    # still run SFMTA trip_update_state cleanup (a held-back date is
    # recoverable from the raw S3 archive via replay --force, so it must not
    # block retention forever) while still failing the overall run loudly.
    if failure_count:
        return 1
    if guard_skipped:
        return EXIT_GUARD_SKIPS_ONLY
    if epoch_held:
        return EXIT_EPOCH_HELD_ONLY
    if guard_errors:
        return EXIT_GUARD_ERROR
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Build the old-stop_id to new-stop_id crosswalk for an id epoch (issue #294).

On an id epoch (WMATA: 2026-12-09) every bus ``stop_id`` becomes the stop's old
``stop_code``. This tool matches the last pre-epoch GTFS snapshot's stops to a
post-epoch snapshot's stops (``old.stop_code == new.stop_id``) and writes the
result to ``stop_id_crosswalk`` for ad hoc longitudinal analysis. Nothing in the
API or pipelines reads the table. Owner-run; see ``docs/DEPLOYMENT.md`` 12.6.

    uv run python scripts/build_stop_crosswalk.py --agency wmata            # dry run
    uv run python scripts/build_stop_crosswalk.py --agency wmata \\
        --old-snapshot N --new-snapshot M --apply
    ... --apply --replace        # rebuild an epoch whose rows already exist

Dry run is the default and writes nothing. ``--apply`` creates the table if
absent and writes all rows in one transaction. It refuses (exit 1, nothing
written) when fewer than ``--min-match-pct`` (default 99.0) of the old stops
match, when the two snapshots are not on adjacent sides of an agency id epoch,
or when rows for that epoch exist and ``--replace`` was not given. ``--replace``
deletes only that epoch's rows in ``stop_id_crosswalk`` before the rewrite.

Exit codes: 0 ok, 1 refused or failed, 2 bad arguments.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from sqlalchemy import delete, text  # noqa: E402

from src.agency_config import (  # noqa: E402
    AgencyConfig,
    load_agency_config,
    resolve_agency_db_url,
)
from src.database import get_session  # noqa: E402
from src.gtfs_versioning import _epoch_side  # noqa: E402
from src.models import GTFSSnapshot, Stop, StopIdCrosswalk  # noqa: E402
from src.stop_crosswalk import DEFAULT_MOVED_THRESHOLD_M, build_crosswalk  # noqa: E402
from src.timezones import utcnow_naive  # noqa: E402
from src.upsert_helpers import upsert_rows  # noqa: E402

UPDATE_COLS = [
    "stop_code",
    "new_stop_id",
    "old_lat",
    "old_lon",
    "new_lat",
    "new_lon",
    "moved_m",
    "moved_flag",
    "old_snapshot_id",
    "new_snapshot_id",
    "created_at",
]


def _snapshot_sides(session, cfg: AgencyConfig) -> list[tuple[int, int]]:
    """Return ``(snapshot_id, epoch_side)`` for every snapshot, newest first.

    A snapshot's side is its agency-local load date versus ``cfg.id_epochs``,
    the same rule the GTFS snapshot resolver uses.
    """
    tz = ZoneInfo(cfg.timezone)
    rows = (
        session.query(GTFSSnapshot.snapshot_id, GTFSSnapshot.snapshot_date)
        .order_by(GTFSSnapshot.snapshot_date.desc(), GTFSSnapshot.snapshot_id.desc())
        .all()
    )
    return [
        (
            sid,
            _epoch_side(when.replace(tzinfo=ZoneInfo("UTC")).astimezone(tz).date(), cfg.id_epochs),
        )
        for sid, when in rows
    ]


def choose_default_snapshots(session, cfg: AgencyConfig) -> tuple[int, int]:
    """Pick (old, new): newest snapshot before, and newest on/after, the latest id epoch.

    Raises ``ValueError`` when the agency has no id epochs or either side has no
    snapshot yet (e.g. the post-epoch feed is not loaded).
    """
    if not cfg.id_epochs:
        raise ValueError(f"agency {cfg.name!r} has no id_epochs configured")
    after = len(cfg.id_epochs)
    with_stops = {sid for (sid,) in session.query(Stop.snapshot_id).distinct().all()}
    sides = [(sid, side) for sid, side in _snapshot_sides(session, cfg) if sid in with_stops]
    new = next((sid for sid, side in sides if side == after), None)
    old = next((sid for sid, side in sides if side == after - 1), None)
    if new is None or old is None:
        raise ValueError(
            f"need a snapshot on each side of id epoch {cfg.id_epochs[-1]}; "
            f"before={old}, on/after={new} (load the new feed first; snapshots with no stop rows are skipped)"
        )
    return old, new


def _epoch_for(session, cfg: AgencyConfig, old_id: int, new_id: int) -> date:
    """Return the epoch date separating the snapshots, or raise ``ValueError``."""
    side = dict(_snapshot_sides(session, cfg))
    for label, sid in (("old", old_id), ("new", new_id)):
        if sid not in side:
            raise ValueError(f"{label} snapshot {sid} does not exist")
    if side[new_id] != side[old_id] + 1:
        raise ValueError(
            f"snapshots {old_id} and {new_id} are not on adjacent sides of one id epoch "
            f"(epochs {[e.isoformat() for e in cfg.id_epochs]}; sides {side[old_id]}, {side[new_id]})"
        )
    return cfg.id_epochs[side[new_id] - 1]


def _load_stops(session, snapshot_id: int) -> list[dict]:
    """Load a snapshot's stops as plain dicts."""
    return [
        {"stop_id": s, "stop_code": c, "stop_lat": la, "stop_lon": lo}
        for s, c, la, lo in session.query(
            Stop.stop_id, Stop.stop_code, Stop.stop_lat, Stop.stop_lon
        )
        .filter(Stop.snapshot_id == snapshot_id)
        .order_by(Stop.id)
        .all()
    ]


def _table_exists(session) -> bool:
    """True when ``stop_id_crosswalk`` exists in the connected database."""
    return bool(
        session.execute(text("SELECT to_regclass('stop_id_crosswalk') IS NOT NULL")).scalar()
    )


def run(
    session,
    agency: str,
    old_snapshot: int,
    new_snapshot: int,
    *,
    apply: bool = False,
    replace: bool = False,
    min_match_pct: float = 99.0,
    moved_threshold_m: float = DEFAULT_MOVED_THRESHOLD_M,
) -> int:
    """Build and (with ``apply``) store the crosswalk; return a process exit code.

    Never commits: the caller owns the transaction (``main`` commits on a 0
    exit with ``apply`` and rolls back otherwise). Dry run reads only.
    """
    cfg = load_agency_config(agency)
    try:
        epoch = _epoch_for(session, cfg, old_snapshot, new_snapshot)
    except ValueError as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 1

    old_stops = _load_stops(session, old_snapshot)
    new_stops = _load_stops(session, new_snapshot)
    if not old_stops or not new_stops:
        print(
            f"REFUSED: snapshot has no stops (old={len(old_stops)}, new={len(new_stops)})",
            file=sys.stderr,
        )
        return 1

    rows, summary = build_crosswalk(
        old_stops,
        new_stops,
        epoch_date=epoch,
        old_snapshot_id=old_snapshot,
        new_snapshot_id=new_snapshot,
        moved_threshold_m=moved_threshold_m,
    )
    print(
        f"agency {agency}: epoch {epoch}, old snapshot {old_snapshot}, new snapshot {new_snapshot}"
    )
    for line in summary.lines():
        print(line)

    if summary.old_looks_renumbered:
        print(
            "REFUSED: the old snapshot already looks renumbered "
            f"({summary.identity_old} of {summary.total_old} old stops have stop_id == stop_code, "
            f"{summary.shared_ids} old stop_ids also exist as new ids); "
            "a renumbered feed was probably loaded before the epoch. Pick an earlier --old-snapshot.",
            file=sys.stderr,
        )
        return 1

    if summary.match_pct < min_match_pct:
        print(
            f"REFUSED: match {summary.match_pct:.2f}% is below --min-match-pct {min_match_pct:g}",
            file=sys.stderr,
        )
        return 1

    existing = 0
    if _table_exists(session):
        existing = session.query(StopIdCrosswalk).filter_by(epoch_date=epoch).count()

    if not apply:
        note = f"; {existing} rows already exist for {epoch} (--replace needed)" if existing else ""
        print(f"DRY RUN: nothing written (use --apply){note}")
        return 0

    if existing and not replace:
        print(
            f"REFUSED: {existing} crosswalk rows already exist for epoch {epoch}; "
            "pass --replace to rebuild them",
            file=sys.stderr,
        )
        return 1

    StopIdCrosswalk.__table__.create(session.connection(), checkfirst=True)
    if existing:
        session.execute(delete(StopIdCrosswalk).where(StopIdCrosswalk.epoch_date == epoch))
    now = utcnow_naive()
    for row in rows:
        row["created_at"] = now
    upsert_rows(
        session,
        StopIdCrosswalk,
        rows,
        constraint_name="pk_stop_id_crosswalk",
        update_cols=UPDATE_COLS,
        commit=False,
    )
    print(f"APPLIED: wrote {len(rows)} rows for epoch {epoch} (replaced {existing})")
    return 0


def main(argv=None) -> int:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--agency", default="wmata")
    parser.add_argument("--old-snapshot", type=int, help="default: newest before the epoch")
    parser.add_argument("--new-snapshot", type=int, help="default: newest on/after the epoch")
    parser.add_argument("--apply", action="store_true", help="write the table (default: dry run)")
    parser.add_argument(
        "--replace",
        action="store_true",
        help="with --apply: delete and rewrite this epoch's existing rows",
    )
    parser.add_argument("--min-match-pct", type=float, default=99.0)
    parser.add_argument("--moved-threshold-m", type=float, default=DEFAULT_MOVED_THRESHOLD_M)
    args = parser.parse_args(argv)
    if (args.old_snapshot is None) != (args.new_snapshot is None):
        parser.error("give both --old-snapshot and --new-snapshot, or neither")

    load_dotenv()
    cfg = load_agency_config(args.agency)
    session = get_session(resolve_agency_db_url(cfg))
    try:
        old, new = args.old_snapshot, args.new_snapshot
        if old is None:
            try:
                old, new = choose_default_snapshots(session, cfg)
            except ValueError as exc:
                print(f"REFUSED: {exc}", file=sys.stderr)
                return 1
            print(f"default snapshots chosen: old={old}, new={new}")
        rc = run(
            session,
            args.agency,
            old,
            new,
            apply=args.apply,
            replace=args.replace,
            min_match_pct=args.min_match_pct,
            moved_threshold_m=args.moved_threshold_m,
        )
        if rc == 0 and args.apply:
            session.commit()
        else:
            session.rollback()
        return rc
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


if __name__ == "__main__":
    sys.exit(main())

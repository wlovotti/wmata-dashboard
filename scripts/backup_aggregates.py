"""Dump the aggregate tables of each agency DB and upload them to S3 (issue #288).

Automates the manual backup step of the ``docs/DEPLOYMENT.md`` section 12.4
retention runbook: for each agency, ``pg_dump -Fc`` of the daily aggregates
(+ GTFS snapshot and archive-manifest tables) to a temp file, a
``pg_restore --list`` sanity check, upload to
``s3://wmata-dashboard-backups/retention-exports/<db>_aggregates_<ts>.dump``,
and a local-vs-S3 size check. The temp file is deleted afterwards. The
source DBs are only read. Runs at the end of ``bin/pull-and-derive.sh``.

    uv run python scripts/backup_aggregates.py               # both agencies
    uv run python scripts/backup_aggregates.py --agency sfmta
    uv run python scripts/backup_aggregates.py --dry-run     # print the plan only

Exit codes: 0 ok, 1 a backup failed (message on stderr), 2 bad arguments.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tempfile
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.agency_config import load_agency_config, resolve_agency_db_url  # noqa: E402
from src.db_backup import (  # noqa: E402
    BUCKET,
    BackupError,
    aggregates_dump_cmd,
    aggregates_key,
    db_name_from_url,
    dump_aggregates,
    timestamp,
)

AGENCIES = ("wmata", "sfmta")


def main(argv=None, runner=None) -> int:
    """CLI entry point; returns 0 on success, 1 if any agency's backup failed."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--agency", choices=(*AGENCIES, "both"), default="both")
    parser.add_argument(
        "--dry-run", action="store_true", help="print the plan; dump/upload nothing"
    )
    args = parser.parse_args(argv)
    load_dotenv()
    ts = timestamp()
    names = AGENCIES if args.agency == "both" else (args.agency,)
    failures = []
    tmp_dir = tempfile.mkdtemp(prefix="agg_backup_")
    try:
        for name in names:
            try:
                url = resolve_agency_db_url(load_agency_config(name))
                if not url:
                    raise BackupError("DATABASE_URL is not set")
                db = db_name_from_url(url)
                key = aggregates_key(db, ts)
                if args.dry_run:
                    print(
                        f"[dry run] {name}: {' '.join(aggregates_dump_cmd(f'postgresql:///{db}', '<tmp file>'))}"
                    )
                    print(f"[dry run] {name}: would upload to s3://{BUCKET}/{key} and size-check")
                    continue
                kwargs = {"runner": runner} if runner else {}
                path, key = dump_aggregates(url, ts, tmp_dir, **kwargs)
                print(f"{name}: backed up aggregates to s3://{BUCKET}/{key} (size verified)")
            except BackupError as exc:
                failures.append(name)
                print(f"BACKUP FAILED for {name}: {exc}", file=sys.stderr)
            except Exception as exc:  # config/env problems must also be loud, not a traceback
                failures.append(name)
                print(f"BACKUP FAILED for {name}: {exc}", file=sys.stderr)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())

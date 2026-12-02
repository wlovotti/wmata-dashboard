"""Owner-run: stream a full ``pg_dump -Fc`` of each agency DB to S3 (issue #288).

Dry run by default; ``--apply`` really dumps. The dump is piped straight
into ``aws s3 cp -`` and never written to local disk (``wmata_dashboard`` is
~65 GB with ~68 GB free). After upload the object is checked with
``head-object`` and must exceed a plausibility floor. Lands under
``s3://wmata-dashboard-backups/wmata-db-backups/<db>_full_<ts>.dump`` — note
that prefix has a 90-day expiry lifecycle rule (``docs/DEPLOYMENT.md`` 12.4),
so re-run this at least quarterly. NOT run by the refresh.

    uv run python scripts/backup_full_db.py                  # dry run, both DBs
    uv run python scripts/backup_full_db.py --agency sfmta --apply
    uv run python scripts/backup_full_db.py --apply          # both (hours for WMATA)

Exit codes: 0 ok, 1 a dump failed or the verification failed.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.agency_config import load_agency_config, resolve_agency_db_url  # noqa: E402
from src.db_backup import (  # noqa: E402
    BUCKET,
    MIN_FULL_DUMP_BYTES,
    BackupError,
    db_name_from_url,
    full_dump_key,
    libpq_url,
    pg_tool,
    s3_object_size,
    stream_full_dump,
    timestamp,
)

AGENCIES = ("wmata", "sfmta")


def database_size_bytes(db_url: str, runner=subprocess.run) -> int:
    """Return ``pg_database_size`` of the DB (read-only; upper bound for the compressed dump)."""
    proc = runner(
        [
            pg_tool("psql"),
            "-X",
            "-At",
            "-c",
            "SELECT pg_database_size(current_database())",
            libpq_url(db_url),
        ],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise BackupError(f"could not read database size: {proc.stderr.strip()}")
    return int(proc.stdout.strip())


def main(argv=None) -> int:
    """CLI entry point; returns 0 on success, 1 on any failure."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--agency", choices=(*AGENCIES, "both"), default="both")
    parser.add_argument("--apply", action="store_true", help="really dump (default: dry run)")
    args = parser.parse_args(argv)
    load_dotenv()
    ts = timestamp()
    names = AGENCIES if args.agency == "both" else (args.agency,)
    print("APPLY — streaming dumps to S3\n" if args.apply else "DRY RUN — nothing will be dumped\n")
    failed = False
    for name in names:
        try:
            url = resolve_agency_db_url(load_agency_config(name))
            if not url:
                raise BackupError("DATABASE_URL is not set")
            key = full_dump_key(db_name_from_url(url), ts)
            size = database_size_bytes(url)
            print(
                f"{name}: pg_dump -Fc | aws s3 cp - s3://{BUCKET}/{key}  (DB is {size / 1e9:.1f} GB)"
            )
            if not args.apply:
                continue
            stream_full_dump(url, key, size)
            remote = s3_object_size(key)
            if remote < MIN_FULL_DUMP_BYTES:
                raise BackupError(f"{key} is only {remote} bytes — implausibly small")
            print(f"{name}: uploaded {remote / 1e9:.2f} GB, verified with head-object")
        except Exception as exc:
            failed = True
            print(f"BACKUP FAILED for {name}: {exc}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

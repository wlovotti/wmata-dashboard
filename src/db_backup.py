"""Laptop database backups to S3 (issue #288).

Two owner-facing tools share these helpers:

- ``scripts/backup_aggregates.py`` — the small "forever" tables, dumped to
  a temp file and uploaded to ``retention-exports/``; run by
  ``bin/pull-and-derive.sh`` after every successful refresh.
- ``scripts/backup_full_db.py`` — a full ``pg_dump -Fc`` streamed straight
  to ``wmata-db-backups/`` without touching local disk; owner-run only.

Everything here shells out to ``pg_dump`` / ``pg_restore`` / ``aws`` (the
same tools the ``docs/DEPLOYMENT.md`` section 12.4 runbook uses) and never
writes to the source database.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from datetime import datetime
from urllib.parse import urlparse

BUCKET = "wmata-dashboard-backups"
AGGREGATES_PREFIX = "retention-exports"
FULL_DUMP_PREFIX = "wmata-db-backups"

# Exactly the table list the section 12.4 runbook dumps: the daily aggregates
# retention promises to keep forever plus the GTFS snapshot / manifest tables.
AGGREGATE_TABLES = (
    "system_metrics_daily",
    "route_metrics_daily_overlay",
    "route_headway_metrics",
    "gtfs_snapshots",
    "vp_archive_loaded_files",
    "tu_archive_replayed_files",
)

# A dump below this is not plausible for any of our databases.
MIN_FULL_DUMP_BYTES = 1_000_000


# Homebrew keeps versioned client tools out of PATH; the laptop's server is 16
# but a bare ``pg_dump`` on PATH can be 14, which refuses to dump a 16 server.
PG_BIN_CANDIDATES = ("/opt/homebrew/opt/postgresql@16/bin", "/usr/local/opt/postgresql@16/bin")


REQUIRED_PG_MAJOR = 16


def _tool_major_version(path: str) -> int | None:
    """Return the major version reported by ``<path> --version``, or None if unreadable."""
    try:
        proc = subprocess.run([path, "--version"], capture_output=True, text=True)
    except OSError:
        return None
    match = re.search(r"(\d+)(?:\.\d+)*", proc.stdout) if proc.returncode == 0 else None
    return int(match.group(1)) if match else None


def pg_tool(name: str) -> str:
    """Return the path of a PostgreSQL 16 client tool.

    Lookup order: ``$PG_BIN_DIR`` (an error if set but lacking the tool), the
    Homebrew ``postgresql@16`` dirs, then PATH. The resolved tool's major
    version must be 16 or ``BackupError`` explains why (a v14 ``pg_dump`` on
    PATH would otherwise fail confusingly against the v16 server).
    """
    env_dir = os.environ.get("PG_BIN_DIR")
    if env_dir:
        path = os.path.join(env_dir, name)
        if not os.access(path, os.X_OK):
            raise BackupError(f"$PG_BIN_DIR is set to {env_dir!r} but has no executable {name}")
    else:
        path = next(
            (
                os.path.join(d, name)
                for d in PG_BIN_CANDIDATES
                if os.access(os.path.join(d, name), os.X_OK)
            ),
            None,
        ) or shutil.which(name)
        if not path:
            raise BackupError(f"{name} not found; install postgresql@16 or set $PG_BIN_DIR")
    major = _tool_major_version(path)
    if major != REQUIRED_PG_MAJOR:
        raise BackupError(
            f"{path} is PostgreSQL major version {major}, need {REQUIRED_PG_MAJOR}; "
            f"install postgresql@{REQUIRED_PG_MAJOR} or point $PG_BIN_DIR at its bin dir"
        )
    return path


class BackupError(RuntimeError):
    """Raised when a backup step fails; the message is shown to the operator."""


def db_name_from_url(url: str) -> str:
    """Return the database name in a SQLAlchemy/libpq URL (``postgresql://h/db`` -> ``db``)."""
    name = urlparse(url).path.lstrip("/")
    if not name or not re.fullmatch(r"[A-Za-z0-9_]+", name):
        raise BackupError(f"cannot derive a database name from the DB URL (got {name!r})")
    return name


def libpq_url(url: str) -> str:
    """Strip a SQLAlchemy driver suffix (``postgresql+psycopg2://``) so pg_dump accepts the URL."""
    return re.sub(r"^(postgres(?:ql)?)\+[A-Za-z0-9_]+://", r"\1://", url)


def redacted_url(url: str) -> str:
    """Return ``postgresql://host:port/db`` for ``url``: the real target, never user or password."""
    parts = urlparse(libpq_url(url))
    host = parts.hostname or "localhost"
    port = f":{parts.port}" if parts.port else ""
    return f"postgresql://{host}{port}{parts.path}"


def timestamp(now: datetime | None = None) -> str:
    """Return the ``YYYYMMDDTHHMMSS`` stamp the runbook uses in dump names."""
    return (now or datetime.now()).strftime("%Y%m%dT%H%M%S")


def aggregates_key(db_name: str, ts: str) -> str:
    """S3 key of an aggregates dump: ``retention-exports/<db>_aggregates_<ts>.dump``."""
    return f"{AGGREGATES_PREFIX}/{db_name}_aggregates_{ts}.dump"


def full_dump_key(db_name: str, ts: str) -> str:
    """S3 key of a full dump: ``wmata-db-backups/<db>_full_<ts>.dump``."""
    return f"{FULL_DUMP_PREFIX}/{db_name}_full_{ts}.dump"


def s3_object_size(key: str, runner=subprocess.run) -> int:
    """Return the ContentLength of ``key`` in the backup bucket via ``aws s3api head-object``."""
    proc = runner(
        [
            "aws",
            "s3api",
            "head-object",
            "--bucket",
            BUCKET,
            "--key",
            key,
            "--query",
            "ContentLength",
            "--output",
            "text",
        ],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise BackupError(f"head-object failed for s3://{BUCKET}/{key}: {proc.stderr.strip()}")
    try:
        return int(proc.stdout.strip())
    except ValueError as exc:
        raise BackupError(f"unexpected head-object output for {key}: {proc.stdout!r}") from exc


def aggregates_dump_cmd(db_url: str, out_path: str) -> list[str]:
    """Return the ``pg_dump`` argv that dumps the aggregate tables of ``db_url`` to ``out_path``."""
    cmd = [pg_tool("pg_dump"), "-Fc", "--strict-names", "-d", libpq_url(db_url)]
    for table in AGGREGATE_TABLES:
        cmd += ["-t", table]
    return cmd + ["-f", out_path]


def dump_aggregates(db_url: str, ts: str, tmp_dir: str, runner=subprocess.run) -> tuple[str, str]:
    """Dump, list-check, upload and size-verify one DB's aggregates; return ``(path, key)``.

    The local file is left in ``tmp_dir`` for the caller to remove. Raises
    ``BackupError`` on any failure, including an S3 size mismatch.
    """
    db = db_name_from_url(db_url)
    path = f"{tmp_dir}/{db}_aggregates_{ts}.dump"
    key = aggregates_key(db, ts)
    proc = runner(aggregates_dump_cmd(db_url, path), capture_output=True, text=True)
    if proc.returncode != 0:
        raise BackupError(f"pg_dump of {db} failed: {proc.stderr.strip()}")
    listing = runner([pg_tool("pg_restore"), "--list", path], capture_output=True, text=True)
    if listing.returncode != 0 or "TABLE DATA" not in listing.stdout:
        raise BackupError(f"{db} aggregates dump has no table data ({listing.stderr.strip()})")
    up = runner(["aws", "s3", "cp", path, f"s3://{BUCKET}/{key}"], capture_output=True, text=True)
    if up.returncode != 0:
        raise BackupError(f"S3 upload of {key} failed: {up.stderr.strip()}")
    local, remote = os.path.getsize(path), s3_object_size(key, runner)
    if local != remote:
        raise BackupError(f"{key}: local size {local} != S3 size {remote}")
    return path, key


def _discard_partial(partial_key: str) -> None:
    """Best-effort ``aws s3 rm`` of a ``.partial`` object; never raises."""
    try:
        subprocess.run(
            ["aws", "s3", "rm", f"s3://{BUCKET}/{partial_key}"], capture_output=True, text=True
        )
    except OSError:
        pass


def stream_full_dump(
    db_url: str,
    key: str,
    expected_size: int,
    runner=subprocess.Popen,
    min_bytes: int = MIN_FULL_DUMP_BYTES,
) -> None:
    """Stream ``pg_dump -Fc`` into ``<key>.partial`` and promote it only when it is good.

    ``pg_dump | aws s3 cp -`` uploads whatever bytes arrive, so a mid-stream
    pg_dump failure would otherwise leave a truncated object that looks like
    the newest dump. Instead the stream goes to ``<key>.partial``; only when
    both exit codes are 0 and the object is at least ``min_bytes`` is it
    moved (server-side ``aws s3 mv``, fine above 5 GB) to ``key``. On any
    failure the partial object is removed (best effort) and ``BackupError``
    is raised. A leftover ``.partial`` is never a backup.
    ``expected_size`` lets the aws CLI pick part sizes for a >50 GB stream.
    """
    partial_key = f"{key}.partial"
    dump = runner([pg_tool("pg_dump"), "-Fc", "-d", libpq_url(db_url)], stdout=subprocess.PIPE)
    try:
        up = runner(
            [
                "aws",
                "s3",
                "cp",
                "-",
                f"s3://{BUCKET}/{partial_key}",
                "--expected-size",
                str(expected_size),
            ],
            stdin=dump.stdout,
        )
    except BaseException:
        dump.kill()
        dump.wait()
        raise
    dump.stdout.close()
    up_rc = up.wait()
    dump_rc = dump.wait()
    if dump_rc != 0 or up_rc != 0:
        _discard_partial(partial_key)
        raise BackupError(f"streaming dump failed (pg_dump rc={dump_rc}, aws rc={up_rc})")
    try:
        size = s3_object_size(partial_key)
        if size < min_bytes:
            raise BackupError(f"{partial_key} is only {size} bytes — implausibly small")
        mv = subprocess.run(
            ["aws", "s3", "mv", f"s3://{BUCKET}/{partial_key}", f"s3://{BUCKET}/{key}"],
            capture_output=True,
            text=True,
        )
        if mv.returncode != 0:
            raise BackupError(f"promoting {partial_key} to {key} failed: {mv.stderr.strip()}")
    except BackupError:
        _discard_partial(partial_key)
        raise

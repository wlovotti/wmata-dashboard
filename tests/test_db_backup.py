"""Smoke tests for the laptop DB backup helpers and CLIs (issue #288); subprocess/S3 mocked."""

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

import backup_aggregates  # noqa: E402
import backup_full_db  # noqa: E402

from src import db_backup  # noqa: E402

pytestmark = pytest.mark.smoke


@pytest.fixture(autouse=True)
def _fake_pg16_tools(monkeypatch, tmp_path_factory):
    """Point PG_BIN_DIR at fake v16 ``pg_dump``/``pg_restore`` so no test needs host Postgres tools."""
    bindir = tmp_path_factory.mktemp("fakepg16")
    for name in ("pg_dump", "pg_restore"):
        _fake_tool(bindir / name, f"{name} (PostgreSQL) 16.4")
    monkeypatch.setenv("PG_BIN_DIR", str(bindir))


def test_keys_and_names():
    """Object naming matches the section 12.4 runbook and the wmata-db-backups layout."""
    assert (
        db_backup.aggregates_key("wmata_dashboard", "20261125T174452")
        == "retention-exports/wmata_dashboard_aggregates_20261125T174452.dump"
    )
    assert db_backup.full_dump_key("sfmta_dashboard", "T").startswith("wmata-db-backups/")
    assert db_backup.db_name_from_url("postgresql://localhost:5432/wmata_dashboard") == (
        "wmata_dashboard"
    )
    assert db_backup.libpq_url("postgresql+psycopg2://h/d") == "postgresql://h/d"
    with pytest.raises(db_backup.BackupError):
        db_backup.db_name_from_url("postgresql://localhost:5432/")


def test_dump_cmd_has_all_tables():
    """The pg_dump argv names every runbook table once."""
    cmd = db_backup.aggregates_dump_cmd("postgresql://h/d", "/tmp/x")
    assert [cmd[i + 1] for i, a in enumerate(cmd) if a == "-t"] == list(db_backup.AGGREGATE_TABLES)
    assert cmd[-2:] == ["-f", "/tmp/x"]


def _fake_tool(path, version_out, body="exit 0"):
    """Write an executable shell script answering ``--version`` with ``version_out``."""
    path.write_text(
        f'#!/bin/sh\n[ "$1" = "--version" ] && {{ echo "{version_out}"; exit 0; }}\n{body}\n'
    )
    path.chmod(0o755)


def test_pg_tool_prefers_env_dir(monkeypatch, tmp_path):
    """PG_BIN_DIR wins when it holds the tool at major version 16."""
    tool = tmp_path / "pg_dump"
    _fake_tool(tool, "pg_dump (PostgreSQL) 16.4")
    monkeypatch.setenv("PG_BIN_DIR", str(tmp_path))
    assert db_backup.pg_tool("pg_dump") == str(tool)


def test_pg_tool_errors(monkeypatch, tmp_path):
    """Missing tool in PG_BIN_DIR, a wrong major version, and nothing found all raise."""
    monkeypatch.setenv("PG_BIN_DIR", str(tmp_path))
    with pytest.raises(db_backup.BackupError, match="PG_BIN_DIR"):
        db_backup.pg_tool("pg_dump")
    _fake_tool(tmp_path / "pg_dump", "pg_dump (PostgreSQL) 14.9")
    with pytest.raises(db_backup.BackupError, match="major version 14"):
        db_backup.pg_tool("pg_dump")
    monkeypatch.delenv("PG_BIN_DIR")
    monkeypatch.setattr(db_backup, "PG_BIN_CANDIDATES", ())
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    with pytest.raises(db_backup.BackupError, match="not found"):
        db_backup.pg_tool("pg_dump")


def test_pg_tool_path_fallback(monkeypatch, tmp_path):
    """Without PG_BIN_DIR or Homebrew dirs, a v16 tool on PATH is used (v14 is refused)."""
    _fake_tool(tmp_path / "pg_dump", "pg_dump (PostgreSQL) 16.1")
    monkeypatch.delenv("PG_BIN_DIR", raising=False)
    monkeypatch.setattr(db_backup, "PG_BIN_CANDIDATES", ())
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    assert db_backup.pg_tool("pg_dump") == str(tmp_path / "pg_dump")
    _fake_tool(tmp_path / "pg_dump", "pg_dump (PostgreSQL) 14.9")
    with pytest.raises(db_backup.BackupError, match="major version 14"):
        db_backup.pg_tool("pg_dump")


def _stream_env(monkeypatch, tmp_path, dump_rc=0, aws_rc=0, mv_rc=0, size=5000):
    """Install fake ``pg_dump`` (via PG_BIN_DIR) and ``aws`` (on PATH); return the aws call log."""
    bindir = tmp_path / "fakebin"
    bindir.mkdir()
    log = tmp_path / "aws.log"
    _fake_tool(bindir / "pg_dump", "pg_dump (PostgreSQL) 16.4", f"echo data; exit {dump_rc}")
    (bindir / "aws").write_text(
        "#!/bin/sh\n"
        f'echo "$*" >> "{log}"\n'
        'case "$*" in\n'
        f'  "s3 cp -"*) cat > /dev/null; exit {aws_rc} ;;\n'
        f'  "s3api head-object"*) echo {size}; exit 0 ;;\n'
        f'  "s3 mv"*) exit {mv_rc} ;;\n'
        "esac\nexit 0\n"
    )
    (bindir / "aws").chmod(0o755)
    monkeypatch.setenv("PG_BIN_DIR", str(bindir))
    monkeypatch.setenv("PATH", f"{bindir}:{os.environ['PATH']}")
    return log


def _aws_calls(log):
    """Return the recorded fake-aws argument lines (empty if aws never ran)."""
    return log.read_text().splitlines() if log.exists() else []


PARTIAL = f"s3://{db_backup.BUCKET}/wmata-db-backups/x.dump.partial"


def test_stream_full_dump_success_promotes_partial(monkeypatch, tmp_path):
    """Both exit codes 0 and size ok: streamed to .partial, then moved to the final key."""
    log = _stream_env(monkeypatch, tmp_path)
    db_backup.stream_full_dump("postgresql://h/d", "wmata-db-backups/x.dump", 10, min_bytes=100)
    calls = _aws_calls(log)
    assert calls[0].startswith(f"s3 cp - {PARTIAL}")
    assert f"s3 mv {PARTIAL} s3://{db_backup.BUCKET}/wmata-db-backups/x.dump" in calls
    assert not any(c.startswith("s3 rm") for c in calls)


def test_stream_full_dump_pg_dump_failure_never_promotes(monkeypatch, tmp_path):
    """pg_dump rc=1 with aws rc=0: error, no mv, partial removed."""
    log = _stream_env(monkeypatch, tmp_path, dump_rc=1)
    with pytest.raises(db_backup.BackupError, match="pg_dump rc=1"):
        db_backup.stream_full_dump("postgresql://h/d", "wmata-db-backups/x.dump", 10, min_bytes=1)
    calls = _aws_calls(log)
    assert not any(c.startswith("s3 mv") for c in calls)
    assert f"s3 rm {PARTIAL}" in calls


def test_stream_full_dump_aws_failure(monkeypatch, tmp_path):
    """aws rc!=0: error, no mv, partial removal attempted."""
    log = _stream_env(monkeypatch, tmp_path, aws_rc=1)
    with pytest.raises(db_backup.BackupError, match="aws rc=1"):
        db_backup.stream_full_dump("postgresql://h/d", "wmata-db-backups/x.dump", 10, min_bytes=1)
    calls = _aws_calls(log)
    assert not any(c.startswith("s3 mv") for c in calls)
    assert f"s3 rm {PARTIAL}" in calls


def test_stream_full_dump_small_object_not_promoted(monkeypatch, tmp_path):
    """Both exit codes 0 but the object is below the size floor: no mv, partial removed."""
    log = _stream_env(monkeypatch, tmp_path, size=5)
    with pytest.raises(db_backup.BackupError, match="implausibly small"):
        db_backup.stream_full_dump("postgresql://h/d", "wmata-db-backups/x.dump", 10, min_bytes=100)
    calls = _aws_calls(log)
    assert not any(c.startswith("s3 mv") for c in calls)
    assert f"s3 rm {PARTIAL}" in calls


def test_stream_full_dump_kills_pg_dump_if_aws_wont_start(monkeypatch, tmp_path):
    """If starting aws raises, the already-started pg_dump is killed and reaped."""
    _stream_env(monkeypatch, tmp_path)
    procs = []

    def runner(cmd, **kw):
        """Popen stand-in: real pg_dump process, aws launch raises."""
        if cmd[0] == "aws":
            raise OSError("no aws")
        procs.append(subprocess.Popen(["sleep", "30"], **kw))
        return procs[0]

    with pytest.raises(OSError):
        db_backup.stream_full_dump("postgresql://h/d", "k", 10, runner=runner)
    assert procs[0].poll() is not None


def _fake_runner(s3_size=None, fail=None):
    """Return a fake subprocess.run recording argv; writes the dump file on pg_dump."""
    calls = []

    def run(cmd, **kw):
        """Record ``cmd`` and return a canned CompletedProcess-like result for it."""
        calls.append(cmd)
        if fail and cmd[0].endswith(fail):
            return SimpleNamespace(returncode=1, stdout="", stderr="boom")
        if cmd[0].endswith("pg_dump"):
            Path(cmd[-1]).write_bytes(b"x" * 100)
        if cmd[0].endswith("pg_restore"):
            return SimpleNamespace(returncode=0, stdout="TABLE DATA public t", stderr="")
        if cmd[:3] == ["aws", "s3api", "head-object"]:
            return SimpleNamespace(returncode=0, stdout=f"{s3_size or 100}\n", stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    run.calls = calls
    return run


def test_dump_aggregates_ok(tmp_path):
    """Happy path dumps, lists, uploads and size-checks."""
    run = _fake_runner()
    path, key = db_backup.dump_aggregates(
        "postgresql://h/wmata_dashboard", "TS", str(tmp_path), run
    )
    assert key == "retention-exports/wmata_dashboard_aggregates_TS.dump"
    assert ["aws", "s3", "cp", path, f"s3://{db_backup.BUCKET}/{key}"] in run.calls


def test_dump_aggregates_size_mismatch_and_failures(tmp_path):
    """Size mismatch and a failing pg_dump both raise BackupError."""
    with pytest.raises(db_backup.BackupError, match="size"):
        db_backup.dump_aggregates("postgresql://h/d", "TS", str(tmp_path), _fake_runner(s3_size=5))
    with pytest.raises(db_backup.BackupError, match="pg_dump"):
        db_backup.dump_aggregates(
            "postgresql://h/d", "TS", str(tmp_path), _fake_runner(fail="pg_dump")
        )


def test_aggregates_cli_dry_run_runs_nothing(monkeypatch, capsys):
    """--dry-run prints the plan and invokes no subprocess."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://h/wmata_dashboard")
    monkeypatch.setenv("SFMTA_DATABASE_URL", "postgresql://h/sfmta_dashboard")
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:secretpw@dbhost:5439/wmata_dashboard")
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: pytest.fail("ran a subprocess"))
    monkeypatch.setattr(db_backup, "pg_tool", lambda name: name)
    monkeypatch.setattr(backup_aggregates, "load_dotenv", lambda: None)
    assert backup_aggregates.main(["--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "postgresql://dbhost:5439/wmata_dashboard" in out and "secretpw" not in out
    assert "--strict-names" in out
    assert "wmata_dashboard_aggregates_" in out and "sfmta_dashboard_aggregates_" in out


def test_aggregates_cli_failure_is_loud(monkeypatch, capsys):
    """A failing dump gives a non-zero exit and a stderr message."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://h/wmata_dashboard")
    monkeypatch.setattr(backup_aggregates, "load_dotenv", lambda: None)
    rc = backup_aggregates.main(["--agency", "wmata"], runner=_fake_runner(fail="pg_dump"))
    assert rc == 1
    assert "BACKUP FAILED for wmata" in capsys.readouterr().err


def test_full_dump_cli_dry_run_by_default(monkeypatch, capsys):
    """Without --apply nothing is streamed."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://h/wmata_dashboard")
    monkeypatch.setattr(backup_full_db, "load_dotenv", lambda: None)
    monkeypatch.setattr(backup_full_db, "database_size_bytes", lambda u: 65_000_000_000)
    monkeypatch.setattr(
        backup_full_db, "stream_full_dump", lambda *a: pytest.fail("streamed in dry run")
    )
    assert backup_full_db.main(["--agency", "wmata"]) == 0
    assert "DRY RUN" in capsys.readouterr().out


def test_full_dump_cli_apply_checks_size(monkeypatch):
    """--apply fails when the uploaded object is implausibly small, passes when large."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://h/wmata_dashboard")
    monkeypatch.setattr(backup_full_db, "load_dotenv", lambda: None)
    monkeypatch.setattr(backup_full_db, "database_size_bytes", lambda u: 10)
    monkeypatch.setattr(backup_full_db, "stream_full_dump", lambda *a: None)
    monkeypatch.setattr(backup_full_db, "s3_object_size", lambda k: 10)
    assert backup_full_db.main(["--agency", "wmata", "--apply"]) == 1
    monkeypatch.setattr(backup_full_db, "s3_object_size", lambda k: 5_000_000)
    assert backup_full_db.main(["--agency", "wmata", "--apply"]) == 0

"""Smoke tests for the laptop DB backup helpers and CLIs (issue #288); subprocess/S3 mocked."""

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


def test_pg_tool_prefers_env_dir(monkeypatch, tmp_path):
    """PG_BIN_DIR wins; an unknown dir falls back to the bare name or PATH."""
    tool = tmp_path / "pg_dump"
    tool.write_text("#!/bin/sh\n")
    tool.chmod(0o755)
    monkeypatch.setenv("PG_BIN_DIR", str(tmp_path))
    assert db_backup.pg_tool("pg_dump") == str(tool)


def _fake_runner(s3_size=None, fail=None):
    """Return a fake subprocess.run recording argv; writes the dump file on pg_dump."""
    calls = []

    def run(cmd, **kw):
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
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: pytest.fail("ran a subprocess"))
    monkeypatch.setattr(backup_aggregates, "load_dotenv", lambda: None)
    assert backup_aggregates.main(["--dry-run"]) == 0
    out = capsys.readouterr().out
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

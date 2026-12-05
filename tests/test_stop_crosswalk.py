"""Tests for the stop_id crosswalk builder (pure logic) and its CLI (issue #294)."""

from datetime import date, datetime

import pytest
from sqlalchemy import text

from src.stop_crosswalk import (
    DEFAULT_MOVED_THRESHOLD_M,
    build_crosswalk,
    haversine_m,
)

EPOCH = date(2026, 12, 9)


def _old(stop_id, code, lat=38.9, lon=-77.0):
    """Build an old-snapshot stop dict."""
    return {"stop_id": stop_id, "stop_code": code, "stop_lat": lat, "stop_lon": lon}


def _new(stop_id, lat=38.9, lon=-77.0):
    """Build a new-snapshot stop dict (new stop_id equals stop_code)."""
    return {"stop_id": stop_id, "stop_code": stop_id, "stop_lat": lat, "stop_lon": lon}


def _build(old, new, **kw):
    """Run the builder with fixed epoch and snapshot ids."""
    return build_crosswalk(old, new, epoch_date=EPOCH, old_snapshot_id=1, new_snapshot_id=2, **kw)


def test_exact_match():
    """An old stop whose code equals a new id maps to it with zero movement."""
    rows, summary = _build([_old("A1", "1001")], [_new("1001")])
    assert rows[0]["old_stop_id"] == "A1"
    assert rows[0]["stop_code"] == "1001"
    assert rows[0]["new_stop_id"] == "1001"
    assert rows[0]["moved_m"] == pytest.approx(0.0)
    assert rows[0]["moved_flag"] is False
    assert rows[0]["epoch_date"] == EPOCH
    assert rows[0]["old_snapshot_id"] == 1 and rows[0]["new_snapshot_id"] == 2
    assert summary.matched == 1 and summary.match_pct == 100.0


def test_unmatched_old_code():
    """An old code absent from the new snapshot yields a NULL new id and is listed."""
    rows, summary = _build([_old("A1", "1001"), _old("A2", "9999")], [_new("1001")])
    by = {r["old_stop_id"]: r for r in rows}
    assert by["A2"]["new_stop_id"] is None
    assert by["A2"]["moved_m"] is None and by["A2"]["moved_flag"] is False
    assert summary.unmatched_old == ["A2"]
    assert summary.match_pct == 50.0


def test_new_only_id():
    """A new id with no old stop is reported as new-only."""
    _, summary = _build([_old("A1", "1001")], [_new("1001"), _new("2002")])
    assert summary.new_only == ["2002"]


def test_moved_flag_at_threshold():
    """Movement is flagged only when strictly greater than the threshold."""
    base = _old("A1", "1001", 38.9, -77.0)
    # 0.0005 deg lat is about 55.6 m (moved); 0.0004 about 44.5 m (not moved).
    far, _ = _build([base], [_new("1001", 38.9005, -77.0)])
    near, _ = _build([base], [_new("1001", 38.9004, -77.0)])
    assert far[0]["moved_flag"] is True and near[0]["moved_flag"] is False
    # Exactly at the threshold is not flagged (strictly greater).
    d = haversine_m(38.9, -77.0, 38.9005, -77.0)
    rows, _ = _build([base], [_new("1001", 38.9005, -77.0)], moved_threshold_m=d)
    assert rows[0]["moved_flag"] is False
    assert DEFAULT_MOVED_THRESHOLD_M == 50.0
    _, summary = _build([base], [_new("1001", 38.9005, -77.0)])
    assert summary.moved == 1


def test_duplicate_and_blank_codes_reported_not_picked():
    """Blank and shared old codes are never matched and are reported."""
    old = [
        _old("A1", "1001"),
        _old("A2", "1001"),
        _old("A3", ""),
        _old("A4", None),
        _old("A5", "   "),
        _old("A6", "3003"),
    ]
    rows, summary = _build(old, [_new("1001"), _new("3003")])
    by = {r["old_stop_id"]: r for r in rows}
    assert len(rows) == 6
    for k in ("A1", "A2", "A3", "A4", "A5"):
        assert by[k]["new_stop_id"] is None
    assert by["A6"]["new_stop_id"] == "3003"
    assert summary.duplicate_codes == {"1001": ["A1", "A2"]}
    assert summary.blank_codes == ["A3", "A4", "A5"]
    assert summary.matched == 1
    # Ambiguous/blank olds count against the match percentage, never silently dropped.
    assert summary.match_pct == pytest.approx(100 / 6)


def test_duplicate_old_stop_id_reported():
    """A repeated old stop_id keeps one row and is reported."""
    rows, summary = _build([_old("A1", "1001"), _old("A1", "1001")], [_new("1001")])
    assert len(rows) == 1
    assert summary.duplicate_old_ids == ["A1"]


def test_summary_lines_mention_counts():
    """The printable summary includes the matched count and percent."""
    _, summary = _build([_old("A1", "1001")], [_new("1001")])
    out = "\n".join(summary.lines())
    assert "matched" in out and "100.0" in out


# --------------------------- CLI / DB tests ---------------------------

from scripts import build_stop_crosswalk as cli  # noqa: E402
from src.models import GTFSSnapshot, Stop  # noqa: E402


def _snap(session, when):
    """Insert a GTFS snapshot loaded at ``when`` (naive UTC) and return its id."""
    s = GTFSSnapshot(snapshot_date=when)
    session.add(s)
    session.flush()
    return s.snapshot_id


def _stop(session, snap, stop_id, code, lat=38.9, lon=-77.0):
    """Insert a stop row in a snapshot."""
    session.add(
        Stop(
            stop_id=stop_id,
            stop_code=code,
            stop_name="x",
            stop_lat=lat,
            stop_lon=lon,
            snapshot_id=snap,
            is_current=False,
        )
    )


def _table_exists(session):
    """True when the crosswalk table exists in this transaction."""
    return session.execute(text("SELECT to_regclass('stop_id_crosswalk') IS NOT NULL")).scalar()


def _count(session):
    """Count crosswalk rows (0 if the table does not exist)."""
    if not _table_exists(session):
        return 0
    return session.execute(text("SELECT COUNT(*) FROM stop_id_crosswalk")).scalar()


@pytest.fixture
def two_snaps(pg_session):
    """A pre-epoch and a post-epoch snapshot with 100 matching stops each."""
    old = _snap(pg_session, datetime(2026, 11, 1, 12))
    new = _snap(pg_session, datetime(2026, 12, 9, 15))
    for i in range(100):
        _stop(pg_session, old, f"OLD{i}", str(1000 + i))
        _stop(pg_session, new, str(1000 + i), str(1000 + i))
    pg_session.flush()
    return pg_session, old, new


def test_dry_run_writes_nothing(two_snaps, capsys):
    """A dry run prints the summary and writes no rows."""
    session, old, new = two_snaps
    before = _table_exists(session)
    rc = cli.run(session, "wmata", old, new, apply=False)
    assert rc == 0
    assert "matched" in capsys.readouterr().out
    assert _table_exists(session) == before
    assert _count(session) == 0


def test_apply_writes(two_snaps):
    """--apply writes one row per old stop with the expected values."""
    session, old, new = two_snaps
    assert cli.run(session, "wmata", old, new, apply=True) == 0
    assert _count(session) == 100
    row = session.execute(
        text(
            "SELECT new_stop_id, moved_flag, epoch_date FROM stop_id_crosswalk "
            "WHERE old_stop_id='OLD3'"
        )
    ).one()
    assert row.new_stop_id == "1003" and row.moved_flag is False and row.epoch_date == EPOCH


def test_reapply_requires_replace(two_snaps):
    """A second apply for the same epoch refuses unless replace is set."""
    session, old, new = two_snaps
    assert cli.run(session, "wmata", old, new, apply=True) == 0
    assert cli.run(session, "wmata", old, new, apply=True) != 0
    assert _count(session) == 100
    # Drop one new stop so the rebuild differs, then replace.
    session.execute(text("DELETE FROM stops WHERE snapshot_id=:s AND stop_id='1003'"), {"s": new})
    assert cli.run(session, "wmata", old, new, apply=True, replace=True, min_match_pct=90) == 0
    assert _count(session) == 100
    nid = session.execute(
        text("SELECT new_stop_id FROM stop_id_crosswalk WHERE old_stop_id='OLD3'")
    ).scalar()
    assert nid is None


def test_refuses_below_min_match(pg_session):
    """A match rate below the minimum refuses and writes nothing."""
    old = _snap(pg_session, datetime(2026, 11, 1, 12))
    new = _snap(pg_session, datetime(2026, 12, 9, 15))
    for i in range(100):
        _stop(pg_session, old, f"OLD{i}", str(1000 + i))
        if i < 98:  # 98% matched
            _stop(pg_session, new, str(1000 + i), str(1000 + i))
    pg_session.flush()
    assert cli.run(pg_session, "wmata", old, new, apply=True) != 0
    assert _count(pg_session) == 0


def test_refuses_same_epoch_side(pg_session):
    """Snapshots on the same side of the epoch are refused."""
    a = _snap(pg_session, datetime(2026, 10, 1, 12))
    b = _snap(pg_session, datetime(2026, 11, 1, 12))
    assert cli.run(pg_session, "wmata", a, b, apply=True) != 0
    c = _snap(pg_session, datetime(2026, 12, 10, 12))
    d = _snap(pg_session, datetime(2026, 12, 20, 12))
    assert cli.run(pg_session, "wmata", c, d, apply=True) != 0
    assert _count(pg_session) == 0


def test_refuses_reversed_order(pg_session):
    """Passing the new snapshot as old is refused."""
    old = _snap(pg_session, datetime(2026, 11, 1, 12))
    new = _snap(pg_session, datetime(2026, 12, 9, 15))
    assert cli.run(pg_session, "wmata", new, old, apply=True) != 0


def test_default_snapshot_choice(pg_session):
    """Defaults are the newest snapshot on each side of the epoch."""
    for when in (datetime(2026, 10, 1, 12), datetime(2026, 12, 9, 15)):
        _stop(pg_session, _snap(pg_session, when), "S1", "S1")
    b = _snap(pg_session, datetime(2026, 11, 1, 12))
    d = _snap(pg_session, datetime(2026, 12, 20, 12))
    _stop(pg_session, b, "S1", "S1")
    _stop(pg_session, d, "S1", "S1")
    pg_session.flush()
    from src.agency_config import load_agency_config

    cfg = load_agency_config("wmata")
    assert cli.choose_default_snapshots(pg_session, cfg) == (b, d)


def test_new_id_shared_by_duplicate_old_codes_not_new_only():
    """A new id left unmatched by duplicate old codes is reported separately."""
    old = [_old("A1", "1001"), _old("A2", "1001")]
    _, summary = _build(old, [_new("1001"), _new("2002")])
    assert summary.new_only == ["2002"]
    assert summary.new_unmatched_by_duplicate == ["1001"]


def test_old_snapshot_already_renumbered_is_detected():
    """An old snapshot whose stop_id equals stop_code looks renumbered."""
    old = [_old("1001", "1001"), _old("1002", "1002")]
    _, summary = _build(old, [_new("1001"), _new("1002")])
    assert summary.old_looks_renumbered
    _, ok = _build([_old("A1", "1001")], [_new("1001")])
    assert not ok.old_looks_renumbered


def test_refuses_when_old_snapshot_already_renumbered(pg_session):
    """The CLI refuses an identity crosswalk built from a mis-dated old feed."""
    old = _snap(pg_session, datetime(2026, 11, 1, 12))
    new = _snap(pg_session, datetime(2026, 12, 9, 15))
    for i in range(100):
        _stop(pg_session, old, str(1000 + i), str(1000 + i))
        _stop(pg_session, new, str(1000 + i), str(1000 + i))
    pg_session.flush()
    assert cli.run(pg_session, "wmata", old, new, apply=True) != 0
    assert _count(pg_session) == 0


def test_default_snapshot_choice_skips_empty_snapshots(pg_session):
    """The default picker ignores snapshots that have no stop rows."""
    good_old = _snap(pg_session, datetime(2026, 11, 1, 12))
    _stop(pg_session, good_old, "A1", "1001")
    _snap(pg_session, datetime(2026, 11, 20, 12))  # newer but empty
    good_new = _snap(pg_session, datetime(2026, 12, 9, 15))
    _stop(pg_session, good_new, "1001", "1001")
    _snap(pg_session, datetime(2026, 12, 20, 12))  # newer but empty
    pg_session.flush()
    from src.agency_config import load_agency_config

    cfg = load_agency_config("wmata")
    assert cli.choose_default_snapshots(pg_session, cfg) == (good_old, good_new)

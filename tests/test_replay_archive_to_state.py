"""Tests for ``pipelines.replay_archive_to_state``.

The replay tool reads ``archive/raw_snapshots/<date>.*.jsonl.zst`` files
and replays each line into ``trip_update_state`` via the same UPSERT
helper the live collector uses. Two contracts under test:

1. **Idempotency** — re-running the replay for the same date produces
   the same end state. Required so partial failures can be retried
   without producing inconsistent data.
2. **Cross-date isolation** — replaying day D never modifies rows for
   any other service_date. Required so backfilling 5/18 cannot
   silently corrupt the 5/19 rows the running collector wrote.

Uses ``pg_session`` (real Postgres) because the replay path exercises
``upsert_trip_update_state`` which uses ``pg_insert`` with conditional
``ON CONFLICT`` clauses (CASE expressions not supported by SQLite's
upsert).
"""

import json
from datetime import date, datetime
from pathlib import Path

import pytest
import zstandard as zstd

from src.models import Run, TripUpdateState


def _write_jsonl_zst(path: Path, rows: list[dict]) -> Path:
    """Helper: write a list of dicts as a single-frame zstd-compressed JSONL file.

    Matches the on-disk format of the live ``JsonlArchiveWriter`` — one
    JSON object per line, datetime fields serialised via ``str()`` (so
    "2026-05-18 18:00:00", not ISO ``T``).
    """
    line_bytes = b""
    for r in rows:
        line_bytes += (json.dumps(r, default=str) + "\n").encode("utf-8")
    cctx = zstd.ZstdCompressor(level=3)
    path.write_bytes(cctx.compress(line_bytes))
    return path


def _row(
    snapshot_ts: str,
    trip_id: str,
    stop_sequence: int,
    predicted_arrival_ts: str | None = None,
    vehicle_id: str = "V1",
    schedule_relationship: str = "SCHEDULED",
    trip_start_date: str | None = "20260518",
) -> dict:
    """Build a JSONL-archive-shaped row dict for tests."""
    return {
        "snapshot_ts": snapshot_ts,
        "trip_id": trip_id,
        "route_id": "TEST_ROUTE",
        "vehicle_id": vehicle_id,
        "stop_id": "S1",
        "stop_sequence": stop_sequence,
        "predicted_arrival_ts": predicted_arrival_ts,
        "predicted_departure_ts": None,
        "schedule_relationship": schedule_relationship,
        "trip_start_date": trip_start_date,
    }


@pytest.mark.integration
def test_replay_writes_final_state(tmp_path, pg_session):
    """Two snapshots for the same (trip, stop) collapse to one state row.

    Final values follow the most recent snapshot. ``last_predicted_*``
    overwrites only when the new predicted_arrival_ts is non-null
    (matching the collector's UPSERT semantics in upsert_trip_update_state).
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",
        [
            _row("2026-05-18 22:00:00", "T_REPLAY", 1, "2026-05-18 22:05:00"),
            _row("2026-05-18 22:01:00", "T_REPLAY", 1, "2026-05-18 22:06:00"),
        ],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_REPLAY")
    )
    pg_session.commit()

    count = replay_archive_for_date(
        pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir
    )
    pg_session.commit()
    assert count == 2  # two snapshot lines processed

    state = pg_session.query(TripUpdateState).filter(TripUpdateState.trip_id == "T_REPLAY").all()
    assert len(state) == 1
    assert state[0].service_date == date(2026, 5, 18)
    assert state[0].last_predicted_arrival_ts == datetime(2026, 5, 18, 22, 6)
    assert state[0].final_snapshot_ts == datetime(2026, 5, 18, 22, 1)


@pytest.mark.integration
def test_replay_is_idempotent(tmp_path, pg_session):
    """Replaying the same date twice produces the same end state.

    Required for restart-after-crash semantics: a partial replay that
    crashed halfway through must be safely re-runnable.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",
        [_row("2026-05-18 22:00:00", "T_IDEM", 1, "2026-05-18 22:05:00")],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_IDEM")
    )
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()
    state1 = pg_session.query(TripUpdateState).filter_by(trip_id="T_IDEM").one()
    snap1 = state1.final_snapshot_ts
    pred1 = state1.last_predicted_arrival_ts

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()
    state2 = pg_session.query(TripUpdateState).filter_by(trip_id="T_IDEM").one()

    assert state2.final_snapshot_ts == snap1
    assert state2.last_predicted_arrival_ts == pred1


@pytest.mark.integration
def test_replay_does_not_touch_other_dates(tmp_path, pg_session):
    """Replaying 2026-05-18 must not modify rows for 2026-05-19.

    The cross-date isolation guarantee that makes per-day backfill safe
    to run while the collector keeps writing today's data.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",
        [_row("2026-05-18 22:00:00", "T_SAME", 1, "2026-05-18 22:05:00", vehicle_id="V_18")],
    )

    # Pre-seed a 5/19 row for the same (trip_id, stop_sequence). The
    # replay must leave it untouched.
    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_SAME")
    )
    pg_session.add(
        TripUpdateState(
            trip_id="T_SAME",
            stop_sequence=1,
            service_date=date(2026, 5, 19),
            stop_id="S1",
            vehicle_id="V_19",
            final_snapshot_ts=datetime(2026, 5, 19, 18, 0),
        )
    )
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()

    on_19 = (
        pg_session.query(TripUpdateState)
        .filter_by(trip_id="T_SAME", service_date=date(2026, 5, 19))
        .one()
    )
    assert on_19.vehicle_id == "V_19"  # untouched

    on_18 = (
        pg_session.query(TripUpdateState)
        .filter_by(trip_id="T_SAME", service_date=date(2026, 5, 18))
        .one()
    )
    assert on_18.vehicle_id == "V_18"  # newly created


@pytest.mark.integration
def test_replay_preserves_last_prediction_when_feed_nullifies(tmp_path, pg_session):
    """A trailing null-prediction snapshot must not erase the last estimate.

    WMATA nullifies predictions right at arrival. The fold must keep the
    last non-null predicted_arrival_ts (and its snapshot_ts) while still
    advancing final_snapshot_ts / final_schedule_relationship to the very
    last snapshot — the same conditional semantics the live collector's
    ON CONFLICT CASE expressions implement per-poll.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",
        [
            _row("2026-05-18 22:00:00", "T_NULLPRED", 1, "2026-05-18 22:05:00"),
            _row("2026-05-18 22:04:30", "T_NULLPRED", 1, None),  # arrival nullification
        ],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_NULLPRED")
    )
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()

    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_NULLPRED").one()
    assert state.final_snapshot_ts == datetime(2026, 5, 18, 22, 4, 30)
    assert state.last_predicted_arrival_ts == datetime(2026, 5, 18, 22, 5)
    assert state.last_pred_snapshot_ts == datetime(2026, 5, 18, 22, 0)


@pytest.mark.integration
def test_replay_keeps_last_non_null_vehicle_id(tmp_path, pg_session):
    """vehicle_id follows last-non-null-wins across the snapshot sequence."""
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",
        [
            _row("2026-05-18 22:00:00", "T_VEH", 1, "2026-05-18 22:05:00", vehicle_id="V_A"),
            _row("2026-05-18 22:01:00", "T_VEH", 1, "2026-05-18 22:06:00", vehicle_id=None),
        ],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_VEH"))
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()

    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_VEH").one()
    assert state.vehicle_id == "V_A"  # null did not clobber
    assert state.final_snapshot_ts == datetime(2026, 5, 18, 22, 1)


@pytest.mark.integration
def test_replay_orders_by_snapshot_ts_across_files(tmp_path, pg_session):
    """Overlapping per-process files fold by snapshot_ts, not filename order.

    A collector restart produces two per-process files whose name sort
    order does not match chronology. The fold must let the latest
    snapshot_ts win regardless of which file it came from.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    # Later-named file carries the EARLIER snapshot.
    _write_jsonl_zst(
        archive_dir / "2026-05-18.111.9.jsonl.zst",
        [_row("2026-05-18 22:00:00", "T_ORDER", 1, "2026-05-18 22:05:00")],
    )
    _write_jsonl_zst(
        archive_dir / "2026-05-18.222.1.jsonl.zst",
        [_row("2026-05-18 23:30:00", "T_ORDER", 1, "2026-05-18 23:35:00")],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_ORDER")
    )
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()

    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_ORDER").one()
    assert state.final_snapshot_ts == datetime(2026, 5, 18, 23, 30)
    assert state.last_predicted_arrival_ts == datetime(2026, 5, 18, 23, 35)


@pytest.mark.integration
def test_replay_conflict_with_existing_row_preserves_prediction(tmp_path, pg_session):
    """Folding respects ON CONFLICT semantics against pre-existing DB rows.

    If the DB already holds a row with a non-null prediction and the
    replayed sequence for that key contains only null predictions, the
    existing prediction must survive (CASE keeps table value when
    excluded.last_predicted_arrival_ts is null).
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",
        [_row("2026-05-18 23:00:00", "T_EXIST", 1, None)],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_EXIST")
    )
    pg_session.add(
        TripUpdateState(
            trip_id="T_EXIST",
            stop_sequence=1,
            service_date=date(2026, 5, 18),
            stop_id="S1",
            vehicle_id="V1",
            final_snapshot_ts=datetime(2026, 5, 18, 22, 0),
            last_pred_snapshot_ts=datetime(2026, 5, 18, 22, 0),
            last_predicted_arrival_ts=datetime(2026, 5, 18, 22, 5),
        )
    )
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()

    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_EXIST").one()
    assert state.final_snapshot_ts == datetime(2026, 5, 18, 23, 0)  # advanced
    assert state.last_predicted_arrival_ts == datetime(2026, 5, 18, 22, 5)  # preserved


@pytest.mark.smoke
def test_replay_raises_on_zero_files(tmp_path, db_session):
    """Zero matching archive files must raise, not silently return 0.

    See ``NoArchiveFilesFoundError`` (NOTES-93). No DB write happens on
    this path, so the in-memory SQLite ``db_session`` fixture is enough
    — this never touches Postgres.
    """
    from pipelines.replay_archive_to_state import NoArchiveFilesFoundError, replay_archive_for_date

    empty_dir = tmp_path / "raw_snapshots"
    empty_dir.mkdir()

    with pytest.raises(NoArchiveFilesFoundError):
        replay_archive_for_date(db_session, target_date=date(2026, 5, 18), archive_root=empty_dir)


@pytest.mark.smoke
def test_replay_allow_empty_returns_zero_without_raising(tmp_path, db_session):
    """``allow_empty=True`` is the documented opt-out for a genuinely-empty date."""
    from pipelines.replay_archive_to_state import replay_archive_for_date

    empty_dir = tmp_path / "raw_snapshots"
    empty_dir.mkdir()

    count = replay_archive_for_date(
        db_session, target_date=date(2026, 5, 18), archive_root=empty_dir, allow_empty=True
    )
    assert count == 0


@pytest.mark.integration
def test_replay_uses_agency_timezone_for_service_date(tmp_path, pg_session):
    """``--agency`` threads the agency's IANA tz into service-date inference.

    A 2026-05-19 05:30 UTC snapshot with no ``trip_start_date`` falls back
    to the snapshot's local calendar day: 2026-05-19 Eastern (WMATA's
    default) but 2026-05-18 Pacific (SFMTA, ``config/agencies/sfmta.yaml``).
    ``agency="sfmta"`` must resolve the row against 2026-05-18. NOTES-96.

    The row's archive file is named ``2026-05-19...`` (the row's UTC
    calendar date) because ``JsonlArchiveWriter`` names files by UTC
    date, never by the agency-local service date — see
    ``test_replay_finds_late_evening_utc_next_day_file_sfmta`` for that
    mechanism in isolation. A separate ``2026-05-18...`` (primary-date)
    file is also present with an unrelated filler row: the primary
    date's own file(s) must exist for the replay to proceed at all (see
    ``test_replay_raises_when_only_next_day_file_present``) — the
    UTC-next-day file is a content supplement, never a substitute.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "sfmta_raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",  # primary date: must exist
        [_row("2026-05-18 12:00:00", "T_FILLER_SFMTA_TZ", 1, trip_start_date="20260517")],
    )
    _write_jsonl_zst(
        archive_dir / "2026-05-19.0.jsonl.zst",
        [_row("2026-05-19 05:30:00", "T_SFMTA_TZ", 1, trip_start_date=None)],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_SFMTA_TZ")
    )
    pg_session.commit()

    count = replay_archive_for_date(
        pg_session,
        target_date=date(2026, 5, 18),
        archive_root=archive_dir,
        agency="sfmta",
    )
    pg_session.commit()
    assert count == 1

    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_SFMTA_TZ").one()
    assert state.service_date == date(2026, 5, 18)


@pytest.mark.integration
def test_replay_finds_late_evening_utc_next_day_file_wmata(tmp_path, pg_session):
    """WMATA's late-evening ET rows land in a UTC-next-day-named archive file.

    2026-05-19 02:30 UTC is 2026-05-18 22:30 ET (EDT, UTC-4) -- still
    service date 2026-05-18, but ``JsonlArchiveWriter`` names the file by
    the snapshot's UTC date (2026-05-19). Replaying ``--date 2026-05-18``
    globbed ONLY ``2026-05-18.*`` before this fix, so every WMATA service
    day's tail (post ~20:00 ET) was silently unreachable -- confirmed on
    the laptop DB (zero trip_update_state rows past UTC midnight on every
    recent day). The glob must also check the following UTC date; the
    existing service_date filter harmlessly discards any non-matching
    rows that same file might also contain.

    A primary-date (``2026-05-18...``) file is also present with an
    unrelated filler row -- the UTC-next-day file supplements the
    primary date's own file(s), it never substitutes for a missing one
    (see ``test_replay_raises_when_only_next_day_file_present``).
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",  # primary date: must exist
        [_row("2026-05-18 12:00:00", "T_FILLER_LATE_ET", 1, trip_start_date="20260517")],
    )
    _write_jsonl_zst(
        archive_dir / "2026-05-19.0.jsonl.zst",  # UTC-next-day filename
        [_row("2026-05-19 02:30:00", "T_LATE_ET", 1, trip_start_date=None)],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_LATE_ET")
    )
    pg_session.commit()

    count = replay_archive_for_date(
        pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir
    )
    pg_session.commit()
    assert count == 1

    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_LATE_ET").one()
    assert state.service_date == date(2026, 5, 18)


@pytest.mark.integration
def test_replay_finds_late_evening_utc_next_day_file_sfmta(tmp_path, pg_session):
    """SFMTA's late-afternoon/evening PT rows land in a UTC-next-day-named file.

    2026-05-19 01:30 UTC is 2026-05-18 18:30 PT (PDT, UTC-7) -- still
    service date 2026-05-18 Pacific, but the archive file is named by the
    snapshot's UTC date (2026-05-19). Same mechanism as the WMATA case,
    exercised on the wider Pacific offset (SFMTA loses ~17:00-24:00 PT
    without this fix).

    A primary-date (``2026-05-18...``) file is also present with an
    unrelated filler row -- see
    ``test_replay_raises_when_only_next_day_file_present``.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "sfmta_raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",  # primary date: must exist
        [_row("2026-05-18 12:00:00", "T_FILLER_LATE_PT", 1, trip_start_date="20260517")],
    )
    _write_jsonl_zst(
        archive_dir / "2026-05-19.0.jsonl.zst",  # UTC-next-day filename
        [_row("2026-05-19 01:30:00", "T_LATE_PT", 1, trip_start_date=None)],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_LATE_PT")
    )
    pg_session.commit()

    count = replay_archive_for_date(
        pg_session,
        target_date=date(2026, 5, 18),
        archive_root=archive_dir,
        agency="sfmta",
    )
    pg_session.commit()
    assert count == 1

    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_LATE_PT").one()
    assert state.service_date == date(2026, 5, 18)


@pytest.mark.smoke
def test_replay_raises_when_only_next_day_file_present(tmp_path, db_session):
    """The UTC-next-day file is a content supplement, never a substitute.

    Regression guard for the NOTES-93 empty-archive guard: adding the
    D+1 glob (so late-evening/night rows aren't silently dropped) must
    NOT let a next-day-only archive satisfy the "did we find the
    target date's data at all" check. Before this fix, a directory
    holding only a ``2026-05-19...`` file would let
    ``replay_archive_for_date(target_date=2026-05-18, ...)`` "succeed"
    on whatever late-evening sliver happened to land in that file,
    instead of raising -- exactly the silent-partial-success failure
    mode NOTES-93 exists to prevent (a caller like
    ``bin/pull-and-derive.sh`` would derive against that sliver while
    looking clean). No DB write happens on this path (the guard fires
    before any DB access), so the in-memory SQLite ``db_session``
    fixture is enough.
    """
    from pipelines.replay_archive_to_state import NoArchiveFilesFoundError, replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-19.0.jsonl.zst",  # only the UTC-next-day file
        [_row("2026-05-19 02:30:00", "T_ONLY_NEXT_DAY", 1, trip_start_date=None)],
    )

    with pytest.raises(NoArchiveFilesFoundError):
        replay_archive_for_date(db_session, target_date=date(2026, 5, 18), archive_root=archive_dir)


@pytest.mark.integration
def test_replay_supplement_early_exit_survives_one_transient_past_target_poll(tmp_path, pg_session):
    """A single transient past-target poll in the supplement file must not
    end the scan and drop a later in-scope poll.

    The supplement (UTC-next-day) file's early exit is a performance
    optimization: rows are chronological within a file, so once we're
    durably past target_date there's no need to keep decompressing. But
    a GTFS-RT feed can have a flapping entity -- one poll with no
    service-day-D trips (e.g. every currently-tracked trip happens to
    have already rolled to the next service day) followed by a poll
    that DOES still have a service-day-D trip (a legitimately
    late-running one). Exiting on the first such poll would silently
    drop that later, still-in-scope data. Requires 3 consecutive
    past-target polls before exiting; one transient poll must not
    trigger it.

    ``trip_start_date`` is used to control each row's resolved
    service_date directly (rather than relying on wall-clock inference)
    so the test isolates the hysteresis behavior from timezone
    arithmetic.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",  # primary date: must exist
        [_row("2026-05-18 12:00:00", "T_FILLER_HYSTERESIS", 1, trip_start_date="20260517")],
    )
    _write_jsonl_zst(
        archive_dir / "2026-05-19.0.jsonl.zst",  # UTC-next-day supplement
        [
            # Poll 1: transient -- every row here has already rolled to
            # the next service day. Alone, this must not end the scan.
            _row(
                "2026-05-19 10:00:00",
                "T_TRANSIENT",
                1,
                trip_start_date="20260519",
            ),
            # Poll 2 (later snapshot_ts, same file): a legitimately
            # late-running service-day-D trip. Must still be replayed.
            _row(
                "2026-05-19 10:05:00",
                "T_LATE_INSCOPE",
                1,
                trip_start_date="20260518",
            ),
        ],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(
            TripUpdateState.trip_id.in_(["T_TRANSIENT", "T_LATE_INSCOPE"])
        )
    )
    pg_session.commit()

    count = replay_archive_for_date(
        pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir
    )
    pg_session.commit()
    assert count == 1  # only the in-scope row

    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_LATE_INSCOPE").one()
    assert state.service_date == date(2026, 5, 18)
    assert pg_session.query(TripUpdateState).filter_by(trip_id="T_TRANSIENT").one_or_none() is None


@pytest.mark.integration
def test_replay_default_agency_stays_eastern(tmp_path, pg_session):
    """Omitting ``--agency`` keeps today's WMATA/Eastern behavior (regression guard)."""
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-19.0.jsonl.zst",
        [_row("2026-05-19 05:30:00", "T_WMATA_TZ", 1, trip_start_date=None)],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_WMATA_TZ")
    )
    pg_session.commit()

    count = replay_archive_for_date(
        pg_session, target_date=date(2026, 5, 19), archive_root=archive_dir
    )
    pg_session.commit()
    assert count == 1

    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_WMATA_TZ").one()
    assert state.service_date == date(2026, 5, 19)


@pytest.mark.integration
def test_replay_dedupes_duplicate_stop_sequence_within_one_poll(tmp_path, pg_session):
    """Two archive rows sharing (trip_id, stop_sequence) at one snapshot_ts must
    not crash the fold/upsert, and must resolve via the same shared
    ``dedupe_trip_update_rows`` semantics the live collector uses (last row
    in feed order wins outright) -- not the fold's own per-field
    non-null-preserving tie-break. Mirrors
    ``test_save_trip_updates_dedupes_duplicate_key_within_one_poll`` in
    tests/test_collector_dual_write.py. NOTES-96 (SFMTA/511.org repeats
    stop_sequence within a trip in ~0.24% of rows).
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    row_a = _row("2026-05-18 22:00:00", "T_DUPSEQ", 44, "2026-05-18 22:05:00", vehicle_id="V_A")
    row_b = _row("2026-05-18 22:00:00", "T_DUPSEQ", 44, "2026-05-18 22:06:00", vehicle_id=None)
    row_b["stop_id"] = "S_SECOND"
    _write_jsonl_zst(archive_dir / "2026-05-18.0.jsonl.zst", [row_a, row_b])

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_DUPSEQ")
    )
    pg_session.commit()

    replay_archive_for_date(  # must not raise CardinalityViolation
        pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir
    )
    pg_session.commit()

    states = pg_session.query(TripUpdateState).filter_by(trip_id="T_DUPSEQ", stop_sequence=44).all()
    assert len(states) == 1
    # Same-poll collision: last row in feed order wins outright, including
    # a null vehicle_id overwriting the earlier row's non-null value.
    assert states[0].stop_id == "S_SECOND"
    assert states[0].vehicle_id is None


@pytest.mark.integration
def test_replay_finds_legacy_single_daily_filename(tmp_path, pg_session):
    """Older archive files use ``YYYY-MM-DD.jsonl.zst`` (no pid suffix).

    The early collector runs (pre-PR #132) used a single daily file
    rather than per-process. The replay tool must handle both layouts so
    backfill works across the transition.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.jsonl.zst",  # legacy single-file pattern
        [_row("2026-05-18 22:00:00", "T_LEGACY", 1, "2026-05-18 22:05:00")],
    )

    # Scoped reset (not whole-table): avoids deadlocking the live collector. Matches PR #144.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_LEGACY")
    )
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()

    assert pg_session.query(TripUpdateState).filter_by(trip_id="T_LEGACY").one()


@pytest.mark.smoke
def test_resolve_agency_db_url_raises_when_agency_env_var_unset(monkeypatch):
    """A non-WMATA agency with its DB env var unset must fail loudly, not
    silently fall back to DATABASE_URL -- replaying an SFMTA archive into
    the WMATA production database would be a silent-corruption footgun.
    """
    from pipelines.replay_archive_to_state import (
        MissingAgencyDatabaseUrlError,
        _resolve_agency_db_url,
    )
    from src.agency_config import load_agency_config

    monkeypatch.delenv("SFMTA_DATABASE_URL", raising=False)
    cfg = load_agency_config("sfmta")

    with pytest.raises(MissingAgencyDatabaseUrlError, match="SFMTA_DATABASE_URL"):
        _resolve_agency_db_url(cfg)


@pytest.mark.smoke
def test_resolve_agency_db_url_raises_when_agency_env_var_empty_string(monkeypatch):
    """An empty-string env var (``SFMTA_DATABASE_URL=``, e.g. from a
    ``.env`` that ships the var with no value) must fail the same way an
    unset one does -- ``get_engine("")`` treats falsy as absent and falls
    back to ``DATABASE_URL``, the exact corruption path this guard
    exists to close. Matches the ``if not value`` precedent at
    ``scripts/sfmta_collector.py`` (``if not api_key``).
    """
    from pipelines.replay_archive_to_state import (
        MissingAgencyDatabaseUrlError,
        _resolve_agency_db_url,
    )
    from src.agency_config import load_agency_config

    monkeypatch.setenv("SFMTA_DATABASE_URL", "")
    cfg = load_agency_config("sfmta")

    with pytest.raises(MissingAgencyDatabaseUrlError, match="SFMTA_DATABASE_URL"):
        _resolve_agency_db_url(cfg)


@pytest.mark.smoke
def test_resolve_agency_db_url_returns_value_when_set(monkeypatch):
    """When the agency's env var IS set, its value is returned untouched."""
    from pipelines.replay_archive_to_state import _resolve_agency_db_url
    from src.agency_config import load_agency_config

    monkeypatch.setenv("SFMTA_DATABASE_URL", "postgresql:///sfmta_test")
    cfg = load_agency_config("sfmta")

    assert _resolve_agency_db_url(cfg) == "postgresql:///sfmta_test"


@pytest.mark.smoke
def test_resolve_agency_db_url_wmata_unset_falls_back_silently(monkeypatch):
    """WMATA's own env var IS DATABASE_URL, so an unset value is not a
    misrouting risk -- it hits ``get_session``'s ordinary
    DATABASE_URL-missing failure the same way it always has, not this
    guard.
    """
    from pipelines.replay_archive_to_state import _resolve_agency_db_url
    from src.agency_config import load_agency_config

    monkeypatch.delenv("DATABASE_URL", raising=False)
    cfg = load_agency_config("wmata")

    assert _resolve_agency_db_url(cfg) is None


@pytest.mark.smoke
def test_assert_west_of_utc_accepts_wmata_and_sfmta_zones():
    """Both configured agencies' timezones are west of UTC -- no raise."""
    from pipelines.replay_archive_to_state import _assert_west_of_utc

    _assert_west_of_utc("America/New_York")
    _assert_west_of_utc("America/Los_Angeles")


@pytest.mark.smoke
def test_assert_west_of_utc_rejects_east_of_utc_zone():
    """An east-of-UTC agency breaks the D+1-not-D-1 glob assumption in
    ``replay_archive_for_date`` -- must fail loudly, not silently
    truncate that agency's replays the way west-of-UTC assumed.
    """
    from pipelines.replay_archive_to_state import _assert_west_of_utc

    with pytest.raises(NotImplementedError, match="Asia/Tokyo"):
        _assert_west_of_utc("Asia/Tokyo")


@pytest.mark.smoke
def test_assert_west_of_utc_rejects_dst_boundary_zone():
    """A zone that's UTC+0 in winter but UTC+1 in summer (British/EU
    "Western European Time" zones) is east of UTC for ~7 months a year
    and must be rejected -- exactly the boundary case a January-only
    sample misses: at UTC+1, early-morning local rows land in the
    UTC-PREVIOUS-day file, the direction replay_archive_for_date's D+1
    glob doesn't check, so it would silently truncate.
    """
    from pipelines.replay_archive_to_state import _assert_west_of_utc

    with pytest.raises(NotImplementedError, match="Europe/London"):
        _assert_west_of_utc("Europe/London")


@pytest.mark.smoke
def test_assert_west_of_utc_accepts_year_round_utc_zone():
    """Atlantic/Reykjavik stays UTC+0 year-round (no DST) -- must still pass."""
    from pipelines.replay_archive_to_state import _assert_west_of_utc

    _assert_west_of_utc("Atlantic/Reykjavik")


# --- Replay manifest (PR #245): per-(file, target date) --------------------


def test_file_epoch_parses_per_process_name_and_rejects_legacy():
    """``_file_epoch`` reads the rotation epoch from ``{date}.{pid}.{epoch}.jsonl.zst``.

    The legacy single-file form (and the tests' ``{date}.0.jsonl.zst``
    shorthand, which has no epoch segment) yields ``None``.
    """
    from pipelines.replay_archive_to_state import _file_epoch

    assert _file_epoch(Path("2026-08-24.25710.1787529633.jsonl.zst")) == 1787529633
    assert _file_epoch(Path("2026-08-24.jsonl.zst")) is None
    assert _file_epoch(Path("2026-08-24.0.jsonl.zst")) is None


@pytest.mark.integration
def test_replay_manifests_each_file_and_skips_it_next_run(tmp_path, pg_session):
    """A second run folds only files not yet in ``tu_archive_replayed_files``.

    Run 1 folds file A and records it. Between runs a newer file B lands
    (the normal freshness-pull shape). Run 2 must fold B only — its
    return value counts B's rows alone — and state must reflect B's
    later snapshot. Manifest rows are keyed by (filename, target date)
    and carry the per-file row count.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date
    from src.models import TuArchiveReplayedFile

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    file_a = archive_dir / "2026-05-18.1.1779104800.jsonl.zst"  # opened 11:46:40 UTC
    _write_jsonl_zst(file_a, [_row("2026-05-18 12:00:00", "T_MANIFEST", 1, "2026-05-18 12:05:00")])

    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_MANIFEST")
    )
    pg_session.commit()

    assert (
        replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
        == 1
    )
    pg_session.commit()
    rows = (
        pg_session.query(TuArchiveReplayedFile)
        .filter_by(target_service_date=date(2026, 5, 18))
        .all()
    )
    assert {(r.filename, r.row_count) for r in rows} == {(file_a.name, 1)}

    # Nothing new: no files folded, state untouched.
    assert (
        replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
        == 0
    )

    # A newer file arrives; only it is folded, and its later snapshot wins.
    file_b = archive_dir / "2026-05-18.1.1779107200.jsonl.zst"  # opened 12:26:40 UTC (newer)
    _write_jsonl_zst(
        file_b,
        [
            _row("2026-05-18 12:30:00", "T_MANIFEST", 1, "2026-05-18 12:06:00"),
            _row("2026-05-18 12:30:30", "T_MANIFEST", 1, "2026-05-18 12:07:00"),
        ],
    )
    assert (
        replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
        == 2
    )
    pg_session.commit()
    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_MANIFEST").one()
    assert state.final_snapshot_ts == datetime(2026, 5, 18, 12, 30, 30)
    assert state.last_predicted_arrival_ts == datetime(2026, 5, 18, 12, 7, 0)
    rows = (
        pg_session.query(TuArchiveReplayedFile)
        .filter_by(target_service_date=date(2026, 5, 18))
        .all()
    )
    assert {(r.filename, r.row_count) for r in rows} == {(file_a.name, 1), (file_b.name, 2)}


@pytest.mark.integration
def test_replay_manifest_key_includes_target_date_for_supplement_file(tmp_path, pg_session):
    """The UTC-next-day supplement file is folded once per target date.

    ``2026-05-19.0.jsonl.zst`` holds a late-ET row for service date
    2026-05-18 AND is 2026-05-19's own primary file. Replaying 5/18 must
    not stop 5/19 from reading the same file, so the manifest key is
    (filename, target_service_date) — one row per target, not per file.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date
    from src.models import TuArchiveReplayedFile

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-05-18.0.jsonl.zst",
        [_row("2026-05-18 12:00:00", "T_SUPP_18", 1, trip_start_date="20260518")],
    )
    shared = archive_dir / "2026-05-19.0.jsonl.zst"
    _write_jsonl_zst(
        shared,
        [
            _row("2026-05-19 02:30:00", "T_SUPP_18_LATE", 1, trip_start_date=None),  # 5/18 ET
            _row("2026-05-19 12:00:00", "T_SUPP_19", 1, trip_start_date="20260519"),
        ],
    )
    pg_session.execute(
        TripUpdateState.__table__.delete().where(
            TripUpdateState.trip_id.in_(["T_SUPP_18", "T_SUPP_18_LATE", "T_SUPP_19"])
        )
    )
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()
    replay_archive_for_date(pg_session, target_date=date(2026, 5, 19), archive_root=archive_dir)
    pg_session.commit()

    assert pg_session.query(TripUpdateState).filter_by(trip_id="T_SUPP_18_LATE").one()
    assert pg_session.query(TripUpdateState).filter_by(trip_id="T_SUPP_19").one()
    keys = {
        (r.filename, r.target_service_date)
        for r in pg_session.query(TuArchiveReplayedFile).filter(
            TuArchiveReplayedFile.filename == shared.name
        )
    }
    assert keys == {(shared.name, date(2026, 5, 18)), (shared.name, date(2026, 5, 19))}


@pytest.mark.integration
def test_replay_manifest_rows_roll_back_with_the_state_upsert(tmp_path, pg_session):
    """Manifest rows share the caller's transaction with the state rows.

    If the caller rolls back (crash mid-date), neither the state nor the
    manifest survives, so the file folds again next run instead of being
    marked done with no state behind it.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date
    from src.models import TuArchiveReplayedFile

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    f = archive_dir / "2026-05-18.1.1779104800.jsonl.zst"
    _write_jsonl_zst(f, [_row("2026-05-18 12:00:00", "T_MANIFEST_RB", 1)])
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_MANIFEST_RB")
    )
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    # Both rows are visible inside the transaction before the rollback...
    assert pg_session.query(TripUpdateState).filter_by(trip_id="T_MANIFEST_RB").count() == 1
    assert pg_session.query(TuArchiveReplayedFile).filter_by(filename=f.name).count() == 1
    pg_session.rollback()

    # ...and both are gone after it.
    assert pg_session.query(TripUpdateState).filter_by(trip_id="T_MANIFEST_RB").count() == 0
    assert pg_session.query(TuArchiveReplayedFile).filter_by(filename=f.name).count() == 0

    # So the next run folds the file again instead of treating it as done.
    assert (
        replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
        == 1
    )
    pg_session.commit()
    assert pg_session.query(TripUpdateState).filter_by(trip_id="T_MANIFEST_RB").count() == 1


@pytest.mark.integration
def test_replay_refolds_whole_date_when_older_file_arrives_late(tmp_path, pg_session):
    """A stale-arriving file triggers a full re-fold of that date (PR #245 policy a).

    Run 1 folds the newer file B (epoch 1900). Then A (epoch 1000, an
    older collector-restart sibling the S3 sync missed) appears. Folding
    A alone would overwrite B's later ``final_snapshot_ts`` with A's
    older one, because the DB upsert is always-overwrite. Instead the
    planner returns every candidate with ``refold_all=True``: the
    manifest rows for the date are discarded, both files fold in one
    snapshot_ts-ordered pass, B's state still wins, and the manifest
    ends up holding both files.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date
    from src.models import TuArchiveReplayedFile

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    file_b = archive_dir / "2026-05-18.2.1779107200.jsonl.zst"  # opened 2026-05-18 12:26:40 UTC
    _write_jsonl_zst(file_b, [_row("2026-05-18 12:30:00", "T_OOO", 1, "2026-05-18 12:35:00")])
    pg_session.execute(TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_OOO"))
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()

    file_a = archive_dir / "2026-05-18.1.1779104800.jsonl.zst"  # opened 2026-05-18 11:46:40 UTC
    _write_jsonl_zst(file_a, [_row("2026-05-18 12:00:00", "T_OOO", 1, "2026-05-18 12:05:00")])
    count = replay_archive_for_date(
        pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir
    )
    pg_session.commit()

    assert count == 2  # both files re-folded, not just the stale one
    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_OOO").one()
    assert state.final_snapshot_ts == datetime(2026, 5, 18, 12, 30, 0)
    assert state.last_predicted_arrival_ts == datetime(2026, 5, 18, 12, 35, 0)
    rows = (
        pg_session.query(TuArchiveReplayedFile)
        .filter_by(target_service_date=date(2026, 5, 18))
        .all()
    )
    assert {(r.filename, r.row_count) for r in rows} == {(file_a.name, 1), (file_b.name, 1)}


def test_plan_replay_policy_edges():
    """Pure-function edges of the ordering guard (PR #245 policy a).

    The guard compares a new file's *open epoch* against the greatest
    snapshot_ts already folded for the date, not against other files'
    epochs: a later-opened restart-overlap sibling whose epoch still
    precedes the newest folded poll, or a legacy name with no epoch,
    can't be bounded and forces a full re-fold; a file opened at or
    after that poll folds alone.
    """
    from pipelines.replay_archive_to_state import _plan_replay

    old = Path("2026-05-18.111.1779104800.jsonl.zst")  # 11:46:40 UTC
    new = Path("2026-05-18.222.1779107200.jsonl.zst")  # 12:26:40 UTC
    legacy = Path("2026-05-18.jsonl.zst")
    noon = datetime(2026, 5, 18, 12, 0, 0)
    half_past = datetime(2026, 5, 18, 12, 30, 0)

    # Nothing manifested: fold everything, no refold.
    assert _plan_replay([old, new], set(), None) == ([old, new], False)
    # All manifested: nothing to do.
    assert _plan_replay([old, new], {old.name, new.name}, half_past) == ([], False)
    # Newer file opened after the newest folded poll: fold it alone.
    assert _plan_replay([old, new], {old.name}, noon) == ([new], False)
    # Overlap sibling: opened later than `old` but before old's newest poll -> refold.
    assert _plan_replay([old, new], {old.name}, half_past) == ([old, new], True)
    # Legacy name after a per-process file: no epoch to bound -> refold.
    assert _plan_replay([legacy, old], {old.name}, noon) == ([legacy, old], True)
    # Manifest holding only a legacy file still carries its max_ts -> guard active.
    assert _plan_replay([legacy, old], {legacy.name}, half_past) == ([legacy, old], True)
    assert _plan_replay([legacy, new], {legacy.name}, noon) == ([new], False)
    # Manifested files that matched zero rows leave max_ts None -> nothing to protect.
    assert _plan_replay([old, new], {old.name}, None) == ([new], False)


@pytest.mark.integration
def test_replay_refolds_overlap_sibling_opened_later_but_covering_earlier_polls(
    tmp_path, pg_session
):
    """Restart-overlap: pidB opens *after* pidA but its polls predate pidA's newest.

    Review round 1 of PR #245 reproduced this regressing final_snapshot_ts
    12:30 -> 12:20 under an epoch-vs-epoch guard. With the guard keyed on
    the newest folded snapshot_ts, pidB (epoch 12:26:40 < 12:30 folded)
    forces a full re-fold and pidA's later poll still wins.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    pid_a = archive_dir / "2026-05-18.111.1779104800.jsonl.zst"  # 11:46:40 UTC
    _write_jsonl_zst(
        pid_a,
        [
            _row("2026-05-18 12:00:00", "T_OVERLAP", 1, "2026-05-18 12:40:00"),
            _row("2026-05-18 12:30:00", "T_OVERLAP", 1, "2026-05-18 12:45:00"),
        ],
    )
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_OVERLAP")
    )
    pg_session.commit()
    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()

    pid_b = archive_dir / "2026-05-18.222.1779107200.jsonl.zst"  # 12:26:40 UTC
    _write_jsonl_zst(
        pid_b,
        [
            _row("2026-05-18 12:10:00", "T_OVERLAP", 1, "2026-05-18 12:41:00"),
            _row("2026-05-18 12:20:00", "T_OVERLAP", 1, "2026-05-18 12:42:00"),
        ],
    )
    count = replay_archive_for_date(
        pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir
    )
    pg_session.commit()

    assert count == 4  # full re-fold, both files
    state = pg_session.query(TripUpdateState).filter_by(trip_id="T_OVERLAP").one()
    assert state.final_snapshot_ts == datetime(2026, 5, 18, 12, 30, 0)
    assert state.last_predicted_arrival_ts == datetime(2026, 5, 18, 12, 45, 0)


@pytest.mark.integration
def test_replay_refolds_manifested_date_whose_state_was_pruned_before_derive(tmp_path, pg_session):
    """Retention (7 d) < catch-up lookback (14 d): a never-derived date must re-fold.

    Simulates: date folded and manifested, derive skipped, state pruned
    by ``cleanup_trip_update_state``. The next run sees every file
    manifested but no state and no ``runs`` for the date, so it re-folds
    from the archive instead of returning 0 and letting derive run on
    nothing forever (PR #245 review blocker).
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date
    from src.models import TuArchiveReplayedFile

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    f = archive_dir / "2026-05-18.1.1779104800.jsonl.zst"
    _write_jsonl_zst(f, [_row("2026-05-18 12:00:00", "T_PRUNED", 1, "2026-05-18 12:05:00")])
    # Isolate the date: the pruned-state check looks at the whole service date.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.service_date == date(2026, 5, 18))
    )
    pg_session.execute(Run.__table__.delete().where(Run.service_date == "2026-05-18"))
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()
    assert pg_session.query(TuArchiveReplayedFile).filter_by(filename=f.name).count() == 1

    # Retention prunes the state; the manifest row survives.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.service_date == date(2026, 5, 18))
    )
    pg_session.commit()

    count = replay_archive_for_date(
        pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir
    )
    pg_session.commit()
    assert count == 1
    assert pg_session.query(TripUpdateState).filter_by(trip_id="T_PRUNED").count() == 1

    # Once the date has runs, pruned state is the normal post-derive shape: no re-fold.
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.service_date == date(2026, 5, 18))
    )
    pg_session.add(
        Run(
            trip_id="T_PRUNED",
            route_id="TEST_ROUTE",
            direction_id=0,
            service_date="2026-05-18",
            source="trip_update",
            stops_observed=0,
            stops_skipped=0,
            derived_at=datetime(2026, 5, 19, 8, 0, 0),
        )
    )
    pg_session.commit()
    assert (
        replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
        == 0
    )


@pytest.mark.integration
def test_replay_force_refolds_manifested_date(tmp_path, pg_session):
    """``force=True`` ignores the manifest and re-folds the date (recovery escape hatch)."""
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    f = archive_dir / "2026-05-18.1.1779104800.jsonl.zst"
    _write_jsonl_zst(f, [_row("2026-05-18 12:00:00", "T_FORCE", 1)])
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id == "T_FORCE")
    )
    pg_session.commit()

    replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
    pg_session.commit()
    assert (
        replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
        == 0
    )
    assert (
        replay_archive_for_date(
            pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir, force=True
        )
        == 1
    )


@pytest.mark.integration
def test_replay_does_not_refold_manifested_date_that_folded_zero_rows(tmp_path, pg_session):
    """Files that contributed zero rows leave no state to restore -> no perpetual re-fold.

    Round 2 of PR #245: a date whose files exist but hold no rows for it
    (outage day, or rows all on the adjacent service date) matched the
    pruned-state branch (no state, no runs) and re-read every file on
    every run. The guard requires at least one folded row.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    f = archive_dir / "2026-05-18.1.1779104800.jsonl.zst"
    # Row belongs to 5/17 (trip_start_date), so it folds nothing for 5/18.
    _write_jsonl_zst(f, [_row("2026-05-18 12:00:00", "T_ZERO", 1, trip_start_date="20260517")])
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.service_date == date(2026, 5, 18))
    )
    pg_session.execute(Run.__table__.delete().where(Run.service_date == "2026-05-18"))
    pg_session.commit()

    assert (
        replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
        == 0
    )
    pg_session.commit()
    # Second run: manifested, no state, no runs — but nothing was ever folded.
    assert (
        replay_archive_for_date(pg_session, target_date=date(2026, 5, 18), archive_root=archive_dir)
        == 0
    )


# --- Issue #306: next-day predictions filed under yesterday's start_date ---
# Muni service date 2026-12-10 (PST, UTC-8): a cutoff of 27 h is 03:00 local
# on 12/11, i.e. 2026-12-11 11:00:00 UTC.

_D306 = date(2026, 12, 10)
_CUTOFF_306 = datetime(2026, 12, 11, 11, 0, 0)


def _muni_row(snapshot_ts: str, trip_id: str, predicted: str | None, **kwargs) -> dict:
    """Build an archive row labelled with Muni service date 2026-12-10."""
    return _row(snapshot_ts, trip_id, 1, predicted, trip_start_date="20261210", **kwargs)


def _fold_306(tmp_path, rows, cutoff=_CUTOFF_306):
    """Fold ``rows`` from one archive file for 2026-12-10, without a database."""
    from pipelines.replay_archive_to_state import _fold_archive_file

    path = _write_jsonl_zst(tmp_path / "2026-12-11.0.jsonl.zst", rows)
    folded: dict = {}
    result = _fold_archive_file(
        path,
        tz_name="America/Los_Angeles",
        target_date=_D306,
        folded=folded,
        early_exit=False,
        cutoff=cutoff,
    )
    return folded, result


@pytest.mark.smoke
def test_fold_waiting_prediction_does_not_replace_the_real_record(tmp_path):
    """A later waiting prediction leaves every folded field of the real one alone."""
    folded, (rows, max_ts, skipped) = _fold_306(
        tmp_path,
        [
            _muni_row("2026-12-10 16:00:00", "T306", "2026-12-10 16:05:00", vehicle_id="REAL"),
            _muni_row(
                "2026-12-11 14:00:00",
                "T306",
                "2026-12-11 16:05:00",
                vehicle_id="WAITING",
                schedule_relationship="SKIPPED",
            ),
        ],
    )
    cur = folded[("T306", 1)]
    assert cur["vehicle_id"] == "REAL"
    assert cur["snapshot_ts"] == datetime(2026, 12, 10, 16, 0)
    assert cur["predicted_arrival_ts"] == datetime(2026, 12, 10, 16, 5)
    assert cur["last_pred_snapshot_ts"] == datetime(2026, 12, 10, 16, 0)
    assert cur["schedule_relationship"] == "SCHEDULED"
    assert (rows, max_ts, skipped) == (1, datetime(2026, 12, 10, 16, 0), 1)


@pytest.mark.smoke
def test_fold_waiting_only_key_yields_no_row(tmp_path):
    """A (trip, stop) seen only with waiting predictions gets no state row."""
    folded, result = _fold_306(
        tmp_path, [_muni_row("2026-12-11 14:00:00", "T_PHANTOM", "2026-12-11 16:05:00")]
    )
    assert folded == {}
    assert result == (0, None, 1)


@pytest.mark.smoke
def test_fold_null_prediction_rows_are_judged_by_snapshot_ts(tmp_path):
    """With no prediction, the poll time decides."""
    folded, (rows, _, skipped) = _fold_306(
        tmp_path,
        [
            _muni_row("2026-12-11 09:59:00", "T_NULL_REAL", None),  # 01:59 local, hour 25
            _muni_row("2026-12-11 11:30:00", "T_NULL_WAITING", None),  # 03:30 local, hour 27
        ],
    )
    assert set(folded) == {("T_NULL_REAL", 1)}
    assert (rows, skipped) == (1, 1)


@pytest.mark.smoke
def test_fold_cutoff_boundary_is_exclusive_of_the_cutoff_instant(tmp_path):
    """An instant equal to the cutoff is skipped; one second earlier is kept.

    The prediction wins over the snapshot time when both exist.
    """
    folded, (rows, _, skipped) = _fold_306(
        tmp_path,
        [
            _muni_row("2026-12-11 09:00:00", "T_BEFORE", "2026-12-11 10:59:59"),
            _muni_row("2026-12-11 09:00:00", "T_AT", "2026-12-11 11:00:00"),
            _muni_row("2026-12-11 11:05:00", "T_LATE_POLL", "2026-12-11 10:00:00"),
        ],
    )
    assert set(folded) == {("T_BEFORE", 1), ("T_LATE_POLL", 1)}
    assert (rows, skipped) == (2, 1)


@pytest.mark.smoke
def test_fold_without_a_cutoff_keeps_everything(tmp_path):
    """An agency without the config key folds next-day predictions as before."""
    folded, (rows, _, skipped) = _fold_306(
        tmp_path,
        [
            _muni_row("2026-12-10 16:00:00", "T306", "2026-12-10 16:05:00", vehicle_id="REAL"),
            _muni_row("2026-12-11 14:00:00", "T306", "2026-12-11 16:05:00", vehicle_id="LATER"),
        ],
        cutoff=None,
    )
    assert folded[("T306", 1)]["vehicle_id"] == "LATER"
    assert (rows, skipped) == (2, 0)


@pytest.mark.smoke
@pytest.mark.parametrize(
    "service_date, expected_utc",
    [
        (date(2026, 12, 10), datetime(2026, 12, 11, 11, 0)),  # PST
        (date(2027, 3, 13), datetime(2027, 3, 14, 10, 0)),  # D+1 springs forward
        (date(2026, 10, 31), datetime(2026, 11, 1, 11, 0)),  # D+1 falls back
    ],
)
def test_service_day_cutoff_is_local_wall_clock(service_date, expected_utc):
    """27 h means 03:00 local on D+1, including across DST transitions."""
    from src.timezones import local_wall_clock_as_utc

    assert local_wall_clock_as_utc(service_date, 27, "America/Los_Angeles") == expected_utc


def _clear_306(pg_session, trip_ids: list[str]) -> None:
    """Delete the named trips' state rows (scoped, per PR #144)."""
    pg_session.execute(
        TripUpdateState.__table__.delete().where(TripUpdateState.trip_id.in_(trip_ids))
    )
    pg_session.commit()


@pytest.mark.integration
def test_replay_sfmta_drops_waiting_predictions_and_reports_them(tmp_path, pg_session, capsys):
    """End to end for Muni: real record survives, no phantom row, one count line."""
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "sfmta_raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-12-10.0.jsonl.zst",
        [_muni_row("2026-12-10 16:00:00", "T306_E2E", "2026-12-10 16:05:00", vehicle_id="REAL")],
    )
    _write_jsonl_zst(
        archive_dir / "2026-12-11.0.jsonl.zst",
        [
            _muni_row("2026-12-11 14:00:00", "T306_E2E", "2026-12-11 16:05:00", vehicle_id="W"),
            _muni_row("2026-12-11 14:00:00", "T306_GHOST", "2026-12-11 17:00:00"),
        ],
    )
    _clear_306(pg_session, ["T306_E2E", "T306_GHOST"])

    count = replay_archive_for_date(pg_session, _D306, archive_dir, agency="sfmta")
    pg_session.commit()

    assert count == 1
    state = pg_session.query(TripUpdateState).filter_by(trip_id="T306_E2E").one()
    assert state.vehicle_id == "REAL"
    assert state.final_snapshot_ts == datetime(2026, 12, 10, 16, 0)
    assert state.last_predicted_arrival_ts == datetime(2026, 12, 10, 16, 5)
    assert pg_session.query(TripUpdateState).filter_by(trip_id="T306_GHOST").count() == 0
    assert "Skipped 2 " in capsys.readouterr().out


@pytest.mark.integration
def test_replay_wmata_has_no_cutoff(tmp_path, pg_session, capsys):
    """WMATA sets no cutoff: a row past hour 27 is folded and nothing is reported."""
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-12-10.0.jsonl.zst",
        [_muni_row("2026-12-10 16:00:00", "T306_WMATA", "2026-12-11 16:05:00")],
    )
    _clear_306(pg_session, ["T306_WMATA"])

    assert replay_archive_for_date(pg_session, _D306, archive_dir) == 1
    assert pg_session.query(TripUpdateState).filter_by(trip_id="T306_WMATA").count() == 1
    assert "Skipped" not in capsys.readouterr().out


@pytest.mark.integration
def test_replay_manifest_records_only_kept_rows(tmp_path, pg_session):
    """Skipped rows leave no trace in the manifest or the ordering guard.

    A file whose matching rows are all skipped is manifested with zero rows
    and no ``max_snapshot_ts``, and is not re-read. A later file opened
    after the newest *kept* poll but before the skipped polls folds alone.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date
    from src.models import TuArchiveReplayedFile

    archive_dir = tmp_path / "sfmta_raw_snapshots"
    archive_dir.mkdir()
    kept = archive_dir / "2026-12-10.1.1796918400.jsonl.zst"  # opened 12/10 16:00 UTC
    _write_jsonl_zst(kept, [_muni_row("2026-12-10 16:00:00", "T306_MAN", "2026-12-10 16:05:00")])
    waiting = archive_dir / "2026-12-11.1.1796997600.jsonl.zst"  # opened 12/11 14:00 UTC
    _write_jsonl_zst(waiting, [_muni_row("2026-12-11 14:00:00", "T306_MAN", "2026-12-11 16:05:00")])
    _clear_306(pg_session, ["T306_MAN"])

    assert replay_archive_for_date(pg_session, _D306, archive_dir, agency="sfmta") == 1
    pg_session.commit()
    manifest = {
        r.filename: (r.row_count, r.max_snapshot_ts)
        for r in pg_session.query(TuArchiveReplayedFile).filter_by(target_service_date=_D306)
    }
    assert manifest == {
        kept.name: (1, datetime(2026, 12, 10, 16, 0)),
        waiting.name: (0, None),
    }
    assert replay_archive_for_date(pg_session, _D306, archive_dir, agency="sfmta") == 0

    # Opened 12/10 20:00 UTC: after the kept poll, before the skipped one.
    sibling = archive_dir / "2026-12-10.2.1796932800.jsonl.zst"
    _write_jsonl_zst(sibling, [_muni_row("2026-12-10 20:00:00", "T306_MAN", "2026-12-10 20:05:00")])
    assert replay_archive_for_date(pg_session, _D306, archive_dir, agency="sfmta") == 1
    pg_session.commit()
    state = pg_session.query(TripUpdateState).filter_by(trip_id="T306_MAN").one()
    assert state.final_snapshot_ts == datetime(2026, 12, 10, 20, 0)


@pytest.mark.integration
def test_replay_early_exit_judges_polls_before_the_cutoff(tmp_path, pg_session):
    """Polls whose date-D rows are all skipped still count as in scope.

    Judged on filtered rows, three such polls (each also carrying a D+1
    trip) would end the read and drop the real date-D row that follows.
    """
    from pipelines.replay_archive_to_state import replay_archive_for_date

    archive_dir = tmp_path / "sfmta_raw_snapshots"
    archive_dir.mkdir()
    _write_jsonl_zst(
        archive_dir / "2026-12-10.0.jsonl.zst",
        [_muni_row("2026-12-10 16:00:00", "T306_FILL", "2026-12-10 16:05:00")],
    )
    rows = []
    for minute in (0, 1, 2):
        ts = f"2026-12-11 09:0{minute}:00"
        rows.append(_muni_row(ts, "T306_WAIT", "2026-12-11 16:00:00"))
        rows.append(_row(ts, "T306_NEXT", 1, trip_start_date="20261211"))
    rows.append(_muni_row("2026-12-11 09:03:00", "T306_TAIL", "2026-12-11 09:05:00"))
    _write_jsonl_zst(archive_dir / "2026-12-11.0.jsonl.zst", rows)
    _clear_306(pg_session, ["T306_FILL", "T306_WAIT", "T306_TAIL"])

    assert replay_archive_for_date(pg_session, _D306, archive_dir, agency="sfmta") == 2
    assert pg_session.query(TripUpdateState).filter_by(trip_id="T306_TAIL").count() == 1


def _muni_stop(
    snapshot_ts: str, trip_id: str, stop_sequence: int, predicted: str | None, **kwargs
) -> dict:
    """Build a 2026-12-10 Muni archive row at a chosen stop sequence."""
    return _row(
        snapshot_ts, trip_id, stop_sequence, predicted, trip_start_date="20261210", **kwargs
    )


@pytest.mark.smoke
def test_fold_waiting_poll_before_the_cutoff_leaves_the_origin_record_alone(tmp_path):
    """A 02:15 waiting poll has a null origin; its trip's predictions condemn it."""
    folded, (rows, max_ts, skipped) = _fold_306(
        tmp_path,
        [
            _muni_stop("2026-12-10 13:05:00", "T_WAIT", 1, "2026-12-10 13:10:00", vehicle_id="R"),
            # 02:15 local on 12/11, for the 05:10 trip of 12/11.
            _muni_stop(
                "2026-12-11 10:15:00",
                "T_WAIT",
                1,
                None,
                vehicle_id="WAITING",
                schedule_relationship="NO_DATA",
            )
            | {"stop_id": "S_OTHER"},
            _muni_stop("2026-12-11 10:15:00", "T_WAIT", 2, "2026-12-11 13:12:00"),
            _muni_stop("2026-12-11 10:15:00", "T_WAIT", 3, "2026-12-11 13:14:00"),
        ],
    )
    assert set(folded) == {("T_WAIT", 1)}
    cur = folded[("T_WAIT", 1)]
    assert cur["vehicle_id"] == "R"
    assert cur["stop_id"] == "S1"
    assert cur["schedule_relationship"] == "SCHEDULED"
    assert cur["snapshot_ts"] == datetime(2026, 12, 10, 13, 5)
    assert cur["predicted_arrival_ts"] == datetime(2026, 12, 10, 13, 10)
    assert (rows, max_ts, skipped) == (1, datetime(2026, 12, 10, 13, 5), 3)


@pytest.mark.smoke
def test_fold_late_running_trip_keeps_its_null_rows(tmp_path):
    """A trip whose earliest prediction is before the cutoff is still running.

    Its null rows are kept, including one polled after the cutoff; only its
    predictions at or past the cutoff are dropped.
    """
    folded, (rows, _, skipped) = _fold_306(
        tmp_path,
        [
            _muni_stop("2026-12-11 10:16:00", "T_LATE", 1, None),  # 02:16 local
            _muni_stop("2026-12-11 10:16:00", "T_LATE", 2, "2026-12-11 10:20:00"),
            _muni_stop("2026-12-11 11:01:00", "T_LATE", 3, None),  # 03:01 local
            _muni_stop("2026-12-11 11:01:00", "T_LATE", 4, "2026-12-11 10:59:00"),
            _muni_stop("2026-12-11 11:01:00", "T_LATE", 5, "2026-12-11 11:03:00"),
        ],
    )
    assert set(folded) == {("T_LATE", seq) for seq in (1, 2, 3, 4)}
    assert (rows, skipped) == (4, 1)


@pytest.mark.smoke
def test_fold_all_null_trip_uses_the_snapshot_rule(tmp_path):
    """Predictions of another trip, or of an earlier poll, do not carry over."""
    folded, (rows, _, skipped) = _fold_306(
        tmp_path,
        [
            _muni_stop("2026-12-11 09:00:00", "T_NULLS", 2, "2026-12-11 13:00:00"),
            _muni_stop("2026-12-11 10:15:00", "T_NULLS", 1, None),
            _muni_stop("2026-12-11 10:15:00", "T_OTHER", 1, "2026-12-11 13:00:00"),
            _muni_stop("2026-12-11 11:30:00", "T_NULLS", 3, None),
            _muni_stop("2026-12-11 11:30:00", "T_OTHER", 2, "2026-12-11 10:00:00"),
        ],
    )
    assert set(folded) == {("T_NULLS", 1), ("T_OTHER", 2)}
    assert (rows, skipped) == (2, 3)

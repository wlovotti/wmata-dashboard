"""
Tests for ``src/data_completeness.py``.

Uses ``pg_session`` because the helper relies on Postgres ``date_trunc``
and the SAVEPOINT rollback semantics in the conftest fixture keep test
writes from leaking into the dev DB. All tests target a far-future
service date (year 2099) so they don't collide with real ingest rows.
"""

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import text

from src.agency_config import CompletenessPolicy, load_agency_config
from src.data_completeness import (
    MIN_COVERAGE_FOR_MATERIALIZATION,
    agency_coverage_threshold,
    assess_data_quality,
    coverage_pct_for_date,
    expected_minutes_for_date,
    has_trip_update_signal,
    is_date_sufficiently_complete,
    longest_gap,
    resolve_data_quality,
    service_window_utc,
)
from src.timezones import eastern_day_bounds_utc, local_day_bounds_utc

TEST_DATE = date(2099, 1, 15)


def _insert_heartbeat_minutes(db, service_date: date, minute_count: int, offset_minutes: int = 0):
    """Insert ``minute_count`` collector_heartbeats rows, one per consecutive minute.

    Each row carries a unique ``ts`` at minute granularity inside the
    Eastern-day UTC window, starting ``offset_minutes`` minutes after the
    Eastern midnight UTC bound. One distinct-minute row is enough to register
    the bucket — the helper counts distinct buckets, not rows.
    """
    start_utc, _ = eastern_day_bounds_utc(service_date)
    for i in range(minute_count):
        ts = start_utc + timedelta(minutes=offset_minutes + i)
        db.execute(
            text("INSERT INTO collector_heartbeats (ts, collector_name) VALUES (:ts, 'combined')"),
            {"ts": ts},
        )
    db.flush()


def _insert_vehicle_position_minutes(
    db,
    service_date: date,
    minute_count: int,
    offset_minutes: int = 0,
    step_minutes: int = 1,
    tz_name: str = "America/New_York",
    skip: tuple[int, int] | None = None,
):
    """Insert one vehicle_positions row every ``step_minutes`` minutes.

    ``minute_count`` rows land at ``offset_minutes + i * step_minutes``
    after local midnight in ``tz_name``; ``step_minutes=3`` models SFMTA's
    VehiclePositions cadence (every 3rd 60 s tick). ``collected_at`` (the
    poll time the #270 gap leg reads) equals ``timestamp``. ``skip`` is a
    ``(first, last)`` minute-offset range (inclusive) left empty — a feed
    outage.
    """
    start_utc, _ = local_day_bounds_utc(service_date, tz_name)
    for i in range(minute_count):
        minute = offset_minutes + i * step_minutes
        if skip is not None and skip[0] <= minute <= skip[1]:
            continue
        ts = start_utc + timedelta(minutes=minute)
        db.execute(
            text(
                "INSERT INTO vehicle_positions "
                "(vehicle_id, latitude, longitude, timestamp, collected_at) "
                "VALUES (:v, :lat, :lon, :ts, :ts)"
            ),
            {"v": f"v-{i}", "lat": 38.9, "lon": -77.0, "ts": ts},
        )
    db.flush()


def _insert_trip_update_state_minutes(
    db,
    service_date: date,
    minute_count: int,
    offset_minutes: int = 0,
    step_minutes: int = 1,
    tz_name: str = "America/New_York",
    state_service_date: date | None = None,
    skip: tuple[int, int] | None = None,
):
    """Insert one trip_update_state row every ``step_minutes`` minutes.

    Each row's ``final_snapshot_ts`` lands at ``offset_minutes + i *
    step_minutes`` after local midnight in ``tz_name`` (NOTES-104: the
    poll-time signal available in every data-arrival regime).
    ``state_service_date`` overrides the row's ``service_date`` column
    (default: ``service_date``) so tests can show the coverage query keys
    on the snapshot timestamp alone, not the row's service date. ``skip``
    is a ``(first, last)`` minute-offset range (inclusive) left empty.
    """
    start_utc, _ = local_day_bounds_utc(service_date, tz_name)
    sd = state_service_date or service_date
    for i in range(minute_count):
        minute = offset_minutes + i * step_minutes
        if skip is not None and skip[0] <= minute <= skip[1]:
            continue
        ts = start_utc + timedelta(minutes=minute)
        db.execute(
            text(
                "INSERT INTO trip_update_state "
                "(trip_id, stop_sequence, service_date, stop_id, final_snapshot_ts) "
                "VALUES (:t, 1, :sd, 's-1', :ts)"
            ),
            {"t": f"t-{sd.isoformat()}-{offset_minutes}-{i}", "sd": sd, "ts": ts},
        )
    db.flush()


@pytest.mark.smoke
def test_expected_minutes_for_normal_day():
    """A non-DST day has exactly 1,440 clock-minutes."""
    assert expected_minutes_for_date(TEST_DATE) == 1440


def test_coverage_zero_when_no_ingest(pg_session):
    """An untouched service date scores 0.0 coverage."""
    assert coverage_pct_for_date(pg_session, TEST_DATE) == 0.0
    assert is_date_sufficiently_complete(pg_session, TEST_DATE) is False


def test_coverage_full_day_from_heartbeats(pg_session):
    """1,440 distinct heartbeat minutes → 100% coverage → sufficient."""
    _insert_heartbeat_minutes(pg_session, TEST_DATE, minute_count=1440)
    assert coverage_pct_for_date(pg_session, TEST_DATE) == pytest.approx(1.0)
    assert is_date_sufficiently_complete(pg_session, TEST_DATE) is True


def test_coverage_partial_day_below_threshold(pg_session):
    """A half-day's worth of heartbeats falls under the 80% threshold."""
    _insert_heartbeat_minutes(pg_session, TEST_DATE, minute_count=720)
    pct = coverage_pct_for_date(pg_session, TEST_DATE)
    assert pct == pytest.approx(720 / 1440)
    assert pct < MIN_COVERAGE_FOR_MATERIALIZATION
    assert is_date_sufficiently_complete(pg_session, TEST_DATE) is False


def test_coverage_just_above_threshold(pg_session):
    """An 80%-coverage day passes the guard at the default threshold."""
    _insert_heartbeat_minutes(pg_session, TEST_DATE, minute_count=1152)  # 1440 * 0.80
    assert is_date_sufficiently_complete(pg_session, TEST_DATE) is True


def test_coverage_unions_heartbeats_and_positions(pg_session):
    """Coverage is the UNION across both ingest tables — partial heartbeats
    plus disjoint positions still register the broader signal.

    Insert 600 heartbeat-minutes (0..599) and 600 vehicle_positions-minutes
    starting at offset 720 (720..1319). The union covers 1,200 distinct
    minutes → 1200/1440 = 83.3% → above threshold.
    """
    _insert_heartbeat_minutes(pg_session, TEST_DATE, minute_count=600, offset_minutes=0)
    _insert_vehicle_position_minutes(pg_session, TEST_DATE, minute_count=600, offset_minutes=720)
    pct = coverage_pct_for_date(pg_session, TEST_DATE)
    assert pct == pytest.approx(1200 / 1440)
    assert is_date_sufficiently_complete(pg_session, TEST_DATE) is True


def test_coverage_full_day_from_trip_update_state_alone(pg_session):
    """NOTES-104 replayed-only regime: a date that arrived purely via
    ``replay_archive_to_state.py`` has no heartbeats and no positions, only
    ``trip_update_state`` rows. Their ``final_snapshot_ts`` minute-buckets
    alone must be able to certify the day complete.
    """
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=1440)
    assert coverage_pct_for_date(pg_session, TEST_DATE) == pytest.approx(1.0)
    assert is_date_sufficiently_complete(pg_session, TEST_DATE) is True


def test_coverage_unions_all_three_signals(pg_session):
    """Three disjoint 480-minute stretches, one per signal, union to a full day."""
    _insert_heartbeat_minutes(pg_session, TEST_DATE, minute_count=480, offset_minutes=0)
    _insert_vehicle_position_minutes(pg_session, TEST_DATE, minute_count=480, offset_minutes=480)
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=480, offset_minutes=960)
    assert coverage_pct_for_date(pg_session, TEST_DATE) == pytest.approx(1.0)


def test_trip_update_state_leg_keys_on_snapshot_time_not_service_date(pg_session):
    """The coverage leg is a plain range scan on ``final_snapshot_ts``
    (indexed): a past-midnight owl snapshot stamped with the previous
    service date still counts toward the clock-day it landed in. The
    *signal* test, by contrast, keys on the row's own service date
    (issue #272) — rows that belong to another date do not make this date's
    trip-update signal "present".
    """
    _insert_trip_update_state_minutes(
        pg_session,
        TEST_DATE,
        minute_count=100,
        state_service_date=TEST_DATE - timedelta(days=1),
    )
    assert coverage_pct_for_date(pg_session, TEST_DATE) == pytest.approx(100 / 1440)
    assert has_trip_update_signal(pg_session, TEST_DATE) is False
    assert has_trip_update_signal(pg_session, TEST_DATE - timedelta(days=1)) is True


def test_has_trip_update_signal_ignores_next_dates_rows_in_this_window(pg_session):
    """Issue #272: SFMTA 9/29 was demoted because the 9/30 replay left a few
    rows (service_date 9/30) polled inside 9/29's evening window after 9/29's
    own state had been deleted. Those rows must not count as 9/29's signal;
    a row whose service_date IS the date does, wherever it was polled."""
    _insert_trip_update_state_minutes(
        pg_session,
        TEST_DATE,
        minute_count=5,
        offset_minutes=1430,
        state_service_date=TEST_DATE + timedelta(days=1),
    )
    assert has_trip_update_signal(pg_session, TEST_DATE) is False
    _insert_trip_update_state_minutes(
        pg_session, TEST_DATE + timedelta(days=2), minute_count=1, state_service_date=TEST_DATE
    )
    assert has_trip_update_signal(pg_session, TEST_DATE) is True


def test_has_trip_update_signal_false_when_no_rows_in_window(pg_session):
    """No trip_update_state rows for the date → no signal, even if
    heartbeats / positions are present."""
    _insert_heartbeat_minutes(pg_session, TEST_DATE, minute_count=1440)
    assert has_trip_update_signal(pg_session, TEST_DATE) is False


def test_resolve_keeps_earned_complete_when_tu_signal_pruned(pg_session):
    """Retention rule (NOTES-104): a date previously stamped complete, now
    measuring below threshold ONLY because its trip_update_state rows are
    gone, keeps the prior stamp and prior coverage and reports ``kept``."""
    cfg = load_agency_config("sfmta")
    tz = "America/Los_Angeles"
    _insert_vehicle_position_minutes(
        pg_session, TEST_DATE, minute_count=480, step_minutes=3, tz_name=tz
    )

    quality, pct, kept = resolve_data_quality(
        pg_session,
        TEST_DATE,
        threshold=agency_coverage_threshold(cfg),
        tz_name=tz,
        prior=("complete", 0.731),
    )
    assert (quality, pct, kept) == ("complete", 0.731, True)

    # A prior with NULL stored coverage stays NULL: the keep path never
    # substitutes a freshly measured, signal-less number.
    assert resolve_data_quality(
        pg_session,
        TEST_DATE,
        threshold=agency_coverage_threshold(cfg),
        tz_name=tz,
        prior=("complete", None),
    ) == ("complete", None, True)


def test_resolve_demotes_when_tu_signal_present_but_thin(pg_session):
    """A genuine outage: trip_update_state rows exist but cover little of
    the day. The prior 'complete' does not protect it; with every input
    present the coverage is re-measured and both legs name the cause."""
    cfg = load_agency_config("sfmta")
    tz = "America/Los_Angeles"
    _insert_vehicle_position_minutes(
        pg_session, TEST_DATE, minute_count=480, step_minutes=3, tz_name=tz
    )
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=120, tz_name=tz)

    decision = assess_data_quality(
        pg_session,
        TEST_DATE,
        threshold=agency_coverage_threshold(cfg),
        tz_name=tz,
        prior=("complete", 0.731),
        gap_policy=cfg.completeness,
    )
    assert decision.data_quality == "partial" and not decision.kept
    assert decision.coverage_measured
    assert decision.coverage_pct == pytest.approx((480 + 80) / 1440)
    assert any(r.startswith("coverage") for r in decision.reasons)
    assert any(r.startswith("trip_update gap") for r in decision.reasons)


def test_resolve_never_promotes_via_prior_and_ignores_prior_when_complete(pg_session):
    """A prior 'partial' cannot be upgraded while an input is missing (here
    VP), however good the trip-update leg looks; once every leg is
    assessable and passes, the day is complete regardless of the prior."""
    cfg = load_agency_config("sfmta")
    tz = "America/Los_Angeles"
    thr = agency_coverage_threshold(cfg)
    assert resolve_data_quality(pg_session, TEST_DATE, thr, tz, prior=("partial", 0.3)) == (
        "partial",
        0.3,
        True,
    )

    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=1440, tz_name=tz)
    assert resolve_data_quality(pg_session, TEST_DATE, thr, tz, prior=("partial", 0.3)) == (
        "partial",
        0.3,
        True,
    )

    _insert_vehicle_position_minutes(
        pg_session, TEST_DATE, minute_count=480, step_minutes=3, tz_name=tz
    )
    quality, pct, kept = resolve_data_quality(
        pg_session, TEST_DATE, thr, tz, prior=("partial", 0.3)
    )
    assert (quality, kept) == ("complete", False)
    assert pct == pytest.approx(1.0)


def test_sfmta_cadence_day_clears_threshold_only_with_trip_update_signal(pg_session):
    """The NOTES-104 addendum case: a healthy SFMTA day on the laptop.

    VehiclePositions every 3rd minute alone covers exactly 1/3 of the day,
    below SFMTA's cadence-aware threshold (0.8 × 4/6 ≈ 0.533) — which is
    why every SFMTA date was stamped 'partial' before the trip_update_state
    leg existed. Adding TripUpdates every 2nd minute lifts the union to the
    minutes divisible by 2 or 3 → 2/3, clearing the threshold. Uses the
    Pacific day window so the test exercises the same tz path production
    does.
    """
    cfg = load_agency_config("sfmta")
    threshold = agency_coverage_threshold(cfg)
    tz = "America/Los_Angeles"

    _insert_vehicle_position_minutes(
        pg_session, TEST_DATE, minute_count=480, step_minutes=3, tz_name=tz
    )
    vp_only = coverage_pct_for_date(pg_session, TEST_DATE, tz_name=tz)
    assert vp_only == pytest.approx(1 / 3)
    assert is_date_sufficiently_complete(pg_session, TEST_DATE, threshold, tz_name=tz) is False

    _insert_trip_update_state_minutes(
        pg_session, TEST_DATE, minute_count=720, step_minutes=2, tz_name=tz
    )
    with_tu = coverage_pct_for_date(pg_session, TEST_DATE, tz_name=tz)
    assert with_tu == pytest.approx(2 / 3)
    assert is_date_sufficiently_complete(pg_session, TEST_DATE, threshold, tz_name=tz) is True


def test_threshold_override(pg_session):
    """The threshold argument lets callers tighten or relax the gate."""
    _insert_heartbeat_minutes(pg_session, TEST_DATE, minute_count=720)  # 50%
    assert is_date_sufficiently_complete(pg_session, TEST_DATE, threshold=0.30) is True
    assert is_date_sufficiently_complete(pg_session, TEST_DATE, threshold=0.90) is False


@pytest.mark.smoke
def test_expected_minutes_honors_tz_name_on_dst_transition():
    """NOTES-100: a non-Eastern tz_name changes which day is short/long.

    2026-03-08 is Eastern's spring-forward day (23h, 1380 min) but an
    ordinary 24h day everywhere that doesn't spring forward on that date
    (e.g. Pacific also transitions the same US day in practice, so use a
    fixed-offset zone with no DST to prove the parameter is actually
    threaded through, not just defaulted).
    """
    assert expected_minutes_for_date(TEST_DATE, tz_name="America/New_York") == 1440
    assert expected_minutes_for_date(TEST_DATE, tz_name="Pacific/Honolulu") == 1440
    # Eastern's spring-forward day is short (23h); a no-DST zone's isn't.
    dst_day = date(2026, 3, 8)
    assert expected_minutes_for_date(dst_day, tz_name="America/New_York") == 1380
    assert expected_minutes_for_date(dst_day, tz_name="Pacific/Honolulu") == 1440


def test_coverage_pct_uses_tz_name_window_not_eastern(pg_session):
    """A heartbeat placed one minute before the *next* Pacific midnight
    (23:59 Pacific on TEST_DATE) falls inside the Pacific TEST_DATE window
    but past the end of the Eastern TEST_DATE window (which closes at
    05:00 UTC, 3 hours before Pacific midnight even starts) -- i.e.
    tz_name genuinely changes which rows are counted, not just cosmetic
    labeling.
    """
    from datetime import timedelta

    from src.timezones import local_midnight_as_utc

    late_pacific_ts = local_midnight_as_utc(
        TEST_DATE + timedelta(days=1), "America/Los_Angeles"
    ) - timedelta(minutes=1)
    pg_session.execute(
        text("INSERT INTO collector_heartbeats (ts, collector_name) VALUES (:ts, 'combined')"),
        {"ts": late_pacific_ts},
    )
    pg_session.flush()

    pacific_pct = coverage_pct_for_date(pg_session, TEST_DATE, tz_name="America/Los_Angeles")
    eastern_pct = coverage_pct_for_date(pg_session, TEST_DATE, tz_name="America/New_York")
    assert pacific_pct == pytest.approx(1 / 1440)
    assert eastern_pct == 0.0


@pytest.mark.smoke
def test_agency_coverage_threshold_wmata_matches_flat_constant():
    """WMATA polls TripUpdates every tick (trip_updates_every_ticks=1), so
    every tick is 'active' and the theoretical coverage ceiling is 100% --
    the agency-aware threshold must equal today's flat 0.80 constant
    exactly, or every existing WMATA day's completeness classification
    would silently shift.
    """
    cfg = load_agency_config("wmata")
    assert agency_coverage_threshold(cfg) == pytest.approx(MIN_COVERAGE_FOR_MATERIALIZATION)


@pytest.mark.smoke
def test_agency_coverage_threshold_sfmta_is_cadence_capped():
    """SFMTA polls TripUpdates every 2nd tick and VehiclePositions every 3rd
    tick (both configured in config/agencies/sfmta.yaml) -- neither feed is
    polled on every tick, so a heartbeat that only fires on ticks where
    something was actually polled can never reach 100% minute-coverage
    even under perfect collection. Over the LCM(2, 3) = 6-tick cycle, ticks
    2, 3, 4, 6 are active (TU: 2,4,6; VP: 3,6) -- 4/6 = 66.7% ceiling.
    The flat 0.80 threshold is literally unreachable for this agency; the
    cadence-aware threshold must be well below it.
    """
    cfg = load_agency_config("sfmta")
    threshold = agency_coverage_threshold(cfg)
    assert threshold == pytest.approx(0.80 * (4 / 6))
    assert threshold < MIN_COVERAGE_FOR_MATERIALIZATION


@pytest.mark.smoke
def test_agency_coverage_threshold_keeps_relative_safety_margin():
    """The agency-aware threshold is MIN_COVERAGE_FOR_MATERIALIZATION scaled
    by the agency's own cadence ceiling -- same "80% of achievable" safety
    margin philosophy as the original flat constant, just relative to what
    THIS agency's cadence can actually deliver instead of assuming 100%."""
    from src.agency_config import AgencyConfig

    # A hypothetical agency polling both feeds on every 4th tick: ceiling
    # is exactly 1/4 (only tick 4 of every 4-tick cycle is active).
    cfg = AgencyConfig(
        name="hypothetical",
        display_name="Hypothetical Transit",
        timezone="America/New_York",
        api_key_env="X",
        auth_style="header",
        trip_updates_url="",
        vehicle_positions_url="",
        extra_params={},
        static_gtfs_url="",
        static_gtfs_params={},
        tick_sec=60,
        trip_updates_every_ticks=4,
        vehicle_positions_every_ticks=4,
        archive_dir="",
        vp_archive_dir="",
        pid_file="",
        heartbeat_name="",
        database_url_env="X_DATABASE_URL",
        healthcheck_url_env="X_HEALTHCHECK_URL",
        s3_bucket="",
        s3_tu_prefix="",
        s3_vp_prefix="",
    )
    assert agency_coverage_threshold(cfg) == pytest.approx(MIN_COVERAGE_FOR_MATERIALIZATION * 0.25)


# ---------------------------------------------------------------------------
# Issue #270: per-feed service-hours gap leg
# ---------------------------------------------------------------------------

WMATA = load_agency_config("wmata")
SFMTA = load_agency_config("sfmta")
EASTERN_TZ = "America/New_York"
PACIFIC_TZ = "America/Los_Angeles"


def _dst_days(year: int, tz_name: str) -> tuple[date, date]:
    """Return (spring-forward, fall-back) local dates for ``year`` in ``tz_name``."""
    zone = ZoneInfo(tz_name)
    found = []
    d = date(year, 1, 1)
    while d.year == year:
        a = datetime.combine(d, time(0), tzinfo=zone).utcoffset()
        b = datetime.combine(d + timedelta(days=1), time(0), tzinfo=zone).utcoffset()
        if a != b:
            found.append(d)
        d += timedelta(days=1)
    return found[0], found[1]


@pytest.mark.smoke
def test_longest_gap_counts_window_edges_and_ignores_outside_points():
    """The edges count (a feed that stops for good shows a gap to the window
    end); points outside the window are ignored; no points = whole window."""
    s = datetime(2099, 1, 15, 10, 0)
    e = s + timedelta(hours=10)
    pts = [s + timedelta(minutes=m) for m in (5, 10, 100)] + [s - timedelta(hours=1)]
    gap, g0, g1 = longest_gap(pts, s, e)
    assert gap == pytest.approx(500.0)
    assert (g0, g1) == (s + timedelta(minutes=100), e)
    assert longest_gap([], s, e)[0] == pytest.approx(600.0)
    # SQLite raw SQL hands timestamps back as strings.
    assert longest_gap([(s + timedelta(minutes=300)).isoformat(sep=" ")], s, e)[0] == 300.0


@pytest.mark.smoke
def test_service_window_is_agency_local_and_dst_safe():
    """05:00–24:00 local maps to the right UTC instants in each zone, on an
    ordinary day and on both DST transition days (the 02:00 transition lies
    outside the default window, so it stays 19 real hours)."""
    start, end = service_window_utc(TEST_DATE, PACIFIC_TZ)
    assert (start, end) == (datetime(2099, 1, 15, 13, 0), datetime(2099, 1, 16, 8, 0))
    start, end = service_window_utc(TEST_DATE, EASTERN_TZ)
    assert (start, end) == (datetime(2099, 1, 15, 10, 0), datetime(2099, 1, 16, 5, 0))
    for tz in (EASTERN_TZ, PACIFIC_TZ):
        spring, fall = _dst_days(2099, tz)
        for d in (spring, fall):
            start, end = service_window_utc(d, tz)
            assert end - start == timedelta(hours=19)
        # A whole-day window shows the DST day's real length.
        whole = CompletenessPolicy(service_start_hour=0, service_end_hour=24)
        s0, e0 = service_window_utc(spring, tz, whole)
        s1, e1 = service_window_utc(fall, tz, whole)
        assert (e0 - s0, e1 - s1) == (timedelta(hours=23), timedelta(hours=25))


def test_single_trip_update_outage_partial_although_coverage_passes(pg_session):
    """SFMTA 2026-10-21 shape: trip updates silent 10:50–16:42 local while
    VP keeps polling every 3 minutes. Coverage still clears SFMTA's 0.533
    (the flaw #270 describes), but the trip-update gap leg stamps the date
    partial and says why."""
    thr = agency_coverage_threshold(SFMTA)
    _insert_vehicle_position_minutes(
        pg_session, TEST_DATE, minute_count=480, step_minutes=3, tz_name=PACIFIC_TZ
    )
    _insert_trip_update_state_minutes(
        pg_session, TEST_DATE, minute_count=1440, tz_name=PACIFIC_TZ, skip=(650, 1001)
    )
    _next_day_state(pg_session, derived=True)

    decision = assess_data_quality(pg_session, TEST_DATE, thr, PACIFIC_TZ, None, SFMTA.completeness)

    assert decision.measured_coverage >= thr
    assert decision.data_quality == "partial"
    assert decision.trip_update_gap.longest_gap_min == pytest.approx(353.0)
    assert decision.vehicle_position_gap.longest_gap_min == pytest.approx(3.0)
    assert len(decision.reasons) == 1 and decision.reasons[0].startswith("trip_update gap 353")
    assert "partial because" in decision.describe()


def test_single_vehicle_position_outage_partial_at_wmata(pg_session):
    """At WMATA either feed alone reads ~1.00 coverage, so a VP-only outage
    was invisible; the VP gap leg catches it."""
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=1440)
    _insert_vehicle_position_minutes(pg_session, TEST_DATE, minute_count=1440, skip=(600, 719))

    decision = assess_data_quality(
        pg_session, TEST_DATE, 0.80, EASTERN_TZ, None, WMATA.completeness
    )

    assert decision.measured_coverage == pytest.approx(1.0)
    assert decision.data_quality == "partial"
    assert decision.vehicle_position_gap.longest_gap_min == pytest.approx(121.0)
    assert decision.reasons[0].startswith("vehicle_position gap 121")


def test_gap_limit_is_strict_and_per_agency_configurable(pg_session):
    """A gap of exactly the limit passes; the limit comes from the policy."""
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=1440)
    _insert_vehicle_position_minutes(pg_session, TEST_DATE, minute_count=1440, skip=(600, 688))

    ninety = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, None, WMATA.completeness)
    assert ninety.vehicle_position_gap.longest_gap_min == pytest.approx(90.0)
    assert ninety.data_quality == "complete" and not ninety.reasons

    sixty = assess_data_quality(
        pg_session, TEST_DATE, 0.80, EASTERN_TZ, None, CompletenessPolicy(feed_gap_max_minutes=60)
    )
    assert sixty.data_quality == "partial"


def test_gap_outside_service_hours_is_ignored(pg_session):
    """A 4-hour overnight silence (00:00–04:00 local) is outside 05–24 and
    does not stamp the date partial."""
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=1440, skip=(0, 239))
    _insert_vehicle_position_minutes(pg_session, TEST_DATE, minute_count=1440, skip=(0, 239))

    decision = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, None)

    assert decision.measured_coverage == pytest.approx(1200 / 1440)  # still >= 0.80
    assert decision.data_quality == "complete" and not decision.reasons
    assert decision.trip_update_gap.longest_gap_min <= 1.0
    assert decision.vehicle_position_gap.longest_gap_min <= 1.0


def test_dst_day_with_full_data_is_complete(pg_session):
    """A spring-forward day (23 h local) with both feeds polling every minute
    shows no phantom gap from the transition."""
    spring, _ = _dst_days(2099, EASTERN_TZ)
    _insert_trip_update_state_minutes(pg_session, spring, minute_count=1380)
    _insert_vehicle_position_minutes(pg_session, spring, minute_count=1380)

    decision = assess_data_quality(pg_session, spring, 0.80, EASTERN_TZ, None)

    assert decision.measured_coverage == pytest.approx(1.0)
    assert decision.data_quality == "complete"
    assert decision.trip_update_gap.longest_gap_min <= 1.0
    assert decision.vehicle_position_gap.longest_gap_min <= 1.0


def test_vp_leg_not_assessable_when_a_utc_day_is_missing(pg_session):
    """VP is pruned in whole UTC days. If one UTC day the window overlaps has
    no rows and no manifest entry, the leg is not assessable. On a first
    stamp that is a failure (no evidence, nothing earned); with a prior it
    neither demotes nor upgrades the stored stamp."""
    # Rows only for the first local hours (UTC TEST_DATE); the window's
    # second UTC day (TEST_DATE + 1, from 19:00 local) has none.
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=1440)
    _insert_vehicle_position_minutes(pg_session, TEST_DATE, minute_count=600)

    fresh = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, None)
    assert not fresh.vehicle_position_gap.assessable
    assert fresh.data_quality == "partial"  # first stamp: missing evidence fails
    assert fresh.reasons == (
        f"vehicle_position not assessable at first stamp ({fresh.vehicle_position_gap.note})",
    )
    assert any(n.startswith("vehicle_position") for n in fresh.not_assessed)

    kept = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, ("partial", 0.42))
    assert (kept.data_quality, kept.coverage_pct, kept.kept) == ("partial", 0.42, True)
    assert not kept.coverage_measured


def test_assessable_vp_gap_demotes_even_when_tu_pruned_but_keeps_coverage(pg_session):
    """A real VP gap is evidence even after the trip-update rows are gone:
    the date is demoted, but its stored coverage is carried over rather than
    replaced by a number measured without the trip-update leg."""
    _insert_vehicle_position_minutes(pg_session, TEST_DATE, minute_count=1440, skip=(600, 799))

    decision = assess_data_quality(
        pg_session, TEST_DATE, 0.80, EASTERN_TZ, ("complete", 0.97), WMATA.completeness
    )

    assert decision.data_quality == "partial" and not decision.kept
    assert not decision.coverage_measured and decision.coverage_pct == 0.97
    assert decision.reasons[0].startswith("vehicle_position gap")
    assert resolve_data_quality(
        pg_session, TEST_DATE, 0.80, EASTERN_TZ, ("complete", 0.97), WMATA.completeness
    ) == ("partial", 0.97, True)


# ---------------------------------------------------------------------------
# Issue #272: a two-run backfill must not re-stamp the boundary date
# ---------------------------------------------------------------------------

BOUNDARY = date(2020, 3, 10)  # older than any cleanup cutoff, predates real data


def _boundary_kwargs() -> dict:
    """SFMTA arguments for the BOUNDARY rollup calls."""
    return {
        "tz_name": PACIFIC_TZ,
        "completeness_threshold": agency_coverage_threshold(SFMTA),
        "agency": "sfmta",
        "gap_policy": SFMTA.completeness,
    }


def _boundary_vp(db) -> None:
    """VP every 3 minutes over BOUNDARY and the next day, so both UTC days are present."""
    for d in (BOUNDARY, BOUNDARY + timedelta(days=1)):
        _insert_vehicle_position_minutes(
            db, d, minute_count=480, step_minutes=3, tz_name=PACIFIC_TZ
        )


def _next_replay(db) -> None:
    """BOUNDARY+1's state: a few rows polled in BOUNDARY's evening, then its own day."""
    for kwargs in (
        {"service_date": BOUNDARY, "minute_count": 10, "offset_minutes": 1430},
        {"service_date": BOUNDARY + timedelta(days=1), "minute_count": 720, "step_minutes": 2},
    ):
        _insert_trip_update_state_minutes(
            db, tz_name=PACIFIC_TZ, state_service_date=BOUNDARY + timedelta(days=1), **kwargs
        )


def test_two_run_backfill_promotes_the_boundary_date(pg_session):
    """Run 1 ends at BOUNDARY, so it is ``partial`` (#304); its end-of-run
    cleanup (the real ``run_cleanup``, 7-day window) must keep BOUNDARY's
    state. Run 2 derives BOUNDARY+1 and re-aggregates BOUNDARY -> ``complete``.
    """
    from pipelines.cleanup_trip_update_state import run_cleanup
    from src.models import SystemMetricsDaily
    from src.system_metrics import upsert_system_metrics_for_date

    # Run 1.
    _boundary_vp(pg_session)
    _insert_trip_update_state_minutes(
        pg_session, BOUNDARY, minute_count=720, step_minutes=2, tz_name=PACIFIC_TZ
    )
    _mark_derived(pg_session, BOUNDARY)
    first = upsert_system_metrics_for_date(pg_session, BOUNDARY, **_boundary_kwargs())
    assert first["data_quality"] == "partial"
    run_cleanup(pg_session, retention_days=7, tz_name=PACIFIC_TZ, hold_for_next_day=True)
    assert has_trip_update_signal(pg_session, BOUNDARY) is True

    # Run 2: replay, derive, then the D-1 re-aggregation.
    _next_replay(pg_session)
    _mark_derived(pg_session, BOUNDARY + timedelta(days=1))
    upsert_system_metrics_for_date(pg_session, BOUNDARY, **_boundary_kwargs())

    row = pg_session.get(SystemMetricsDaily, BOUNDARY.isoformat())
    # Coverage is re-measured: run 2's evening rows add a few minutes.
    measured = coverage_pct_for_date(pg_session, BOUNDARY, PACIFIC_TZ)
    assert (row.data_quality, row.coverage_pct) == ("complete", pytest.approx(measured))


def test_earned_complete_is_kept_when_the_dates_state_is_gone(pg_session):
    """Issue #272 (SFMTA 9/29): a stored ``complete`` and its coverage survive a
    re-aggregation after BOUNDARY's state is gone, although a few BOUNDARY+1
    rows sit in its evening window and coverage now measures thin."""
    from src.models import SystemMetricsDaily
    from src.system_metrics import upsert_system_metrics_for_date

    pg_session.add(
        SystemMetricsDaily(
            service_date=BOUNDARY.isoformat(), data_quality="complete", coverage_pct=2 / 3
        )
    )
    _boundary_vp(pg_session)
    _next_replay(pg_session)
    _mark_derived(pg_session, BOUNDARY + timedelta(days=1))
    # Without the #272 rule this is a demotion: thin, "signal present".
    assert coverage_pct_for_date(pg_session, BOUNDARY, PACIFIC_TZ) < agency_coverage_threshold(
        SFMTA
    )

    upsert_system_metrics_for_date(pg_session, BOUNDARY, **_boundary_kwargs())

    row = pg_session.get(SystemMetricsDaily, BOUNDARY.isoformat())
    assert (row.data_quality, row.coverage_pct) == ("complete", pytest.approx(2 / 3))


# ---------------------------------------------------------------------------
# Issue #270 review: empty vs pruned, decided from the load manifests
# ---------------------------------------------------------------------------


def _insert_tu_manifest(db, service_date: date, files: int, rows_each: int) -> None:
    """Record ``files`` replayed archive files for ``service_date`` (tu_archive_replayed_files)."""
    for i in range(files):
        db.execute(
            text(
                "INSERT INTO tu_archive_replayed_files "
                "(filename, target_service_date, row_count, replayed_at) "
                "VALUES (:f, :sd, :n, :now)"
            ),
            {
                "f": f"{service_date.isoformat()}.1.{i}.jsonl.zst",
                "sd": service_date,
                "n": rows_each,
                "now": datetime(2099, 12, 31),
            },
        )
    db.flush()


def _manifest_vp_days(db, service_date: date, tz_name: str = EASTERN_TZ) -> None:
    """Manifest every UTC day the date's window overlaps with exactly its current row count.

    Mirrors what ``load_vp_archive`` leaves behind: one file per UTC day
    whose ``row_count`` equals the rows present (0 when the files were empty).
    """
    start, end = service_window_utc(service_date, tz_name)
    day = start.date()
    while datetime.combine(day, time()) < end:
        lo = datetime.combine(day, time())
        n = db.execute(
            text(
                "SELECT COUNT(*) FROM vehicle_positions "
                "WHERE collected_at >= :a AND collected_at < :b"
            ),
            {"a": lo, "b": lo + timedelta(days=1)},
        ).scalar_one()
        db.execute(
            text(
                "INSERT INTO vp_archive_loaded_files (filename, row_count, dropped_count, loaded_at) "
                "VALUES (:f, :n, 0, :now)"
            ),
            {"f": f"{day.isoformat()}.1.1.jsonl.zst", "n": n, "now": datetime(2099, 12, 31)},
        )
        day += timedelta(days=1)
    db.flush()


def _full_vp(db, service_date: date) -> None:
    """VP every minute over the local day and the next, manifested like a real load."""
    for d in (service_date, service_date + timedelta(days=1)):
        _insert_vehicle_position_minutes(db, d, minute_count=1440)
    _manifest_vp_days(db, service_date)


def test_all_day_trip_update_outage_at_wmata_first_stamp_is_partial(pg_session):
    """The reviewer's case: WMATA's trip-update feed dies the evening before
    and stays down all of D. The UTC-D archive files exist (D-1's trips), so
    the strict replay succeeds and manifests them with 0 rows for D; VP alone
    gives coverage 1.0. The manifest proves the feed delivered nothing, so the
    trip-update leg is assessed with the whole window as its gap."""
    _full_vp(pg_session, TEST_DATE)
    _insert_tu_manifest(pg_session, TEST_DATE, files=4, rows_each=0)

    decision = assess_data_quality(
        pg_session, TEST_DATE, 0.80, EASTERN_TZ, None, WMATA.completeness
    )

    assert decision.measured_coverage == pytest.approx(1.0)
    assert decision.data_quality == "partial"
    assert decision.trip_update_gap.assessable
    assert decision.trip_update_gap.longest_gap_min == pytest.approx(19 * 60)
    assert "feed delivered nothing" in decision.trip_update_gap.note
    assert decision.reasons[0].startswith("trip_update gap 1140 min")
    # The same evidence demotes a date stamped complete under the old rule.
    later = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, ("complete", 1.0))
    assert later.data_quality == "partial" and not later.kept


def test_trip_update_leg_without_any_evidence_fails_only_a_first_stamp(pg_session):
    """No state and no replay manifest: a first stamp has no evidence for the
    feed and is partial; a date that already carries a stamp (legacy era,
    before the manifest existed) keeps it."""
    _full_vp(pg_session, TEST_DATE)

    fresh = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, None)
    assert fresh.data_quality == "partial"
    assert fresh.reasons == (
        "trip_update not assessable at first stamp (no trip_update_state rows and no "
        "replay manifest entry for the date)",
    )

    kept = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, ("complete", 0.99))
    assert (kept.data_quality, kept.coverage_pct, kept.kept) == ("complete", 0.99, True)


def test_pruned_trip_update_state_with_manifest_is_kept(pg_session):
    """Rows were replayed (manifest row_count > 0) but no state is left: that
    is pruning, not an outage — the stored stamp and coverage are kept."""
    _full_vp(pg_session, TEST_DATE)
    _insert_tu_manifest(pg_session, TEST_DATE, files=3, rows_each=50_000)

    decision = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, ("complete", 1.0))

    assert not decision.trip_update_gap.assessable
    assert "state pruned" in decision.trip_update_gap.note
    assert (decision.data_quality, decision.coverage_pct, decision.kept) == ("complete", 1.0, True)


def test_vp_manifest_distinguishes_empty_pruned_and_remnant_days(pg_session):
    """VP per UTC day against ``vp_archive_loaded_files``: files loaded but
    empty → a real silence (assessed); rows fully or partly deleted after
    loading (fewer rows than manifested) → not assessable, stamp kept."""
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=1440)

    # Loaded-but-empty files for both UTC days: the feed delivered nothing.
    _manifest_vp_days(pg_session, TEST_DATE)
    empty = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, ("complete", 1.0))
    assert empty.vehicle_position_gap.assessable
    assert empty.data_quality == "partial"
    assert empty.reasons[0].startswith("vehicle_position gap 1140 min")

    # Now the days were loaded with rows (manifest says 500 each) and a
    # cleanup left only a remnant behind: not assessable, not a gap.
    pg_session.execute(text("UPDATE vp_archive_loaded_files SET row_count = 500"))
    _insert_vehicle_position_minutes(pg_session, TEST_DATE, minute_count=1440, step_minutes=97)
    remnant = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, ("complete", 1.0))
    assert not remnant.vehicle_position_gap.assessable
    assert "pruned" in remnant.vehicle_position_gap.note
    assert (remnant.data_quality, remnant.kept) == ("complete", True)


def test_rederived_old_date_is_assessed_normally(pg_session):
    """``refresh_by_day --date D`` reloads VP and replays TU before deriving,
    so an old date with a prior stamp is re-assessed on full evidence (a
    real gap demotes it; nothing is kept)."""
    _full_vp(pg_session, TEST_DATE)
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=1440, skip=(600, 799))
    _insert_tu_manifest(pg_session, TEST_DATE, files=4, rows_each=10_000)

    decision = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, ("complete", 1.0))

    assert decision.coverage_measured and not decision.kept
    assert decision.data_quality == "partial"
    assert len(decision.reasons) == 1
    assert decision.reasons[0].startswith("trip_update gap 201 min")


def test_trip_update_gap_query_keys_on_the_dates_own_rows(pg_session):
    """A neighbouring date's rows polled inside D's gap must not fill it:
    D's own rows have a 201-minute hole that D+1's rows (service_date D+1)
    cover by clock time. Dropping ``service_date = :sd`` from the gap query
    would hide the outage."""
    _full_vp(pg_session, TEST_DATE)
    _insert_trip_update_state_minutes(pg_session, TEST_DATE, minute_count=1440, skip=(600, 799))
    _insert_trip_update_state_minutes(
        pg_session,
        TEST_DATE,
        minute_count=200,
        offset_minutes=600,
        state_service_date=TEST_DATE + timedelta(days=1),
    )

    decision = assess_data_quality(pg_session, TEST_DATE, 0.80, EASTERN_TZ, None)

    assert decision.trip_update_gap.longest_gap_min == pytest.approx(201.0)
    assert decision.data_quality == "partial"


# ---------------------------------------------------------------------------
# Issue #304: a feed that files post-midnight trips under the next day
# ---------------------------------------------------------------------------

NEXT_DATE = TEST_DATE + timedelta(days=1)
NEXT_DAY_POLICY = CompletenessPolicy(post_midnight_filed_next_day=True)


def _healthy_day(db, tu_skip: tuple[int, int] | None = None) -> None:
    """Full VP and trip-update data for TEST_DATE; ``tu_skip`` leaves a feed outage."""
    _full_vp(db, TEST_DATE)
    _insert_trip_update_state_minutes(db, TEST_DATE, minute_count=1440, skip=tu_skip)


def _mark_derived(db, service_date: date) -> None:
    """Set ``derived_at`` on a date's state rows, as its trip-update derive would."""
    db.execute(
        text("UPDATE trip_update_state SET derived_at = :now WHERE service_date = :sd"),
        {"now": datetime(2099, 12, 31), "sd": service_date},
    )
    db.flush()


def _next_day_state(db, derived: bool) -> None:
    """Two NEXT_DATE state rows polled outside TEST_DATE, marked derived if ``derived``."""
    _insert_trip_update_state_minutes(db, NEXT_DATE, minute_count=2, offset_minutes=720)
    if derived:
        _mark_derived(db, NEXT_DATE)


def _assess(db, prior=None, policy=NEXT_DAY_POLICY):
    """Assess TEST_DATE at the flat threshold in Eastern time."""
    return assess_data_quality(db, TEST_DATE, 0.80, EASTERN_TZ, prior, policy)


@pytest.mark.parametrize("next_state", ["absent", "underived", "derived"])
@pytest.mark.parametrize("prior", [None, ("complete", 0.5), ("partial", 0.5)])
def test_next_day_leg_off_ignores_next_day_state(pg_session, next_state, prior):
    """Without the flag (WMATA) the next day's state never affects the stamp."""
    _healthy_day(pg_session)
    if next_state != "absent":
        _next_day_state(pg_session, derived=next_state == "derived")

    decision = _assess(pg_session, prior, WMATA.completeness)

    assert (decision.data_quality, decision.kept) == ("complete", False)
    assert decision.post_midnight is None
    assert "post-midnight" not in decision.describe()


@pytest.mark.parametrize("prior", [None, ("complete", 0.5), ("partial", 0.5)])
def test_next_day_derived_passes(pg_session, prior):
    """A derived next day passes the leg, promoting a provisional ``partial``."""
    _healthy_day(pg_session)
    _next_day_state(pg_session, derived=True)

    decision = _assess(pg_session, prior)

    assert (decision.data_quality, decision.kept) == ("complete", False)
    assert decision.post_midnight.assessable and decision.post_midnight.derived
    assert not decision.reasons


@pytest.mark.parametrize("prior", [None, ("complete", 0.5), ("partial", 0.5)])
def test_next_day_replayed_but_underived_is_partial(pg_session, prior):
    """Next-day state that was never derived is an assessed failure."""
    _healthy_day(pg_session)
    _next_day_state(pg_session, derived=False)

    decision = _assess(pg_session, prior)

    assert (decision.data_quality, decision.kept) == ("partial", False)
    assert decision.coverage_measured and decision.coverage_pct == pytest.approx(1.0)
    assert len(decision.reasons) == 1
    assert f"provisional until {NEXT_DATE} is derived" in decision.reasons[0]
    assert "post-midnight" in decision.describe()


def test_next_day_absent_first_stamp_is_partial(pg_session):
    """The newest day, never stamped: no next-day evidence, so ``partial``."""
    _healthy_day(pg_session)

    decision = _assess(pg_session)

    assert decision.data_quality == "partial"
    assert len(decision.reasons) == 1
    assert f"provisional until {NEXT_DATE} is derived" in decision.reasons[0]
    assert any(n.startswith("post_midnight") for n in decision.not_assessed)


@pytest.mark.parametrize("stamp", ["complete", "partial"])
def test_next_day_absent_keeps_prior_but_remeasures_coverage(pg_session, stamp):
    """Missing next-day state never changes a stamp, and is not a coverage input."""
    _healthy_day(pg_session)

    decision = _assess(pg_session, (stamp, 0.5))

    assert (decision.data_quality, decision.kept) == (stamp, True)
    assert decision.coverage_measured and decision.coverage_pct == pytest.approx(1.0)
    assert not decision.reasons
    assert not decision.post_midnight.assessable
    assert not any(n.startswith("coverage") for n in decision.not_assessed)


def test_next_day_absent_with_pruned_own_state_keeps_stored_coverage(pg_session):
    """Historical date with all state gone: stamp and stored coverage are both kept."""
    _full_vp(pg_session, TEST_DATE)

    decision = _assess(pg_session, ("complete", 0.97))

    assert (decision.data_quality, decision.coverage_pct, decision.kept) == ("complete", 0.97, True)
    assert not decision.coverage_measured


def test_feed_gap_still_partial_after_next_day_derives(pg_session):
    """A derived next day does not excuse a real feed outage on the date itself."""
    _healthy_day(pg_session, tu_skip=(600, 799))
    _next_day_state(pg_session, derived=True)

    decision = _assess(pg_session, ("partial", 0.5))

    assert decision.data_quality == "partial"
    assert len(decision.reasons) == 1
    assert decision.reasons[0].startswith("trip_update gap 201 min")


def test_provisional_date_promotes_in_both_rollups(pg_session, monkeypatch):
    """D is stamped ``partial``, D+1 derives, re-aggregating D stamps both tables ``complete``."""
    from src.models import RouteMetricsDailyOverlay, SystemMetricsDaily
    from src.route_metrics_overlay import upsert_route_metrics_for_date
    from src.system_metrics import upsert_system_metrics_for_date

    iso = TEST_DATE.isoformat()
    monkeypatch.setattr(
        "src.system_metrics.compute_system_metrics_for_date",
        lambda *args, **kwargs: {
            "otp_percentage": None,
            "service_delivered_ratio": None,
            "ewt_seconds": None,
            "swt_seconds": None,
            "bunching_rate": None,
        },
    )
    monkeypatch.setattr(
        "src.route_metrics_overlay.compute_route_metrics_overlay_for_date",
        lambda *args, **kwargs: [{"route_id": "R304", "service_date": iso, "day_type": "weekday"}],
    )

    def _stamps() -> tuple[str, str]:
        """Re-aggregate TEST_DATE and return the (system, overlay) stamps."""
        for upsert in (upsert_system_metrics_for_date, upsert_route_metrics_for_date):
            upsert(pg_session, TEST_DATE, gap_policy=NEXT_DAY_POLICY)
        pg_session.flush()
        system = pg_session.get(SystemMetricsDaily, iso)
        (overlay,) = (
            pg_session.query(RouteMetricsDailyOverlay)
            .filter(RouteMetricsDailyOverlay.service_date == iso)
            .all()
        )
        return system.data_quality, overlay.data_quality

    _healthy_day(pg_session)
    assert _stamps() == ("partial", "partial")
    _next_day_state(pg_session, derived=True)
    assert _stamps() == ("complete", "complete")


@pytest.mark.parametrize("next_day_has_runs", [True, False])
def test_rollups_keep_complete_without_next_day_state_only_with_its_runs(
    pg_session, monkeypatch, next_day_has_runs
):
    """A re-derived pruned date whose next day has no state and no runs lacks its tail."""
    from src.models import RouteMetricsDailyOverlay, Run, SystemMetricsDaily
    from src.route_metrics_overlay import upsert_route_metrics_for_date
    from src.system_metrics import upsert_system_metrics_for_date

    iso = TEST_DATE.isoformat()
    monkeypatch.setattr(
        "src.system_metrics.compute_system_metrics_for_date",
        lambda *args, **kwargs: dict.fromkeys(
            (
                "otp_percentage",
                "service_delivered_ratio",
                "ewt_seconds",
                "swt_seconds",
                "bunching_rate",
            )
        ),
    )
    monkeypatch.setattr(
        "src.route_metrics_overlay.compute_route_metrics_overlay_for_date",
        lambda *args, **kwargs: [{"route_id": "R304", "service_date": iso, "day_type": "weekday"}],
    )
    _healthy_day(pg_session)
    pg_session.add(SystemMetricsDaily(service_date=iso, data_quality="complete", coverage_pct=1.0))
    pg_session.add(
        RouteMetricsDailyOverlay(
            route_id="R304",
            service_date=iso,
            day_type="weekday",
            data_quality="complete",
            coverage_pct=1.0,
        )
    )
    if next_day_has_runs:
        pg_session.add(
            Run(
                service_date=NEXT_DATE.isoformat(),
                trip_id="t304",
                route_id="R304",
                direction_id=0,
                source="trip_update",
            )
        )
    pg_session.flush()

    # The assessment itself (what the restamp tool uses) keeps the stamp.
    assert _assess(pg_session, ("complete", 1.0)).data_quality == "complete"
    for upsert in (upsert_system_metrics_for_date, upsert_route_metrics_for_date):
        upsert(pg_session, TEST_DATE, gap_policy=NEXT_DAY_POLICY)
    pg_session.flush()

    expected = "complete" if next_day_has_runs else "partial"
    assert pg_session.get(SystemMetricsDaily, iso).data_quality == expected
    overlay = (
        pg_session.query(RouteMetricsDailyOverlay)
        .filter(RouteMetricsDailyOverlay.service_date == iso)
        .one()
    )
    assert overlay.data_quality == expected

"""Period scorecard generator (issue #267): aggregation, exclusion and read-only rules.

All tests run against the in-memory SQLite ``db_session`` fixture; nothing
touches a real database.
"""

import copy
import json
import os
import subprocess
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import event

import scripts.generate_scorecard as cli
from src import scorecard as sc
from src.models import (
    Calendar,
    CalendarDate,
    GTFSSnapshot,
    Route,
    RouteMetricsDailyOverlay,
    SystemMetricsDaily,
    Trip,
)

START = date(2026, 10, 1)  # Thursday
END = date(2026, 10, 4)  # Sunday
GENERATED = datetime(2026, 11, 25, 12, 0, 0)


def _sys_row(
    service_date: str, otp=None, sd=None, ewt=None, swt=None, bun=None, quality="complete"
):
    """Build a system_metrics_daily row."""
    return SystemMetricsDaily(
        service_date=service_date,
        otp_percentage=otp,
        service_delivered_ratio=sd,
        ewt_seconds=ewt,
        swt_seconds=swt,
        bunching_rate=bun,
        data_quality=quality,
        coverage_pct=1.0 if quality == "complete" else 0.4,
        computed_at=datetime(2026, 11, 2, 0, 0),
    )


def _overlay(
    route_id: str,
    service_date: str,
    *,
    early=0,
    on_time=0,
    late=0,
    sched=0,
    deliv=0,
    obs=(0.0, 0.0, 0),
    sch=(0.0, 0.0, 0),
    bun=(0, 0),
    quality="complete",
):
    """Build a route_metrics_daily_overlay row; obs/sch are (sum_h, sum_h_sq, n)."""
    return RouteMetricsDailyOverlay(
        route_id=route_id,
        service_date=service_date,
        day_type="weekday",
        otp_origin_early=0,
        otp_origin_on_time=0,
        otp_origin_late=0,
        otp_destination_early=0,
        otp_destination_on_time=0,
        otp_destination_late=0,
        otp_all_early=early,
        otp_all_on_time=on_time,
        otp_all_late=late,
        scheduled_trips=sched,
        delivered_trips=deliv,
        ewt_obs_sum_h=obs[0],
        ewt_obs_sum_h_sq=obs[1],
        ewt_n_observed_headways=obs[2],
        ewt_sched_sum_h=sch[0],
        ewt_sched_sum_h_sq=sch[1],
        ewt_n_scheduled_headways=sch[2],
        bunching_count=bun[0],
        bunching_total_headways=bun[1],
        data_quality=quality,
        computed_at=datetime(2026, 11, 2, 0, 0),
    )


def _bundle(early, on_time, late, sched=0, deliv=0, obs=(0.0, 0.0, 0), sch=(0.0, 0.0, 0)):
    """Hydrated overlay bundle for in-memory pooling tests."""
    from api.aggregations import _hydrate_overlay_row

    return _hydrate_overlay_row(
        _overlay(
            "R",
            "2026-10-01",
            early=early,
            on_time=on_time,
            late=late,
            sched=sched,
            deliv=deliv,
            obs=obs,
            sch=sch,
        )
    )


# ---------------------------------------------------------------------------
# Exclusion and mean-of-days rules
# ---------------------------------------------------------------------------


@pytest.mark.smoke
def test_exclusion_reason_covers_missing_partial_null_and_included():
    """Missing row, non-complete stamp and null metric are each named; complete counts."""
    assert sc.exclusion_reason(None, "otp") == "missing"
    assert sc.exclusion_reason({"data_quality": "partial", "otp": 60.0}, "otp") == "partial"
    assert sc.exclusion_reason({"data_quality": "complete", "otp": None}, "otp") == "null"
    assert sc.exclusion_reason({"data_quality": "complete", "otp": 60.0}, "otp") is None


@pytest.mark.smoke
def test_summarize_is_mean_of_included_days_and_lists_exclusions():
    """Partial, missing and null days are excluded from the mean and listed with reasons."""
    dates = sc.period_dates(START, END)
    rows = {
        "2026-10-01": {"data_quality": "complete", "otp": 60.0},
        "2026-10-02": {"data_quality": "complete", "otp": 70.0},
        "2026-10-03": {"data_quality": "partial", "otp": 10.0},
        # 2026-10-04 missing entirely
    }
    s = sc.summarize_daily_metric(dates, rows, "otp")
    assert s["mean"] == pytest.approx(65.0)
    assert s["n_days"] == 4
    assert s["n_days_included"] == 2
    assert s["coverage"] == pytest.approx(0.5)
    assert s["excluded"] == [
        {"date": "2026-10-03", "reason": "partial"},
        {"date": "2026-10-04", "reason": "missing"},
    ]
    assert s["min"] == {"value": 60.0, "date": "2026-10-01"}
    assert s["max"] == {"value": 70.0, "date": "2026-10-02"}

    rows["2026-10-02"]["ewt"] = None
    rows["2026-10-01"]["ewt"] = 120.0
    e = sc.summarize_daily_metric(dates, rows, "ewt")
    assert e["mean"] == pytest.approx(120.0)
    assert {"date": "2026-10-02", "reason": "null"} in e["excluded"]


@pytest.mark.smoke
def test_summarize_with_no_included_days_is_all_none():
    """No eligible day -> every statistic None, not zero."""
    s = sc.summarize_daily_metric(sc.period_dates(START, START), {}, "otp")
    assert s["mean"] is None and s["median"] is None and s["min"] is None
    assert s["n_days_included"] == 0


@pytest.mark.smoke
def test_period_dates_rejects_reversed_period():
    """End before start is an error, not an empty period."""
    with pytest.raises(ValueError):
        sc.period_dates(END, START)


@pytest.mark.smoke
def test_day_type_split_uses_calendar_weekday():
    """Thu/Fri are weekday, Sat and Sun get their own means."""
    rows = {
        "2026-10-01": {"data_quality": "complete", "otp": 60.0},
        "2026-10-02": {"data_quality": "complete", "otp": 62.0},
        "2026-10-03": {"data_quality": "complete", "otp": 70.0},
        "2026-10-04": {"data_quality": "complete", "otp": 80.0},
    }
    split = sc.day_type_split(sc.period_dates(START, END), rows)
    assert split["weekday"]["otp"] == {"mean": 61.0, "n_days_included": 2, "n_days": 2}
    assert split["saturday"]["otp"]["mean"] == 70.0
    assert split["sunday"]["otp"]["mean"] == 80.0


@pytest.mark.smoke
def test_flag_outliers_flags_extreme_day_but_not_weekend_shift():
    """A one-day spike is flagged; a weekend level shift is not (grouped by day type)."""
    values = {f"2026-10-{d:02d}": 100.0 + (d % 3) for d in range(1, 11)}
    values["2026-10-05"] = 1000.0
    assert [f["date"] for f in sc.flag_outliers(values)] == ["2026-10-05"]

    shifted = {"a": 10.0, "b": 11.0, "c": 10.5, "d": 10.2, "s1": 50.0, "s2": 51.0}
    groups = {"a": "w", "b": "w", "c": "w", "d": "w", "s1": "s", "s2": "s"}
    assert sc.flag_outliers(shifted, groups) == []
    assert sc.flag_outliers({"a": 1.0, "b": 1.0, "c": 1.0}) == []  # MAD 0
    assert sc.flag_outliers({"a": 1.0, "b": 9.0}) == []  # too few values


# ---------------------------------------------------------------------------
# Pooling and rankings
# ---------------------------------------------------------------------------


@pytest.mark.smoke
def test_route_figures_are_pooled_not_mean_of_days():
    """Day 1 1/10 on time, day 2 90/100 -> pooled 91/110 (82.7%), not mean 50%."""
    bundles = {
        "2026-10-01": {"R": _bundle(0, 1, 9, sched=10, deliv=5)},
        "2026-10-02": {"R": _bundle(0, 90, 10, sched=100, deliv=100)},
    }
    pooled = sc.pool_route_metrics(bundles)["R"]
    assert pooled["otp_all_pct"] == pytest.approx(91 * 100 / 110, abs=0.01)
    assert pooled["otp_n"] == 110
    assert pooled["service_delivered_ratio"] == pytest.approx(105 / 110, abs=1e-4)
    assert pooled["days_with_data"] == 2
    assert pooled["otp_median_day"] == pytest.approx(50.0)


@pytest.mark.smoke
def test_route_ewt_pooled_from_sufficient_statistics():
    """EWT pools sum(h) and sum(h^2) across days: AWT = sum h^2 / (2 sum h)."""
    # Day 1: two 600 s headways; day 2: one 1200 s headway. Scheduled 600 s x 3.
    bundles = {
        "2026-10-01": {"R": _bundle(0, 0, 0, obs=(1200.0, 720000.0, 2), sch=(1200.0, 720000.0, 2))},
        "2026-10-02": {"R": _bundle(0, 0, 0, obs=(1200.0, 1440000.0, 1), sch=(600.0, 360000.0, 1))},
    }
    pooled = sc.pool_route_metrics(bundles)["R"]
    awt = (720000.0 + 1440000.0) / (2 * 2400.0)
    swt = (720000.0 + 360000.0) / (2 * 1800.0)
    assert pooled["ewt_seconds"] == pytest.approx(awt - swt, abs=0.01)
    assert pooled["ewt_n_observed"] == 3


def _fields(otp=None, otp_n=0, deliv=0, ewt=None, ewt_n=0, cov=None):
    """Minimal pooled-route fields for ranking tests."""
    return {
        "otp_all_pct": otp,
        "otp_n": otp_n,
        "service_delivered_delivered": deliv,
        "service_delivered_scheduled": deliv,
        "service_delivered_ratio": 1.0 if deliv else None,
        "ewt_seconds": ewt,
        "ewt_n_observed": ewt_n,
        "ewt_coverage_ratio": cov,
        "days_with_data": 1,
        "otp_median_day": otp,
        "ewt_median_day": ewt,
    }


@pytest.mark.smoke
def test_rank_routes_applies_headline_rule_and_floors():
    """Frequent routes rank by EWT (low first), others by OTP (high first); thin routes aren't ranked."""
    big_otp = sc.ROUTE_OTP_MIN_OBSERVATIONS
    big_trips = sc.ROUTE_OTP_MIN_DELIVERED_TRIPS
    big_h = sc.ROUTE_EWT_MIN_OBSERVED_HEADWAYS
    metrics = {
        "F1": _fields(otp=50, otp_n=big_otp, deliv=big_trips, ewt=60, ewt_n=big_h, cov=0.9),
        "F2": _fields(otp=90, otp_n=big_otp, deliv=big_trips, ewt=300, ewt_n=big_h, cov=0.9),
        "F3": _fields(ewt=10, ewt_n=big_h, cov=0.2),  # coverage below floor
        "N1": _fields(otp=70, otp_n=big_otp, deliv=big_trips),
        "N2": _fields(otp=95, otp_n=big_otp, deliv=big_trips),
        "N3": _fields(otp=99, otp_n=10, deliv=5),  # thin: would top the list
    }
    names = {"F1": {"short_name": "F1", "long_name": "First"}}
    r = sc.rank_routes(metrics, frozenset({"F1", "F2", "F3", "F4"}), names, top_n=1)

    freq = r["frequent"]
    assert [e["route_id"] for e in freq["best"]] == ["F1"]
    assert [e["route_id"] for e in freq["worst"]] == ["F2"]
    assert freq["below_floor"] == ["F3"]
    assert freq["no_data"] == ["F4"]
    assert freq["best"][0]["route_long_name"] == "First"
    assert freq["worst"][0]["in_current_gtfs"] is False

    other = r["non_frequent"]
    assert [e["route_id"] for e in other["best"]] == ["N2"]
    assert [e["route_id"] for e in other["worst"]] == ["N1"]
    assert other["below_floor"] == ["N3"]


@pytest.mark.smoke
def test_best_and_worst_never_repeat_a_route():
    """With fewer eligible routes than 2 x top_n, the lists split instead of overlapping."""
    ranked = [{"route_id": x} for x in "ABC"]
    best, worst = sc._best_and_worst(ranked, 5)
    assert [e["route_id"] for e in best] == ["A", "B", "C"]
    assert worst == []
    best, worst = sc._best_and_worst(ranked, 2)
    assert [e["route_id"] for e in best] == ["A", "B"]
    assert [e["route_id"] for e in worst] == ["C"]


# ---------------------------------------------------------------------------
# End to end against SQLite
# ---------------------------------------------------------------------------


def _seed(session):
    """Seed 4 days of system rows, overlay rows, routes and one GTFS snapshot.

    10/03 is partial (excluded everywhere); 10/04 has a null EWT. Overlay
    rows are consistent with the stored system values on the complete dates.
    """
    session.add(GTFSSnapshot(snapshot_id=7, snapshot_date=datetime(2026, 9, 1), feed_version="FV7"))
    session.flush()
    session.add(
        Calendar(
            service_id="ALL",
            monday=1,
            tuesday=1,
            wednesday=1,
            thursday=1,
            friday=1,
            saturday=1,
            sunday=1,
            start_date="20260901",
            end_date="20261231",
            snapshot_id=7,
            valid_from=datetime(2026, 9, 1),
            is_current=True,
        )
    )
    session.add(
        CalendarDate(
            service_id="ALL",
            date="20261002",
            exception_type=2,
            snapshot_id=7,
            valid_from=datetime(2026, 9, 1),
            is_current=True,
        )
    )
    for rid in ("D50", "X99"):
        session.add(
            Route(
                route_id=rid,
                route_short_name=rid,
                route_long_name=f"{rid} long",
                route_type="3",
                snapshot_id=7,
                is_current=True,
            )
        )
    # System rows: OTP 60 / 80 complete, 10/03 partial, 10/04 complete with null EWT.
    session.add_all(
        [
            _sys_row("2026-10-01", otp=60.0, sd=0.5, ewt=0.0, swt=300.0, bun=0.1),
            _sys_row("2026-10-02", otp=80.0, sd=1.0, ewt=0.0, swt=300.0, bun=0.0),
            _sys_row(
                "2026-10-03", otp=5.0, sd=0.1, ewt=999.0, swt=300.0, bun=0.9, quality="partial"
            ),
            _sys_row("2026-10-04", otp=70.0, sd=0.75, ewt=None, swt=None, bun=None),
        ]
    )
    sched = (6000.0, 3600000.0, 10)  # ten 600 s scheduled headways -> SWT 300
    session.add_all(
        [
            # 10/01: 60/100 on time, 50/100 delivered, bunching 1/10.
            _overlay(
                "D50",
                "2026-10-01",
                on_time=30,
                late=20,
                sched=50,
                deliv=25,
                obs=sched,
                sch=sched,
                bun=(1, 5),
            ),
            _overlay(
                "X99",
                "2026-10-01",
                on_time=30,
                late=20,
                sched=50,
                deliv=25,
                obs=sched,
                sch=sched,
                bun=(0, 5),
            ),
            # 10/02: 80/100 on time, all delivered.
            _overlay(
                "D50",
                "2026-10-02",
                on_time=40,
                late=10,
                sched=50,
                deliv=50,
                obs=sched,
                sch=sched,
                bun=(0, 5),
            ),
            _overlay(
                "X99",
                "2026-10-02",
                on_time=40,
                late=10,
                sched=50,
                deliv=50,
                obs=sched,
                sch=sched,
                bun=(0, 5),
            ),
            # 10/03 partial date: must not reach any pooled figure.
            _overlay("D50", "2026-10-03", early=1000, sched=1000, quality="partial"),
            # 10/04: 70/100 on time, 75/100 delivered, no headways.
            _overlay("D50", "2026-10-04", on_time=35, late=15, sched=50, deliv=40),
            _overlay("X99", "2026-10-04", on_time=35, late=15, sched=50, deliv=35),
        ]
    )
    session.commit()


@pytest.mark.smoke
def test_build_scorecard_end_to_end(db_session):
    """Headline means exclude the partial day; pooled figures and rankings skip it too."""
    _seed(db_session)
    annotations = {
        "routes": [],
        "dates": [{"agency": "wmata", "date": "2026-10-02", "issue": "#999", "note": "test"}],
    }
    card = sc.build_scorecard(
        {"wmata": db_session, "sfmta": db_session},
        START,
        END,
        generated_at_utc=GENERATED,
        annotations=annotations,
        provenance={
            "git_commit": "abc123",
            "git_dirty_paths": [],
            "source_sha256": {"src/scorecard.py": "0" * 64},
            "source_digest": "1" * 64,
        },
    )
    json.dumps(card)  # fully JSON-serializable

    w = card["agencies"]["wmata"]
    assert card["peers"] == ["sfmta"]
    assert w["n_days_complete"] == 3
    assert w["metrics"]["otp"]["mean"] == pytest.approx(70.0)  # (60+80+70)/3, 10/03 out
    assert w["metrics"]["otp"]["excluded"] == [{"date": "2026-10-03", "reason": "partial"}]
    assert {"date": "2026-10-04", "reason": "null"} in w["metrics"]["ewt"]["excluded"]
    assert w["metrics"]["ewt"]["n_days_included"] == 2

    cc = w["pooled_crosscheck"]
    assert cc["pooled"]["otp"] == pytest.approx(210 * 100 / 300)
    assert cc["pooled"]["service_delivered"] == pytest.approx(225 / 300)
    assert cc["consistency"]["dates_checked"] == 3
    assert cc["consistency"]["dates_matching"] == 3, cc["consistency"]["mismatches"]

    assert w["gtfs_feed_versions"][0]["feed_version"] == "FV7"
    assert w["gtfs_feed_versions"][0]["dates"] == [
        "2026-10-01",
        "2026-10-02",
        "2026-10-03",
        "2026-10-04",
    ]
    # 10/02's only service is removed, yet service was observed: the feed did not
    # cover the date -> pattern unknown, listed, NOT holiday-type, split untouched.
    patterns = w["service_pattern_dates"]
    assert [(p["date"], p["kind"], p["holiday_type"]) for p in patterns] == [
        ("2026-10-02", "feed_not_covering", False)
    ]
    weekday = w["day_types"]["weekday"]
    assert weekday["holiday_type_dates"] == []
    assert weekday["excluding_holiday_type"] is None
    assert w["known_issues"][0]["issue"] == "#999"
    assert w["robustness"]["otp"]["median_day"] == pytest.approx(70.0)

    ranks = w["routes"]["rankings"]
    # D50 is on the real frequent list; with tiny test volumes it falls below the floor.
    assert "D50" in ranks["frequent"]["below_floor"]
    assert "X99" in ranks["non_frequent"]["below_floor"]
    assert "routes" not in card["agencies"]["sfmta"]  # peers are headline only
    assert card["caveats"]

    md = sc.render_markdown(card)
    assert "70.0% (median day 70.0%; 3 days)" in md
    assert "2026-10-03 (partial; coverage 40.0%)" in md
    assert "feed_version FV7" in md
    assert "Comparability caveats" in md
    assert "2026-10-02 (weekday: schedule pattern unknown" in md
    assert "may not be reachable after a squash merge" in md
    assert "Known issue for 2026-10-02 (hand-entered annotation): test (#999)" in md
    assert "sha256 `1111111111111111` over 1 files" in md
    # Issue #269: the EWT long-gap rule is stated in the Method section.
    assert card["method"]["ewt_max_headway_sec"] == 7200
    assert "any headway longer than 120 minutes, observed or scheduled" in md
    assert "When the trips did not run it still shows in service delivered" in md
    # Seeded rows were computed 2026-11-02, before the rule: both agencies are
    # uniformly old-method, which the report says instead of claiming the rule.
    assert w["ewt_method"]["status"] == "old"
    assert w["ewt_method"]["old_method_dates"] == ["2026-10-01", "2026-10-02"]
    assert f"{w['display_name']}: 0 of 2 dates" in md
    assert "all 2 excess-wait-time dates were computed before the 120-minute" in md
    assert card["comparison"]["sfmta"]["ewt"]["method_comparable"] is True
    # A scorecard JSON generated before the rule re-renders without claiming it.
    del card["method"]["ewt_max_headway_sec"]
    assert "any headway longer than" not in sc.render_markdown(card)


def _ewt_cov(status: str, capped: list[str], old: list[str]) -> dict:
    """An `ewt_method` coverage block for comparability / rendering tests."""
    return {
        "rule_since_utc": "2026-11-26T06:00:00",
        "status": status,
        "n_dates": len(capped) + len(old),
        "capped_dates": capped,
        "old_method_dates": old,
    }


@pytest.mark.smoke
def test_ewt_method_coverage_classifies_by_computed_at(db_session):
    """A date is capped only when its system row and every overlay row postdate the rule."""
    after = sc.EWT_LONG_GAP_RULE_SINCE_UTC + timedelta(hours=1)
    before = sc.EWT_LONG_GAP_RULE_SINCE_UTC - timedelta(hours=1)
    rows = {}
    for iso, sys_at, ov_at in [
        ("2026-10-01", after, after),  # capped
        ("2026-10-02", after, before),  # an overlay row is old -> old
        ("2026-10-03", before, after),  # system row is old -> old
    ]:
        db_session.add(_sys_row(iso, ewt=10.0))
        ov = _overlay("D50", iso)
        ov.computed_at = ov_at
        db_session.add(ov)
        rows[iso] = {"computed_at": sys_at}
    db_session.flush()
    dates = [date(2026, 10, d) for d in (1, 2, 3, 4)]
    summary = {"excluded": [{"date": "2026-10-04", "reason": "missing"}]}
    cov = sc.ewt_method_coverage(db_session, dates, rows, summary)
    assert cov["status"] == "mixed"
    assert cov["capped_dates"] == ["2026-10-01"]
    assert cov["old_method_dates"] == ["2026-10-02", "2026-10-03"]
    assert cov["n_dates"] == 3


@pytest.mark.smoke
def test_ewt_methods_comparable_truth_table():
    """Only uniformly-capped or uniformly-old pairs compare; mixed or differing never do."""
    capped = _ewt_cov("capped", ["2026-10-01"], [])
    old = _ewt_cov("old", [], ["2026-10-01"])
    mixed = _ewt_cov("mixed", ["2026-10-01"], ["2026-10-02"])
    assert sc.ewt_methods_comparable(capped, capped)
    assert sc.ewt_methods_comparable(old, old)
    assert not sc.ewt_methods_comparable(capped, old)
    assert not sc.ewt_methods_comparable(mixed, mixed)
    assert not sc.ewt_methods_comparable(capped, mixed)
    assert sc.ewt_methods_comparable(None, capped)  # older JSON


def test_mixed_ewt_method_feeds_not_a_finding_and_lists_dates(db_session):
    """A peer whose period mixes methods makes the EWT comparison 'not a finding'."""
    _seed(db_session)
    card = sc.build_scorecard(
        {"wmata": db_session, "sfmta": db_session},
        START,
        END,
        generated_at_utc=GENERATED,
        annotations={"routes": [], "dates": []},
    )
    card["agencies"]["wmata"]["ewt_method"] = _ewt_cov("capped", ["2026-10-01", "2026-10-02"], [])
    card["agencies"]["sfmta"]["ewt_method"] = _ewt_cov("mixed", ["2026-10-02"], ["2026-10-01"])
    card["comparison"] = sc.compare_direction(card["agencies"], "wmata")
    comp = card["comparison"]["sfmta"]["ewt"]
    assert comp["method_comparable"] is False
    assert comp["direction_robust"] is False
    # Other metrics are untouched by the EWT method check.
    assert card["comparison"]["sfmta"]["otp"]["method_comparable"] is True
    md = sc.render_markdown(card)
    peer = card["agencies"]["sfmta"]["display_name"]
    assert "were not all computed under the same method" in md
    assert f"- {peer}: 1 of 2 excess-wait-time dates were computed before" in md
    assert "(2026-10-01)" in md
    assert f"{peer}: 1 of 2 dates (the rest predate the rule" in md


def _mixed_card(db_session) -> dict:
    """A seeded scorecard whose peer (sfmta) has a mixed EWT period: 10/01 old, 10/02 capped.

    The peer's 10/01 EWT is also flagged unusual and its robustness note is
    forced on, so every mixed-method marker has something to attach to.
    """
    _seed(db_session)
    card = sc.build_scorecard(
        {"wmata": db_session, "sfmta": db_session},
        START,
        END,
        generated_at_utc=GENERATED,
        annotations={"routes": [], "dates": []},
    )
    card["agencies"]["wmata"]["ewt_method"] = _ewt_cov("capped", ["2026-10-01", "2026-10-02"], [])
    peer = card["agencies"]["sfmta"]
    cov = _ewt_cov("mixed", ["2026-10-02"], ["2026-10-01"])
    cov["means_by_method"] = {
        "capped": {"n_days": 1, "mean": 80.0},
        "old": {"n_days": 1, "mean": 170.0},
    }
    peer["ewt_method"] = cov
    peer["metrics"]["ewt"]["flagged_days"] = [{"date": "2026-10-01", "value": 371.0}]
    peer["robustness"]["ewt"].update(
        {"moved": True, "flagged_dates": ["2026-10-01"], "mean_excluding_flagged": 100.0}
    )
    card["comparison"] = sc.compare_direction(card["agencies"], "wmata")
    return card


def test_mixed_ewt_method_marks_every_ewt_figure(db_session):
    """A mixed-method agency's EWT figures outside the Summary say so (issue #275 review).

    The KPI row, the day-type row, the unusual-day list, the robustness
    note and the daily table each carry a marker; only old-method dates
    get the dagger; per-method counts and means appear under the KPI table.
    """
    card = _mixed_card(db_session)
    md = sc.render_markdown(card)
    peer = card["agencies"]["sfmta"]["display_name"]
    label = (
        "Excess wait time (frequent service) (mixed method, see Summary; not like-for-like "
        "with WMATA Metrobus, see Summary)"
    )
    assert f"| {label} | **" in md  # KPI row
    assert f"| {label} | " in md.split("By day type")[2]  # peer's day-type row
    assert (
        "Note: excess wait time mixes methods. Of its 2 dates, "
        "1 predate the 120-minute long-gap rule (mean of those days 2.83 min (170 s)) and "
        "1 are under it (mean of those days 1.33 min (80 s))." in md
    )
    assert "neither per-method mean is a headline figure" in md
    assert (
        "- Unusual days for Excess wait time (frequent service) (included in the mean; mixed "
        "method, see Summary): 2026-10-01 (6.18 min (371 s); old-method value, which may "
        "reflect long-gap inflation rather than service)" in md
    )
    assert f"{peer} excess wait time (frequent service): without its unusual days" in md
    # One variant is shown (no dominated routes), so the sentence says "This variant".
    assert "This variant mixes methods too (see the method coverage note below)." in md
    assert "Both variants" not in md
    peer_dq = md.split(f"### {peer}")[-1]
    rows = {line.split(" | ")[0].lstrip("| "): line for line in peer_dq.splitlines()}
    assert sc.OLD_METHOD_MARK in rows["2026-10-01"].split(" | ")[6]
    assert sc.OLD_METHOD_MARK not in rows["2026-10-02"]
    assert "Excess wait time computed before the 120-minute long-gap rule" in peer_dq
    assert "long-headway" not in md
    # The capped subject agency carries none of it.
    subject_dq = md.split("## Data quality")[1].split(f"### {peer}")[0]
    assert sc.OLD_METHOD_MARK not in subject_dq
    assert "mixed method" not in subject_dq


@pytest.mark.parametrize("status", ["capped", "old", "none", None])
def test_non_mixed_ewt_method_renders_like_no_block(db_session, status):
    """Capped, old, none or absent coverage renders the agency sections byte-identically.

    The mixed-method markers are driven only by a ``mixed`` status, so a
    WMATA-style all-capped section (and older JSON without the block) is
    unchanged.
    """
    _seed(db_session)
    card = sc.build_scorecard(
        {"wmata": db_session}, START, END, generated_at_utc=GENERATED, annotations=None
    )
    section = card["agencies"]["wmata"]
    bare = {k: v for k, v in section.items() if k != "ewt_method"}
    if status is None:
        section = bare
    else:
        section = {**bare, "ewt_method": _ewt_cov(status, ["2026-10-01"], ["2026-10-02"])}
    for render in (sc._render_headline, sc._render_day_types, sc._render_data_quality):
        assert render(section) == render(bare)


@pytest.mark.smoke
def test_ewt_method_coverage_means_by_method(db_session):
    """``means_by_method`` averages each method's stored daily system EWT."""
    after = sc.EWT_LONG_GAP_RULE_SINCE_UTC + timedelta(hours=1)
    before = sc.EWT_LONG_GAP_RULE_SINCE_UTC - timedelta(hours=1)
    rows = {
        "2026-10-01": {"computed_at": after, "ewt": 80.0},
        "2026-10-02": {"computed_at": before, "ewt": 150.0},
        "2026-10-03": {"computed_at": before, "ewt": 190.0},
    }
    dates = [date(2026, 10, d) for d in (1, 2, 3)]
    cov = sc.ewt_method_coverage(db_session, dates, rows, {"excluded": []})
    assert cov["status"] == "mixed"
    assert cov["means_by_method"] == {
        "capped": {"n_days": 1, "mean": 80.0},
        "old": {"n_days": 2, "mean": 170.0},
    }


@pytest.mark.smoke
def test_build_scorecard_issues_only_selects(db_session):
    """The generator never writes: every statement it issues is a SELECT."""
    _seed(db_session)
    statements: list[str] = []

    def _capture(conn, cursor, statement, parameters, context, executemany):
        """Record each SQL statement sent to the database."""
        statements.append(statement)

    engine = db_session.get_bind()
    event.listen(engine, "before_cursor_execute", _capture)
    try:
        sc.build_scorecard({"wmata": db_session}, START, END, generated_at_utc=GENERATED)
    finally:
        event.remove(engine, "before_cursor_execute", _capture)
    assert statements
    assert all(s.lstrip().upper().startswith("SELECT") for s in statements), [
        s for s in statements if not s.lstrip().upper().startswith("SELECT")
    ]
    assert not db_session.new and not db_session.dirty and not db_session.deleted


@pytest.mark.smoke
def test_cli_writes_markdown_and_json(tmp_path, monkeypatch):
    """The CLI writes both files; the JSON holds the headline figure the Markdown prints."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    from src.models import Base

    db_file = tmp_path / "scorecard.db"
    url = f"sqlite:///{db_file}"
    engine = create_engine(url)
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    _seed(session)
    session.close()
    engine.dispose()

    monkeypatch.setenv("DATABASE_URL", url)
    out = tmp_path / "reports"
    rc = cli.main(
        ["--start", "2026-10-01", "--end", "2026-10-04", "--no-compare", "--out", str(out)]
    )
    assert rc == 0
    card = json.loads((out / "scorecard_wmata_2026-10-01_2026-10-04.json").read_text())
    md = (out / "scorecard_wmata_2026-10-01_2026-10-04.md").read_text()
    assert card["agencies"]["wmata"]["metrics"]["otp"]["mean"] == pytest.approx(70.0)
    assert card["peers"] == [] and card["caveats"] == []
    assert sc.fmt_metric("otp", card["agencies"]["wmata"]["metrics"]["otp"]["mean"]) in md


@pytest.mark.smoke
def test_cli_rejects_reversed_period(tmp_path):
    """--end before --start exits non-zero without touching a database."""
    assert cli.main(["--start", "2026-10-04", "--end", "2026-10-01", "--out", str(tmp_path)]) == 2


@pytest.mark.smoke
def test_fmt_metric_units():
    """OTP is already a percent; ratios render as percents; waits as minutes and seconds."""
    assert sc.fmt_metric("otp", 67.84) == "67.8%"
    assert sc.fmt_metric("service_delivered", 0.9591) == "95.9%"
    assert sc.fmt_metric("bunching", 0.0384) == "3.8%"
    assert sc.fmt_metric("ewt", 173.0) == "2.88 min (173 s)"
    assert sc.fmt_metric("ewt", None) == "n/a"


# ---------------------------------------------------------------------------
# Review round 1: service patterns, dominance guard, clamp, filters, floors
# ---------------------------------------------------------------------------

_VALID_FROM = datetime(2026, 8, 1)
_WEEKDAY_FIELDS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")


def _cal(service_id: str, days: str, snapshot_id: int = 9) -> Calendar:
    """Calendar row active on the weekdays in ``days`` (letters from "MTWRFSU")."""
    flags = {f: int(c in days) for f, c in zip(_WEEKDAY_FIELDS, "MTWRFSU", strict=True)}
    return Calendar(
        service_id=service_id,
        start_date="20260801",
        end_date="20261231",
        snapshot_id=snapshot_id,
        valid_from=_VALID_FROM,
        is_current=True,
        **flags,
    )


def _cal_date(service_id: str, d: date, exception_type: int, snapshot_id: int = 9) -> CalendarDate:
    """calendar_dates row for ``d``."""
    return CalendarDate(
        service_id=service_id,
        date=d.strftime("%Y%m%d"),
        exception_type=exception_type,
        snapshot_id=snapshot_id,
        valid_from=_VALID_FROM,
        is_current=True,
    )


def _trips(session, service_id: str, n: int, snapshot_id: int = 9) -> None:
    """Add ``n`` trips for ``service_id``."""
    session.add_all(
        Trip(
            trip_id=f"{service_id}-{i}",
            route_id="R",
            service_id=service_id,
            snapshot_id=snapshot_id,
            valid_from=_VALID_FROM,
            is_current=True,
        )
        for i in range(n)
    )


def _october_snapshots(snapshot_id: int = 9) -> dict:
    """Map every October 2026 ISO date to ``snapshot_id``."""
    return {
        d.isoformat(): snapshot_id for d in sc.period_dates(date(2026, 10, 1), date(2026, 10, 31))
    }


@pytest.mark.smoke
def test_service_pattern_detects_additions_only_feed(db_session):
    """SFMTA-style feed: weekdays exist only as type-1 additions; 10/12 adds Saturday service."""
    db_session.add(GTFSSnapshot(snapshot_id=9, snapshot_date=_VALID_FROM, feed_version="AO"))
    db_session.flush()
    db_session.add_all([_cal("SAT", "S"), _cal("SUN", "U")])
    d = date(2026, 8, 1)
    while d <= date(2026, 12, 31):
        if d.weekday() < 5:
            service = "SAT" if d == date(2026, 10, 12) else "WK"
            db_session.add(_cal_date(service, d, 1))
        d += timedelta(days=1)
    _trips(db_session, "WK", 10)
    _trips(db_session, "SAT", 7)
    _trips(db_session, "SUN", 7)
    db_session.commit()

    out = sc.service_pattern_dates(db_session, _october_snapshots())
    assert len(out) == 1
    p = out[0]
    assert (p["date"], p["kind"], p["runs_as"], p["holiday_type"]) == (
        "2026-10-12",
        "other_day_type",
        "saturday",
        True,
    )
    assert p["usual_services"] == [["WK"]] and p["active_services"] == ["SAT"]


@pytest.mark.smoke
def test_service_pattern_separates_reduced_from_timetable_differs(db_session):
    """WMATA-style feed: a fewer-trips holiday is 'reduced'; a one-for-one swap is 'timetable_differs'."""
    db_session.add(GTFSSnapshot(snapshot_id=9, snapshot_date=_VALID_FROM, feed_version="W"))
    db_session.flush()
    db_session.add_all(
        [
            _cal("WD", "MTWRF"),
            _cal("SAT", "S"),
            _cal("SUN", "U"),
            _cal_date("WD", date(2026, 10, 12), 2),
            _cal_date("HOL", date(2026, 10, 12), 1),
            _cal_date("WD", date(2026, 10, 13), 2),
            _cal_date("SWAP", date(2026, 10, 13), 1),
            # The same alternate timetable three weeks later: scattered, not persistent.
            _cal_date("WD", date(2026, 11, 3), 2),
            _cal_date("SWAP", date(2026, 11, 3), 1),
        ]
    )
    _trips(db_session, "WD", 100)
    _trips(db_session, "HOL", 78)
    _trips(db_session, "SWAP", 99)
    _trips(db_session, "SAT", 70)
    _trips(db_session, "SUN", 60)
    db_session.commit()

    out = {p["date"]: p for p in sc.service_pattern_dates(db_session, _october_snapshots())}
    assert set(out) == {"2026-10-12", "2026-10-13"}
    assert out["2026-10-12"]["kind"] == "reduced" and out["2026-10-12"]["holiday_type"]
    assert out["2026-10-12"]["trip_ratio"] == pytest.approx(0.78)
    assert out["2026-10-13"]["kind"] == "timetable_differs"
    assert out["2026-10-13"]["holiday_type"] is False
    assert sc._describe_pattern(out["2026-10-13"]) == "timetable differs from the usual one"
    assert "reduced service, 78%" in sc._describe_pattern(out["2026-10-12"])


@pytest.mark.smoke
def test_day_type_split_with_excluded_and_holiday_days():
    """An excluded weekday drops out of n and the mean; a holiday-type date is footnoted."""
    rows = {
        "2026-10-01": {"data_quality": "complete", "otp": 60.0},
        "2026-10-02": {"data_quality": "partial", "otp": 10.0},
        "2026-10-05": {"data_quality": "complete", "otp": 70.0},
        "2026-10-06": {"data_quality": "complete", "otp": 80.0},
    }
    dates = [date(2026, 10, 1), date(2026, 10, 2), date(2026, 10, 5), date(2026, 10, 6)]
    split = sc.day_type_split(dates, rows, frozenset({"2026-10-05"}))
    wk = split["weekday"]
    assert wk["otp"] == {"mean": pytest.approx(70.0), "n_days_included": 3, "n_days": 4}
    assert wk["holiday_type_dates"] == ["2026-10-05"]
    assert wk["excluding_holiday_type"]["otp"] == {"mean": 70.0, "n_days_included": 2}
    assert split["saturday"]["excluding_holiday_type"] is None


@pytest.mark.smoke
def test_dominance_guard_withholds_route_from_ranking():
    """A route whose pooled EWT is ~11x its median day is listed, not ranked worst."""
    big_h = sc.ROUTE_EWT_MIN_OBSERVED_HEADWAYS
    big_otp = sc.ROUTE_OTP_MIN_OBSERVATIONS
    big_trips = sc.ROUTE_OTP_MIN_DELIVERED_TRIPS
    metrics = {
        "D50": _fields(ewt=1869.0, ewt_n=big_h, cov=0.9),
        "A40": _fields(ewt=75.0, ewt_n=big_h, cov=0.9),
        "C53": _fields(ewt=272.0, ewt_n=big_h, cov=0.9),
        "N1": _fields(otp=70.0, otp_n=big_otp, deliv=big_trips),
        "N2": _fields(otp=40.0, otp_n=big_otp, deliv=big_trips),
    }
    metrics["D50"]["ewt_median_day"] = 170.0
    metrics["C53"]["ewt_median_day"] = 170.0  # 1.6x: still ranked
    metrics["N2"]["otp_median_day"] = 65.0  # 25 pp off: withheld
    r = sc.rank_routes(metrics, frozenset({"D50", "A40", "C53"}), {}, route_issues={"D50": "#269"})
    freq = r["frequent"]
    ranked = [e["route_id"] for e in freq["best"] + freq["worst"]]
    assert "D50" not in ranked and "C53" in ranked
    assert [e["route_id"] for e in freq["dominated"]] == ["D50"]
    assert freq["dominated"][0]["issue"] == "#269"
    assert r["non_frequent"]["dominated"][0]["issue"] is None  # not tracked
    assert "(170 s) (hand-entered annotation: #269)" in "".join(sc._render_dominated(freq, "ewt"))
    assert "(not yet tracked)" in "".join(sc._render_dominated(r["non_frequent"], "otp"))
    assert [e["route_id"] for e in r["non_frequent"]["dominated"]] == ["N2"]

    assert sc.is_dominated("ewt", 200.0, 50.0) is True  # +150 s > max(50, 60)
    assert sc.is_dominated("ewt", 100.0, 50.0) is False  # +50 s < 60 s floor
    assert sc.is_dominated("otp", 70.0, 61.0) is False
    assert sc.is_dominated("ewt", None, 50.0) is False


@pytest.mark.smoke
def test_route_ewt_is_clamped_at_zero():
    """Observed waits shorter than scheduled give a negative raw EWT; the ranked value is 0."""
    bundles = {
        "2026-10-01": {"R": _bundle(0, 0, 0, obs=(1200.0, 360000.0, 4), sch=(1200.0, 720000.0, 2))}
    }
    pooled = sc.pool_route_metrics(bundles)["R"]
    assert pooled["ewt_seconds_unclamped"] < 0
    assert pooled["ewt_seconds"] == 0.0
    assert pooled["ewt_median_day"] == 0.0


@pytest.mark.smoke
def test_floors_apply_independently():
    """Delivered trips alone, and observed headways alone, each keep a route out of the ranking."""
    metrics = {
        "TRIPS_THIN": _fields(otp=99.0, otp_n=10**6, deliv=sc.ROUTE_OTP_MIN_DELIVERED_TRIPS - 1),
        "OK": _fields(otp=50.0, otp_n=10**6, deliv=10**6),
        "HW_THIN": _fields(ewt=1.0, ewt_n=sc.ROUTE_EWT_MIN_OBSERVED_HEADWAYS - 1, cov=1.0),
        "FOK": _fields(ewt=90.0, ewt_n=10**6, cov=1.0),
    }
    r = sc.rank_routes(metrics, frozenset({"HW_THIN", "FOK"}), {})
    assert r["non_frequent"]["below_floor"] == ["TRIPS_THIN"]
    assert r["frequent"]["below_floor"] == ["HW_THIN"]


@pytest.mark.smoke
@pytest.mark.parametrize(
    ("system_quality", "overlay_quality", "pooled"),
    [
        ("complete", "complete", True),
        ("partial", "complete", False),  # system-row eligibility filter alone
        ("complete", "partial", False),  # overlay data_quality filter alone
    ],
)
def test_route_pooling_filters_are_independent(db_session, system_quality, overlay_quality, pooled):
    """Either a non-complete system row or a non-complete overlay row keeps a date out."""
    db_session.add(_sys_row("2026-10-01", otp=60.0, sd=1.0, quality=system_quality))
    db_session.add(
        _overlay(
            "R1", "2026-10-01", on_time=60, late=40, sched=10, deliv=10, quality=overlay_quality
        )
    )
    db_session.commit()
    dates = [date(2026, 10, 1)]
    rows = sc.read_system_rows(db_session, dates[0], dates[0])
    bundles = sc.read_overlay_bundles(db_session, sc.eligible_dates(dates, rows))
    assert ("R1" in sc.pool_route_metrics(bundles)) is pooled


def _rob(mean, median, wo_flagged=None, wo_routes=None):
    """Minimal robustness block for comparison tests."""
    return {
        "mean": mean,
        "median_day": median,
        "mean_excluding_flagged": wo_flagged,
        "mean_excluding_routes": wo_routes,
    }


@pytest.mark.smoke
def test_compare_direction_flags_non_robust_difference():
    """Mean says the peer is worse, median day says the subject is: not a finding."""
    sections = {
        "wmata": {"robustness": {m: _rob(173, 153, 149, 145) for m in sc.HEADLINE_METRICS}},
        "sfmta": {"robustness": {m: _rob(221, 151, 157) for m in sc.HEADLINE_METRICS}},
    }
    sections["wmata"]["robustness"]["otp"] = _rob(67.8, 67.8, 67.9)
    sections["sfmta"]["robustness"]["otp"] = _rob(65.8, 66.7, 66.6)
    comp = sc.compare_direction(sections, "wmata")["sfmta"]
    assert comp["ewt"]["direction_robust"] is False
    assert comp["otp"]["direction_robust"] is True


@pytest.mark.smoke
def test_headline_robustness_marks_moved_figure_and_issue():
    """Dropping one extreme flagged day moves the mean >5%; the day's issue is carried."""
    dates = sc.period_dates(date(2026, 10, 1), date(2026, 10, 10))
    rows = {
        d.isoformat(): {
            "data_quality": "complete",
            **dict.fromkeys(sc.SYSTEM_METRICS, 150.0 + d.day),
        }
        for d in dates
    }
    rows["2026-10-07"]["ewt"] = 1900.0
    metrics = {m: sc.summarize_daily_metric(dates, rows, m) for m in sc.SYSTEM_METRICS}
    rob = sc.headline_robustness(dates, rows, metrics, {"2026-10-07": "#270"}, None, [])
    assert rob["ewt"]["moved"] is True
    assert rob["ewt"]["issues"] == ["#270"]
    assert rob["otp"]["moved"] is False


@pytest.mark.smoke
def test_provenance_records_hashes_and_dirty_state(tmp_path):
    """The CLI stamp carries source hashes and a dirty-path list; rendering is honest."""
    prov = cli.build_provenance(tmp_path)
    assert set(prov) == {"git_commit", "git_dirty_paths", "source_sha256", "source_digest"}
    # Every loaded repo module that computes a number is hashed, not just the scorecard.
    for rel in ("src/scorecard.py", "api/aggregations.py", "src/gtfs_calendar.py", "src/ewt.py"):
        assert len(prov["source_sha256"][rel]) == 64
    assert len(prov["source_digest"]) == 64
    line = sc._render_provenance(
        {"git_commit": "f" * 40, "git_dirty_paths": ["src/scorecard.py"], "source_sha256": {}}
    )[0]
    assert "uncommitted changes in `src/scorecard.py`" in line
    assert "may not be reachable after a squash merge" in line


# ---------------------------------------------------------------------------
# Review round 2: uncovered feeds, undetermined dates, ties, schedule changes
# ---------------------------------------------------------------------------


def _cal_range(service_id: str, days: str, start: str, end: str, snapshot_id: int = 9) -> Calendar:
    """Calendar row for ``days`` (letters from "MTWRFSU") between start and end (YYYYMMDD)."""
    row = _cal(service_id, days, snapshot_id)
    row.start_date, row.end_date = start, end
    return row


def _seed_snapshot(session, rows: list) -> None:
    """Snapshot 9 plus the given calendar / calendar_dates rows."""
    session.add(GTFSSnapshot(snapshot_id=9, snapshot_date=_VALID_FROM, feed_version="T"))
    session.flush()
    session.add_all(rows)
    session.commit()


@pytest.mark.smoke
def test_feed_not_covering_is_unknown_not_holiday(db_session):
    """A date past the feed's calendar is 'pattern unknown', unless nothing says service ran."""
    _seed_snapshot(db_session, [_cal_range("WD", "MTWRF", "20260801", "20260912")])
    sep16 = {"2026-09-16": 9}

    by_reason = sc.service_pattern_dates(
        db_session, sep16, reason_by_date={"2026-09-16": "fallback_loaded_by_date"}
    )
    by_observed = sc.service_pattern_dates(
        db_session, sep16, observed_service_dates=frozenset({"2026-09-16"})
    )
    for out in (by_reason, by_observed):
        assert [(p["kind"], p["holiday_type"]) for p in out] == [("feed_not_covering", False)]
    assert "did not cover this date" in sc._describe_pattern(by_reason[0])

    # With no fallback and no observed service, an empty set against a usual WD
    # set is a genuine no-service day (holiday-type).
    genuine = sc.service_pattern_dates(db_session, {"2026-09-09": 9})
    assert genuine == []  # 9/09 is covered and runs WD
    db_session.add(_cal_date("WD", date(2026, 9, 9), 2))
    db_session.commit()
    genuine = sc.service_pattern_dates(db_session, {"2026-09-09": 9})
    assert [(p["kind"], p["holiday_type"]) for p in genuine] == [("no_service", True)]


@pytest.mark.smoke
def test_date_without_neighbour_baseline_is_listed_not_skipped(db_session):
    """No same-weekday neighbour has service: still listed once, never skipped."""
    _seed_snapshot(db_session, [_cal_range("WK", "MTWRF", "20261012", "20261016")])
    out = sc.service_pattern_dates(db_session, {"2026-10-14": 9})
    assert [(p["kind"], p["holiday_type"]) for p in out] == [("timetable_differs", False)]
    assert "no neighbouring" in out[0]["detail"]
    assert "no neighbouring" in sc._describe_pattern(out[0])


@pytest.mark.smoke
@pytest.mark.parametrize(
    ("added", "expected"),
    [
        ("C", [("timetable_differs", False)]),  # matches neither tied pattern
        ("B", [("timetable_differs", False)]),  # first day of the new pattern
        ("A", []),  # same as last week: regular, not listed
    ],
)
def test_tied_baseline_guard(db_session, added, expected):
    """Neighbours split 4/4 between A and B (a schedule change at the date)."""
    _seed_snapshot(
        db_session,
        [
            _cal_range("A", "MTWRF", "20260801", "20261013"),
            _cal_range("B", "MTWRF", "20261015", "20261231"),
            _cal_date(added, date(2026, 10, 14), 1),
        ],
    )
    out = sc.service_pattern_dates(db_session, {"2026-10-14": 9})
    assert [(p["kind"], p["holiday_type"]) for p in out] == expected
    if out:
        assert out[0]["usual_services"] == [["A"], ["B"]]


@pytest.mark.smoke
def test_schedule_change_run_is_listed_once_not_holiday_type(db_session):
    """A new weekday pattern for two weeks is 'timetable differs', one run, no figure change."""
    _seed_snapshot(
        db_session,
        [
            _cal_range("OLD", "MTWRF", "20260801", "20261016"),
            _cal_range("NEW", "MTWRF", "20261019", "20261030"),
        ],
    )
    snaps = {d.isoformat(): 9 for d in sc.period_dates(date(2026, 10, 19), date(2026, 10, 23))}
    out = sc.service_pattern_dates(db_session, snaps)
    assert {p["kind"] for p in out} == {"timetable_differs"}
    assert not any(p["holiday_type"] for p in out)
    runs = sc.group_pattern_runs(out)
    assert len(runs) == 1 and runs[0]["n_dates"] == len(out)
    assert runs[0]["start"] == "2026-10-19"


@pytest.mark.smoke
def test_comparison_route_variant_cleans_both_agencies():
    """The excluding-routes variant uses each agency's own dominated-route mean."""
    sections = {
        "wmata": {"robustness": {m: _rob(173, 160, None, 145) for m in sc.HEADLINE_METRICS}},
        "sfmta": {"robustness": {m: _rob(221, 170, None, 150) for m in sc.HEADLINE_METRICS}},
    }
    comp = sc.compare_direction(sections, "wmata")["sfmta"]["ewt"]
    assert comp["differences"]["excluding_routes"] == pytest.approx(145 - 150)
    assert comp["direction_robust"] is True


@pytest.mark.smoke
def test_dominated_routes_applies_both_guards_to_any_route():
    """Peers have no frequent list, so the variant rule ignores designation entirely."""
    big_h = sc.ROUTE_EWT_MIN_OBSERVED_HEADWAYS
    metrics = {
        "R1": _fields(ewt=900.0, ewt_n=big_h, cov=0.9),
        "R2": _fields(ewt=100.0, ewt_n=big_h, cov=0.9),
    }
    metrics["R1"]["ewt_median_day"] = 100.0
    metrics["R2"]["ewt_median_day"] = 90.0
    assert sc.dominated_routes(metrics) == [{"route_id": "R1", "metrics": ["ewt"]}]


@pytest.mark.smoke
def test_annotation_with_unknown_agency_fails(tmp_path):
    """A typo'd agency is an error, not a silently dropped annotation."""
    bad = tmp_path / "ann.yaml"
    bad.write_text('dates:\n  - agency: wmta\n    date: "2026-10-21"\n    issue: "#1"\n')
    with pytest.raises(ValueError, match="unknown agency 'wmta'"):
        sc.load_annotations(bad)
    good = tmp_path / "ok.yaml"
    good.write_text('routes:\n  - agency: wmata\n    route_id: D50\n    issue: "#269"\n')
    assert sc.load_annotations(good)["routes"][0]["route_id"] == "D50"


# ---------------------------------------------------------------------------
# Completeness rule wording (#274's two-part rule, read from agency config)
# ---------------------------------------------------------------------------


@pytest.mark.smoke
def test_completeness_rule_reads_configured_values():
    """Both legs come from config: cadence-derived coverage and the per-feed gap policy."""
    from src.agency_config import load_agency_config

    wmata = sc.completeness_rule(load_agency_config("wmata"))
    sfmta = sc.completeness_rule(load_agency_config("sfmta"))
    assert wmata["coverage_threshold"] == pytest.approx(0.80)
    assert wmata["cadence_ceiling"] == pytest.approx(1.0)
    assert sfmta["coverage_threshold"] == pytest.approx(0.80 * 4 / 6)
    assert sfmta["cadence_ceiling"] == pytest.approx(4 / 6)
    for rule in (wmata, sfmta):
        assert (rule["feed_gap_max_minutes"], rule["service_start_hour"]) == (90, 5)
        assert rule["service_end_hour"] == 24
    text = sc.completeness_rule_text({"completeness": sfmta, "timezone": "America/Los_Angeles"})
    assert "ingest coverage >= 0.533, i.e. 0.80 x the 0.667 ceiling" in text
    assert "silent for more than 90 minutes between 05:00-24:00 Pacific" in text
    # The next-day requirement (#304) is stated for SFMTA only, and only when recorded.
    assert sfmta["post_midnight_filed_next_day"] is True
    assert wmata["post_midnight_filed_next_day"] is False
    section = {"completeness": sfmta, "timezone": "America/Los_Angeles"}
    assert "the next day has also been derived" in text
    assert "next-day test" in sc._data_quality_rule_sentence(section)
    older = {k: v for k, v in sfmta.items() if k != "post_midnight_filed_next_day"}
    for rule in (older, wmata):
        plain = {"completeness": rule, "timezone": "America/Los_Angeles"}
        assert "next day" not in sc.completeness_rule_text(plain)
        assert "next-day" not in sc._data_quality_rule_sentence(plain)
    # Older JSON without the recorded rule keeps the coverage-only wording.
    assert sc.completeness_rule_text({"completeness_threshold": 0.8}) == "ingest coverage >= 0.800"


def test_changed_gap_config_changes_json_and_rendered_text(db_session, monkeypatch):
    """Changing the configured gap limit / window changes both the JSON and the report text."""
    import dataclasses

    from src.agency_config import CompletenessPolicy, load_agency_config

    real = load_agency_config

    def _patched(name):
        """Load the real config, with a non-default gap policy for SFMTA."""
        cfg = real(name)
        if name == "sfmta":
            cfg = dataclasses.replace(
                cfg,
                completeness=CompletenessPolicy(
                    feed_gap_max_minutes=45, service_start_hour=6, service_end_hour=22
                ),
            )
        return cfg

    monkeypatch.setattr(sc, "load_agency_config", _patched)
    _seed(db_session)
    card = sc.build_scorecard(
        {"wmata": db_session, "sfmta": db_session},
        START,
        END,
        generated_at_utc=GENERATED,
        annotations={"routes": [], "dates": []},
    )
    sf = card["agencies"]["sfmta"]["completeness"]
    assert (sf["feed_gap_max_minutes"], sf["service_start_hour"], sf["service_end_hour"]) == (
        45,
        6,
        22,
    )
    assert card["agencies"]["wmata"]["completeness"]["feed_gap_max_minutes"] == 90
    md = sc.render_markdown(card)
    assert "more than 45 minutes between 06:00-22:00 Pacific" in md
    assert "more than 90 minutes between 05:00-24:00 Eastern" in md
    assert "measures whether the data was collected, not how good the service was" in md
    assert "a date stamped before then was judged on coverage alone" in md
    assert "this report does not count dates per rule" in md
    assert "the date keeps its existing stamp" in md
    assert "keeps the stamp it earned" not in md  # would imply both legs were passed
    assert card["agencies"]["sfmta"]["completeness"]["gap_rule_since"] == "2026-11-26"
    assert "stored coverage can sit on either side of the threshold" in md


@pytest.mark.smoke
def test_committed_october_report_rerenders_byte_identical():
    """Re-rendering the committed October JSON reproduces the committed Markdown exactly.

    Guards the older-JSON fallbacks: sentences added since that report
    (completeness rule, EWT long-gap method) must appear only when their
    JSON blocks are present.
    """
    from pathlib import Path

    reports = Path(__file__).resolve().parent.parent / "reports"
    stem = "scorecard_wmata_2026-10-01_2026-10-31"
    card = json.loads((reports / f"{stem}.json").read_text())
    assert sc.render_markdown(card) == (reports / f"{stem}.md").read_text()


@pytest.mark.smoke
@pytest.mark.parametrize("month", ["2026-10-01_2026-10-31", "2026-11-01_2026-11-30"])
def test_committed_reports_rerender_byte_identical(month):
    """Each committed report's Markdown is exactly what its JSON renders to."""
    from pathlib import Path

    reports = Path(__file__).resolve().parent.parent / "reports"
    stem = f"scorecard_wmata_{month}"
    card = json.loads((reports / f"{stem}.json").read_text())
    assert sc.render_markdown(card) == (reports / f"{stem}.md").read_text()


def test_method_text_states_the_next_day_rule_when_recorded():
    """The Method section names the third test only for reports that carry it (#304)."""
    from src.agency_config import load_agency_config

    def _section(name: str) -> dict:
        """A minimal section for one agency, built from its real config."""
        cfg = load_agency_config(name)
        return {
            "display_name": cfg.display_name,
            "timezone": cfg.timezone,
            "completeness": sc.completeness_rule(cfg),
        }

    both = sc._completeness_method_text([_section("wmata"), _section("sfmta")])
    assert "(3) for SFMTA (Muni)" in both
    assert "Dates failing any of these tests" in both
    assert "exists since 2026-12-21: a date stamped before then was not judged on test (3)" in both
    assert "either test" not in both
    wmata_only = sc._completeness_method_text([_section("wmata")])
    assert "Dates failing either test" in wmata_only and "(3)" not in wmata_only


@pytest.mark.smoke
def test_pre_completeness_report_fixture_rerenders_byte_identical():
    """A report JSON from before the completeness / EWT-method blocks still renders verbatim.

    The fixture is the October 2026 report as first published (issue #267),
    kept because the committed report was regenerated (issue #275) and now
    carries both blocks. Re-rendering it must reproduce its Markdown exactly,
    so the older-JSON fallbacks stay covered: the sentences those blocks
    drive must not appear when the blocks are absent.
    """
    from pathlib import Path

    fixtures = Path(__file__).resolve().parent / "fixtures" / "scorecard"
    card = json.loads((fixtures / "pre_completeness_2026-10.json").read_text())
    assert all("completeness" not in s and "ewt_method" not in s for s in card["agencies"].values())
    md = sc.render_markdown(card)
    assert md == (fixtures / "pre_completeness_2026-10.md").read_text()
    assert "120-minute long-gap rule" not in md
    assert "feed-gap test" not in md


@pytest.mark.smoke
def test_mixed_ewt_method_report_fixture_rerenders_byte_identical():
    """A real mixed-method EWT report still renders verbatim, markers included.

    The fixture is the October 2026 report as published by PR #277, when
    Muni's 2026-10-01..10-19 still carried old-method EWT. The committed
    report was regenerated after those dates were re-derived (issue #278)
    and is now single-method, so this pair keeps a real-data check of the
    mixed-method markers (dagger, method coverage note, "not a finding").
    It predates the frequent-service scope check, so it also covers that
    older-JSON fallback.
    """
    from pathlib import Path

    fixtures = Path(__file__).resolve().parent / "fixtures" / "scorecard"
    card = json.loads((fixtures / "mixed_ewt_method_2026-10.json").read_text())
    assert card["agencies"]["sfmta"]["ewt_method"]["status"] == "mixed"
    md = sc.render_markdown(card)
    assert md == (fixtures / "mixed_ewt_method_2026-10.md").read_text()
    assert "not all computed under the same method" in md
    assert "Excess wait time method coverage:" in md
    assert "† marks an old-method date." in md
    # Written before the frequent-service scope check: no like-for-like line.
    assert "not like-for-like" not in md


def _scope_card(wmata_tiers: dict, sfmta_tiers: dict) -> dict:
    """The pre-completeness fixture with given EWT gate scopes and a recomputed comparison."""
    from pathlib import Path

    fixtures = Path(__file__).resolve().parent / "fixtures" / "scorecard"
    card = json.loads((fixtures / "pre_completeness_2026-10.json").read_text())
    for agency, tiers in (("wmata", wmata_tiers), ("sfmta", sfmta_tiers)):
        card["agencies"][agency]["ewt_scope"] = {"default_gate_sec": 900, "tiers": tiers}
    card["comparison"] = sc.compare_direction(card["agencies"], "wmata")
    card["method"]["notes_revision"] = sc.NOTES_REVISION  # like-for-like markers need the revision
    return card


@pytest.mark.smoke
def test_ewt_scopes_equal_truth_table():
    """Only one shared gate on every route counts as equal; tiers or unknown scope never do."""
    uniform = {"default_gate_sec": 900, "tiers": {}}
    tiered = {"default_gate_sec": 900, "tiers": {"medium_freq": {"gate_sec": 1200, "n_routes": 3}}}
    assert sc.ewt_scopes_equal(uniform, uniform)
    assert not sc.ewt_scopes_equal(tiered, uniform)
    assert not sc.ewt_scopes_equal(tiered, tiered)  # each tier is an agency's own list
    assert not sc.ewt_scopes_equal({"default_gate_sec": 1200, "tiers": {}}, uniform)
    assert not sc.ewt_scopes_equal(None, uniform)  # cannot be established
    assert sc.ewt_gate_scope("sfmta")["tiers"] == {}  # no designation outside WMATA


@pytest.mark.smoke
def test_ewt_scope_differs_renders_not_like_for_like():
    """A differing frequent-service scope flags the EWT comparison and explains it with SWT."""
    card = _scope_card({"medium_freq": {"gate_sec": 1200, "n_routes": 3}}, {})
    comp = card["comparison"]["sfmta"]["ewt"]
    assert comp["like_for_like"] is False
    assert comp["not_like_for_like_reasons"] == ["frequent_service_scope_differs"]
    w, s = card["agencies"]["wmata"]["metrics"], card["agencies"]["sfmta"]["metrics"]
    assert comp["swt_mean"] == {"subject": w["swt"]["mean"], "peer": s["swt"]["mean"]}
    assert comp["ewt_share_of_swt"]["peer"] == pytest.approx(s["ewt"]["mean"] / s["swt"]["mean"])
    # direction_robust keeps its sensitivity meaning; like_for_like carries the scope.
    assert "direction_robust" in comp
    md = sc.render_markdown(card)
    assert "| Excess wait time (frequent service) (not like-for-like across agencies" in md
    assert "Differences that are not like-for-like:" in md
    assert "or up to 20 minutes on its 3 designated medium-frequency routes" in md
    assert "SFMTA (Muni) uses the 15-minute limit on every route" in md
    assert f"{comp['ewt_share_of_swt']['peer'] * 100:.1f}% for SFMTA (Muni)" in md
    assert "is therefore not a like-for-like comparison and is not a finding" in md


@pytest.mark.smoke
def test_ewt_scope_equal_renders_no_like_for_like_line():
    """With one shared gate on every route, the EWT comparison is like-for-like and unmarked."""
    card = _scope_card({}, {})
    comp = card["comparison"]["sfmta"]["ewt"]
    assert comp["like_for_like"] is True
    assert comp["not_like_for_like_reasons"] == []
    md = sc.render_markdown(card)
    assert "not like-for-like" not in md


# ---------------------------------------------------------------------------
# Issue #271: peer-variant wording, feed-version hedge, service-pattern rule,
# review leftovers
# ---------------------------------------------------------------------------


def _weeks_feed(session, reduced: list[date], hol_trips: int = 70) -> None:
    """Snapshot 9: weekdays run WD (100 trips); each date in ``reduced`` swaps to HOL."""
    rows = [_cal("WD", "MTWRF"), _cal("SAT", "S"), _cal("SUN", "U")]
    for d in reduced:
        rows += [_cal_date("WD", d, 2), _cal_date("HOL", d, 1)]
    _seed_snapshot(session, rows)
    _trips(session, "WD", 100)
    _trips(session, "HOL", hol_trips)
    _trips(session, "SAT", 60)
    _trips(session, "SUN", 50)
    session.commit()


def _week(start: date, n: int = 5) -> list[date]:
    """``n`` consecutive dates from ``start``."""
    return [start + timedelta(days=i) for i in range(n)]


def _patterns(session, dates: list[date]) -> dict[str, dict]:
    """Service-pattern entries for ``dates`` (snapshot 9), keyed by ISO date."""
    out = sc.service_pattern_dates(session, {d.isoformat(): 9 for d in dates})
    return {p["date"]: p for p in out}


@pytest.mark.smoke
def test_service_pattern_masking_all_five_weekdays_reduced(db_session):
    """A week with all five weekdays reduced is flagged against the neighbouring weeks.

    The same-week median is itself reduced (70 trips), so no date would be
    flagged against it; the rule falls back to the mean of the previous and
    next weeks' weekday medians (100), and every date is holiday-type.
    """
    week = _week(date(2026, 10, 19))
    _weeks_feed(db_session, week)
    out = _patterns(db_session, week)
    assert set(out) == {d.isoformat() for d in week}
    for p in out.values():
        assert (p["kind"], p["holiday_type"]) == ("reduced", True)
        assert p["comparison_basis"] == "neighbouring_weeks"
        assert p["comparison_trips"] == pytest.approx(100.0)
        assert p["trip_ratio"] == pytest.approx(0.7)
    assert "of the scheduled trips on weekdays of the neighbouring weeks" in sc._describe_pattern(
        out["2026-10-21"]
    )
    # The footnote machinery sees them as holiday-type.
    assert {p["date"] for p in out.values() if p["holiday_type"]} == {d.isoformat() for d in week}


@pytest.mark.smoke
def test_service_pattern_masking_four_of_five_reduced(db_session):
    """Four reduced weekdays also trip the fallback; the fifth, normal day is not listed."""
    week = _week(date(2026, 10, 19))
    _weeks_feed(db_session, week[:4])
    out = _patterns(db_session, week)
    assert set(out) == {d.isoformat() for d in week[:4]}
    assert all(p["kind"] == "reduced" for p in out.values())


@pytest.mark.smoke
def test_service_pattern_single_reduced_day_uses_same_week(db_session):
    """One reduced weekday is judged against its own week, as before."""
    _weeks_feed(db_session, [date(2026, 10, 21)])
    out = _patterns(db_session, _week(date(2026, 10, 19)))
    assert list(out) == ["2026-10-21"]
    assert out["2026-10-21"]["comparison_basis"] == "same_week"
    assert out["2026-10-21"]["kind"] == "reduced"


@pytest.mark.smoke
def test_service_pattern_two_week_break_is_not_masked_fallback(db_session):
    """A reduction continuing into the next week is not a one-week dip: listed, not holiday-type.

    The fallback needs the week to sit below BOTH neighbouring weeks, so a
    timetable change (a step) and the first week of a two-week break stay
    listed as "timetable differs" and leave the day-type split alone.
    """
    both = _week(date(2026, 10, 19)) + _week(date(2026, 10, 26))
    _weeks_feed(db_session, both)
    out = _patterns(db_session, _week(date(2026, 10, 19)))
    assert {p["kind"] for p in out.values()} == {"timetable_differs"}
    assert not any(p["holiday_type"] for p in out.values())


@pytest.mark.smoke
@pytest.mark.parametrize(
    ("hol_trips", "kind", "holiday"),
    [
        (89, "reduced", True),  # under 90% of the same-week median
        (90, "timetable_differs", False),  # exactly 90% is not under it
        (100, "timetable_differs", False),  # a one-for-one swap
        (130, "timetable_differs", False),  # added service is not holiday-type either
    ],
)
def test_service_pattern_classifier_truth_table(db_session, hol_trips, kind, holiday):
    """Reduced needs < 90% of the same-week weekday median; every other difference is one kind."""
    _weeks_feed(db_session, [date(2026, 10, 21)], hol_trips=hol_trips)
    out = _patterns(db_session, _week(date(2026, 10, 19)))
    assert (out["2026-10-21"]["kind"], out["2026-10-21"]["holiday_type"]) == (kind, holiday)
    if kind == "timetable_differs":
        assert sc._describe_pattern(out["2026-10-21"]) == "timetable differs from the usual one"


@pytest.mark.smoke
def test_service_pattern_old_kinds_still_describe():
    """Kinds written by older reports keep rendering."""
    base = {"detail": "d", "runs_as": None, "trip_ratio": 1.0, "active_services": []}
    assert "schedule change within the feed" in sc._describe_pattern(
        {**base, "kind": "service_change"}
    )
    assert "timetable substitution" in sc._describe_pattern({**base, "kind": "substitution"})
    assert "added service" in sc._describe_pattern({**base, "kind": "increased"})
    assert "undetermined (d)" in sc._describe_pattern({**base, "kind": "undetermined"})


@pytest.mark.smoke
def test_method_text_states_masking_rule_only_when_revised():
    """The method text gives the masking fallback with notes_revision >= 2, the old text without."""
    from pathlib import Path

    fixtures = Path(__file__).resolve().parent / "fixtures" / "scorecard"
    card = json.loads((fixtures / "pre_completeness_2026-10.json").read_text())
    old = sc.render_markdown(card)
    assert "timetable that differs from the usual one" not in old
    assert "a timetable substitution not seen on nearby dates" in old
    card["method"]["notes_revision"] = 2
    new = sc.render_markdown(card)
    assert "is itself below 90% of both the previous and the next week's weekday" in new
    assert "listed once as a timetable that differs from the usual one" in new
    assert "a timetable substitution not seen on nearby dates" not in new


# --- item 1: peer "without routes" description ---------------------------------


@pytest.mark.smoke
def test_route_modes_use_gtfs_route_type(db_session):
    """Bus is route_type 3; other types are non-bus; unknown routes are None."""
    db_session.add(GTFSSnapshot(snapshot_id=9, snapshot_date=_VALID_FROM, feed_version="M"))
    db_session.flush()
    for rid, rtype in (("14", "3"), ("F", "0"), ("N", "1")):
        db_session.add(
            Route(
                route_id=rid, route_short_name=rid, route_type=rtype, snapshot_id=9, is_current=True
            )
        )
    db_session.commit()
    assert sc.route_modes(db_session, ["14", "F", "N", "ZZ"]) == {
        "14": "bus",
        "F": "non_bus",
        "N": "non_bus",
        "ZZ": None,
    }


def _outage_day_bundles(routes: list[str], outage: str = "2026-10-15") -> dict:
    """Ten days of bundles for ``routes``: EWT 0 except a big outage day."""
    from api.aggregations import _hydrate_overlay_row

    out = {}
    for n in range(1, 11):
        iso = f"2026-10-{n + 10:02d}"
        day = {}
        for rid in routes:
            bad = iso == outage
            ov = _overlay(
                rid,
                iso,
                obs=(7200.0, 25_920_000.0, 2) if bad else (1200.0, 360_000.0, 4),
                sch=(7200.0, 6_480_000.0, 8) if bad else (1200.0, 360_000.0, 4),
            )
            day[rid] = _hydrate_overlay_row(ov)
        out[iso] = day
    return out


@pytest.mark.smoke
def test_dominating_date_names_the_single_date_that_clears_the_route():
    """Removing the outage day alone ends the domination; removing a normal day does not."""
    bundles = _outage_day_bundles(["A"])
    assert sc.is_dominated(
        "ewt",
        sc.pool_route_metrics(bundles)["A"]["ewt_seconds"],
        sc.pool_route_metrics(bundles)["A"]["ewt_median_day"],
    )
    assert sc.dominating_date("A", ["ewt"], bundles) == "2026-10-15"
    # No outage: the route is never dominated, so no single date "clears" it... every
    # removal leaves it undominated, which is ambiguous, hence None.
    calm = _outage_day_bundles(["A"], outage="2026-10-99")
    assert sc.dominating_date("A", ["ewt"], calm) is None


def _dominated_card(db_session, entries: list[dict], metrics_moved: tuple[str, ...]) -> dict:
    """Seeded card whose peer has dominated routes and a moved 'without routes' variant."""
    _seed(db_session)
    card = sc.build_scorecard(
        {"wmata": db_session, "sfmta": db_session},
        START,
        END,
        generated_at_utc=GENERATED,
        annotations={"routes": [], "dates": []},
    )
    peer = card["agencies"]["sfmta"]
    peer["dominated_routes"] = entries
    for metric in metrics_moved:
        peer["robustness"][metric].update(
            {"moved": True, "routes_under_investigation": ["F"], "mean_excluding_routes": 1.0}
        )
    return card


def _entry(
    route_id: str, mode: str | None, date_: str | None, metrics: tuple[str, ...] = ("otp",)
) -> dict:
    """A dominated-route entry as `build_agency_section` writes it."""
    return {
        "route_id": route_id,
        "metrics": list(metrics),
        "issue": None,
        "mode": mode,
        "dominated_by_date": date_,
    }


def test_peer_variant_names_rail_lines_and_shared_date(db_session):
    """The peer note names rail lines, scopes their effect by metric, and names a shared date."""
    entries = [
        _entry("F", "non_bus", "2026-10-21"),
        _entry("K", "non_bus", "2026-10-21"),
        _entry("14", "bus", "2026-10-21"),
        _entry("9", "bus", None),
    ]
    card = _dominated_card(db_session, entries, ("otp", "ewt"))
    md = sc.render_markdown(card)
    summary = md.split("## WMATA Metrobus")[0]
    otp_line = next(x for x in summary.splitlines() if "SFMTA (Muni) on-time performance" in x)
    ewt_line = next(x for x in summary.splitlines() if "SFMTA (Muni) excess wait time" in x)
    assert "4 routes; route detail not shown for peers" in otp_line
    assert "2 of them are rail or streetcar lines (F, K), which this variant removes" in otp_line
    assert "cannot affect this bus-only figure" in ewt_line
    # The shared date is named per metric (see test_shared_date_is_counted_per_metric).
    assert "3 of them (F, K, 14) are dominated by the single date 2026-10-21 alone" in otp_line
    assert "single date" not in ewt_line  # only one bus route is flagged on it


@pytest.mark.parametrize(
    ("entries", "expected"),
    [
        ([{"route_id": "F", "metrics": ["otp"], "issue": None}], "(1 routes;"),  # older JSON
        ([_entry("14", "bus", "2026-10-21"), _entry("9", "bus", "2026-10-22")], "(2 routes;"),
    ],
)
def test_peer_variant_without_new_fields_or_findings_renders_as_before(
    db_session, entries, expected
):
    """Entries lacking mode (older JSON), or with no rail and no shared date, add nothing."""
    md = sc.render_markdown(_dominated_card(db_session, entries, ("otp",)))
    assert f"{expected} route detail not shown for peers)" in md
    assert "rail or streetcar" not in md and "single date" not in md


# --- item 2: feed-version hedge -------------------------------------------------


@pytest.mark.smoke
def test_feed_version_sentence_is_hedged_when_revised():
    """The inference about the earlier load is hedged; unrevised JSON keeps the old sentence."""
    section = {
        "display_name": "X",
        "gtfs_feed_versions": [
            {
                "feed_version": "v",
                "snapshot_id": 5,
                "loaded_at_utc": "2026-11-24T19:05:26",
                "dates": ["2026-09-01"],
                "reasons": ["covers"],
                "dates_computed_before_load": ["2026-09-01"],
            }
        ],
    }
    old = " ".join(sc._render_feed_versions(section))
    new = " ".join(sc._render_feed_versions(section, rev=True))
    assert "against an earlier load no longer retained" in old
    assert "presumably against a content-identical load removed by the snapshot de-dup" in new
    assert "does not check this" in new and "no longer retained" not in new
    section["gtfs_feed_versions"][0]["dates_computed_before_load"] = []
    assert sc._render_feed_versions(section, rev=True) == sc._render_feed_versions(section)


# --- items 4, 8, 9: crosscheck label, exclusion coverage, like-for-like text ------


def test_crosscheck_ewt_row_carries_mixed_label_when_revised(db_session):
    """The sensitivity table's EWT row says "mixed method" for a mixed agency (revised only)."""
    card = _mixed_card(db_session)
    peer = card["agencies"]["sfmta"]
    assert "(mixed method, see Summary)" in "\n".join(sc._render_crosscheck(peer, rev=True))
    assert "mixed method" not in "\n".join(sc._render_crosscheck(peer))
    capped = card["agencies"]["wmata"]
    assert sc._render_crosscheck(capped, rev=True) == sc._render_crosscheck(capped)


def test_exclusion_list_shows_stored_coverage(db_session):
    """An exclusion shows its stored coverage when revised and stored; otherwise just the reason."""
    _seed(db_session)
    card = sc.build_scorecard(
        {"wmata": db_session}, START, END, generated_at_utc=GENERATED, annotations=None
    )
    section = card["agencies"]["wmata"]
    assert "2026-10-03 (partial; coverage 40.0%)" in "\n".join(
        sc._render_data_quality(section, True)
    )
    assert "2026-10-03 (partial)" in "\n".join(sc._render_data_quality(section))
    for row in section["daily"]:
        row["coverage_pct"] = None
    assert "2026-10-03 (partial)" in "\n".join(sc._render_data_quality(section, True))


@pytest.mark.smoke
def test_method_text_explains_like_for_like_and_config_scope_when_revised():
    """The Method section explains like_for_like beside direction_robust and the config caveat."""
    from pathlib import Path

    fixtures = Path(__file__).resolve().parent / "fixtures" / "scorecard"
    card = json.loads((fixtures / "pre_completeness_2026-10.json").read_text())
    assert "like_for_like" not in sc.render_markdown(card)
    card["method"]["notes_revision"] = 2
    md = sc.render_markdown(card)
    assert "`like_for_like`" in md and "`direction_robust`" in md
    assert "can be true while `like_for_like` is false" in md
    assert "read from the current `config/frequent_routes.yaml`" in md
    assert "reported as undetermined rather than as equal" in md


# --- item 10: scope guard -----------------------------------------------------------


@pytest.mark.smoke
def test_gate_scope_flags_unloadable_tiers_for_wmata(tmp_path, monkeypatch):
    """A missing yaml makes WMATA's scope undetermined; a loaded one and other agencies are unchanged."""
    from src import frequent_routes as fr

    assert "tiers_unavailable" not in sc.ewt_gate_scope("wmata")  # real config loads
    assert "tiers_unavailable" not in sc.ewt_gate_scope("sfmta")  # no designation, expected
    monkeypatch.setenv("WMATA_FREQUENT_ROUTES_PATH", str(tmp_path / "missing.yaml"))
    fr.reset_cache_for_tests()
    try:
        scope = sc.ewt_gate_scope("wmata")
        assert scope == {"default_gate_sec": 900, "tiers": {}, "tiers_unavailable": True}
        assert "tiers_unavailable" not in sc.ewt_gate_scope("sfmta")
    finally:
        monkeypatch.undo()
        fr.reset_cache_for_tests()


def test_undetermined_scope_is_not_like_for_like_and_says_so():
    """Unloadable tiers: reason 'undetermined' (not 'differs'), JSON and rendered line say so."""
    card = _scope_card({}, {})
    card["agencies"]["wmata"]["ewt_scope"]["tiers_unavailable"] = True
    card["comparison"] = sc.compare_direction(card["agencies"], "wmata")
    comp = card["comparison"]["sfmta"]["ewt"]
    assert comp["like_for_like"] is False
    assert comp["not_like_for_like_reasons"] == ["frequent_service_scope_undetermined"]
    md = sc.render_markdown(card)
    assert "could not be determined" in md
    assert "Differences that are not like-for-like:" in md
    assert "frequent-service scope differs" not in md
    assert "(not like-for-like across agencies, see below)" in md


@pytest.mark.smoke
def test_scope_undetermined_truth_table():
    """Only an explicit tiers_unavailable flag counts; absent flag or absent block does not."""
    flagged = {"default_gate_sec": 900, "tiers": {}, "tiers_unavailable": True}
    plain = {"default_gate_sec": 900, "tiers": {}}
    assert sc.ewt_scope_undetermined(flagged, plain)
    assert sc.ewt_scope_undetermined(plain, flagged)
    assert not sc.ewt_scope_undetermined(plain, plain)
    assert not sc.ewt_scope_undetermined(None, plain)


# --- item 11: like-for-like markers in the peer section -----------------------------


def test_peer_sections_carry_like_for_like_marker_when_false():
    """The peer's KPI row, day-type row and sensitivity table are marked, with footnotes."""
    card = _scope_card({"medium_freq": {"gate_sec": 1200, "n_routes": 3}}, {})
    md = sc.render_markdown(card)
    marker = (
        "Excess wait time (frequent service) (not like-for-like with WMATA Metrobus, see Summary)"
    )
    peer = md.split("## SFMTA (Muni) (comparison, headline only)")[1].split("## Method")[0]
    assert peer.count(f"| {marker} |") == 2  # KPI row and day-type row
    assert md.split("## Method")[1].count(f"| {marker} |") == 1  # peer's sensitivity table
    assert peer.count("Note: excess wait time here is not like-for-like with WMATA Metrobus") == 2
    subject = md.split("## WMATA Metrobus\n")[1].split("## Best and worst routes")[0]
    assert "not like-for-like with" not in subject  # the subject section is not marked


@pytest.mark.smoke
def test_like_for_like_marker_absent_or_true_renders_nothing_extra():
    """like_for_like true, or the key absent (older JSON), adds no marker or footnote."""
    equal = sc.render_markdown(_scope_card({}, {}))
    assert "not like-for-like with" not in equal
    card = _scope_card({"medium_freq": {"gate_sec": 1200, "n_routes": 3}}, {})
    for by_metric in card["comparison"].values():
        for key in ("like_for_like", "not_like_for_like_reasons"):
            by_metric["ewt"].pop(key)
    assert "not like-for-like with" not in sc.render_markdown(card)


@pytest.mark.smoke
def test_pr281_era_report_fixture_rerenders_byte_identical():
    """The October report as published by PR #281 (has ``like_for_like`` but no ``notes_revision``).

    Regression for review finding F1: new wording driven by a field that
    pre-revision JSON can already contain must still be gated on
    ``method.notes_revision``.
    """
    from pathlib import Path

    fixtures = Path(__file__).resolve().parent / "fixtures" / "scorecard"
    card = json.loads((fixtures / "pr281_era_2026-10.json").read_text())
    assert "notes_revision" not in card["method"]
    assert sc.render_markdown(card) == (fixtures / "pr281_era_2026-10.md").read_text()


def test_shared_date_is_counted_per_metric(db_session):
    """Two rail lines share a dominating date on OTP: the OTP note names it, the EWT note does not."""
    entries = [
        _entry("F", "non_bus", "2026-10-21", ("otp",)),
        _entry("K", "non_bus", "2026-10-21", ("otp",)),
        _entry("14", "bus", None, ("ewt",)),
    ]
    md = sc.render_markdown(_dominated_card(db_session, entries, ("otp", "ewt", "bunching")))
    summary = md.split("## WMATA Metrobus")[0]
    line = {
        m: next(x for x in summary.splitlines() if f"SFMTA (Muni) {m}" in x)
        for m in ("on-time performance", "excess wait time", "bunching rate")
    }
    assert (
        "2 of them (F, K) are dominated by the single date 2026-10-21 alone"
        in line["on-time performance"]
    )
    for m in ("excess wait time", "bunching rate"):
        assert "cannot affect this bus-only figure" in line[m]
        assert "single date" not in line[m]


def test_bus_routes_sharing_a_date_on_ewt_are_named_for_ewt_only(db_session):
    """Two bus routes flagged on EWT share a date: named in the EWT note, not in the OTP note."""
    entries = [
        _entry("14", "bus", "2026-10-21", ("ewt",)),
        _entry("9", "bus", "2026-10-21", ("ewt",)),
    ]
    md = sc.render_markdown(_dominated_card(db_session, entries, ("otp", "ewt")))
    summary = md.split("## WMATA Metrobus")[0]
    ewt = next(x for x in summary.splitlines() if "SFMTA (Muni) excess wait time" in x)
    otp = next(x for x in summary.splitlines() if "SFMTA (Muni) on-time performance" in x)
    assert "2 of them (14, 9) are dominated by the single date 2026-10-21 alone" in ewt
    assert "single date" not in otp


@pytest.mark.smoke
def test_pattern_runs_split_by_day_type_when_revised():
    """A Saturday no longer joins a weekday run (revised reports); older reports keep one run."""
    pats = [
        {
            "date": f"2026-09-{d:02d}",
            "kind": "timetable_differs",
            "day_type": "saturday" if d == 12 else "weekday",
            "active_services": ["X"],
        }
        for d in (8, 9, 10, 11, 12)
    ]
    runs = sc.group_pattern_runs(pats, by_day_type=True)
    assert [(r["start"], r["end"], r["day_types"]) for r in runs] == [
        ("2026-09-08", "2026-09-11", ["weekday"]),
        ("2026-09-12", "2026-09-12", ["saturday"]),
    ]
    old = sc.group_pattern_runs(pats)
    assert len(old) == 1 and old[0]["day_types"] == ["weekday", "saturday"]


@pytest.mark.smoke
def test_method_only_difference_with_robust_direction_has_a_summary_line():
    """The marker's "see Summary" target exists when only the EWT method differs (F7)."""
    card = _scope_card({}, {})
    comp = card["comparison"]["sfmta"]["ewt"]
    comp.update(
        {
            "like_for_like": False,
            "not_like_for_like_reasons": ["ewt_method_differs"],
            "method_comparable": False,
            "direction_robust": True,
        }
    )
    md = sc.render_markdown(card)
    summary = md.split("## WMATA Metrobus")[0]
    assert "(not like-for-like with WMATA Metrobus, see Summary)" in md
    assert "Differences that are not like-for-like:" in summary
    assert "not all computed under the same method" in summary
    assert "its direction is the same under every variant" in summary
    assert "Differences that are not robust:" not in summary
    # Unrevised JSON gets neither marker nor line.
    del card["method"]["notes_revision"]
    old = sc.render_markdown(card)
    assert "not like-for-like" not in old


@pytest.mark.smoke
def test_method_text_states_masking_limitation_and_undetermined_wording():
    """Revised Method names the two-week/edge limitation; undetermined line covers empty tiers."""
    card = _scope_card({}, {})
    md = sc.render_markdown(card)
    assert "a reduced stretch of two or more consecutive weeks, or a reduced week at the edge" in md
    assert "lists no medium-frequency routes" in md  # Method sentence
    card["agencies"]["wmata"]["ewt_scope"]["tiers_unavailable"] = True
    card["comparison"] = sc.compare_direction(card["agencies"], "wmata")
    md = sc.render_markdown(card)
    assert "could not be loaded, or lists no medium-frequency routes, when this report" in md


@pytest.mark.smoke
def test_epoch_held_date_reads_no_is_current_service_sets_and_renders_plainly(db_session):
    """A held date (#292) is feed_not_covering with no is_current lookups; the report says why."""
    _seed_snapshot(db_session, [_cal_range("WD", "MTWRF", "20260801", "20261231")])
    iso = "2026-10-14"
    out = sc.service_pattern_dates(
        db_session, {iso: None}, reason_by_date={iso: "no_epoch_eligible_snapshot"}
    )
    assert len(out) == 1
    entry = out[0]
    assert entry["kind"] == "feed_not_covering"
    assert entry["detail"] == "no eligible snapshot (id epoch)"
    assert entry["active_services"] == [] and entry["scheduled_trips"] == 0

    section = {
        "display_name": "WMATA",
        "gtfs_feed_versions": [
            {
                "snapshot_id": None,
                "feed_version": None,
                "loaded_at_utc": None,
                "reasons": ["no_epoch_eligible_snapshot"],
                "dates": [iso],
                "dates_computed_before_load": [],
            }
        ],
    }
    text = " ".join(sc._render_feed_versions(section))
    assert "no eligible snapshot (id epoch)" in text
    assert "None" not in text


# ---------------------------------------------------------------------------
# Revision note (issue #285)
# ---------------------------------------------------------------------------


def _committed_november() -> dict:
    """The committed November 2026 scorecard as first published on 2026-12-02, a fresh dict.

    The report has since been regenerated (PR #309), so the identity and the
    Muni figures the tests compare are pinned, and its revision block dropped.
    """
    reports = Path(__file__).resolve().parent.parent / "reports"
    card = json.loads((reports / "scorecard_wmata_2026-11-01_2026-11-30.json").read_text())
    card.pop("revision", None)
    card["generated_at_utc"] = "2026-12-02T20:30:04"
    card["provenance"]["git_commit"] = "37014f6b2a8437a7c24623aa96c797ea54ac2118"
    card["provenance"]["source_digest"] = (
        "b308f9b707514d5fb6e5fbb2d5ba4701ae6b0e0128a5d013a1a94e5e53fe3373"
    )
    sd = card["agencies"]["sfmta"]["metrics"]["service_delivered"]
    sd["mean"] = 0.9360637452997477
    sd["min"] = {"value": 0.8956971103142797, "date": "2026-11-30"}
    return card


def _moved_keys(revision: dict) -> set[tuple]:
    """``(change, agency, metric, statistic)`` of each entry in a revision's ``moved``."""
    return {(e["change"], e["agency"], e["metric"], e["statistic"]) for e in revision["moved"]}


@pytest.mark.smoke
def test_revision_lists_only_figures_that_print_differently():
    """Mean and lowest-day changes are listed with both values; a sub-rounding change is not."""
    previous = _committed_november()
    current = copy.deepcopy(previous)
    sd = current["agencies"]["sfmta"]["metrics"]["service_delivered"]
    sd["mean"] += 0.001  # 93.6% -> 93.7%
    old_min = dict(sd["min"])
    sd["min"] = {"value": 0.898, "date": "2026-11-13"}
    current["agencies"]["wmata"]["metrics"]["otp"]["mean"] += 1e-6  # prints the same

    revision = sc.build_revision(previous, current)

    assert _moved_keys(revision) == {
        ("changed", "sfmta", "service_delivered", "mean"),
        ("changed", "sfmta", "service_delivered", "min"),
    }
    low = next(e for e in revision["moved"] if e["statistic"] == "min")
    assert (low["previous"], low["previous_date"]) == (old_min["value"], old_min["date"])
    assert (low["new"], low["new_date"]) == (0.898, "2026-11-13")
    assert revision["previous_generated_at_utc"] == previous["generated_at_utc"]
    assert revision["previous_git_commit"] == previous["provenance"]["git_commit"]
    assert revision["previous_source_digest"] == previous["provenance"]["source_digest"]
    assert revision["reason"] is None


@pytest.mark.smoke
def test_revision_lists_a_date_only_change_and_days_included():
    """Same printed value on another date is a move, as is a different day count."""
    previous = _committed_november()
    current = copy.deepcopy(previous)
    metrics = current["agencies"]["wmata"]["metrics"]
    metrics["otp"]["max"]["date"] = "2026-11-08"
    metrics["bunching"]["n_days_included"] -= 1

    assert _moved_keys(sc.build_revision(previous, current)) == {
        ("changed", "wmata", "otp", "max"),
        ("changed", "wmata", "bunching", "days_included"),
    }


@pytest.mark.smoke
def test_revision_records_added_and_removed_agencies_and_metrics():
    """An agency or metric in only one version is recorded as added or removed."""
    previous = _committed_november()
    current = copy.deepcopy(previous)
    del current["agencies"]["sfmta"]
    del previous["agencies"]["wmata"]["metrics"]["bunching"]

    revision = sc.build_revision(previous, current)

    assert _moved_keys(revision) == {
        ("removed", "sfmta", None, None),
        ("added", "wmata", "bunching", None),
    }
    current["revision"] = revision
    current["peers"], current["comparison"], current["caveats"] = [], {}, []
    md = sc.render_markdown(current)
    assert "- SFMTA (Muni): removed (only in the previous version)" in md
    assert "- WMATA Metrobus bunching rate: added (not in the previous version)" in md


@pytest.mark.smoke
def test_revision_note_renders_from_the_block_only():
    """The paragraph sits before Summary, states reason and moves; method defines "moved"."""
    previous = _committed_november()
    current = copy.deepcopy(previous)
    sd = current["agencies"]["sfmta"]["metrics"]["service_delivered"]
    sd["min"] = {"value": 0.898, "date": "2026-11-13"}
    current["revision"] = sc.build_revision(previous, current, reason="A day was re-derived.")

    md = sc.render_markdown(current)

    head = md[: md.index("## Summary")]
    assert (
        "Revision: this report supersedes the version generated 2026-12-02 20:30:04 UTC "
        "(generator commit `37014f6b2a84`, source digest `b308f9b707514d5f`)." in head
    )
    assert "Reason: A day was re-derived." in head
    old_low = previous["agencies"]["sfmta"]["metrics"]["service_delivered"]["min"]
    assert (
        f"- SFMTA (Muni) service delivered, lowest day: "
        f"{sc.fmt_metric('service_delivered', old_low['value'])} ({old_low['date']}) "
        "to 89.8% (2026-11-13)" in head
    )
    assert "**Revision note.**" in md[md.index("## Method") :]

    del current["revision"]
    without = sc.render_markdown(current)
    assert "Revision:" not in without and "**Revision note.**" not in without


@pytest.mark.smoke
def test_unchanged_regeneration_says_nothing_moved():
    """No printed difference gives an empty list and says so."""
    previous = _committed_november()
    current = copy.deepcopy(previous)
    current["revision"] = sc.build_revision(previous, current)
    assert current["revision"]["moved"] == []
    md = sc.render_markdown(current)
    assert "No headline figure changed at the precision shown." in md
    assert "Reason:" not in md


@pytest.mark.smoke
def test_revision_tolerates_previous_json_without_provenance():
    """An older JSON with no provenance block still yields a revision and a note."""
    previous = _committed_november()
    current = copy.deepcopy(previous)
    del previous["provenance"]
    current["revision"] = sc.build_revision(previous, current)
    assert current["revision"]["previous_git_commit"] is None
    assert current["revision"]["previous_source_digest"] is None
    assert "(generator commit not recorded, source digest not recorded)" in sc.render_markdown(
        current
    )


_STEM = "scorecard_wmata_2026-10-01_2026-10-04"
_CLI_ARGS = ["--start", "2026-10-01", "--end", "2026-10-04", "--no-compare"]


def _git_in(repo: Path, *args: str) -> None:
    """Run git in a scratch repository, independent of the user's configuration."""
    base = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com"]
    base += ["-c", "commit.gpgsign=false", "-c", f"core.hooksPath={os.devnull}"]
    subprocess.run([*base, *args], cwd=repo, check=True, capture_output=True)


@pytest.fixture
def scratch_repo(tmp_path, monkeypatch) -> Path:
    """A seeded SQLite DB and an empty git repository standing in for the CLI's repo root."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    from src.models import Base

    url = f"sqlite:///{tmp_path / 'scorecard.db'}"
    engine = create_engine(url)
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    _seed(session)
    session.close()
    engine.dispose()
    monkeypatch.setenv("DATABASE_URL", url)

    repo = tmp_path / "repo"
    repo.mkdir()
    _git_in(repo, "init", "-q")
    monkeypatch.setattr(cli, "REPO_ROOT", repo.resolve())
    return repo


def _generate(out: Path, *extra: str) -> dict:
    """Run the CLI into ``out`` and return the JSON it wrote."""
    assert cli.main([*_CLI_ARGS, "--out", str(out), *extra]) == 0
    return json.loads((out / f"{_STEM}.json").read_text())


def _publish(repo: Path, otp_mean: float) -> dict:
    """Generate a report, set its OTP mean to ``otp_mean``, and commit it."""
    out = repo / "reports"
    card = _generate(out)
    card["agencies"]["wmata"]["metrics"]["otp"]["mean"] = otp_mean
    (out / f"{_STEM}.json").write_text(json.dumps(card))
    _git_in(repo, "add", "reports")
    _git_in(repo, "commit", "-q", "-m", "publish")
    return card


@pytest.mark.smoke
def test_cli_compares_against_committed_version_not_the_file_on_disk(scratch_repo):
    """Regenerating twice before committing still compares with the published version."""
    out = scratch_repo / "reports"
    assert "revision" not in _generate(out)  # nothing committed yet
    _publish(scratch_repo, 60.0)

    first = _generate(out)
    second = _generate(out, "--revision-reason", "Data was corrected.")

    for card in (first, second):
        (entry,) = card["revision"]["moved"]
        assert (entry["statistic"], entry["previous"]) == ("mean", 60.0)
        assert entry["new"] == pytest.approx(70.0)
    assert second["revision"]["reason"] == "Data was corrected."
    assert "Reason: Data was corrected." in (out / f"{_STEM}.md").read_text()


@pytest.mark.smoke
def test_cli_supersedes_overrides_the_committed_version(scratch_repo, tmp_path):
    """--supersedes names the previous JSON explicitly, also for an out dir outside the repo."""
    published = _publish(scratch_repo, 60.0)
    published["agencies"]["wmata"]["metrics"]["otp"]["mean"] = 50.0
    named = tmp_path / "named.json"
    named.write_text(json.dumps(published))

    inside = _generate(scratch_repo / "reports", "--supersedes", str(named))
    outside = _generate(tmp_path / "out", "--supersedes", str(named))

    assert [e["previous"] for e in inside["revision"]["moved"]] == [50.0]
    assert [e["previous"] for e in outside["revision"]["moved"]] == [50.0]


@pytest.mark.smoke
def test_cli_out_dir_outside_the_repo_has_no_revision(scratch_repo, tmp_path):
    """Without a committed counterpart there is nothing to supersede."""
    _publish(scratch_repo, 60.0)
    assert "revision" not in _generate(tmp_path / "out")


@pytest.mark.smoke
def test_cli_without_git_has_no_revision(scratch_repo, monkeypatch):
    """When git is unavailable the report is generated without a revision block."""
    _publish(scratch_repo, 60.0)
    monkeypatch.setattr(cli, "_git", lambda *args: None)
    assert "revision" not in _generate(scratch_repo / "reports")


@pytest.mark.smoke
@pytest.mark.parametrize(
    "content, message",
    [
        (None, "cannot read"),
        ("not json", "cannot read"),
        ("[]", "not a scorecard"),
        ({"period": {"start": "2026-09-01", "end": "2026-09-30"}}, "is for"),
        ({"subject": "sfmta", "agencies": {"sfmta": {"metrics": {}}}}, "is for"),
    ],
)
def test_cli_supersedes_errors_write_nothing(scratch_repo, tmp_path, capsys, content, message):
    """A missing, unreadable or mismatched previous JSON is an error and nothing is written."""
    named = tmp_path / "named.json"
    if isinstance(content, dict):
        card = _generate(tmp_path / "seed")
        named.write_text(json.dumps({**card, **content}))
    elif content is not None:
        named.write_text(content)
    out = tmp_path / "out"

    rc = cli.main([*_CLI_ARGS, "--out", str(out), "--supersedes", str(named)])

    assert rc == 2
    assert message in capsys.readouterr().err
    assert not out.exists()


@pytest.mark.smoke
def test_cli_revision_reason_needs_a_superseded_version(scratch_repo, capsys):
    """--revision-reason with nothing to supersede errors before writing."""
    out = scratch_repo / "reports"
    rc = cli.main([*_CLI_ARGS, "--out", str(out), "--revision-reason", "Why."])
    assert rc == 2
    assert "--revision-reason" in capsys.readouterr().err
    assert not out.exists()


@pytest.mark.smoke
def test_cli_compares_with_main_after_a_regeneration_is_committed_on_a_branch(scratch_repo, capsys):
    """A regeneration committed on a branch is unpublished: main's version stays superseded."""
    published = _publish(scratch_repo, 60.0)
    _git_in(scratch_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _git_in(scratch_repo, "checkout", "-q", "-b", "regen")
    out = scratch_repo / "reports"
    _generate(out)
    _git_in(scratch_repo, "add", "reports")
    _git_in(scratch_repo, "commit", "-q", "-m", "regenerate")
    capsys.readouterr()

    card = _generate(out)

    assert [e["previous"] for e in card["revision"]["moved"]] == [60.0]
    said = capsys.readouterr().out
    assert f"supersedes the version generated {published['generated_at_utc']} UTC" in said
    assert "merge base of HEAD and origin/main" in said
    assert "origin/main unavailable" not in said


@pytest.mark.smoke
def test_cli_says_what_it_superseded_including_the_head_fallback(scratch_repo, tmp_path, capsys):
    """Every run prints one line: the version superseded and its source, or that there is none."""
    out = scratch_repo / "reports"
    _generate(out)
    assert "no superseded version found (origin/main unavailable" in capsys.readouterr().out

    published = _publish(scratch_repo, 60.0)
    capsys.readouterr()
    _generate(out)
    said = capsys.readouterr().out
    commit = published["provenance"]["git_commit"]
    short = commit[:12] if commit else "not recorded"
    assert f"UTC (commit {short}) from HEAD:reports/{_STEM}.json" in said
    assert "origin/main unavailable" in said

    named = tmp_path / "named.json"
    named.write_text(json.dumps(published))
    _generate(out, "--supersedes", str(named))
    assert f"from {named}" in capsys.readouterr().out

    _git_in(scratch_repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _generate(tmp_path / "elsewhere")
    assert "no superseded version found\n" in capsys.readouterr().out


@pytest.mark.smoke
@pytest.mark.parametrize(
    "reason, printed",
    [
        ("A day was re-derived", "Reason: A day was re-derived. "),
        ("Why?", "Reason: Why? "),
        ("Fixed!", "Reason: Fixed! "),
    ],
)
def test_revision_reason_is_closed_when_rendered_and_stored_verbatim(reason, printed):
    """A reason without closing punctuation gets a full stop in the report only."""
    previous = _committed_november()
    current = copy.deepcopy(previous)
    current["revision"] = sc.build_revision(previous, current, reason=reason)
    assert current["revision"]["reason"] == reason
    assert printed in sc.render_markdown(current)


@pytest.mark.smoke
@pytest.mark.parametrize("changed", [False, True])
def test_revision_paragraph_says_what_is_compared(changed):
    """The paragraph itself warns that only the headline figures are compared."""
    previous = _committed_november()
    current = copy.deepcopy(previous)
    if changed:
        current["agencies"]["wmata"]["metrics"]["otp"]["mean"] += 1
    current["revision"] = sc.build_revision(previous, current)
    md = sc.render_markdown(current)
    assert (
        "Only the Summary's headline metrics are compared, so other figures in this report "
        "may differ too." in md[: md.index("## Summary")]
    )


@pytest.mark.smoke
def test_cli_writes_neither_file_when_rendering_fails(scratch_repo, tmp_path, monkeypatch):
    """A rendering failure leaves no JSON without its Markdown."""

    def _fail(card):
        """Stand in for a renderer bug."""
        raise RuntimeError("render failed")

    monkeypatch.setattr(cli, "render_markdown", _fail)
    out = tmp_path / "out"
    with pytest.raises(RuntimeError):
        cli.main([*_CLI_ARGS, "--out", str(out)])
    assert not out.exists()


def _set_path(card: dict, path: tuple, value) -> None:
    """Set ``card[path[0]][path[1]]... = value``."""
    for key in path[:-1]:
        card = card[key]
    card[path[-1]] = value


@pytest.mark.smoke
@pytest.mark.parametrize(
    "path, value",
    [
        (("period",), []),
        (("agencies",), []),
        (("agencies", "wmata"), None),
        (("agencies", "wmata", "metrics"), []),
        (("agencies", "wmata", "metrics", "otp"), 3),
        (("agencies", "wmata", "metrics", "otp", "mean"), "70"),
        (("agencies", "wmata", "metrics", "otp", "median"), True),
        (("agencies", "wmata", "metrics", "otp", "min"), [1]),
        (("agencies", "wmata", "metrics", "otp", "max"), {"value": "x", "date": "2026-10-01"}),
        (("provenance",), "abc"),
        (("provenance", "git_commit"), 5),
        (("generated_at_utc",), 5),
    ],
)
def test_cli_malformed_superseded_json_is_a_clear_error(
    scratch_repo, tmp_path, capsys, path, value
):
    """A previous JSON of the wrong shape exits 2 with a message and writes nothing."""
    card = _generate(tmp_path / "seed")
    _set_path(card, path, value)
    named = tmp_path / "named.json"
    named.write_text(json.dumps(card))
    out = tmp_path / "out"

    rc = cli.main([*_CLI_ARGS, "--out", str(out), "--supersedes", str(named)])

    assert rc == 2
    assert "is not a scorecard JSON" in capsys.readouterr().err
    assert not out.exists()

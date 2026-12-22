"""Tests for the per-agency configuration loader."""

import pytest

from src.agency_config import (
    CompletenessPolicy,
    MissingAgencyDatabaseUrlError,
    load_agency_config,
    parse_completeness,
    request_kwargs,
    resolve_agency_db_url,
)


def test_load_sfmta_config():
    """sfmta.yaml loads with the spec'd cadences and Pacific timezone."""
    cfg = load_agency_config("sfmta")
    assert cfg.name == "sfmta"
    assert cfg.timezone == "America/Los_Angeles"
    assert cfg.tick_sec == 60
    assert cfg.trip_updates_every_ticks == 2  # 120s
    assert cfg.vehicle_positions_every_ticks == 3  # 180s
    assert cfg.auth_style == "query"
    assert cfg.extra_params == {"agency": "SF"}
    assert cfg.api_key_env == "SFMTA_API_KEY"
    assert cfg.database_url_env == "SFMTA_DATABASE_URL"
    assert cfg.static_gtfs_url == "https://api.511.org/transit/datafeeds"
    assert cfg.static_gtfs_params == {"operator_id": "SF"}


def test_load_wmata_config_captures_current_defaults():
    """wmata.yaml documents today's implicit collector settings."""
    cfg = load_agency_config("wmata")
    assert cfg.timezone == "America/New_York"
    assert cfg.tick_sec == 30
    assert cfg.trip_updates_every_ticks == 1  # 30s
    assert cfg.vehicle_positions_every_ticks == 2  # 60s
    assert cfg.auth_style == "header"
    assert cfg.database_url_env == "DATABASE_URL"
    assert cfg.static_gtfs_url == "https://api.wmata.com/gtfs/bus-gtfs-static.zip"
    assert cfg.static_gtfs_params == {}


def test_load_unknown_agency_raises():
    """A missing yaml file is a clear error, not a silent default."""
    with pytest.raises(FileNotFoundError):
        load_agency_config("bart")


def test_request_kwargs_query_auth():
    """Query-auth agencies put the key and extra params in the query string."""
    cfg = load_agency_config("sfmta")
    kwargs = request_kwargs(cfg, api_key="SECRET")
    assert kwargs == {"params": {"api_key": "SECRET", "agency": "SF"}}


def test_request_kwargs_header_auth():
    """Header-auth agencies (WMATA) put the key in headers, params empty."""
    cfg = load_agency_config("wmata")
    kwargs = request_kwargs(cfg, api_key="SECRET")
    assert kwargs == {"headers": {"api_key": "SECRET"}}


def test_resolve_agency_db_url_raises_when_env_var_unset(monkeypatch):
    """Non-WMATA agencies must fail loudly rather than fall back to DATABASE_URL.

    NOTES-100: this is the shared home for the guard originally introduced
    in ``pipelines/replay_archive_to_state.py`` (NOTES-96) -- now every
    agency-aware pipeline (derivation, aggregation, GTFS reload) imports
    it from here instead of duplicating the check per module.
    """
    monkeypatch.delenv("SFMTA_DATABASE_URL", raising=False)
    cfg = load_agency_config("sfmta")

    with pytest.raises(MissingAgencyDatabaseUrlError, match="SFMTA_DATABASE_URL"):
        resolve_agency_db_url(cfg)


def test_resolve_agency_db_url_returns_value_when_set(monkeypatch):
    """When the agency's env var IS set, its value is returned untouched."""
    monkeypatch.setenv("SFMTA_DATABASE_URL", "postgresql:///sfmta_test")
    cfg = load_agency_config("sfmta")

    assert resolve_agency_db_url(cfg) == "postgresql:///sfmta_test"


def test_resolve_agency_db_url_wmata_unset_is_not_an_error(monkeypatch):
    """WMATA's own env var IS DATABASE_URL, so an unset value is not a
    misrouting risk -- it hits ``get_session``'s ordinary (pre-existing)
    failure mode, not the multi-agency guard.
    """
    monkeypatch.delenv("DATABASE_URL", raising=False)
    cfg = load_agency_config("wmata")

    assert resolve_agency_db_url(cfg) is None


def test_vp_and_s3_fields_load_for_both_agencies():
    """The stateless collector's VP-archive dirs and S3 prefixes come from yaml."""
    wmata = load_agency_config("wmata")
    assert wmata.vp_archive_dir == "archive/vp_snapshots"
    assert wmata.s3_bucket == "wmata-dashboard-backups"
    assert wmata.s3_tu_prefix == "raw-jsonl-archive/"
    assert wmata.s3_vp_prefix == "raw-jsonl-archive/vp/"

    sfmta = load_agency_config("sfmta")
    assert sfmta.vp_archive_dir == "archive/sfmta_vp_snapshots"
    assert sfmta.s3_bucket == "wmata-dashboard-backups"
    assert sfmta.s3_tu_prefix == "raw-jsonl-archive/sfmta/"
    assert sfmta.s3_vp_prefix == "raw-jsonl-archive/sfmta_vp/"


# --- completeness: block (issue #270) ---------------------------------------


def test_completeness_block_loads_for_both_agencies():
    """Both agency YAMLs carry the investigated gap defaults (90 min, 05-24).

    Only SFMTA's feed files post-midnight trips under the next day (#304).
    """
    assert load_agency_config("wmata").completeness == CompletenessPolicy(90, 5, 24, False)
    assert load_agency_config("sfmta").completeness == CompletenessPolicy(90, 5, 24, True)


def test_parse_completeness_defaults_and_overrides():
    """A missing block gives the defaults; keys override individually."""
    assert parse_completeness(None) == CompletenessPolicy()
    assert parse_completeness({}) == CompletenessPolicy()
    assert parse_completeness({"feed_gap_max_minutes": 60}) == CompletenessPolicy(60, 5, 24)
    assert parse_completeness(
        {"service_start_hour": 0, "service_end_hour": 24}
    ) == CompletenessPolicy(90, 0, 24)
    assert parse_completeness({"post_midnight_filed_next_day": True}) == CompletenessPolicy(
        90, 5, 24, True
    )


@pytest.mark.parametrize(
    "raw, message",
    [
        ({"feed_gap_minutes": 90}, "Unknown completeness key"),
        ({"feed_gap_max_minutes": "90"}, "must be an integer"),
        ({"feed_gap_max_minutes": 90.0}, "must be an integer"),
        ({"feed_gap_max_minutes": True}, "must be an integer"),
        ({"service_start_hour": None}, "must be an integer"),
        ({"feed_gap_max_minutes": 0}, "must be positive"),
        ({"post_midnight_filed_next_day": "true"}, "must be a boolean"),
        ({"post_midnight_filed_next_day": 1}, "must be a boolean"),
        ({"service_start_hour": -1}, "0 <= start < end <= 24"),
        ({"service_end_hour": 25}, "0 <= start < end <= 24"),
        ({"service_start_hour": 10, "service_end_hour": 10}, "0 <= start < end <= 24"),
        ({"service_start_hour": 12, "service_end_hour": 6}, "0 <= start < end <= 24"),
        ([90], "must be a mapping"),
    ],
)
def test_parse_completeness_rejects_bad_values(raw, message):
    """Typos, non-integers (bools included), and empty/out-of-day windows fail loudly."""
    with pytest.raises(ValueError, match=message):
        parse_completeness(raw, "test.yaml")


@pytest.mark.smoke
def test_id_epochs_load_per_agency():
    """WMATA lists the 2026-12-09 renumbering; SFMTA has none."""
    from datetime import date

    assert load_agency_config("wmata").id_epochs == (date(2026, 12, 9),)
    assert load_agency_config("sfmta").id_epochs == ()


@pytest.mark.smoke
def test_parse_id_epochs_accepts_dates_and_iso_strings_sorted():
    """YAML dates and ISO strings both parse; the result is sorted; None/[] -> ()."""
    from datetime import date

    from src.agency_config import parse_id_epochs

    assert parse_id_epochs(None) == ()
    assert parse_id_epochs([]) == ()
    assert parse_id_epochs(["2027-06-01", date(2026, 12, 9)]) == (
        date(2026, 12, 9),
        date(2027, 6, 1),
    )


@pytest.mark.parametrize("raw", ["2026-12-09", ["12/09/2026"], [20261209], [True]])
def test_parse_id_epochs_rejects_bad_values(raw):
    """A non-list or non-date entry fails loudly rather than disabling the guard."""
    from src.agency_config import parse_id_epochs

    with pytest.raises(ValueError, match="id_epochs"):
        parse_id_epochs(raw, "test.yaml")


@pytest.mark.smoke
def test_trip_update_service_day_end_hour_loads_per_agency():
    """SFMTA cuts date-D predictions at hour 27; WMATA has no cutoff (issue #306)."""
    assert load_agency_config("sfmta").trip_update_service_day_end_hour == 27
    assert load_agency_config("wmata").trip_update_service_day_end_hour is None


@pytest.mark.smoke
def test_parse_trip_update_service_day_end_hour_accepts_none_and_ints():
    """A missing key means no cutoff; integers of 24 or more pass through."""
    from src.agency_config import parse_trip_update_service_day_end_hour

    assert parse_trip_update_service_day_end_hour(None) is None
    assert parse_trip_update_service_day_end_hour(24) == 24
    assert parse_trip_update_service_day_end_hour(27) == 27


@pytest.mark.smoke
@pytest.mark.parametrize("raw", ["27", 27.0, True, 23, 3, 0, -1, [27]])
def test_parse_trip_update_service_day_end_hour_rejects_bad_values(raw):
    """Non-integers (bools included) and hours inside the service day fail loudly."""
    from src.agency_config import parse_trip_update_service_day_end_hour

    with pytest.raises(ValueError, match="trip_update_service_day_end_hour in test.yaml"):
        parse_trip_update_service_day_end_hour(raw, "test.yaml")

"""Per-agency collector configuration loaded from config/agencies/*.yaml.

Each yaml captures everything agency-specific about data collection: feed
URLs, auth placement, polling cadences, archive/pid paths, and env-var
names for secrets. The dataclass is the seed of the multi-agency stateless
collector: anything that can't be expressed here is, by definition, a
code change that collector needs.
"""

import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import yaml

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config" / "agencies"


@dataclass(frozen=True)
class RetentionPolicy:
    """How long one agency keeps each data tier in its local database.

    Read from the optional ``retention:`` block of the agency YAML (see
    ``config/agencies/*.yaml`` and ``docs/DEPLOYMENT.md`` §12.4). Daily
    aggregates (``system_metrics_daily``, ``route_metrics_daily_overlay``,
    ``route_headway_metrics``) are never pruned, so they have no knob.

    Attributes:
        stop_level_days: Service dates of ``stop_events`` + ``runs`` kept,
            counted back from (and including) the latest fully derived
            service date. Must exceed the refresh's zero-runs lookback (14)
            so a pruned date can never look like a hole.
        raw_days: Service dates whose raw inputs (``vehicle_positions``
            UTC days, ``trip_update_state``) are kept. At least 3: the VP
            reader window for date D reaches agency-local midnight D+2.
        apply_after_refresh: When true, ``pipelines/refresh_by_day.py``
            applies retention after its end-of-run housekeeping. Default
            false — deletes need the owner's explicit opt-in.
    """

    stop_level_days: int = 35
    raw_days: int = 7
    apply_after_refresh: bool = False


# Floors enforced on every RetentionPolicy (see its docstring for why).
MIN_STOP_LEVEL_DAYS = 15
MIN_RAW_DAYS = 3


def parse_retention(raw: dict | None, source: str = "<config>") -> RetentionPolicy:
    """Build a RetentionPolicy from a YAML ``retention:`` block (None = shallow default).

    Raises ValueError for unknown keys or values below the floors, so a
    typo can never silently shorten (or disable) a retention window.
    """
    if raw is None:
        return RetentionPolicy()
    if not isinstance(raw, dict):
        raise ValueError(f"retention in {source} must be a mapping, got {type(raw).__name__}")
    allowed = {"stop_level_days", "raw_days", "apply_after_refresh"}
    unknown = set(raw) - allowed
    if unknown:
        raise ValueError(f"Unknown retention key(s) {sorted(unknown)} in {source}")

    def _int(key: str, default: int) -> int:
        """A real YAML integer (bools, floats and strings are rejected, not coerced)."""
        value = raw.get(key, default)
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                f"retention.{key} in {source} must be an integer, got {value!r} "
                f"({type(value).__name__})"
            )
        return value

    switch = raw.get("apply_after_refresh", False)
    if not isinstance(switch, bool):
        # The switch enables automatic deletes: "false"/"no"/0 must not read as on.
        raise ValueError(
            f"retention.apply_after_refresh in {source} must be true or false (a YAML "
            f"boolean, unquoted), got {switch!r} ({type(switch).__name__})"
        )
    policy = RetentionPolicy(
        stop_level_days=_int("stop_level_days", RetentionPolicy.stop_level_days),
        raw_days=_int("raw_days", RetentionPolicy.raw_days),
        apply_after_refresh=switch,
    )
    if policy.stop_level_days < MIN_STOP_LEVEL_DAYS:
        raise ValueError(
            f"retention.stop_level_days={policy.stop_level_days} in {source} is below "
            f"{MIN_STOP_LEVEL_DAYS} (must exceed the refresh's 14-day zero-runs lookback)"
        )
    if policy.raw_days < MIN_RAW_DAYS:
        raise ValueError(
            f"retention.raw_days={policy.raw_days} in {source} is below {MIN_RAW_DAYS} "
            "(the VP window for date D reads UTC days D..D+2)"
        )
    return policy


@dataclass(frozen=True)
class CompletenessPolicy:
    """Per-agency rules for the ``data_quality`` stamp (issues #270, #304).

    Read from the optional ``completeness:`` block of the agency YAML; the
    coverage threshold itself stays derived from the collector cadence
    (``src.data_completeness.agency_coverage_threshold``). A date is
    stamped ``partial`` when either feed (trip updates or vehicle
    positions) goes silent for longer than ``feed_gap_max_minutes`` inside
    the agency-local service-hours window — see
    ``src/data_completeness.py`` for the full rule and how a feed whose
    rows were pruned is treated.

    Defaults come from the 2026-11-25 investigation (#270): over every
    date in both databases a 90-minute limit inside 05:00–24:00 local
    flagged exactly the three known outage days (SFMTA 10/21, 8/08, 8/09)
    and nothing else; 60 minutes also flagged SFMTA 11/13 and WMATA 7/03.

    Attributes:
        feed_gap_max_minutes: Longest tolerated silence of either feed, in
            minutes, inside the service-hours window. A longer gap stamps
            the date ``partial``.
        service_start_hour: Agency-local wall-clock hour the window opens
            on the service date (0–23).
        service_end_hour: Agency-local wall-clock hour it closes; 24 means
            the following local midnight. Must exceed ``service_start_hour``.
        post_midnight_filed_next_day: True when the agency's real-time feed
            reports a trip scheduled at or after 24:00 of service date D
            with ``start_date`` D+1, so D's tail is only written when D+1 is
            derived. D is then ``partial`` until D+1 has been derived
            (issue #304).
    """

    feed_gap_max_minutes: int = 90
    service_start_hour: int = 5
    service_end_hour: int = 24
    post_midnight_filed_next_day: bool = False


def parse_completeness(raw: dict | None, source: str = "<config>") -> CompletenessPolicy:
    """Build a CompletenessPolicy from a YAML ``completeness:`` block (None = defaults).

    Raises ValueError for unknown keys, wrongly typed values, or a window
    that is empty or outside a single local day, so a typo can never
    silently disable a rule.
    """
    if raw is None:
        return CompletenessPolicy()
    if not isinstance(raw, dict):
        raise ValueError(f"completeness in {source} must be a mapping, got {type(raw).__name__}")
    integers = {"feed_gap_max_minutes", "service_start_hour", "service_end_hour"}
    flags = {"post_midnight_filed_next_day"}
    unknown = set(raw) - integers - flags
    if unknown:
        raise ValueError(f"Unknown completeness key(s) {sorted(unknown)} in {source}")
    values = {}
    for key in flags:
        value = raw.get(key, getattr(CompletenessPolicy, key))
        if not isinstance(value, bool):
            raise ValueError(
                f"completeness.{key} in {source} must be a boolean, got {value!r} "
                f"({type(value).__name__})"
            )
        values[key] = value
    for key in integers:
        value = raw.get(key, getattr(CompletenessPolicy, key))
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                f"completeness.{key} in {source} must be an integer, got {value!r} "
                f"({type(value).__name__})"
            )
        values[key] = value
    policy = CompletenessPolicy(**values)
    if policy.feed_gap_max_minutes <= 0:
        raise ValueError(f"completeness.feed_gap_max_minutes in {source} must be positive")
    if not (0 <= policy.service_start_hour < policy.service_end_hour <= 24):
        raise ValueError(
            f"completeness service hours in {source} must satisfy 0 <= start < end <= 24, "
            f"got {policy.service_start_hour}..{policy.service_end_hour}"
        )
    return policy


def parse_id_epochs(raw, source: str = "<config>") -> tuple[date, ...]:
    """Build the sorted id-epoch tuple from a YAML ``id_epochs:`` list (None = none).

    Each entry is a service date (agency-local) from which the agency's
    real-time feeds use a renumbered id space; see
    ``src.gtfs_versioning.resolve_gtfs_snapshot_for_date``. Entries may be
    YAML dates or ISO ``YYYY-MM-DD`` strings. Raises ValueError for a
    non-list or an entry that is not a date, so a typo can never silently
    disable the guard.
    """
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ValueError(f"id_epochs in {source} must be a list of dates, got {raw!r}")
    epochs = []
    for item in raw:
        if isinstance(item, date) and not hasattr(item, "hour"):
            epochs.append(item)
        elif isinstance(item, str):
            try:
                epochs.append(date.fromisoformat(item))
            except ValueError:
                raise ValueError(
                    f"id_epochs entry {item!r} in {source} is not YYYY-MM-DD"
                ) from None
        else:
            raise ValueError(f"id_epochs entry {item!r} in {source} must be a date (YYYY-MM-DD)")
    return tuple(sorted(set(epochs)))


def parse_trip_update_service_day_end_hour(raw, source: str = "<config>") -> int | None:
    """Validate the optional ``trip_update_service_day_end_hour`` value (None = no cutoff).

    The value is a number of wall-clock hours counted from local midnight
    of a service date D (27 = 03:00 on D+1); the archive replay drops
    rows filed under D that belong at or after it (issue #306; see
    ``pipelines/replay_archive_to_state.py``). It must be an
    integer of at least 24, so a typo can never cut into the calendar day
    itself. Raises ValueError otherwise.
    """
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(
            f"trip_update_service_day_end_hour in {source} must be an integer, got {raw!r} "
            f"({type(raw).__name__})"
        )
    if raw < 24:
        raise ValueError(
            f"trip_update_service_day_end_hour in {source} must be 24 or more, got {raw}"
        )
    return raw


@dataclass(frozen=True)
class AgencyConfig:
    """Immutable snapshot of one agency's collection parameters."""

    name: str
    display_name: str
    timezone: str
    api_key_env: str
    auth_style: str  # "header" | "query"
    trip_updates_url: str
    vehicle_positions_url: str
    extra_params: dict
    static_gtfs_url: str
    static_gtfs_params: dict
    tick_sec: int
    trip_updates_every_ticks: int
    vehicle_positions_every_ticks: int
    archive_dir: str
    vp_archive_dir: str
    pid_file: str
    heartbeat_name: str
    database_url_env: str
    healthcheck_url_env: str
    s3_bucket: str
    s3_tu_prefix: str
    s3_vp_prefix: str
    # Local-DB retention tiers (optional YAML block; shallow-tier default).
    retention: RetentionPolicy = RetentionPolicy()
    # Per-feed gap rule for the data_quality stamp (optional YAML block).
    completeness: CompletenessPolicy = CompletenessPolicy()
    # Service dates (agency-local, ascending) from which the real-time feeds use
    # renumbered ids (issue #292); empty = never renumbered.
    id_epochs: tuple[date, ...] = ()
    # Wall-clock hours after a service date's local midnight at which the archive
    # replay stops accepting rows filed under it (issue #306); None = never.
    trip_update_service_day_end_hour: int | None = None


def load_agency_config(name: str) -> AgencyConfig:
    """Load ``config/agencies/<name>.yaml`` into an AgencyConfig.

    Raises FileNotFoundError for unknown agencies and ValueError for an
    unrecognized ``api.auth`` style, so misconfiguration fails loudly at
    startup rather than silently at request time.
    """
    path = CONFIG_DIR / f"{name}.yaml"
    if not path.exists():
        raise FileNotFoundError(f"No agency config at {path}")
    raw = yaml.safe_load(path.read_text())

    auth_style = raw["api"]["auth"]
    if auth_style not in ("header", "query"):
        raise ValueError(f"Unknown auth style {auth_style!r} in {path}")

    return AgencyConfig(
        name=raw["name"],
        display_name=raw["display_name"],
        timezone=raw["timezone"],
        api_key_env=raw["api"]["key_env"],
        auth_style=auth_style,
        trip_updates_url=raw["api"]["trip_updates_url"],
        vehicle_positions_url=raw["api"]["vehicle_positions_url"],
        extra_params=raw["api"].get("extra_params") or {},
        static_gtfs_url=raw["api"]["static_gtfs_url"],
        static_gtfs_params=raw["api"].get("static_gtfs_params") or {},
        tick_sec=raw["collector"]["tick_sec"],
        trip_updates_every_ticks=raw["collector"]["trip_updates_every_ticks"],
        vehicle_positions_every_ticks=raw["collector"]["vehicle_positions_every_ticks"],
        archive_dir=raw["collector"]["archive_dir"],
        vp_archive_dir=raw["collector"]["vp_archive_dir"],
        pid_file=raw["collector"]["pid_file"],
        heartbeat_name=raw["collector"]["heartbeat_name"],
        database_url_env=raw["database"]["url_env"],
        healthcheck_url_env=raw["healthcheck"]["url_env"],
        s3_bucket=raw["s3"]["bucket"],
        s3_tu_prefix=raw["s3"]["tu_prefix"],
        s3_vp_prefix=raw["s3"]["vp_prefix"],
        retention=parse_retention(raw.get("retention"), str(path)),
        completeness=parse_completeness(raw.get("completeness"), str(path)),
        id_epochs=parse_id_epochs(raw.get("id_epochs"), str(path)),
        trip_update_service_day_end_hour=parse_trip_update_service_day_end_hour(
            raw.get("trip_update_service_day_end_hour"), str(path)
        ),
    )


class MissingAgencyDatabaseUrlError(RuntimeError):
    """Raised when a non-WMATA agency's database env var isn't set.

    ``get_session(db_url=None)`` silently falls back to ``DATABASE_URL``
    (the WMATA default). Without this guard, an agency-aware pipeline run
    (replay, derivation, aggregation, GTFS reload, ...) with e.g.
    ``--agency sfmta`` and ``SFMTA_DATABASE_URL`` unset would silently
    write into the WMATA production database instead of failing — a
    correctness-critical footgun, not a convenience default. WMATA itself
    is exempt: its configured env var IS ``DATABASE_URL``, so an unset
    value there is the same, already-understood failure mode
    ``get_session``/``get_engine`` have always had.

    Originally introduced (NOTES-96) as a private helper in
    ``pipelines/replay_archive_to_state.py``; moved here (NOTES-100) once
    a second pipeline needed the identical check — every agency-aware
    entry point imports it from this one shared home instead of
    redefining it per module.
    """


def resolve_agency_db_url(cfg: AgencyConfig) -> str | None:
    """Return the DB URL env var value for ``cfg``, failing loudly if missing.

    See ``MissingAgencyDatabaseUrlError`` for why this doesn't just let
    ``get_session`` fall back to ``DATABASE_URL`` for non-WMATA agencies.
    """
    db_url = os.getenv(cfg.database_url_env)
    if not db_url and cfg.database_url_env != "DATABASE_URL":
        raise MissingAgencyDatabaseUrlError(
            f"{cfg.database_url_env} is not set. Running agency "
            f"{cfg.name!r} would otherwise silently fall back to "
            "DATABASE_URL (the WMATA default) and could write into the "
            "wrong database."
        )
    return db_url


def request_kwargs(cfg: AgencyConfig, api_key: str) -> dict:
    """Build the requests.get kwargs that authenticate against this agency.

    Header-auth agencies (WMATA) send the key as an ``api_key`` header;
    query-auth agencies (511.org) send it as an ``api_key`` query param
    merged with the agency's ``extra_params`` (e.g. ``agency=SF``).
    """
    if cfg.auth_style == "header":
        return {"headers": {"api_key": api_key}}
    return {"params": {"api_key": api_key, **cfg.extra_params}}

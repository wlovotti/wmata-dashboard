# CLAUDE.md

WMATA bus-performance profile for local transit advocacy, with peer
agencies (SFMTA/Muni first) as shallow comparison points. FastAPI +
Postgres backend, React/Vite frontend. **The laptop's local PostgreSQL
16 (`wmata_dashboard`) is the system of record**; a stateless nano
collector polls WMATA + SFMTA GTFS-RT and uploads raw JSONL to S3 (no
database on the collector box). API + frontend run locally against the
local DB. Freshness is on demand: run `bin/pull-and-derive.sh` by hand
— one service date at a time it fetches just that date's raw files from
S3, loads VP, replays, derives, and deletes the local raw files once
verified in S3 (`pipelines/refresh_by_day.py`; S3 is the raw store — the
laptop keeps only the next couple of days' raw files plus anything the
prune refused; no tunnel or VM access needed).
The nightly launchd wrapper/plist from PR #259 (`deployment/launchd/`,
`docs/DEPLOYMENT.md` §12) still exist but are not deployed and not the
intended mode (#260 closed as not planned). Topology/ops detail: `docs/DEPLOYMENT.md`.
Punch list: GitHub Issues (`gh issue list`; labels `track:*`, `sev:*`,
`effort:*`, `blocked`).
Historical `NOTES-N` numbers in old PRs and docs refer to the retired
`NOTES.md` file; migrated issues say "Migrated from NOTES-N" in their
body, so `gh issue list --state all --search NOTES-N` finds them.

## North star

A WMATA bus-performance profile for local transit advocacy (set
2026-11-24). The main output is periodic, defensible, citable findings
— generated reports/scorecards that state their method. The dashboard
is the owner's exploration tool, not a hosted product (hosted deploy
#254/#255 closed as not planned).

- **WMATA is the only deep agency**: stop-level detail, diagnostics,
  segments.
- **Peer agencies are shallow comparison points** (SFMTA/Muni first,
  maybe more cities later): the product compares them on headline KPIs
  computed identically, with honest comparability caveats. SFMTA runs
  the same pipeline and tables as WMATA, on the shallow retention tier.
- **Storage tiers (tools built, issue #265; deletes are owner-run)**:
  raw GTFS-RT in S3 is the source of truth; `config/agencies/*.yaml`
  `retention:` sets per agency how long the local DB keeps
  `stop_events`/`runs` (WMATA 100 days, SFMTA 35) and raw
  `vehicle_positions`/`trip_update_state` (7 days); daily aggregates are
  kept forever. `pipelines/apply_retention.py` is dry-run by default;
  nothing prunes automatically (`refresh_by_day --apply-retention` /
  `apply_after_refresh` are opt-in, default off). Dates whose VP predates
  the S3 JSONL VP archive (2026-08-22) can't be re-derived by
  `refresh_by_day`, so the tool keeps their stop-level rows unless told
  `--allow-unrederivable` (WMATA VP 5/03–8/01 also exists as S3 parquet
  for a manual re-derive; later VM-era VP only in the DB and, probably,
  the 8/31 final dumps). Guards, anchor, where older data lives, runbook:
  `src/retention.py`, `docs/DEPLOYMENT.md` §12.4. Per-date rollups refuse
  to overwrite a kept aggregate whose source rows (proximity /
  trip_update / runs) are absent; the refresh refuses dates with no VP
  source; API views of pruned dates say so (`retention` block, 410 on
  single-date block views).

Every open issue either serves this or is explicitly parked
(`track:deferred`).

## Commands

```bash
uv sync --extra dev                          # install (psycopg2 is core; --extra viz for matplotlib scripts)
uv run uvicorn api.main:app --reload         # API on :8000
cd frontend && npm run dev                   # frontend on :5173
bin/pull-and-derive.sh                       # freshness: per date fetch raw from S3 + load VP + replay + derive + prune local raw (--start/--end, --date, --dry-run, --skip-gtfs-reload to skip the stale-GTFS reload step)
uv run python scripts/reload_gtfs_complete.py --agency wmata  # manual GTFS reload (--archive-only: S3 archive, no DB write; --zip-path F: load a local zip; --force, --no-archive)
uv run python scripts/backup_full_db.py      # owner-run full pg_dump -Fc streamed to S3 (dry run; --apply dumps). Aggregates are backed up on every bin/pull-and-derive.sh run (--skip-backup omits); docs/DEPLOYMENT.md §12.5
uv run python scripts/prune_local_archive.py # dry run: which local raw files are S3-verified + processed (--apply deletes)
uv run python -m pipelines.apply_retention --agency wmata   # dry run: what the retention tiers would delete (--apply deletes)
uv run python scripts/dedup_gtfs_snapshots.py --agency wmata --metadata-only  # GTFS snapshot de-dup plan (--prove / --apply / export)
uv run python pipelines/run_daily_batch.py   # derive + aggregate + rollup (--agency sfmta for Muni)
uv run python scripts/generate_scorecard.py --start 2026-10-01 --end 2026-10-31  # read-only period scorecard → reports/*.md + .json (WMATA deep, Muni headline)
psql -d wmata_dashboard                      # ad-hoc queries (Muni sidecar DB: sfmta_dashboard)
uv run pytest -m smoke                       # fast tests
bin/test-with-pg                             # full suite vs Postgres (mirrors CI); points DATABASE_URL/PG_TEST_DATABASE_URL/SFMTA_DATABASE_URL at a scratch DB for you
# any pytest run whose selection isn't entirely smoke-marked refuses to
# proceed against the production DB (wmata_dashboard/sfmta_dashboard);
# use bin/test-with-pg, or set DATABASE_URL, PG_TEST_DATABASE_URL, AND
# SFMTA_DATABASE_URL to a scratch DB yourself, or override with
# PYTEST_ALLOW_PROD_DB=1 (issue #247)
uv run ruff check src/ scripts/ api/ pipelines/ tests/           # lint — CI gate
uv run ruff format --check src/ scripts/ api/ pipelines/ tests/  # format — separate CI gate
cd frontend && npm run lint && npm test && npm run build         # frontend gates (CI runs lint + test, not build)
```

## Architecture standards

- **PostgreSQL 16 everywhere** (laptop system-of-record, CI, dev).
  `src/database.py` requires `DATABASE_URL`; no SQLite fallback
  (tests monkeypatch SQLite in-memory; use the `pg_session` fixture
  for pg-specific SQL). Per-agency DBs resolve via
  `src/agency_config.py` (`SFMTA_DATABASE_URL`).
  `bin/refresh-dev-db.sh` restores *scratch* copies; it refuses to
  touch the primary without `--clobber-primary`.
- **`stop_events` + `runs` are the foundation** — all per-route
  metrics (OTP, service-delivered, EWT, bunching, excess-trip-time)
  derive from them via `pipelines/run_daily_batch.py`; system rollups
  land in `system_metrics_daily`.
- **GTFS is versioned via `is_current`** — every query on
  routes/stops/trips/stop_times/calendar/calendar_dates must filter
  `is_current=True` — except per-service-date pipelines, which take
  `gtfs_version_filter(model, gtfs_snapshot_id)`; `run_daily_batch.py`
  passes the snapshot `src/gtfs_versioning.py:resolve_gtfs_snapshot_for_date`
  picks for each date (issue #258). `id_epochs` in
  `config/agencies/<agency>.yaml` (WMATA `2026-12-09`, the id
  renumbering) keeps a snapshot loaded on or after an epoch from
  serving earlier dates and vice versa; with none eligible the date is
  held, never derived against `is_current` (issue #292). Refresh only via
  `scripts/reload_gtfs_complete.py` (single transaction,
  all-or-nothing rollback; archives the zip to S3 `gtfs-archive/` first
  and skips unchanged feeds). **Stop- and segment-level windows are
  clamped at the id epoch** (issue #294): history keeps old stop ids,
  so for an agency with epochs no such window starts before the latest
  epoch on or before its end (`src/id_epochs.py:clamp_window_start`);
  route/system-level metrics are not clamped. Clamped API responses
  carry an `id_epoch` block (null otherwise), shown by `IdEpochNote`.
  Any new stop-keyed multi-day window must go through the helper.
- **Datetime storage is naive UTC**; service-date semantics ("today",
  "last 7 days") are Eastern — use `src/timezones.py`. Never
  `datetime.now()` for date math, never `datetime.fromtimestamp()`
  for storage.
- **GTFS-based OTP is primary** — WMATA's `BusPositions` deviation
  field was validated unreliable; never use it for OTP.
- **Pipeline upserts go through
  `src/upsert_helpers.py:upsert_rows`** — don't hand-roll
  `pg_insert(...).on_conflict_do_update(...)` in new pipelines.
- **Migrations on the system of record follow `docs/MIGRATIONS.md`**:
  backup first, test on a restored copy, wrap in a transaction,
  `--dry-run` when available.

## Domain gotchas

- **`stop_id` is not direction-unique** — aggregate per-route stop
  metrics by `(route_id, direction_id, stop_id)`; termini and shared
  hubs silently double-count otherwise.
- **GTFS times are unpadded strings** (`9:06:00`; hours may be ≥ 24
  past midnight) — never string-min/max them; parse to seconds
  (`src/service_profile.py:_parse_gtfs_time_to_seconds`) or
  `LPAD(..., 8, '0')` before sorting.
- **`stop_events.source` is dual** — pick `proximity` for OTP and
  per-stop spatial analysis, `trip_update` for headways/EWT/bunching;
  mixing sources double-counts. `trip_update` cannot observe trip
  origins.
- **Two notions of "frequent"** — route-level WMATA designation is
  `config/frequent_routes.yaml` via `src/frequent_routes.py` (drives
  the EWT-vs-OTP headline choice). `src/ewt.py:
  FREQUENT_HEADWAY_MAX_SEC` is internal to EWT computation only —
  not a route-level check.
- **`timepoints` uses GTFS-Plus internal stop_ids** — map to public
  stops by lat/lon join (~50 m); direct stop_id joins silently return
  zero rows.
- Trip matching uses GTFS-RT `trip_id` directly (~90% fast path);
  position/time matching is fallback only (`src/trip_matching.py`).
- ~40% of arrivals are early, and a low overall vehicle↔stop match
  rate is healthy — real operational patterns, not data errors.
- WMATA API budget: 10 calls/sec, 50k/day (60 s polling ≈ 1,440/day).
- `session.execute(text(...))` does NOT autoflush — call
  `session.flush()` before raw SQL that depends on pending ORM rows.
- Long-running pipeline stdout is buffered when redirected — use
  `PYTHONUNBUFFERED=1` / `python -u` for live logs.
- `VACUUM` doesn't return disk to the OS; `VACUUM FULL` does (takes
  ACCESS EXCLUSIVE — pause writers first).

## Working agreements

- Before pushing, run `ruff check`, `ruff format --check`, and
  `cd frontend && npm run lint` — all separate CI gates (frontend
  unit tests run in CI too).
- Playwright visual regression (the `visual regression` pixel
  snapshots) is advisory, not a merge gate: a mismatch leaves CI green
  and uploads the diffs as the `playwright-visual-diffs` artifact.
  Playwright functional e2e, frontend lint and unit tests stay
  blocking. Baselines are platform-specific (darwin + linux); after a
  deliberate change to a baselined page (Overview / RouteList /
  RouteDetail-D72 / Segments), regenerate both sets when convenient
  (commands in `frontend/README.md`, user-run) — not required to merge.
- A PR that closes an issue puts `Closes #N` in its body, and the
  body explains *why* the change was scoped that way — the PR is the
  durable record of the decision, the issue of the problem. Reference
  issues as `#N` / `issue #N`, never `NOTES-N`.
- Project Claude tooling: auto-triggering skills in
  `.claude/skills/<name>/SKILL.md` (`file-issue`), explicit slash
  commands in `.claude/commands/<name>.md` (`/issue-cycle`,
  `/issue-batch`, `/collector-status`), review agent in
  `.claude/agents/pr-reviewer.md` — all checked in.

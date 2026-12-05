#!/usr/bin/env bash
# scripts/backfill_june_tu_truncation.sh — owner-run backfill for issue #249:
# the June 2026 recovery-window service dates whose source='trip_update'
# stop_events stop at ~01:07 UTC on D+1 (the replay glob predated PR #188 and
# never read the D+1 UTC archive file) while source='proximity' runs to ~06:55.
#
# Per service date D (stops the whole run at the first failure):
#   1. record BEFORE stats (trip_update row count + max observed_arrival_ts)
#   2. ensure the D and D+1 raw trip-update files are in archive/raw_snapshots/
#      (fetched from S3 with src/raw_archive.fetch_day_files — the same code the
#      refresh uses: size+ETag verified, atomic rename, top-level keys only)
#   3. replay_archive_to_state.py --date D --force   (ignore the replay manifest)
#   4. the five state pipelines for D, pinned to the GTFS snapshot
#   5. verify AFTER: tail reaches the threshold below and the row count did not drop
#   6. delete the raw files THIS script downloaded (D's now, D+1's after the next
#      date finished / after the last date); never touches pre-existing files
#
# The database is the one the pipelines write (DATABASE_URL from the environment,
# else .env); there is no override. The banner prints host/dbname.
# Without --apply this is a DRY RUN: it reads (psql SELECT, S3 listing) and
# prints what it would do; it writes nothing, not even a log file.
# With --apply it REWRITES stop_events / runs / aggregates on the system of
# record — take the backup docs/MIGRATIONS.md requires first.
#
# Usage:
#   scripts/backfill_june_tu_truncation.sh --date 2026-06-14            # dry run, pilot
#   nohup scripts/backfill_june_tu_truncation.sh --date 2026-06-14 --apply &
#   nohup scripts/backfill_june_tu_truncation.sh --apply &              # 06-14..07-03
# Snapshot: each date is pinned to the GTFS snapshot src/gtfs_versioning.py:
# resolve_gtfs_snapshot_for_date picks for it (what run_daily_batch does; the
# --gtfs-snapshot-id flag is omitted when that is the current snapshot). On this
# window that is 12 through 2026-06-20 and 19 from 06-21 (the issue body's "pin 12
# for the whole window" is wrong after 06-20). --snapshot-id N overrides for ALL
# dates and is refused for a date outside that snapshot's calendar range.
# Safeguards: per-snapshot preflight (rows exist), fail-closed on any service
# date other than D in the derive's marker, and a re-derived-fraction gate right
# after derive (before any aggregate is touched).
# Options: --start D --end D (default 2026-06-14..2026-07-03), --date D,
#          --snapshot-id N (explicit override; default: resolved per date), --apply, --keep-raw.
#
# bash 3.2 compatible (macOS /bin/bash): no namerefs, no associative arrays.
set -uo pipefail

# Run from the repo root regardless of the caller's cwd (logs/, pipelines/, archive/ are relative).
cd "$(dirname "$0")/.." || exit 1

# ---------------------------------------------------------------------------
# Tunables
# ---------------------------------------------------------------------------
# OWNER TUNABLE: after a date's re-derive, max(observed_arrival_ts) of its
# source='trip_update' stop_events must be >= (D+1) at this UTC hour. A
# fixed date's tail runs to ~06:55 UTC (end of service, 02:55 ET); the
# truncated ones stop at ~01:07. Raise/lower if a weekend tail differs.
MIN_TAIL_UTC_HOUR=5

# OWNER TUNABLE: right after derive, at least this fraction of D's
# source='trip_update' rows must have been (re)written by THIS derive
# (derived_at >= pre-derive timestamp). A derive pinned to the wrong snapshot
# rewrites only a few percent (2026-06-21 under pin 12: 3.5%); a correct one ~100%.
MIN_REDERIVED_FRACTION=0.90

ARCHIVE_DIR="archive/raw_snapshots"
STATE_PIPELINES="derive_stop_events_from_state aggregate_runs compute_bunching upsert_system_metrics_daily upsert_route_metrics_overlay"

START="2026-06-14"
END="2026-07-03"
SNAPSHOT_OVERRIDE=""   # empty = resolve per date
CUR_SNAP=""            # snapshot id chosen for the date being processed
CUR_FLAG=""            # "--gtfs-snapshot-id N" or empty (current snapshot)
APPLY=0
KEEP_RAW=0
LOG=""
TARGET_DESC=""
OURS_FILE=""   # names of raw files this script downloaded (one per line)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

usage() {
  # Print the usage text (the header comment's Usage block) and exit 2.
  echo "usage: $0 [--start D --end D | --date D] [--snapshot-id N] [--apply] [--keep-raw]" >&2
  exit 2
}

say() {
  # say <msg...> — print to stdout and, when applying, append to the log.
  if [ -n "$LOG" ]; then echo "$*" | tee -a "$LOG"; else echo "$*"; fi
}

run() {
  # run <label> <cmd...> — log the label, run the command with
  # PYTHONUNBUFFERED=1 appending output to the log, preserve its exit code.
  # (No command substitution between the command and the rc capture.)
  local label="$1"; shift
  echo "== $(date -u +%FT%TZ) $label ==" | tee -a "$LOG"
  PYTHONUNBUFFERED=1 "$@" 2>&1 | tee -a "$LOG"
  local rc=${PIPESTATUS[0]}
  [ "$rc" -ne 0 ] && echo "FAILED rc=$rc: $label" | tee -a "$LOG"
  return "$rc"
}

resolve_db() {
  # resolve_db — resolve the target database exactly as the pipelines do
  # (src.agency_config.resolve_agency_db_url after dotenv: environment first,
  # else .env), export it as PG* variables so every psql check reads the SAME
  # database the pipelines write, and print host/port/dbname (never the
  # password). Exits 1 if it cannot be resolved. There is deliberately no
  # override: a rehearsal on another database must change DATABASE_URL itself.
  local out
  out="$(uv run python - <<'PY'
import sys

from dotenv import find_dotenv, load_dotenv
from sqlalchemy.engine import make_url

from src.agency_config import load_agency_config, resolve_agency_db_url

load_dotenv(find_dotenv(usecwd=True))
url = resolve_agency_db_url(load_agency_config("wmata"))
if not url:
    sys.exit("DATABASE_URL is not set (environment or .env)")
u = make_url(url)
if not u.database or not u.drivername.startswith("postgresql"):
    sys.exit("DATABASE_URL is not a postgresql URL with a database name")
print(u.host or "")
print(u.port or "")
print(u.username or "")
print(u.database)
print(u.password or "")
PY
)" || { echo "cannot resolve the pipelines' database: $out" >&2; exit 1; }
  [ -n "$out" ] || { echo "cannot resolve the pipelines' database" >&2; exit 1; }
  local host port user db pw
  { read -r host; read -r port; read -r user; read -r db; read -r pw; } <<EOF2
$out
EOF2
  [ -n "$host" ] && export PGHOST="$host"
  [ -n "$port" ] && export PGPORT="$port"
  [ -n "$user" ] && export PGUSER="$user"
  [ -n "$pw" ] && export PGPASSWORD="$pw"
  export PGDATABASE="$db"
  TARGET_DESC="host=${host:-<local socket>} port=${port:-default} dbname=$db"
}

q() {
  # q <sql> — read-only psql query (against the database resolve_db chose),
  # unaligned/tuples-only output.
  psql -X -At -c "$1"
}

preflight_snapshot() {
  # preflight_snapshot <id> — exit 1 unless routes, trips and calendar each have
  # rows for that snapshot (a missing snapshot makes derive/aggregate select zero
  # routes and exit 0, after which the rollups would recompute the kept
  # aggregates against an empty schedule).
  local sid="$1" t n
  for t in routes trips calendar; do
    n="$(q "select count(*) from $t where snapshot_id = $sid")" || exit 1
    if [ "${n:-0}" -le 0 ]; then
      echo "PREFLIGHT FAILED: GTFS snapshot $sid has no rows in $t (see gtfs_snapshots); refusing to run." >&2
      exit 1
    fi
    say "preflight: snapshot $sid $t rows = $n"
  done
}

check_date() {
  # check_date <value> — exit unless it looks like YYYY-MM-DD.
  case "$1" in
    [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]) ;;
    *) echo "bad date: $1" >&2; exit 2 ;;
  esac
}

next_day() {
  # next_day <date> — echo date + 1 day (computed by Postgres: portable).
  q "select (date '$1' + 1)::text"
}

dates_in_range() {
  # dates_in_range <start> <end> — echo each date, one per line.
  q "select d::date::text from generate_series(date '$1', date '$2', interval '1 day') d"
}

choose_snapshot() {
  # choose_snapshot <date> — set CUR_SNAP / CUR_FLAG for the date. Default:
  # src.gtfs_versioning.resolve_gtfs_snapshot_for_date against the pipelines'
  # database, exactly as run_daily_batch does (CUR_FLAG empty when the choice is
  # the current snapshot, i.e. override_id is None). With --snapshot-id N: that
  # snapshot for every date, always passed explicitly, and rc 1 if the date lies
  # outside the snapshot's calendar range (min start_date..max end_date).
  local d="$1" out lo hi dn
  if [ -n "$SNAPSHOT_OVERRIDE" ]; then
    CUR_SNAP="$SNAPSHOT_OVERRIDE"; CUR_FLAG="--gtfs-snapshot-id $CUR_SNAP"
    out="$(q "select coalesce(min(start_date),'')||' '||coalesce(max(end_date),'') from calendar where snapshot_id = $CUR_SNAP")"
    lo="${out% *}"; hi="${out#* }"
    dn="$(echo "$d" | tr -d -)"
    if [ -z "$lo" ] || [ "$dn" -lt "$lo" ] || [ "$dn" -gt "$hi" ]; then
      echo "SNAPSHOT REFUSED: $d is outside snapshot $CUR_SNAP's calendar range ($lo..$hi); drop --snapshot-id to resolve per date." >&2
      return 1
    fi
    return 0
  fi
  out="$(uv run python - "$d" <<'PY'
import sys
from datetime import date

from dotenv import find_dotenv, load_dotenv

from src.agency_config import load_agency_config, resolve_agency_db_url
from src.database import get_session
from src.gtfs_versioning import resolve_gtfs_snapshot_for_date

load_dotenv(find_dotenv(usecwd=True))
cfg = load_agency_config("wmata")
db = get_session(db_url=resolve_agency_db_url(cfg))
try:
    c = resolve_gtfs_snapshot_for_date(db, date.fromisoformat(sys.argv[1]), cfg.timezone, id_epochs=cfg.id_epochs)
finally:
    db.close()
if c.snapshot_id is None:
    sys.exit("no usable GTFS snapshot (or none on this date's side of the id epoch)")
print(c.snapshot_id, c.override_id if c.override_id is not None else "-")
PY
)" || { echo "cannot resolve a GTFS snapshot for $d" >&2; return 1; }
  CUR_SNAP="${out%% *}"
  if [ "${out#* }" = "-" ]; then CUR_FLAG=""; else CUR_FLAG="--gtfs-snapshot-id ${out#* }"; fi
}

snap_args() {
  # snap_args <pipeline> — echo the current date's snapshot flag ($CUR_FLAG), or
  # nothing when the choice is the current snapshot (run_daily_batch's rule).
  # FAILS (rc 1) if a flag is needed but the pipeline does not advertise it:
  # silently omitting it would derive against the wrong schedule.
  [ -z "$CUR_FLAG" ] && return 0
  if uv run python "pipelines/$1.py" --help 2>/dev/null | grep -q "gtfs-snapshot-id"; then
    echo "$CUR_FLAG"
  else
    echo "pipelines/$1.py has no --gtfs-snapshot-id flag" >&2
    return 1
  fi
}

tu_stats() {
  # tu_stats <date> — echo "count|max observed_arrival_ts" for D's trip_update rows.
  q "select count(*), coalesce(max(observed_arrival_ts)::text,'') from stop_events
     where service_date = '$1' and source = 'trip_update'"
}

quality_stamp() {
  # quality_stamp <date> — echo "data_quality|coverage_pct" of D's system_metrics_daily row.
  q "select coalesce(data_quality,'')||'|'||coalesce(coverage_pct::text,'') from system_metrics_daily
     where service_date = '$1'"
}

s3_helper() {
  # s3_helper <mode: list|fetch> <date> — operate on D's raw TU files in S3
  # via src.raw_archive (the refresh's own listing/verified-fetch code, WMATA
  # trip-update stream: top-level keys only, vp/ sub-prefix cannot match).
  #   list : print "key size local-status" per S3 object for UTC date D
  #   fetch: download what is missing/different, print "DOWNLOADED <name>"
  #          lines; names are also appended to $OURS_FILE.
  uv run python - "$1" "$2" "${OURS_FILE:-/dev/null}" <<'PY'
import sys
from datetime import date
from pathlib import Path

import boto3

from src.agency_config import load_agency_config
from src.raw_archive import fetch_day_files, list_s3_day, streams_for_agency

mode, d, ours = sys.argv[1], date.fromisoformat(sys.argv[2]), sys.argv[3]
cfg = load_agency_config("wmata")
tu, _vp = streams_for_agency(cfg, Path.cwd())
s3 = boto3.client("s3")
if mode == "list":
    objs = list_s3_day(s3, tu, d)
    if not objs:
        print(f"  (no objects at s3://{tu.bucket}/{tu.prefix}{d}.*)")
    for name in sorted(objs):
        o = objs[name]
        have = (tu.local_dir / name).exists()
        print(f"  s3://{tu.bucket}/{tu.prefix}{name}  {o.size / 1e9:.2f} GB  "
              f"{'already local (kept unless it differs from S3 and is re-downloaded)' if have else 'would download'}")
else:
    res = fetch_day_files(s3, tu, d, log=print)
    if not res.s3_objects:
        print(f"ERROR: no S3 objects for UTC date {d}")
        sys.exit(1)
    with open(ours, "a") as fh:
        for name in res.downloaded:
            fh.write(name + "\n")
            print(f"DOWNLOADED {name}")
PY
}

delete_ours() {
  # delete_ours <utc-date> — delete local raw files for that UTC date that
  # this script downloaded (listed in $OURS_FILE). Files already local and
  # byte-identical to S3 are never touched (note fetch_day_files re-downloads
  # and therefore lists a local file whose size/ETag differs from S3). No-op with --keep-raw.
  [ "$KEEP_RAW" -eq 1 ] && { say "keep-raw: leaving $1 raw files in place"; return 0; }
  local name
  while IFS= read -r name; do
    case "$name" in
      "$1".*) say "delete raw $ARCHIVE_DIR/$name"; rm -f "$ARCHIVE_DIR/$name" ;;
    esac
  done < "$OURS_FILE"
}

verify_after() {
  # verify_after <date> <before_count> <since_utc> — AFTER checks, run right
  # after derive and before any aggregate is touched; rc 1 on failure: tail
  # reaches the threshold, count did not drop, and at least
  # MIN_REDERIVED_FRACTION of the rows were rewritten by this derive.
  local d="$1" bcount="$2" since="$3" d1 stats acount amax ok nre frac
  d1="$(next_day "$d")"
  stats="$(tu_stats "$d")"
  acount="${stats%%|*}"; amax="${stats#*|}"
  say "AFTER  $d trip_update: count=$acount max_observed=$amax  (stamp: $(quality_stamp "$d"))"
  ok="$(q "select ('$amax'::timestamp >= date '$d1' + interval '${MIN_TAIL_UTC_HOUR} hours')::text" 2>/dev/null)"
  if [ "$ok" != "true" ]; then
    say "VERIFY FAILED $d: max observed_arrival_ts '$amax' < $d1 ${MIN_TAIL_UTC_HOUR}:00 UTC"
    return 1
  fi
  if [ "$acount" -lt "$bcount" ]; then
    say "VERIFY FAILED $d: trip_update row count dropped ($bcount -> $acount)"
    return 1
  fi
  nre="$(q "select count(*) from stop_events where service_date = '$d' and source = 'trip_update' and derived_at >= timestamp '$since'")"
  frac="$(q "select coalesce(round($nre::numeric / nullif($acount,0), 4), 0)::text")"
  say "re-derived by this derive: $nre of $acount rows (fraction $frac, minimum $MIN_REDERIVED_FRACTION)"
  ok="$(q "select ($frac >= $MIN_REDERIVED_FRACTION)::text")"
  if [ "$ok" != "true" ]; then
    say "VERIFY FAILED $d: only fraction $frac of the rows were re-derived (< $MIN_REDERIVED_FRACTION) — almost certainly the wrong GTFS snapshot (snapshot $CUR_SNAP); nothing was aggregated"
    return 1
  fi
  return 0
}

classify_marker() {
  # classify_marker <D> <csv> — pure parser for a derive's SERVICE_DATES_WRITTEN
  # list. Echoes "ok" only when D is the sole date; otherwise "fail" (D missing,
  # empty, or any other date present).
  local d="$1" csv="$2" t has_d=0
  for t in $(echo "$csv" | tr ',' ' '); do
    if [ "$t" = "$d" ]; then has_d=1; else echo fail; return 0; fi
  done
  if [ "$has_d" -eq 1 ]; then echo ok; else echo fail; fi
}

check_written_dates() {
  # check_written_dates <D> — fail closed (rc 1) unless the last
  # SERVICE_DATES_WRITTEN marker in this run's log (the derive just ran) names
  # only D. For WMATA another date has so far always meant a wrong GTFS snapshot
  # (2026-06-21 under pin 12 wrote 80 bogus rows under 06-20), never a legitimate
  # owl shift.
  local d="$1" line csv
  line="$(grep '^SERVICE_DATES_WRITTEN:' "$LOG" | tail -1)"
  if [ -z "$line" ]; then
    say "VERIFY FAILED $d: derive printed no SERVICE_DATES_WRITTEN marker"
    return 1
  fi
  csv="${line#SERVICE_DATES_WRITTEN:}"
  if [ "$(classify_marker "$d" "$csv")" != "ok" ]; then
    say "VERIFY FAILED $d: derive reported service dates '$csv' — expected only $d. For WMATA this has so far always meant a wrong GTFS snapshot (snapshot $CUR_SNAP); the other dates' rows are wrong/stale. Nothing was aggregated."
    return 1
  fi
  return 0
}

downstream_pipelines() {
  # downstream_pipelines <date> — run the four post-derive pipelines for one
  # service date (aggregate_runs, compute_bunching, the two rollups), pinned
  # to the date's snapshot (CUR_FLAG); rc 1 on the first failure.
  local d="$1" p snap
  for p in aggregate_runs compute_bunching upsert_system_metrics_daily upsert_route_metrics_overlay; do
    snap="$(snap_args "$p")" || return 1
    # shellcheck disable=SC2086
    run "$p $d snap$CUR_SNAP" uv run python "pipelines/$p.py" --all-routes --date "$d" $snap || return 1
  done
}

process_date() {
  # process_date <date> — steps 1-6 for one service date; rc 1 on any failure.
  local d="$1" d1 before bcount bmax bstamp astamp since p snap pin
  d1="$(next_day "$d")"
  choose_snapshot "$d" || return 1
  pin="pinned via ${CUR_FLAG:-<none>}"
  [ -z "$CUR_FLAG" ] && pin="current snapshot, no flag"
  say "=== service date $d (raw files: UTC $d + $d1, snapshot $CUR_SNAP, $pin) ==="
  before="$(tu_stats "$d")"
  bcount="${before%%|*}"; bmax="${before#*|}"
  bstamp="$(quality_stamp "$d")"
  say "BEFORE $d trip_update: count=$bcount max_observed=$bmax  (stamp: $bstamp)"

  if [ "$APPLY" -eq 0 ]; then
    say "would fetch (S3 listing, nothing downloaded):"
    s3_helper list "$d"; s3_helper list "$d1"
    say "would run:"
    say "  uv run python pipelines/replay_archive_to_state.py --date $d --force"
    for p in $STATE_PIPELINES; do
      snap="$(snap_args "$p")" || return 1
      say "  uv run python pipelines/$p.py --all-routes --date $d $snap"
    done
    say "would verify right after derive (before aggregates): marker names only $d; tail >= $d1 ${MIN_TAIL_UTC_HOUR}:00 UTC; count >= $bcount; >= $MIN_REDERIVED_FRACTION of rows re-derived"
    say "would delete: raw files this script downloaded for UTC $d (D+1 kept for the next date)"
    return 0
  fi

  df -h . | tail -1 | tee -a "$LOG"
  run "fetch UTC $d" s3_helper fetch "$d" || return 1
  run "fetch UTC $d1" s3_helper fetch "$d1" || return 1
  run "replay $d" uv run python pipelines/replay_archive_to_state.py --date "$d" --force || return 1
  since="$(q "select (now() at time zone 'utc')::text")"
  snap="$(snap_args derive_stop_events_from_state)" || return 1
  # shellcheck disable=SC2086
  run "derive_stop_events_from_state $d snap$CUR_SNAP" uv run python pipelines/derive_stop_events_from_state.py --all-routes --date "$d" $snap || return 1
  check_written_dates "$d" || return 1
  # Gate: confirm the derive worked BEFORE any aggregate is touched.
  verify_after "$d" "$bcount" "$since" || return 1
  downstream_pipelines "$d" || return 1
  astamp="$(quality_stamp "$d")"
  [ "${astamp%%|*}" != "${bstamp%%|*}" ] && say "WARNING $d: data_quality stamp changed ($bstamp -> $astamp) — a now-assessable feed gap demoted it; review before relying on the date"
  delete_ours "$d"
  return 0
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

while [ $# -gt 0 ]; do
  case "$1" in
    --start) START="${2:-}"; shift 2 ;;
    --end) END="${2:-}"; shift 2 ;;
    --date) START="${2:-}"; END="${2:-}"; shift 2 ;;
    --snapshot-id) SNAPSHOT_OVERRIDE="${2:-}"; shift 2 ;;
    --apply) APPLY=1; shift ;;
    --keep-raw) KEEP_RAW=1; shift ;;
    -h|--help) usage ;;
    *) echo "unknown option: $1" >&2; usage ;;
  esac
done
check_date "$START"; check_date "$END"
case "$SNAPSHOT_OVERRIDE" in *[!0-9]*) echo "bad --snapshot-id" >&2; exit 2 ;; esac

resolve_db
if [ "$APPLY" -eq 1 ]; then
  mkdir -p logs
  LOG="logs/backfill_june_tu_$(date +%Y%m%dT%H%M%S).log"
  OURS_FILE="$(mktemp -t backfill_ours)"
  say "Logging to $LOG"
  say "target database (from DATABASE_URL, same as the pipelines): $TARGET_DESC"
  say "*** APPLY: this rewrites stop_events / runs / aggregates (system_metrics_daily,"
  say "*** route overlay, bunching) on the database the pipelines target ($TARGET_DESC) for $START..$END."
  say "*** docs/MIGRATIONS.md requires a backup first. Proceeding without a prompt."
else
  say "DRY RUN (no --apply): reads only, writes nothing. Range $START..$END, snapshot ${SNAPSHOT_OVERRIDE:-resolved per date}."
  say "target database (from DATABASE_URL, same as the pipelines): $TARGET_DESC"
fi
# Pre-pass: choose each date's snapshot (refusing out-of-range overrides) and
# preflight each distinct snapshot once.
SEEN=" "
for d in $(dates_in_range "$START" "$END"); do
  choose_snapshot "$d" || exit 1
  case "$SEEN" in *" $CUR_SNAP "*) ;; *) preflight_snapshot "$CUR_SNAP"; SEEN="$SEEN$CUR_SNAP " ;; esac
done

LAST=""
for d in $(dates_in_range "$START" "$END"); do
  process_date "$d" || {
    say "STOPPED at $d (first failure)."
    if [ "$APPLY" -eq 1 ]; then
      say "Raw files this script downloaded and that remain on disk (a re-run treats them as pre-existing and will not delete them; clean up with scripts/prune_local_archive.py or by hand):"
      [ -s "$OURS_FILE" ] && sed "s#^#  $ARCHIVE_DIR/#" "$OURS_FILE" | while read -r f; do [ -e "$f" ] && say "$f"; done
    fi
    exit 1
  }
  LAST="$d"
done
[ -z "$LAST" ] && { say "no dates in range"; exit 1; }

if [ "$APPLY" -eq 1 ]; then
  delete_ours "$(next_day "$LAST")"
  rm -f "$OURS_FILE"
  say "DONE $START..$END. trip_update_state rows replayed for these dates are left in place (retention handles them)."
  say "Next: scripts/generate_scorecard.py / re-check; then close #249."
else
  say "DRY RUN complete; nothing written."
fi

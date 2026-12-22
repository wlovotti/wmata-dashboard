"""
Generate a period scorecard: Markdown report + JSON of every number (issue #267).

Read-only. Opens each agency's database with Postgres
``default_transaction_read_only=on`` so the server itself rejects any
write, and reads only the kept-forever daily aggregate tables
(``system_metrics_daily``, ``route_metrics_daily_overlay``) plus the
versioned GTFS tables. See ``src/scorecard.py`` for the method.

WMATA is the deep subject by default (system KPIs, day-type split, best and
worst routes); each ``--compare`` agency gets the same headline KPIs from
the same code path, with comparability caveats and no route detail.

Usage::

    uv run python scripts/generate_scorecard.py --start 2026-10-01 --end 2026-10-31
    uv run python scripts/generate_scorecard.py --start 2026-10-01 --end 2026-10-31 \\
        --agency wmata --compare sfmta --out reports/
    uv run python scripts/generate_scorecard.py --start 2026-10-01 --end 2026-10-31 --no-compare

Outputs ``<out>/scorecard_<agency>_<start>_<end>.md`` and ``.json``.
Database URLs come from each agency's configured env var
(``DATABASE_URL`` for WMATA, ``SFMTA_DATABASE_URL`` for SFMTA).

Regenerating a published report: "published" means the version on main. When
``<out>`` is inside the repository and the merge base of ``HEAD`` and
``origin/main`` has a JSON of the same name, the new report carries a revision
note naming that version and the headline figures that moved (issue #285).
Neither the file on disk nor a regeneration committed on a branch counts, so
regenerating again still compares against the published one. Without
``origin/main`` or a merge base, ``HEAD`` is used instead. Every run prints
which version it superseded. ``--supersedes PATH`` names the previous JSON,
and ``--revision-reason TEXT`` adds one sentence on why, stored verbatim.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from datetime import date as date_type
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import Session, sessionmaker  # noqa: E402

from src.agency_config import load_agency_config, resolve_agency_db_url  # noqa: E402
from src.scorecard import (  # noqa: E402
    HEADLINE_METRICS,
    build_revision,
    build_scorecard,
    render_markdown,
)
from src.timezones import local_today, utcnow_naive  # noqa: E402


def _parse_date(value: str) -> date_type:
    """Parse YYYY-MM-DD for argparse."""
    return datetime.strptime(value, "%Y-%m-%d").date()


def open_read_only_session(db_url: str) -> Session:
    """Open a session whose transactions the server forces read-only (Postgres).

    For a Postgres URL the connection sets ``default_transaction_read_only``
    so any INSERT / UPDATE / DELETE / DDL fails at the server. Other URLs
    (tests with SQLite) get a plain session.
    """
    connect_args = {}
    if db_url.startswith("postgres"):
        connect_args["options"] = "-c default_transaction_read_only=on"
    engine = create_engine(db_url, connect_args=connect_args)
    return sessionmaker(bind=engine)()


# Config files read while generating (modules are discovered from sys.modules).
CONFIG_FILES = (
    "config/scorecard_annotations.yaml",
    "config/frequent_routes.yaml",
    "config/agencies/wmata.yaml",
    "config/agencies/sfmta.yaml",
)


def _source_files() -> list[str]:
    """Repo-relative paths of every repository module currently loaded, plus `CONFIG_FILES`.

    Called after the scorecard is built, so every module that computed a
    number (``src/``, ``api/``, this script) has been imported.
    """
    paths = set(CONFIG_FILES)
    for module in list(sys.modules.values()):
        f = getattr(module, "__file__", None)
        if not f:
            continue
        try:
            rel = Path(f).resolve().relative_to(REPO_ROOT)
        except ValueError:
            continue
        if rel.parts and rel.parts[0] in ("src", "api", "scripts", "pipelines"):
            paths.add(rel.as_posix())
    return sorted(p for p in paths if (REPO_ROOT / p).exists())


def _git(*args: str) -> str | None:
    """Run a git command in the repo and return stdout, or None if git is unavailable."""
    try:
        return subprocess.run(
            ["git", *args], cwd=REPO_ROOT, capture_output=True, text=True, check=True
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return None


def build_provenance(out_dir: Path) -> dict:
    """Record what generated the report: commit, uncommitted paths, source hashes.

    ``git_dirty_paths`` lists paths with uncommitted changes, ignoring the
    output directory (whose files are being regenerated); None when git is
    unavailable. ``source_sha256`` hashes every loaded repository module and
    the config files read (`_source_files`); ``source_digest`` is the sha256
    of the sorted ``path:hash`` lines, so the generating code stays
    identifiable if the commit becomes unreachable (e.g. after a squash
    merge). Library versions and database contents are not covered.
    """
    commit = (_git("rev-parse", "HEAD") or "").strip() or None
    porcelain = _git("status", "--porcelain")
    dirty = None
    if porcelain is not None:
        try:
            out_rel = out_dir.resolve().relative_to(REPO_ROOT).as_posix().rstrip("/") + "/"
        except ValueError:
            out_rel = None
        dirty = []
        for line in porcelain.splitlines():
            path = line[3:].strip()
            if out_rel and (path + "/").startswith(out_rel):
                continue
            dirty.append(path)
    hashes = {
        rel: hashlib.sha256((REPO_ROOT / rel).read_bytes()).hexdigest() for rel in _source_files()
    }
    digest = hashlib.sha256(
        "".join(f"{rel}:{h}\n" for rel, h in sorted(hashes.items())).encode()
    ).hexdigest()
    return {
        "git_commit": commit,
        "git_dirty_paths": dirty,
        "source_sha256": hashes,
        "source_digest": digest,
    }


class SupersededError(Exception):
    """The previous version of a report cannot be used to build a revision note."""


def _published_ref() -> tuple[str, bool]:
    """``(commit, is_fallback)``: where the published version of a report is read.

    The merge base of ``HEAD`` and ``origin/main``, so a regeneration committed
    on a branch but not yet merged is not taken for the published one. ``HEAD``,
    flagged as a fallback, when ``origin/main`` or the merge base is unavailable.
    """
    base = (_git("merge-base", "HEAD", "origin/main") or "").strip()
    return (base, False) if base else ("HEAD", True)


def _is_scorecard(card: object) -> bool:
    """True when ``card`` has the shape `build_revision` reads from a previous report."""

    def _optional(value: object, *types: type) -> bool:
        """True when ``value`` is None or one of ``types`` (a bool is never a number)."""
        return value is None or (isinstance(value, types) and not isinstance(value, bool))

    def _summary_ok(summary: object) -> bool:
        """True when a headline metric block is absent or well formed."""
        if summary is None:
            return True
        if not isinstance(summary, dict):
            return False
        blocks = [summary.get("min"), summary.get("max")]
        if not all(_optional(b, dict) for b in blocks):
            return False
        numbers = [summary.get("mean"), summary.get("median"), summary.get("n_days_included")]
        numbers += [(b or {}).get("value") for b in blocks]
        dates = [(b or {}).get("date") for b in blocks]
        return all(_optional(n, int, float) for n in numbers) and all(
            _optional(d, str) for d in dates
        )

    if not isinstance(card, dict):
        return False
    period, agencies = card.get("period"), card.get("agencies")
    provenance = card.get("provenance")
    if not (isinstance(period, dict) and isinstance(agencies, dict)):
        return False
    if not (isinstance(card.get("subject"), str) and _optional(provenance, dict)):
        return False
    identity = [(provenance or {}).get(k) for k in ("git_commit", "source_digest")]
    identity.append(card.get("generated_at_utc"))
    if not all(_optional(v, str) for v in identity):
        return False
    if not all(isinstance(period.get(k), str) for k in ("start", "end")):
        return False
    return all(
        isinstance(section, dict)
        and isinstance(section.get("metrics"), dict)
        and _optional(section.get("display_name"), str)
        and all(_summary_ok(section["metrics"].get(m)) for m in HEADLINE_METRICS)
        for section in agencies.values()
    )


def load_superseded(
    supersedes: Path | None,
    out_dir: Path,
    stem: str,
    subject: str,
    start: date_type,
    end: date_type,
) -> tuple[dict | None, str]:
    """The scorecard JSON this run supersedes, and a note on where it came from.

    Returns ``(previous, source)``; with no previous version, ``previous`` is
    None and ``source`` is empty, or says that ``HEAD`` was the fallback.

    ``supersedes`` names it explicitly. Otherwise it is the published version:
    ``<out_dir>/<stem>.json`` as committed at `_published_ref`; no git, an
    output directory outside the repository, or no committed file all mean
    None. Raises `SupersededError` when a previous version is found or named
    but is unreadable, is not a scorecard, or is for another subject or period.
    """
    if supersedes is not None:
        name = source = str(supersedes)
        try:
            text = supersedes.read_text()
        except (OSError, UnicodeDecodeError) as exc:
            raise SupersededError(f"cannot read {name}: {exc}") from exc
    else:
        try:
            rel = (out_dir.resolve() / f"{stem}.json").relative_to(REPO_ROOT).as_posix()
        except ValueError:
            return None, ""
        ref, fallback = _published_ref()
        unavailable = "origin/main unavailable"
        text = _git("show", f"{ref}:{rel}")
        if text is None:
            return None, f"{unavailable}; looked at HEAD" if fallback else ""
        name = f"{ref[:12]}:{rel}"
        how = (
            f"{unavailable}; HEAD may not be published"
            if fallback
            else "the merge base of HEAD and origin/main"
        )
        source = f"{name} ({how})"
    try:
        previous = json.loads(text)
    except json.JSONDecodeError as exc:
        raise SupersededError(f"cannot read {name}: {exc}") from exc
    if not _is_scorecard(previous):
        raise SupersededError(f"{name} is not a scorecard JSON")
    found = (previous["subject"], previous["period"]["start"], previous["period"]["end"])
    wanted = (subject, start.isoformat(), end.isoformat())
    if found != wanted:
        raise SupersededError(
            f"{name} is for {found[0]} {found[1]} to {found[2]}, "
            f"not {wanted[0]} {wanted[1]} to {wanted[2]}"
        )
    return previous, source


def _superseded_line(previous: dict | None, source: str) -> str:
    """The one line each run prints about the version it supersedes."""
    if previous is None:
        return "no superseded version found" + (f" ({source})" if source else "")
    generated = previous.get("generated_at_utc")
    commit = (previous.get("provenance") or {}).get("git_commit")
    return (
        "supersedes the version generated "
        f"{generated + ' UTC' if generated else 'at an unrecorded time'} "
        f"(commit {commit[:12] if commit else 'not recorded'}) from {source}"
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--start", type=_parse_date, required=True, help="First service date")
    parser.add_argument("--end", type=_parse_date, required=True, help="Last service date")
    parser.add_argument("--agency", default="wmata", help="Deep subject agency (default: wmata)")
    parser.add_argument(
        "--compare",
        action="append",
        default=None,
        help="Peer agency for headline comparison; repeatable (default: sfmta)",
    )
    parser.add_argument(
        "--no-compare", action="store_true", help="Subject agency only, no peer columns"
    )
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "reports", help="Output directory")
    parser.add_argument(
        "--supersedes",
        type=Path,
        default=None,
        help=(
            "Previous JSON this report replaces (default: the published version, i.e. the "
            "one on main, committed at the merge base of HEAD and origin/main)"
        ),
    )
    parser.add_argument(
        "--revision-reason",
        default=None,
        help="One sentence on why the report was regenerated, printed verbatim",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Generate the scorecard files; return a process exit code."""
    args = parse_args(argv)
    if args.end < args.start:
        print(f"--end {args.end} is before --start {args.start}", file=sys.stderr)
        return 2

    stem = f"scorecard_{args.agency}_{args.start}_{args.end}"
    try:
        previous, source = load_superseded(
            args.supersedes, args.out, stem, args.agency, args.start, args.end
        )
    except SupersededError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(_superseded_line(previous, source))
    if args.revision_reason is not None and previous is None:
        print(
            "--revision-reason given but there is no superseded version "
            "(none published on main; name one with --supersedes)",
            file=sys.stderr,
        )
        return 2

    peers = [] if args.no_compare else (args.compare or ["sfmta"])
    agencies = [args.agency] + [p for p in peers if p != args.agency]

    sessions: dict[str, Session] = {}
    try:
        for agency in agencies:
            cfg = load_agency_config(agency)
            today = local_today(cfg.timezone)
            if args.end >= today:
                print(
                    f"warning: period end {args.end} is not before {cfg.display_name}'s "
                    f"local today ({today}); later dates will show as missing",
                    file=sys.stderr,
                )
            db_url = resolve_agency_db_url(cfg)
            if not db_url:
                print(f"{cfg.database_url_env} is not set", file=sys.stderr)
                return 2
            sessions[agency] = open_read_only_session(db_url)

        scorecard = build_scorecard(
            sessions,
            args.start,
            args.end,
            subject=args.agency,
            generated_at_utc=utcnow_naive(),
        )
    finally:
        for session in sessions.values():
            session.rollback()
            session.close()

    scorecard["provenance"] = build_provenance(args.out)
    if previous is not None:
        scorecard["revision"] = build_revision(previous, scorecard, args.revision_reason)
    # Render both before writing either, so a failure leaves neither file.
    json_text = json.dumps(scorecard, indent=2, sort_keys=False) + "\n"
    markdown = render_markdown(scorecard)
    args.out.mkdir(parents=True, exist_ok=True)
    json_path = args.out / f"{stem}.json"
    md_path = args.out / f"{stem}.md"
    json_path.write_text(json_text)
    md_path.write_text(markdown)
    print(f"wrote {md_path}")
    print(f"wrote {json_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

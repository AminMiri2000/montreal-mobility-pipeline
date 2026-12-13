"""Command-line entry point.

Run ``mobility-pipeline --help`` (or ``make help``) for the commands. The CLI
only parses options, builds objects from settings and calls the use cases, so
the same logic is reusable from the streaming services and from tests.

Exit codes: 0 success (or nothing to do), 1 partial failure (some feeds
failed; the rest were stored), 2 failure (nothing usable; bad configuration,
unreachable source).
"""

from __future__ import annotations

import json
import logging
import sys
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict
from datetime import date
from pathlib import Path
from typing import Any

import click
from dotenv import load_dotenv

from .archive import ArchiveState, compact_day, pending_days, prune
from .config import Settings
from .errors import PipelineError
from .events import utc_now
from .ingest import (
    BIXI_FEEDS,
    STM_FEEDS,
    PollReport,
    check_poll_id,
    heartbeat_event,
    new_poll_id,
    overall_status,
    poll_bixi,
    poll_stm,
)
from .logging_utils import configure_logging
from .quota import RequestBudget
from .sinks import ParquetLandingSink, read_landing
from .sources.bixi import GbfsClient
from .sources.http import build_session
from .sources.stm import (
    TRIP_UPDATES,
    VEHICLE_POSITIONS,
    GtfsRealtimeClient,
    read_manifest,
    refresh_static_gtfs,
)

logger = logging.getLogger(__name__)

EXIT_OK, EXIT_PARTIAL, EXIT_FAILED = 0, 1, 2
_EXIT_BY_STATUS = {
    "ok": EXIT_OK,
    "skipped": EXIT_OK,
    "partial": EXIT_PARTIAL,
    "failed": EXIT_FAILED,
}


class FatalError(click.ClickException):
    """A failure before any work started (e.g. bad configuration)."""

    exit_code = EXIT_FAILED


# --- object factories: the only place settings become clients ---------------


def _bixi_client(settings: Settings) -> GbfsClient:
    session = build_session(settings.user_agent, settings.max_retries)
    return GbfsClient(
        session,
        settings.bixi_gbfs_url,
        language=settings.bixi_language,
        timeout=settings.request_timeout,
    )


def _stm_budget(settings: Settings) -> RequestBudget:
    return RequestBudget(settings.state_dir / "stm_request_budget.json", settings.stm_daily_budget)


def _stm_client(settings: Settings) -> GtfsRealtimeClient | None:
    if not settings.stm_enabled:
        return None
    # No automatic retries: each retry would spend quota, and the next
    # scheduled poll is the natural retry.
    session = build_session(settings.user_agent, max_retries=0)
    return GtfsRealtimeClient(
        session,
        settings.stm_api_key,
        {
            VEHICLE_POSITIONS: settings.stm_vehicle_positions_url,
            TRIP_UPDATES: settings.stm_trip_updates_url,
        },
        _stm_budget(settings),
        timeout=settings.request_timeout,
    )


def _sink(settings: Settings) -> ParquetLandingSink:
    return ParquetLandingSink(settings.landing_dir)


# --- output helpers ----------------------------------------------------------


def _report_dict(report: PollReport) -> dict[str, Any]:
    payload = asdict(report)
    payload["started_at"] = report.started_at.isoformat()
    payload["status"] = report.status
    return payload


def _echo_report(report: PollReport) -> None:
    if report.skipped:
        click.echo(f"{report.source}: skipped ({report.skipped})")
        return
    click.echo(f"{report.source}: poll {report.poll_id}")
    for feed in report.feeds:
        status = "ok" if feed.ok else f"FAILED: {feed.error}"
        click.echo(
            f"  {feed.feed:<20} {feed.events:>6} events  {feed.rejected:>4} rejected  {status}"
        )


def _output(report: PollReport, as_json: bool) -> None:
    if as_json:
        click.echo(json.dumps(_report_dict(report), indent=2))
    else:
        _echo_report(report)
    sys.exit(_EXIT_BY_STATUS[report.status])


def _markdown(reports: Sequence[PollReport], status: str) -> str:
    """A compact table for the GitHub Actions job summary."""
    lines = [
        f"### Collection: {status}",
        "",
        "| source | feed | events | rejected | feed age (s) | result |",
        "| --- | --- | ---: | ---: | ---: | --- |",
    ]
    for report in reports:
        if report.skipped:
            lines.append(f"| {report.source} | - | - | - | - | skipped: {report.skipped} |")
        for feed in report.feeds:
            result = "ok" if feed.ok else f"failed: {feed.error}"
            age = "" if feed.feed_age_seconds is None else f"{feed.feed_age_seconds:.0f}"
            cells = (report.source, feed.feed, feed.events, feed.rejected, age, result)
            lines.append("| " + " | ".join(str(cell) for cell in cells) + " |")
    return "\n".join(lines) + "\n"


def _display(path: Path) -> str:
    """Show paths relative to the current directory when possible."""
    try:
        return path.relative_to(Path.cwd()).as_posix()
    except ValueError:
        return path.as_posix()


# --- commands ------------------------------------------------------------------


@click.group()
@click.option("-v", "--verbose", is_flag=True, help="Debug logging.")
@click.pass_context
def main(ctx: click.Context, verbose: bool) -> None:
    """Near-real-time Montréal mobility pipeline (BIXI, STM)."""
    configure_logging(verbose)
    # A local .env (git-ignored) supplies secrets in development; in CI the
    # same names come from repository secrets. Existing variables win.
    load_dotenv(override=False)
    try:
        ctx.obj = Settings.from_env()
    except PipelineError as exc:
        raise FatalError(str(exc)) from exc


@main.group()
def poll() -> None:
    """Poll sources once and write their events to the landing zone."""


_POLL_ID_HELP = "Reuse an id (e.g. the CI run id) so a retried poll overwrites its own files."


@poll.command("bixi")
@click.option("--feed", "feeds", multiple=True, type=click.Choice(BIXI_FEEDS), help="Repeatable.")
@click.option("--poll-id", default=None, help=_POLL_ID_HELP)
@click.option("--json", "as_json", is_flag=True, help="Print the report as JSON.")
@click.pass_obj
def poll_bixi_command(
    settings: Settings, feeds: tuple[str, ...], poll_id: str | None, as_json: bool
) -> None:
    """Poll BIXI's GBFS station feeds once."""
    try:
        report = poll_bixi(
            _bixi_client(settings), _sink(settings), feeds=feeds or BIXI_FEEDS, poll_id=poll_id
        )
    except PipelineError as exc:
        logger.error("%s", exc)
        sys.exit(EXIT_FAILED)
    _output(report, as_json)


@poll.command("stm")
@click.option("--feed", "feeds", multiple=True, type=click.Choice(STM_FEEDS), help="Repeatable.")
@click.option("--poll-id", default=None, help=_POLL_ID_HELP)
@click.option("--json", "as_json", is_flag=True, help="Print the report as JSON.")
@click.pass_obj
def poll_stm_command(
    settings: Settings, feeds: tuple[str, ...], poll_id: str | None, as_json: bool
) -> None:
    """Poll STM's GTFS-realtime feeds once (needs STM_API_KEY)."""
    try:
        report = poll_stm(
            _stm_client(settings), _sink(settings), feeds=feeds or STM_FEEDS, poll_id=poll_id
        )
    except PipelineError as exc:
        logger.error("%s", exc)
        sys.exit(EXIT_FAILED)
    _output(report, as_json)


@poll.command("all")
@click.option("--poll-id", default=None, help=_POLL_ID_HELP)
@click.option("--runtime", default="local", show_default=True, help="Recorded in the heartbeat.")
@click.option("--trigger", default="manual", show_default=True, help="e.g. schedule, dispatch.")
@click.option(
    "--markdown",
    "markdown_path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Append a Markdown summary here (e.g. $GITHUB_STEP_SUMMARY).",
)
@click.pass_obj
def poll_all_command(
    settings: Settings,
    poll_id: str | None,
    runtime: str,
    trigger: str,
    markdown_path: Path | None,
) -> None:
    """Poll every source once and record a heartbeat (what the scheduler runs)."""
    started_at = utc_now()
    try:
        poll_id = check_poll_id(poll_id or new_poll_id(started_at))
        sink = _sink(settings)
        reports = [
            poll_bixi(_bixi_client(settings), sink, poll_id=poll_id),
            poll_stm(_stm_client(settings), sink, poll_id=poll_id),
        ]
        status = overall_status(reports)
        # The heartbeat is written even when every source failed: a run that
        # happened but collected nothing is different from a run that never
        # happened, and the gap model needs to tell them apart.
        sink.write([heartbeat_event(reports, poll_id, runtime, trigger, started_at, utc_now())])
    except PipelineError as exc:
        logger.error("%s", exc)
        sys.exit(EXIT_FAILED)
    for report in reports:
        _echo_report(report)
    if markdown_path is not None:
        with markdown_path.open("a", encoding="utf-8") as handle:
            handle.write(_markdown(reports, status))
    sys.exit(_EXIT_BY_STATUS[status])


@main.command("refresh-gtfs")
@click.pass_obj
def refresh_gtfs(settings: Settings) -> None:
    """Download STM's static schedule if it changed (conditional request)."""
    root = settings.reference_dir / "stm_gtfs"
    session = build_session(settings.user_agent, settings.max_retries)
    try:
        result = refresh_static_gtfs(session, settings.stm_static_gtfs_url, root)
    except PipelineError as exc:
        logger.error("%s", exc)
        sys.exit(EXIT_FAILED)
    state = "new version stored" if result.changed else "unchanged"
    click.echo(f"STM static GTFS: {state} (current version: {result.version})")
    for table, rows in sorted(result.tables.items()):
        click.echo(f"  {table:<16} {rows:>10} rows")


@main.command("check-sources")
@click.pass_obj
def check_sources(settings: Settings) -> None:
    """Confirm the upstream feeds answer, and show their freshness."""
    try:
        client = _bixi_client(settings)
        urls = client.feed_urls()
        click.echo(f"BIXI GBFS: {len(urls)} feeds published")
        for name in BIXI_FEEDS:
            feed = client.fetch(name)
            stations = feed.data.get("stations")
            count = len(stations) if isinstance(stations, list) else 0
            click.echo(
                f"  {name:<20} {count:>5} stations, updated {feed.age_seconds:.0f}s ago "
                f"(ttl {feed.ttl}s)"
            )
        stm = _stm_client(settings)
        if stm is None:
            click.echo("STM GTFS-realtime: skipped (STM_API_KEY is not set)")
        else:
            for name in STM_FEEDS:
                rt = stm.fetch(name)
                age = (rt.fetched_at - rt.snapshot_time).total_seconds()
                click.echo(
                    f"  {name:<20} {len(rt.message.entity):>5} entities, snapshot {age:.0f}s old, "
                    f"{rt.size_bytes / 1024:.0f} KiB"
                )
            click.echo(f"STM requests left today: {_stm_budget(settings).remaining()}")
        manifest = read_manifest(settings.reference_dir / "stm_gtfs")
        click.echo(f"STM static GTFS on disk: {manifest.get('current') or 'none yet'}")
    except PipelineError as exc:
        logger.error("%s", exc)
        sys.exit(EXIT_FAILED)


@main.command("landing-summary")
@click.pass_obj
def landing_summary(settings: Settings) -> None:
    """Count landed events per source, entity and ingest date."""
    table = read_landing(settings.landing_dir)
    if table.num_rows == 0:
        click.echo(f"No events landed yet under {_display(settings.landing_dir)}")
        return
    columns = table.select(["source", "entity", "ingest_date"]).to_pydict()
    counts = Counter(zip(columns["source"], columns["entity"], columns["ingest_date"], strict=True))
    click.echo(f"{'source':<9} {'entity':<22} {'ingest_date':<12} {'events':>8}")
    for (source, entity, day), count in sorted(counts.items()):
        click.echo(f"{source:<9} {entity:<22} {day!s:<12} {count:>8}")


@main.group()
def archive() -> None:
    """Compact complete days for upload, record uploads, prune the hot store."""


def _archive_state(settings: Settings) -> ArchiveState:
    return ArchiveState(settings.state_dir / "archive.json")


@archive.command("compact")
@click.option(
    "--out",
    "out_dir",
    type=click.Path(file_okay=False, path_type=Path),
    required=True,
    help="Folder for the compacted files.",
)
@click.pass_obj
def archive_compact(settings: Settings, out_dir: Path) -> None:
    """Compact every complete, not-yet-archived day. Prints JSON for the workflow."""
    state = _archive_state(settings)
    days = pending_days(settings.landing_dir, state, utc_now().date())
    files = [item for day in days for item in compact_day(settings.landing_dir, day, out_dir)]
    click.echo(
        json.dumps(
            {
                "days": [day.isoformat() for day in days],
                "files": [item.path.as_posix() for item in files],
                "rows": sum(item.rows for item in files),
            }
        )
    )


@archive.command("mark")
@click.argument("days", nargs=-1, required=True)
@click.pass_obj
def archive_mark(settings: Settings, days: tuple[str, ...]) -> None:
    """Record DAYS (YYYY-MM-DD) as safely uploaded."""
    try:
        parsed = {date.fromisoformat(day) for day in days}
    except ValueError as exc:
        raise FatalError(f"Invalid date: {exc}") from exc
    _archive_state(settings).mark(parsed)
    click.echo(f"marked {len(parsed)} day(s) as archived")


@archive.command("prune")
@click.option("--keep-days", default=2, show_default=True, type=click.IntRange(min=1))
@click.pass_obj
def archive_prune(settings: Settings, keep_days: int) -> None:
    """Delete archived days older than --keep-days from the landing zone."""
    removed = prune(settings.landing_dir, _archive_state(settings), utc_now().date(), keep_days)
    click.echo(f"pruned {len(removed)} day(s): {', '.join(d.isoformat() for d in removed) or '-'}")


if __name__ == "__main__":  # pragma: no cover
    main()

"""Command-line entry point.

Run ``mobility-pipeline --help`` (or ``make help``) for the commands. The CLI
only parses options, builds objects from settings and calls the use cases, so
the same logic is reusable from the streaming services and from tests.

Exit codes: 0 success, 1 partial failure (some feeds failed; the rest were
stored), 2 failure (nothing usable; bad configuration, unreachable source).
"""

from __future__ import annotations

import json
import logging
import sys
from collections import Counter
from dataclasses import asdict
from pathlib import Path

import click
from dotenv import load_dotenv

from .config import Settings
from .errors import PipelineError
from .ingest import BIXI_FEEDS, PollReport, poll_bixi
from .logging_utils import configure_logging
from .sinks import ParquetLandingSink, read_landing
from .sources.bixi import GbfsClient
from .sources.http import build_session

logger = logging.getLogger(__name__)

EXIT_OK, EXIT_PARTIAL, EXIT_FAILED = 0, 1, 2


class FatalError(click.ClickException):
    """A failure before any work started (e.g. bad configuration)."""

    exit_code = EXIT_FAILED


def _bixi_client(settings: Settings) -> GbfsClient:
    session = build_session(settings.user_agent, settings.max_retries)
    return GbfsClient(
        session,
        settings.bixi_gbfs_url,
        language=settings.bixi_language,
        timeout=settings.request_timeout,
    )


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
    """Poll a source once and write its events to the landing zone."""


@poll.command("bixi")
@click.option(
    "--feed",
    "feeds",
    multiple=True,
    type=click.Choice(BIXI_FEEDS),
    help="Feed to poll; repeat for several. Default: all.",
)
@click.option(
    "--poll-id",
    default=None,
    help="Reuse an id (e.g. the CI run id) so a retried poll overwrites its own files.",
)
@click.option("--json", "as_json", is_flag=True, help="Print the poll report as JSON.")
@click.pass_obj
def poll_bixi_command(
    settings: Settings, feeds: tuple[str, ...], poll_id: str | None, as_json: bool
) -> None:
    """Poll BIXI's GBFS station feeds once."""
    try:
        report = poll_bixi(
            _bixi_client(settings),
            ParquetLandingSink(settings.landing_dir),
            feeds=feeds or BIXI_FEEDS,
            poll_id=poll_id,
        )
    except PipelineError as exc:
        logger.error("%s", exc)
        sys.exit(EXIT_FAILED)
    _print_report(report, as_json)
    sys.exit(_exit_code(report))


def _exit_code(report: PollReport) -> int:
    if not report.failed_feeds:
        return EXIT_OK
    return EXIT_PARTIAL if len(report.failed_feeds) < len(report.feeds) else EXIT_FAILED


def _print_report(report: PollReport, as_json: bool) -> None:
    if as_json:
        payload = asdict(report)
        payload["started_at"] = report.started_at.isoformat()
        click.echo(json.dumps(payload, indent=2))
        return
    click.echo(f"poll {report.poll_id} ({report.source})")
    for feed in report.feeds:
        status = "ok" if feed.ok else f"FAILED: {feed.error}"
        click.echo(
            f"  {feed.feed:<20} {feed.events:>5} events  {feed.rejected:>3} rejected  {status}"
        )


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
    click.echo(f"{'source':<8} {'entity':<22} {'ingest_date':<12} {'events':>8}")
    for (source, entity, day), count in sorted(counts.items()):
        click.echo(f"{source:<8} {entity:<22} {day!s:<12} {count:>8}")


def _display(path: Path) -> str:
    """Show paths relative to the current directory when possible."""
    try:
        return path.relative_to(Path.cwd()).as_posix()
    except ValueError:
        return path.as_posix()


if __name__ == "__main__":  # pragma: no cover
    main()

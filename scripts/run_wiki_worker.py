"""Long-running driver for wiki workers.

Wraps the three wiki workers (lint, synthesis, applier) in a simple
polling loop so they can be launched from ``start_manatuabon.ps1`` the
same way every other worker in the observatory is.

Usage:

    python scripts/run_wiki_worker.py --worker lint --interval 1800
    python scripts/run_wiki_worker.py --worker synthesis --interval 3600
    python scripts/run_wiki_worker.py --worker applier --interval 60

Design notes:

- The **applier** is polled fast (every 60 s by default) so human
  approvals land quickly. It's cheap — a directory scan + validator.
- The **synthesis** worker is polled slowly (hourly) because each tick
  invokes the LLM. Its own safety stack (empty domain → idle, LLM
  timeout → llm_empty) keeps it cheap on steady-state ticks too.
- The **lint** worker runs periodically (30 min) as a quiet reporter.
  It emits log entries but never mutates the wiki.

Each worker instance is created fresh per invocation of this script.
``Ctrl+C`` is a clean stop — there is no shared state between ticks.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from manatuabon.wiki.edit_applier import WikiEditApplier  # noqa: E402
from manatuabon.workers.wiki_lint_worker import WikiLintWorker  # noqa: E402
from manatuabon.workers.wiki_synthesis_worker import (  # noqa: E402
    WikiSynthesisWorker,
)


logger = logging.getLogger("wiki_runner")


# Default cadences (seconds) — chosen to balance responsiveness vs cost.
_DEFAULT_INTERVALS = {
    "lint": 1800,         # 30 min
    "synthesis": 3600,    # 1 hour
    "applier": 60,        # 1 min — humans expect fast apply after approval
}


def _build_worker(kind: str, dry_run: bool):
    if kind == "lint":
        return WikiLintWorker(dry_run=dry_run)
    if kind == "synthesis":
        return WikiSynthesisWorker(dry_run=dry_run)
    if kind == "applier":
        return WikiEditApplier(dry_run=dry_run)
    raise SystemExit(f"unknown worker kind: {kind}")


def _tick(worker, kind: str) -> None:
    """Run a single iteration, catching every exception."""
    try:
        result = worker.run_once()
    except Exception as exc:   # noqa: BLE001 — top-level safety net
        logger.exception("[%s] run_once raised: %s", kind, exc)
        return
    # Workers return either dict-like summaries or an ApplyResult
    # dataclass. Render both for the log stream.
    if result is None:
        logger.info("[%s] tick ok (no summary)", kind)
        return
    if isinstance(result, dict):
        summary = {k: v for k, v in result.items()
                   if k in ("status", "domain", "proposal_id",
                            "findings_total", "reason")}
        logger.info("[%s] tick %s", kind, summary)
        return
    # ApplyResult or other dataclass.
    logger.info("[%s] tick %s", kind, result)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    parser.add_argument(
        "--worker",
        required=True,
        choices=("lint", "synthesis", "applier"),
        help="Which wiki worker to drive.",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=None,
        help="Poll interval in seconds (default depends on worker).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run without persisting any side effects.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single tick and exit (useful for smoke tests / cron).",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stdout,
    )

    interval = args.interval or _DEFAULT_INTERVALS[args.worker]
    worker = _build_worker(args.worker, dry_run=args.dry_run)
    logger.info(
        "[%s] starting (interval=%ds, dry_run=%s)",
        args.worker, interval, args.dry_run,
    )

    if args.once:
        _tick(worker, args.worker)
        return 0

    try:
        while True:
            _tick(worker, args.worker)
            time.sleep(interval)
    except KeyboardInterrupt:
        logger.info("[%s] stopped (Ctrl+C)", args.worker)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())

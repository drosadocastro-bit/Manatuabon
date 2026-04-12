"""
Manatuabon BaseWorker — shared contract for all background workers.

Every worker in the observatory (queue pollers, monitors, decay engines)
inherits from BaseWorker and implements run_once().  The base class
enforces a consistent lifecycle:

    __init__()   → set up paths, logger, dry_run flag
    run_once()   → do one unit of work (abstract)
    loop()       → blocking poll loop around run_once()

Design rationale:
  - Minimal enforcement: subclasses vary widely in data-source, retry
    strategy, and output format.  BaseWorker standardises only the
    lifecycle contract, logging, and DB/inbox conveniences.
  - DB access is optional (monitors don't use it).
  - Inbox drops are optional (confidence_decay writes to DB, not inbox).
  - loop() is overridable for workers with custom sleep logic.

See REMEDIATION.md D4, MODULARIZATION.md M1.
"""

import json
import logging
import sqlite3
import time
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from pathlib import Path


class BaseWorker(ABC):
    """Abstract base class for all Manatuabon workers.

    Subclasses MUST implement:
        run_once()  → execute one iteration, return summary dict or None

    Subclasses MAY override:
        loop()      → for custom polling behaviour (dynamic sleep, etc.)
        _on_init()  → for extra setup after super().__init__

    Class attributes (override in subclass):
        WORKER_NAME       : str  — logger namespace (e.g. "mast_worker")
        POLL_INTERVAL_SEC : int  — default sleep between run_once() calls
    """

    WORKER_NAME: str = ""
    POLL_INTERVAL_SEC: int = 60

    def __init__(
        self,
        *,
        db_path: Path | str | None = None,
        inbox_path: Path | str | None = None,
        dry_run: bool = False,
        **kwargs,
    ):
        self.db_path = Path(db_path) if db_path else None
        self.inbox_path = Path(inbox_path) if inbox_path else None
        self.dry_run = dry_run

        name = self.WORKER_NAME or self.__class__.__name__.lower()
        self.log = logging.getLogger(f"manatuabon.{name}")

        if self.inbox_path:
            self.inbox_path.mkdir(parents=True, exist_ok=True)

        self._on_init(**kwargs)

    # ── Extension hook ──────────────────────────────────────────────────────

    def _on_init(self, **kwargs):
        """Hook for subclass-specific initialisation.  Called at end of __init__."""

    # ── Database ────────────────────────────────────────────────────────────

    def get_db_conn(self, *, timeout: int = 10) -> sqlite3.Connection:
        """Return a sqlite3 connection with Row factory.

        Raises RuntimeError if this worker has no db_path.
        """
        if not self.db_path:
            raise RuntimeError(
                f"{self.__class__.__name__} has no db_path configured"
            )
        conn = sqlite3.connect(str(self.db_path), timeout=timeout)
        conn.row_factory = sqlite3.Row
        return conn

    # ── Core lifecycle ──────────────────────────────────────────────────────

    @abstractmethod
    def run_once(self) -> dict | None:
        """Execute one iteration of the worker's main duty.

        Return a summary dict (logged / used by callers) or None.
        """
        ...

    def loop(self, interval_sec: int | None = None):
        """Blocking poll loop: calls run_once() then sleeps.

        Override in subclass for custom sleep logic
        (e.g. dynamic intervals, post-verdict long sleep).
        """
        interval = interval_sec if interval_sec is not None else self.POLL_INTERVAL_SEC
        self.log.info(
            "[%s] started  (interval=%ds, dry_run=%s)",
            self.__class__.__name__,
            interval,
            self.dry_run,
        )
        while True:
            try:
                self.run_once()
            except Exception as exc:
                self.log.error("Worker loop error: %s", exc, exc_info=True)
            time.sleep(interval)

    # ── Inbox helpers ───────────────────────────────────────────────────────

    def drop_bundle(self, bundle: dict, *, prefix: str | None = None) -> Path:
        """Write a JSON bundle to inbox/ and return the path.

        Respects dry_run — logs intent without writing.
        """
        if not self.inbox_path:
            raise RuntimeError(
                f"{self.__class__.__name__} has no inbox_path configured"
            )
        prefix = prefix or (self.WORKER_NAME or self.__class__.__name__.lower())
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        filename = f"{prefix}_{ts}.json"
        out = self.inbox_path / filename

        if self.dry_run:
            self.log.info("[dry-run] would drop %s", filename)
        else:
            out.write_text(
                json.dumps(bundle, indent=2, ensure_ascii=False),
                encoding="utf-8",
            )
            self.log.info("Bundle dropped: %s", out.name)

        return out

"""
Manatuabon WikiLintWorker — periodic health-check for the wiki projection.

This worker is the lint layer of the Karpathy-inspired wiki pattern,
adapted to Manatuabon's invariants (see wiki/AGENTS.md).

It is intentionally conservative:
  - Read-only against the database.
  - Read-only against wiki files on disk.
  - Emits JSON lint reports to wiki/lint/reports/.
  - Emits evidence_request bundles to inbox/ for actionable findings.

Scope of v0.2:
  - Orphan active hypotheses   (status IN active/proposed with 0 supporting memories)
  - Stale confidence           (non-terminal hyp with no confidence_history in N days)
  - Broken ID links            (mem:/hyp:/evr: refs in wiki pages that don't resolve)
  - Orphan pages               (wiki pages not referenced from index.md)

See wiki/AGENTS.md §4.3.
"""

from __future__ import annotations

import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

from manatuabon import PROJECT_ROOT
from manatuabon.schema_constants import (
    EVR_PENDING,
    HYPOTHESIS_TERMINAL_STATUSES,
    HYP_ACTIVE,
    HYP_PROPOSED,
)
from manatuabon.wiki.log_appender import log_event

from .base_worker import BaseWorker


# 6 hours by default — lint is a background sweep, not a hot loop.
_DEFAULT_POLL_SEC = 6 * 3600

_ACTIVE_HYP_STATUSES = (HYP_ACTIVE, HYP_PROPOSED)

# Stale-confidence threshold: non-terminal hypotheses whose last
# confidence_history entry is older than this are flagged.
_STALE_CONFIDENCE_DAYS_DEFAULT = 30

# Canonical ID regexes. Matched against wiki markdown body text.
_RE_MEM_REF = re.compile(r"\bmem:(\d+)\b")
_RE_HYP_REF = re.compile(r"\bhyp:([A-Za-z0-9_\-]+)\b")
_RE_EVR_REF = re.compile(r"\bevr:(\d+)\b")

# Pages regenerated or append-only by workers — never count as "orphans".
_GENERATED_PAGES = frozenset({"index.md", "log.md", "AGENTS.md"})


class WikiLintWorker(BaseWorker):
    """Periodic wiki/ health-check worker.

    Writes:
      - wiki/lint/reports/<UTC timestamp>.json   (always)
      - inbox/wiki_lint_<UTC timestamp>.json     (only if findings exist)

    Never modifies wiki/ pages. Never modifies DB rows.
    """

    WORKER_NAME = "wiki_lint_worker"
    POLL_INTERVAL_SEC = _DEFAULT_POLL_SEC

    def __init__(
        self,
        *,
        db_path: Path | str | None = None,
        inbox_path: Path | str | None = None,
        wiki_path: Path | str | None = None,
        dry_run: bool = False,
        stale_confidence_days: int = _STALE_CONFIDENCE_DAYS_DEFAULT,
    ):
        db_path = db_path or (PROJECT_ROOT / "manatuabon.db")
        inbox_path = inbox_path or (PROJECT_ROOT / "inbox")
        super().__init__(db_path=db_path, inbox_path=inbox_path, dry_run=dry_run)

        self.wiki_path = Path(wiki_path) if wiki_path else (PROJECT_ROOT / "wiki")
        self.reports_dir = self.wiki_path / "lint" / "reports"
        self.stale_confidence_days = stale_confidence_days

    # ── Lifecycle ──────────────────────────────────────────────────────────

    def run_once(self) -> dict:
        """Execute one lint sweep and return a summary dict."""
        started_at = datetime.now(timezone.utc)

        findings: list[dict] = []
        findings.extend(self._check_orphan_active_hypotheses())
        findings.extend(self._check_stale_confidence())
        findings.extend(self._check_broken_id_links())
        findings.extend(self._check_orphan_pages())

        report = {
            "worker": self.WORKER_NAME,
            "started_at": started_at.isoformat(),
            "finished_at": datetime.now(timezone.utc).isoformat(),
            "findings_total": len(findings),
            "findings": findings,
        }

        self._write_report(report, started_at)

        if findings:
            self._emit_evidence_requests(findings, started_at)

        self._append_log(report)

        self.log.info(
            "[wiki_lint] completed: %d findings (%s)",
            len(findings),
            "dry-run" if self.dry_run else "written",
        )
        return report

    # ── Checks ─────────────────────────────────────────────────────────────

    def _check_orphan_active_hypotheses(self) -> list[dict]:
        """Active/proposed hypotheses with zero supporting memories."""
        if not self.db_path or not Path(self.db_path).exists():
            self.log.warning("[wiki_lint] DB not found at %s — skipping", self.db_path)
            return []

        findings: list[dict] = []
        try:
            conn = self.get_db_conn()
            try:
                conn.row_factory = sqlite3.Row
                placeholders = ",".join("?" for _ in _ACTIVE_HYP_STATUSES)
                rows = conn.execute(
                    f"""
                    SELECT h.id AS hyp_id, h.title, h.status
                    FROM hypotheses h
                    WHERE h.status IN ({placeholders})
                      AND NOT EXISTS (
                        SELECT 1 FROM memories m
                        WHERE m.supports_hypothesis IS NOT NULL
                          AND m.supports_hypothesis = h.id
                      )
                    """,
                    _ACTIVE_HYP_STATUSES,
                ).fetchall()
            finally:
                conn.close()
        except sqlite3.DatabaseError as exc:
            self.log.error("[wiki_lint] orphan check failed: %s", exc)
            return []

        for row in rows:
            findings.append({
                "check": "orphan_active_hypothesis",
                "severity": "warn",
                "hypothesis_id": row["hyp_id"],
                "title": row["title"],
                "status": row["status"],
                "detail": (
                    "Hypothesis is active/proposed but has no supporting memories. "
                    "Consider promoting an evidence_request or moving to 'held'."
                ),
            })
        return findings

    def _check_stale_confidence(self) -> list[dict]:
        """Flag non-terminal hypotheses with no recent confidence_history entry.

        "Recent" = within ``self.stale_confidence_days`` days. Hypotheses
        that have never had a confidence_history entry are also flagged.
        Terminal statuses (rejected, merged, archived, …) are skipped —
        they are allowed to be stale.
        """
        if not self.db_path or not Path(self.db_path).exists():
            return []

        cutoff = datetime.now(timezone.utc) - timedelta(
            days=self.stale_confidence_days
        )
        cutoff_iso = cutoff.isoformat()

        findings: list[dict] = []
        try:
            conn = self.get_db_conn()
            try:
                conn.row_factory = sqlite3.Row
                rows = conn.execute(
                    """
                    SELECT h.id   AS hyp_id,
                           h.title,
                           h.status,
                           MAX(ch.timestamp) AS last_ts
                    FROM hypotheses h
                    LEFT JOIN confidence_history ch
                           ON ch.hypothesis_id = h.id
                    GROUP BY h.id
                    """
                ).fetchall()
            finally:
                conn.close()
        except sqlite3.DatabaseError as exc:
            self.log.error("[wiki_lint] stale_confidence check failed: %s", exc)
            return []

        for row in rows:
            status = row["status"] or ""
            if status in HYPOTHESIS_TERMINAL_STATUSES:
                continue
            last_ts = row["last_ts"]
            if last_ts is not None and last_ts >= cutoff_iso:
                continue  # fresh enough
            findings.append({
                "check": "stale_confidence",
                "severity": "info",
                "hypothesis_id": row["hyp_id"],
                "title": row["title"],
                "status": status,
                "last_confidence_at": last_ts,
                "detail": (
                    "No confidence_history entry in the last "
                    f"{self.stale_confidence_days} days. "
                    "Consider re-evaluating or moving to 'held'."
                ),
            })
        return findings

    def _check_broken_id_links(self) -> list[dict]:
        """Scan wiki/**/*.md for mem:/hyp:/evr: refs that don't resolve."""
        if not self.wiki_path.exists():
            return []

        mem_refs: dict[int, list[Path]] = {}
        hyp_refs: dict[str, list[Path]] = {}
        evr_refs: dict[int, list[Path]] = {}

        for page in self._iter_wiki_pages():
            # log.md is append-only history; AGENTS.md contains schema
            # examples. Neither represents live citations, so skip both
            # when resolving canonical refs.
            if page.name in _GENERATED_PAGES:
                continue
            try:
                text = page.read_text(encoding="utf-8")
            except OSError as exc:
                self.log.warning("[wiki_lint] cannot read %s: %s", page, exc)
                continue
            for match in _RE_MEM_REF.finditer(text):
                mem_refs.setdefault(int(match.group(1)), []).append(page)
            for match in _RE_HYP_REF.finditer(text):
                hyp_refs.setdefault(match.group(1), []).append(page)
            for match in _RE_EVR_REF.finditer(text):
                evr_refs.setdefault(int(match.group(1)), []).append(page)

        if not (mem_refs or hyp_refs or evr_refs):
            return []
        if not self.db_path or not Path(self.db_path).exists():
            return []

        valid_mems: set[int] = set()
        valid_hyps: set[str] = set()
        valid_evrs: set[int] = set()
        try:
            conn = self.get_db_conn()
            try:
                if mem_refs:
                    valid_mems = {
                        row[0] for row in conn.execute(
                            "SELECT id FROM memories WHERE id IN "
                            f"({','.join('?' * len(mem_refs))})",
                            tuple(mem_refs.keys()),
                        )
                    }
                if hyp_refs:
                    valid_hyps = {
                        row[0] for row in conn.execute(
                            "SELECT id FROM hypotheses WHERE id IN "
                            f"({','.join('?' * len(hyp_refs))})",
                            tuple(hyp_refs.keys()),
                        )
                    }
                if evr_refs:
                    # evidence_requests may not exist in every DB build.
                    try:
                        valid_evrs = {
                            row[0] for row in conn.execute(
                                "SELECT id FROM evidence_requests WHERE id IN "
                                f"({','.join('?' * len(evr_refs))})",
                                tuple(evr_refs.keys()),
                            )
                        }
                    except sqlite3.OperationalError:
                        valid_evrs = set(evr_refs.keys())  # table missing → skip
            finally:
                conn.close()
        except sqlite3.DatabaseError as exc:
            self.log.error("[wiki_lint] broken_id_links DB read failed: %s", exc)
            return []

        findings: list[dict] = []
        for mem_id, pages in mem_refs.items():
            if mem_id not in valid_mems:
                findings.append(self._broken_link_finding("mem", str(mem_id), pages))
        for hyp_id, pages in hyp_refs.items():
            if hyp_id not in valid_hyps:
                findings.append(self._broken_link_finding("hyp", hyp_id, pages))
        for evr_id, pages in evr_refs.items():
            if evr_id not in valid_evrs:
                findings.append(self._broken_link_finding("evr", str(evr_id), pages))
        return findings

    def _broken_link_finding(
        self, kind: str, ident: str, pages: list[Path]
    ) -> dict:
        rel_pages = sorted({
            p.relative_to(self.wiki_path).as_posix() for p in pages
        })
        return {
            "check": "broken_id_link",
            "severity": "warn",
            "ref": f"{kind}:{ident}",
            "pages": rel_pages,
            "detail": (
                f"Canonical reference {kind}:{ident} appears in wiki pages "
                "but does not resolve in the database."
            ),
        }

    def _check_orphan_pages(self) -> list[dict]:
        """Flag wiki/domains/*.md and wiki/entities/**/*.md not linked by index.md.

        Generated / append-only files (``index.md``, ``log.md``,
        ``AGENTS.md``) and the ``lint/`` tree are excluded.
        """
        if not self.wiki_path.exists():
            return []

        index_path = self.wiki_path / "index.md"
        if not index_path.exists():
            # No index yet → nothing to orphan against. Not a finding.
            return []

        try:
            index_text = index_path.read_text(encoding="utf-8")
        except OSError:
            return []

        findings: list[dict] = []
        for page in self._iter_wiki_pages():
            rel = page.relative_to(self.wiki_path).as_posix()
            if page.name in _GENERATED_PAGES:
                continue
            if rel.startswith("lint/") or rel.startswith("hypotheses/"):
                # hypotheses/ mirrors are DB-sourced, indexed separately.
                continue
            if rel in index_text:
                continue
            findings.append({
                "check": "orphan_page",
                "severity": "info",
                "page": rel,
                "detail": (
                    f"Page {rel} is not referenced by index.md. "
                    "Regenerate the index or link the page explicitly."
                ),
            })
        return findings

    def _iter_wiki_pages(self):
        """Yield every .md file under wiki/ except the lint report tree."""
        for page in self.wiki_path.rglob("*.md"):
            if not page.is_file():
                continue
            rel = page.relative_to(self.wiki_path).as_posix()
            if rel.startswith("lint/reports/"):
                continue
            yield page

    # ── Output ─────────────────────────────────────────────────────────────

    def _write_report(self, report: dict, started_at: datetime) -> None:
        """Persist the JSON lint report under wiki/lint/reports/."""
        if self.dry_run:
            self.log.info("[dry-run] would write lint report (%d findings)",
                          report["findings_total"])
            return

        self.reports_dir.mkdir(parents=True, exist_ok=True)
        stamp = started_at.strftime("%Y%m%dT%H%M%SZ")
        out = self.reports_dir / f"{stamp}.json"
        out.write_text(
            json.dumps(report, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        self.log.info("[wiki_lint] report written: %s", out.name)

    def _emit_evidence_requests(
        self,
        findings: list[dict],
        started_at: datetime,
    ) -> None:
        """Drop an evidence_request bundle per actionable finding."""
        actionable = [f for f in findings if f["check"] == "orphan_active_hypothesis"]
        if not actionable:
            return

        bundle = {
            "payload_type": "evidence_request_batch_v1",
            "source": self.WORKER_NAME,
            "generated_at": started_at.isoformat(),
            "status": EVR_PENDING,
            "requests": [
                {
                    "reason": f["check"],
                    "hypothesis_id": f["hypothesis_id"],
                    "detail": f["detail"],
                }
                for f in actionable
            ],
        }
        self.drop_bundle(bundle, prefix="wiki_lint")

    def _append_log(self, report: dict) -> None:
        """Best-effort append to wiki/log.md. Never raises."""
        if self.dry_run:
            return
        try:
            findings = report.get("findings", [])
            refs = [
                f"hyp:{f['hypothesis_id']}"
                for f in findings
                if f.get("hypothesis_id")
            ]
            total = report["findings_total"]
            title = f"wiki_lint sweep — {total} finding{'s' if total != 1 else ''}"
            log_event("lint", title, refs=refs, log_path=self._log_path())
        except Exception as exc:  # pragma: no cover — best-effort only
            self.log.debug("[wiki_lint] log_event failed: %s", exc)

    def _log_path(self) -> Path:
        """Target path for wiki/log.md, co-located with the wiki tree."""
        return self.wiki_path / "log.md"


if __name__ == "__main__":  # pragma: no cover — manual entry point
    import logging
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    WikiLintWorker().run_once()

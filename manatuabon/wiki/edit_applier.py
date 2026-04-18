"""Apply human-approved wiki proposals to disk.

The applier is the **only** code path that writes to hand-authored wiki
pages (domain pages, entity pages). It reads JSON bundles from
``wiki/proposals/approved/``, re-validates each one against the live
database, applies the edit, moves the bundle to ``applied/`` on success
or ``rejected/`` on failure, and emits a ``synthesis`` entry to
``wiki/log.md``.

Workflow (human-operated):

1. :mod:`manatuabon.workers.wiki_synthesis_worker` drops proposals
   into ``proposals/pending/``.
2. A human reviewer reads the bundle, confirms the diff is safe, and
   runs ``mv pending/<id>.json approved/<id>.json``.
3. This applier picks up approved bundles on the next run.

Rejected bundles (or bundles that fail re-validation at apply time)
end up in ``proposals/rejected/`` with a ``.error.json`` sidecar
explaining why.
"""

from __future__ import annotations

import json
import logging
import shutil
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from manatuabon import PROJECT_ROOT
from manatuabon.wiki.log_appender import log_event
from manatuabon.wiki.proposal_schema import (
    APPLIED_DIR,
    APPROVED_DIR,
    OP_APPEND_SECTION,
    OP_REPLACE,
    PENDING_DIR,
    REJECTED_DIR,
    ProposalError,
    ValidatedProposal,
    load_proposal_file,
    validate_proposal,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ApplyResult:
    applied: list[str]
    rejected: list[dict]   # [{"proposal_id": ..., "code": ..., "detail": ...}]

    @property
    def total(self) -> int:
        return len(self.applied) + len(self.rejected)


class WikiEditApplier:
    """Process approved proposals, write to wiki, emit log entries.

    The applier is idempotent in spirit: applying the same bundle twice
    is prevented by the directory-move workflow (once moved to
    ``applied/``, the bundle can't be picked up again). However we
    still re-validate at apply time because the database and wiki can
    drift between when the human approved and when we apply.
    """

    def __init__(
        self,
        *,
        wiki_path: Path | str | None = None,
        db_path: Path | str | None = None,
        dry_run: bool = False,
    ) -> None:
        self.wiki_path = Path(wiki_path) if wiki_path else (PROJECT_ROOT / "wiki")
        self.db_path = Path(db_path) if db_path else (PROJECT_ROOT / "manatuabon.db")
        self.dry_run = dry_run

    # ── Public API ──────────────────────────────────────────────

    def run_once(self) -> ApplyResult:
        """Apply every bundle currently in ``proposals/approved/``."""
        approved_dir = self.wiki_path / APPROVED_DIR
        if not approved_dir.exists():
            return ApplyResult(applied=[], rejected=[])

        applied: list[str] = []
        rejected: list[dict] = []
        for bundle_path in sorted(approved_dir.glob("*.json")):
            outcome = self._apply_one(bundle_path)
            if outcome.get("ok"):
                applied.append(outcome["proposal_id"])
            else:
                rejected.append({
                    "proposal_id": outcome.get("proposal_id", bundle_path.stem),
                    "code": outcome["code"],
                    "detail": outcome["detail"],
                })
        return ApplyResult(applied=applied, rejected=rejected)

    # ── Internals ───────────────────────────────────────────────

    def _apply_one(self, bundle_path: Path) -> dict:
        try:
            raw = load_proposal_file(bundle_path)
        except ProposalError as exc:
            return self._reject(bundle_path, None, exc.code, exc.detail)

        try:
            proposal = validate_proposal(
                raw, wiki_path=self.wiki_path, db_path=self.db_path
            )
        except ProposalError as exc:
            return self._reject(
                bundle_path, raw.get("proposal_id"), exc.code, exc.detail
            )

        try:
            self._write_edit(proposal)
        except OSError as exc:
            return self._reject(
                bundle_path, proposal.proposal_id,
                "write_failed", f"{exc}",
            )

        self._move(bundle_path, APPLIED_DIR)
        self._emit_log(proposal)
        return {"ok": True, "proposal_id": proposal.proposal_id}

    def _write_edit(self, proposal: ValidatedProposal) -> None:
        target = proposal.target_path
        if self.dry_run:
            return
        target.parent.mkdir(parents=True, exist_ok=True)
        if proposal.operation == OP_REPLACE:
            target.write_text(proposal.new_content, encoding="utf-8")
            return
        if proposal.operation == OP_APPEND_SECTION:
            assert proposal.section_heading is not None  # validated
            existing = ""
            if target.exists():
                existing = target.read_text(encoding="utf-8")
            # Preserve existing content; ensure exactly one blank line
            # separator, then the heading, then the new content.
            sep = "" if not existing else "\n" if existing.endswith("\n") else "\n\n"
            if existing and not existing.endswith("\n\n"):
                if existing.endswith("\n"):
                    sep = "\n"
                else:
                    sep = "\n\n"
            parts = [existing, sep] if existing else []
            parts.append(proposal.section_heading)
            parts.append("\n\n")
            body = proposal.new_content
            # Defensive: LLMs sometimes repeat the section heading as
            # the first line of new_content. Strip that one echo so we
            # don't end up with a duplicated heading in the page.
            heading_echo = proposal.section_heading.strip()
            body_stripped = body.lstrip()
            if body_stripped.startswith(heading_echo):
                body = body_stripped[len(heading_echo):].lstrip("\n")
            if not body.endswith("\n"):
                body = body + "\n"
            parts.append(body)
            target.write_text("".join(parts), encoding="utf-8")
            return
        # Defensive — schema already gated operations.
        raise ProposalError(
            "bad_operation",
            f"unsupported operation {proposal.operation!r}",
        )

    def _emit_log(self, proposal: ValidatedProposal) -> None:
        refs = [f"{kind}:{ident}" for kind, ident in proposal.citations]
        # Include the target page as a non-canonical tail reference so
        # humans grepping the log can jump to it.
        title = (
            f"{proposal.operation} → {proposal.relative_target}"
            f" (by {proposal.generator}/{proposal.generator_model})"
        )
        detail = proposal.rationale.strip().splitlines()[0] if proposal.rationale else ""
        try:
            log_event(
                "synthesis",
                title,
                refs=refs,
                detail=detail or None,
            )
        except Exception as exc:  # noqa: BLE001 — best-effort
            logger.debug("[wiki_edit_applier] log_event failed: %s", exc)

    def _reject(
        self,
        bundle_path: Path,
        proposal_id: str | None,
        code: str,
        detail: str,
    ) -> dict:
        sidecar = {
            "proposal_id": proposal_id or bundle_path.stem,
            "code": code,
            "detail": detail,
            "rejected_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        new_path = self._move(bundle_path, REJECTED_DIR)
        if not self.dry_run and new_path is not None:
            sidecar_path = new_path.with_suffix(".error.json")
            try:
                sidecar_path.write_text(
                    json.dumps(sidecar, indent=2, sort_keys=True),
                    encoding="utf-8",
                )
            except OSError as exc:
                logger.warning(
                    "[wiki_edit_applier] failed to write rejection sidecar %s: %s",
                    sidecar_path, exc,
                )
        return {
            "ok": False,
            "proposal_id": sidecar["proposal_id"],
            "code": code,
            "detail": detail,
        }

    def _move(self, bundle_path: Path, target_subdir: str) -> Path | None:
        if self.dry_run:
            return None
        target_dir = self.wiki_path / target_subdir
        target_dir.mkdir(parents=True, exist_ok=True)
        new_path = target_dir / bundle_path.name
        try:
            shutil.move(str(bundle_path), str(new_path))
        except OSError as exc:
            logger.error(
                "[wiki_edit_applier] failed to move %s → %s: %s",
                bundle_path, new_path, exc,
            )
            return None
        return new_path


__all__ = [
    "ApplyResult",
    "WikiEditApplier",
    "PENDING_DIR",
    "APPROVED_DIR",
    "APPLIED_DIR",
    "REJECTED_DIR",
]

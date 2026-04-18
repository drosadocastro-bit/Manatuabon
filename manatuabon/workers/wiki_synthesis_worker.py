"""WikiSynthesisWorker — produces LLM-generated wiki edit proposals.

This worker **does not write to the wiki**. It drops JSON proposal
bundles into ``wiki/proposals/pending/``. A human reviewer moves them
to ``approved/`` (or deletes them). The
:class:`manatuabon.wiki.edit_applier.WikiEditApplier` is the only thing
that ever applies an approved bundle.

Design rules (derived from AGENTS.md §5 and the project's
"Refusal > Hallucination" posture):

* **Single candidate per run.** One run_once → at most one proposal.
  No batch mode. Easier to audit, easier to cap cost.
* **Refuse on any structural issue.** Missing model, empty context,
  unparseable JSON, schema violation — all result in "no bundle
  written". No retries, no partial outputs.
* **Cites are mandatory.** Context pack includes a limited number of
  recent memories and existing hypotheses per domain. The LLM is told
  to cite them by ``mem:<id>`` / ``hyp:<id>``; the validator enforces
  this before anything is written.
* **Temperature low, tokens capped.** This is not creative writing.
* **Idempotency hint.** Candidate selection picks the domain with the
  most memories newer than the target page's mtime. Stable domains
  produce no proposals, so a quiet run is the expected steady state.

The worker is **offline-safe**: if the Nemotron endpoint is
unreachable, it logs a warning, writes no bundle, and returns.
"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from manatuabon import PROJECT_ROOT
from manatuabon.core.nemotron_client import NemotronClient
from manatuabon.wiki.proposal_schema import (
    ALLOWED_CITATION_KINDS,
    ALLOWED_OPERATIONS,
    OP_APPEND_SECTION,
    OP_REPLACE,
    PENDING_DIR,
    ProposalError,
    validate_proposal,
)
from manatuabon.workers.base_worker import BaseWorker

logger = logging.getLogger(__name__)


# How many memories / hypotheses to include in the context pack.
_MAX_MEMORIES_IN_CONTEXT = 12
_MAX_HYPOTHESES_IN_CONTEXT = 8

# Token budget for the LLM response. Keep tight.
_MAX_TOKENS = 1200
_TEMPERATURE = 0.2

# Allow-list of domains the worker will synthesize for. Matches the
# seeded human-authored domain pages; extend only with a matching page.
_SYNTHESIZABLE_DOMAINS: tuple[str, ...] = (
    "sgra",
    "pulsars",
    "gravitational_waves",
)

# Minimum new memories required before a domain is eligible. Prevents
# the worker from regenerating pages over trivial updates.
_MIN_NEW_MEMORIES = 3


@dataclass(frozen=True)
class SynthesisCandidate:
    domain: str
    target_rel_path: str       # "domains/<domain>.md"
    target_abs_path: Path
    memories: list[sqlite3.Row]
    hypotheses: list[sqlite3.Row]
    new_since: str             # iso timestamp of last page edit (or "")


# ────────────────────────────────────────────────────────────────────
# Worker
# ────────────────────────────────────────────────────────────────────

class WikiSynthesisWorker(BaseWorker):
    """Produce one wiki-edit proposal per run_once call (at most)."""

    WORKER_NAME = "wiki_synthesis_worker"
    POLL_INTERVAL_SEC = 3600   # hourly is plenty; this is a heavyweight step.

    def __init__(
        self,
        *,
        db_path: Path | str | None = None,
        wiki_path: Path | str | None = None,
        dry_run: bool = False,
        llm_client=None,
        domains: tuple[str, ...] = _SYNTHESIZABLE_DOMAINS,
        min_new_memories: int = _MIN_NEW_MEMORIES,
        max_memories_in_context: int = _MAX_MEMORIES_IN_CONTEXT,
        max_hypotheses_in_context: int = _MAX_HYPOTHESES_IN_CONTEXT,
        since_override: str | None = None,
    ):
        db_path = db_path or (PROJECT_ROOT / "manatuabon.db")
        # BaseWorker wants an inbox; synthesis doesn't use one, but the
        # contract allows None.
        super().__init__(db_path=db_path, inbox_path=None, dry_run=dry_run)
        self.wiki_path = Path(wiki_path) if wiki_path else (PROJECT_ROOT / "wiki")
        self.llm_client = llm_client or NemotronClient()
        self.domains = tuple(domains)
        self.min_new_memories = min_new_memories
        self.max_memories_in_context = max_memories_in_context
        self.max_hypotheses_in_context = max_hypotheses_in_context
        # Testing / live-dry-run hook: force the "new since" cutoff.
        # Empty string disables the filter entirely. None = normal behavior
        # (use page mtime).
        self.since_override = since_override

    # ── Lifecycle ───────────────────────────────────────────────

    def run_once(self) -> dict:
        """Pick the best candidate, ask the LLM, validate, drop bundle.

        Returns a summary dict describing what happened. The worker
        never raises in normal operation; every failure mode degrades
        to a structured summary.
        """
        summary: dict = {
            "worker": self.WORKER_NAME,
            "status": "idle",
            "proposal_id": None,
            "domain": None,
            "reason": None,
        }

        candidate = self._select_candidate()
        if candidate is None:
            summary["reason"] = "no_eligible_domain"
            return summary

        summary["domain"] = candidate.domain

        system_prompt, user_prompt = self._build_prompt(candidate)
        try:
            raw = self.llm_client.chat(
                system_prompt=system_prompt,
                user_prompt=user_prompt,
                temperature=_TEMPERATURE,
                max_tokens=_MAX_TOKENS,
            )
        except Exception as exc:   # noqa: BLE001 — LLM client is untrusted boundary
            self.log.warning("[wiki_synthesis] llm call failed: %s", exc)
            summary["status"] = "llm_unreachable"
            summary["reason"] = str(exc)
            return summary

        if not raw or not raw.strip():
            summary["status"] = "llm_empty"
            summary["reason"] = "empty response"
            return summary

        bundle = _extract_json_object(raw)
        if bundle is None:
            summary["status"] = "unparseable"
            summary["reason"] = "no JSON object found in response"
            return summary

        # Inject deterministic fields the LLM shouldn't be trusted to set.
        bundle["proposal_id"] = self._new_proposal_id(candidate.domain)
        bundle.setdefault("generator", self.WORKER_NAME)
        bundle.setdefault("generator_model", _model_label(self.llm_client))
        bundle.setdefault("target_path", candidate.target_rel_path)

        try:
            proposal = validate_proposal(
                bundle,
                wiki_path=self.wiki_path,
                db_path=self.db_path,
            )
        except ProposalError as exc:
            summary["status"] = "rejected"
            summary["reason"] = f"{exc.code}: {exc.detail}"
            return summary

        # Persist to pending/.
        if not self.dry_run:
            pending = self.wiki_path / PENDING_DIR
            pending.mkdir(parents=True, exist_ok=True)
            target = pending / f"{proposal.proposal_id}.json"
            try:
                target.write_text(
                    json.dumps(bundle, indent=2, ensure_ascii=False, sort_keys=True),
                    encoding="utf-8",
                )
            except OSError as exc:
                summary["status"] = "write_failed"
                summary["reason"] = str(exc)
                return summary

        summary["status"] = "proposed"
        summary["proposal_id"] = proposal.proposal_id
        summary["operation"] = proposal.operation
        summary["citations"] = len(proposal.citations)
        return summary

    # ── Candidate selection ─────────────────────────────────────

    def _select_candidate(self) -> SynthesisCandidate | None:
        if not self.db_path or not Path(self.db_path).exists():
            return None

        best: SynthesisCandidate | None = None
        best_score = -1

        for domain in self.domains:
            target_rel = f"domains/{domain}.md"
            target_abs = self.wiki_path / target_rel
            if self.since_override is not None:
                last_edit = self.since_override
            else:
                last_edit = _page_mtime(target_abs)

            memories = self._collect_memories(domain, since=last_edit)
            if len(memories) < self.min_new_memories:
                continue
            hypotheses = self._collect_hypotheses(domain)

            # Simplest meaningful ranking: most new memories wins. Ties
            # broken alphabetically by domain for reproducibility.
            score = len(memories) * 100 - ord(domain[0])
            if score <= best_score:
                continue
            best = SynthesisCandidate(
                domain=domain,
                target_rel_path=target_rel,
                target_abs_path=target_abs,
                memories=memories,
                hypotheses=hypotheses,
                new_since=last_edit,
            )
            best_score = score

        return best

    def _collect_memories(
        self, domain: str, *, since: str
    ) -> list[sqlite3.Row]:
        conn = self.get_db_conn()
        try:
            query = (
                "SELECT id, timestamp, content, domain_tags, source_trust, "
                "supports_hypothesis, challenges_hypothesis FROM memories "
                "WHERE domain_tags LIKE ? "
            )
            params: list[str] = [f'%"{domain}"%']
            if since:
                query += "AND timestamp > ? "
                params.append(since)
            query += "ORDER BY timestamp DESC LIMIT ?"
            params.append(str(self.max_memories_in_context))
            rows = list(conn.execute(query, tuple(params)))
        finally:
            conn.close()
        return rows

    def _collect_hypotheses(self, domain: str) -> list[sqlite3.Row]:
        conn = self.get_db_conn()
        try:
            query = (
                "SELECT id, title, status, confidence FROM hypotheses "
                "WHERE (tags LIKE ? OR context_domains LIKE ?) "
                "AND status IN ('active','proposed','accepted','held') "
                "ORDER BY updated_at DESC LIMIT ?"
            )
            pattern = f'%"{domain}"%'
            rows = list(conn.execute(
                query,
                (pattern, pattern, self.max_hypotheses_in_context),
            ))
        finally:
            conn.close()
        return rows

    # ── Prompting ───────────────────────────────────────────────

    def _build_prompt(self, candidate: SynthesisCandidate) -> tuple[str, str]:
        system = _SYSTEM_PROMPT
        page_text = _read_page_or_stub(candidate.target_abs_path)
        mem_block = _format_memories(candidate.memories)
        hyp_block = _format_hypotheses(candidate.hypotheses)

        user = _USER_PROMPT_TEMPLATE.format(
            domain=candidate.domain,
            target_path=candidate.target_rel_path,
            page_text=page_text,
            memories=mem_block or "(none)",
            hypotheses=hyp_block or "(none)",
            allowed_operations=", ".join(sorted(ALLOWED_OPERATIONS)),
            allowed_citation_kinds=", ".join(sorted(ALLOWED_CITATION_KINDS)),
        )
        return system, user

    # ── Misc ────────────────────────────────────────────────────

    def _new_proposal_id(self, domain: str) -> str:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        return f"prop_{domain}_{ts}"


# ────────────────────────────────────────────────────────────────────
# Helpers
# ────────────────────────────────────────────────────────────────────

_SYSTEM_PROMPT = """You are the Manatuabon wiki synthesizer.
You produce ONE concise markdown edit proposal for a single domain page.
You MUST respond with a single JSON object — no prose, no markdown fence.

Constraints you MUST obey:
- Only cite memories and hypotheses that appear in the provided context.
- Every `mem:<id>` or `hyp:<id>` you write in `new_content` MUST come from
  the context; fabricating IDs will be rejected.
- At least one citation is required. Preferably two or more.
- Keep `new_content` under 4000 characters.
- When operation is `append_section`, the section heading goes in the
  `section_heading` field ONLY — do NOT repeat it at the start of
  `new_content`. The applier will place the heading for you.
- If the evidence is thin or contradictory, prefer `append_section` with
  a hedged section like "## Open questions" over a full `replace`.
- Never touch hypothesis mirror pages, the index, the log, or AGENTS.md.
  Your target is ALWAYS the domain page provided.

When in doubt, refuse by returning an empty `new_content` — the
validator will drop the proposal cleanly.
"""


_USER_PROMPT_TEMPLATE = """Domain: {domain}
Target page: {target_path}

Allowed operations: {allowed_operations}
Allowed citation kinds: {allowed_citation_kinds}

--- Current page content ---
{page_text}
--- End page content ---

--- Recent memories (newer than the page's last edit) ---
{memories}
--- End memories ---

--- Active hypotheses in this domain ---
{hypotheses}
--- End hypotheses ---

Produce a JSON object with this exact shape:

{{
  "operation": "replace" | "append_section",
  "section_heading": "## ..." (required iff operation is append_section),
  "new_content": "...",
  "citations": [
    {{"kind": "mem", "id": <int>}},
    {{"kind": "hyp", "id": "<id>"}}
  ],
  "rationale": "one sentence explaining why this edit is warranted"
}}

Respond with the JSON object only.
"""


def _read_page_or_stub(path: Path) -> str:
    if not path.exists():
        return "(page does not exist yet — consider creating it with operation=replace)"
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        return f"(could not read page: {exc})"
    # Keep the prompt compact. First 3 KB is plenty for the synthesizer
    # to get the voice.
    if len(text) > 3000:
        text = text[:3000] + "\n...[truncated]..."
    return text


def _format_memories(rows: list[sqlite3.Row]) -> str:
    lines: list[str] = []
    for row in rows:
        content = (row["content"] or "").strip().replace("\n", " ")
        if len(content) > 240:
            content = content[:237] + "..."
        trust = row["source_trust"]
        trust_str = f" (trust {trust:.2f})" if isinstance(trust, (int, float)) else ""
        support = _col(row, "supports_hypothesis")
        support_str = f" supports=hyp:{support}" if support else ""
        lines.append(f"- mem:{row['id']}{trust_str}{support_str} — {content}")
    return "\n".join(lines)


def _format_hypotheses(rows: list[sqlite3.Row]) -> str:
    lines: list[str] = []
    for row in rows:
        conf = row["confidence"]
        conf_str = f" conf={conf:.2f}" if isinstance(conf, (int, float)) else ""
        lines.append(
            f"- hyp:{row['id']} [{row['status']}]{conf_str} — {row['title']}"
        )
    return "\n".join(lines)


def _col(row: sqlite3.Row, name: str):
    try:
        return row[name]
    except (IndexError, KeyError):
        return None


def _extract_json_object(raw: str) -> dict | None:
    """Extract the first balanced JSON object from an LLM response.

    Handles:
      - Responses wrapped in ```json ... ``` fences.
      - Surrounding prose the model sometimes emits despite instructions.
    Returns None if no object can be parsed.
    """
    if not raw:
        return None
    fence_match = re.search(r"```(?:json)?\s*(\{[\s\S]*?\})\s*```", raw)
    if fence_match:
        try:
            return json.loads(fence_match.group(1))
        except json.JSONDecodeError:
            pass
    # Find first top-level { and walk to its matching }.
    start = raw.find("{")
    if start < 0:
        return None
    depth = 0
    in_string = False
    escape = False
    for i in range(start, len(raw)):
        ch = raw[i]
        if in_string:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                try:
                    return json.loads(raw[start:i + 1])
                except json.JSONDecodeError:
                    return None
    return None


def _page_mtime(path: Path) -> str:
    """Return the page's last-modified time as ISO UTC, or empty string."""
    if not path.exists():
        return ""
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return ""
    return datetime.fromtimestamp(mtime, tz=timezone.utc).isoformat(timespec="seconds")


def _model_label(client) -> str:
    """Best-effort model identifier for audit trails."""
    for attr in ("model", "model_name", "base_url"):
        if hasattr(client, attr):
            value = getattr(client, attr)
            if value:
                return str(value)
    return client.__class__.__name__


__all__ = ["WikiSynthesisWorker", "SynthesisCandidate"]

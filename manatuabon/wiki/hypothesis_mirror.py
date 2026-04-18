"""Deterministic per-hypothesis wiki mirror.

Renders ``wiki/hypotheses/<id>.md`` as a pure function of the database.
No LLM is involved. The only non-deterministic element is the
``generated_at`` timestamp, which is isolated on its own line so diffs
stay tiny.

See wiki/AGENTS.md §3.3 and §3.5.

The mirror is **owned by the machine**. Humans MUST NOT hand-edit
``wiki/hypotheses/*.md`` — any edits will be overwritten on the next
regeneration. Human commentary belongs in domain pages or hand-written
entity pages.
"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from manatuabon import PROJECT_ROOT
from manatuabon.schema_constants import HYPOTHESIS_TERMINAL_STATUSES

logger = logging.getLogger(__name__)

_DEFAULT_DB_PATH = PROJECT_ROOT / "manatuabon.db"
_DEFAULT_WIKI_PATH = PROJECT_ROOT / "wiki"

# Filenames are restricted to a conservative allowlist so the mirror is
# safe on any OS. Anything else becomes "_".
_FILENAME_SAFE = re.compile(r"[^A-Za-z0-9._-]+")

# How many confidence_history rows to render (newest first).
_MAX_CONFIDENCE_HISTORY = 20

# Canonical hypothesis IDs are word-like (letters, digits, underscore,
# hyphen). Some legacy rows store *titles* in fields that should hold IDs;
# rendering those as `hyp:<id>` would produce false broken-ref findings in
# the lint worker, so we fall back to plain text when a value isn't a
# well-formed id.
_VALID_HYP_ID = re.compile(r"^[A-Za-z0-9_\-]+$")


class HypothesisNotFound(KeyError):
    """Raised when the requested hypothesis id is not in the database."""


# ────────────────────────────────────────────────────────────────────
# Public API
# ────────────────────────────────────────────────────────────────────

def hypothesis_page_path(
    hypothesis_id: str, wiki_path: Path | str | None = None
) -> Path:
    """Return the deterministic on-disk path for a hypothesis mirror."""
    base = Path(wiki_path) if wiki_path else _DEFAULT_WIKI_PATH
    safe = _FILENAME_SAFE.sub("_", hypothesis_id).strip("_.-") or "unknown"
    return base / "hypotheses" / f"{safe}.md"


def render_hypothesis(
    hypothesis_id: str,
    *,
    db_path: Path | str | None = None,
    now: datetime | None = None,
) -> str:
    """Render a single hypothesis to markdown. Pure function."""
    resolved_db = Path(db_path) if db_path else _DEFAULT_DB_PATH
    ts = (now or datetime.now(timezone.utc)).isoformat(timespec="seconds")

    conn = sqlite3.connect(str(resolved_db))
    conn.row_factory = sqlite3.Row
    try:
        hyp = conn.execute(
            "SELECT * FROM hypotheses WHERE id = ?", (hypothesis_id,)
        ).fetchone()
        if hyp is None:
            raise HypothesisNotFound(hypothesis_id)

        supporting = conn.execute(
            "SELECT id, content, domain_tags, source_trust "
            "FROM memories WHERE supports_hypothesis = ? "
            "ORDER BY id",
            (hypothesis_id,),
        ).fetchall()
        challenging = conn.execute(
            "SELECT id, content, domain_tags, source_trust "
            "FROM memories WHERE challenges_hypothesis = ? "
            "ORDER BY id",
            (hypothesis_id,),
        ).fetchall()

        decisions = _safe_fetch(
            conn,
            "SELECT decision, final_score, score_breakdown, merged_with, "
            "reasoning, timestamp FROM hypothesis_decisions "
            "WHERE hypothesis_id = ? ORDER BY timestamp DESC",
            (hypothesis_id,),
        )
        evidence_requests = _safe_fetch(
            conn,
            "SELECT id, request_text, priority, status, created_at "
            "FROM evidence_requests WHERE hypothesis_id = ? "
            "ORDER BY created_at DESC",
            (hypothesis_id,),
        )
        confidence_history = _safe_fetch(
            conn,
            "SELECT confidence, source, reason, timestamp "
            "FROM confidence_history WHERE hypothesis_id = ? "
            "ORDER BY timestamp DESC LIMIT ?",
            (hypothesis_id, _MAX_CONFIDENCE_HISTORY),
        )
    finally:
        conn.close()

    return _render_markdown(
        hyp=hyp,
        supporting=supporting,
        challenging=challenging,
        decisions=decisions,
        evidence_requests=evidence_requests,
        confidence_history=confidence_history,
        generated_at=ts,
    )


def write_hypothesis_mirror(
    hypothesis_id: str,
    *,
    db_path: Path | str | None = None,
    wiki_path: Path | str | None = None,
    dry_run: bool = False,
    now: datetime | None = None,
) -> tuple[Path, str]:
    """Render + persist a single hypothesis mirror. Returns (path, content)."""
    content = render_hypothesis(hypothesis_id, db_path=db_path, now=now)
    target = hypothesis_page_path(hypothesis_id, wiki_path=wiki_path)
    if not dry_run:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    return target, content


def write_all_hypothesis_mirrors(
    *,
    db_path: Path | str | None = None,
    wiki_path: Path | str | None = None,
    dry_run: bool = False,
    now: datetime | None = None,
    include_terminal: bool = False,
) -> dict:
    """Regenerate every hypothesis mirror.

    - ``include_terminal=False`` (default) skips rejected/merged/archived
      hypotheses so the mirror tree doesn't blow up. They remain in the
      database and are still reachable from ``index.md``.
    - Stale mirrors for hypotheses that no longer exist in the database
      are **removed** to keep the tree in sync.
    - Returns a summary dict: ``{written, skipped_terminal, removed_stale,
      total}``.
    """
    resolved_db = Path(db_path) if db_path else _DEFAULT_DB_PATH
    resolved_wiki = Path(wiki_path) if wiki_path else _DEFAULT_WIKI_PATH
    hyp_dir = resolved_wiki / "hypotheses"

    conn = sqlite3.connect(str(resolved_db))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT id, status FROM hypotheses ORDER BY id"
        ).fetchall()
    finally:
        conn.close()

    live_ids: set[str] = set()
    written = 0
    skipped_terminal = 0
    for row in rows:
        hyp_id = row["id"]
        status = row["status"] or ""
        if not include_terminal and status in HYPOTHESIS_TERMINAL_STATUSES:
            skipped_terminal += 1
            continue
        live_ids.add(hyp_id)
        write_hypothesis_mirror(
            hyp_id,
            db_path=resolved_db,
            wiki_path=resolved_wiki,
            dry_run=dry_run,
            now=now,
        )
        written += 1

    # Prune mirror files whose hypothesis no longer meets the inclusion
    # criteria (either deleted from DB, or newly terminal).
    removed_stale = 0
    if hyp_dir.exists():
        expected = {
            hypothesis_page_path(h, wiki_path=resolved_wiki).name
            for h in live_ids
        }
        for page in hyp_dir.glob("*.md"):
            if page.name in expected:
                continue
            if not dry_run:
                try:
                    page.unlink()
                except OSError as exc:
                    logger.warning(
                        "[wiki_mirror] failed to prune stale %s: %s",
                        page, exc,
                    )
                    continue
            removed_stale += 1

    return {
        "written": written,
        "skipped_terminal": skipped_terminal,
        "removed_stale": removed_stale,
        "total": len(rows),
    }


# ────────────────────────────────────────────────────────────────────
# Internals
# ────────────────────────────────────────────────────────────────────

def _safe_fetch(
    conn: sqlite3.Connection, sql: str, params: tuple
) -> list[sqlite3.Row]:
    """Fetch rows, returning [] for missing tables rather than raising."""
    try:
        return list(conn.execute(sql, params))
    except sqlite3.OperationalError as exc:
        logger.debug("[wiki_mirror] optional query skipped: %s", exc)
        return []


def _render_markdown(
    *,
    hyp: sqlite3.Row,
    supporting: list[sqlite3.Row],
    challenging: list[sqlite3.Row],
    decisions: list[sqlite3.Row],
    evidence_requests: list[sqlite3.Row],
    confidence_history: list[sqlite3.Row],
    generated_at: str,
) -> str:
    hyp_id = hyp["id"]
    title = hyp["title"] or "(untitled)"
    status = hyp["status"] or "unknown"
    origin = _col(hyp, "origin") or "unknown"
    parent_id = _col(hyp, "parent_id")
    root_id = _col(hyp, "root_id")
    merged_into = _col(hyp, "merged_into")
    created_at = _col(hyp, "created_at") or hyp["date"] or ""
    updated_at = _col(hyp, "updated_at") or ""
    confidence = _col(hyp, "confidence")
    confidence_source = _col(hyp, "confidence_source") or ""
    description = (hyp["description"] or "").strip()
    evidence = (hyp["evidence"] or "").strip()

    parts: list[str] = []
    parts.append(f"# `hyp:{hyp_id}` — {title}")
    parts.append("")
    parts.append(
        "_Machine-generated mirror. Do not hand-edit — see "
        "[../AGENTS.md](../AGENTS.md) §3.3._"
    )
    parts.append("")
    parts.append(f"generated_at: {generated_at}")
    parts.append("")

    # Frontmatter-style metadata table.
    parts.append("## Status")
    parts.append("")
    parts.append("| field | value |")
    parts.append("|---|---|")
    parts.append(f"| status | `{status}` |")
    parts.append(f"| origin | `{origin}` |")
    if confidence is not None:
        parts.append(
            f"| confidence | {confidence:.3f}"
            + (f" (source: `{confidence_source}`)" if confidence_source else "")
            + " |"
        )
    if parent_id:
        parts.append(f"| parent | {_hyp_link(parent_id)} |")
    if root_id and root_id != hyp_id:
        parts.append(f"| root | {_hyp_link(root_id)} |")
    if merged_into:
        parts.append(f"| merged_into | {_hyp_link(merged_into)} |")
    if created_at:
        parts.append(f"| created_at | {created_at} |")
    if updated_at:
        parts.append(f"| updated_at | {updated_at} |")
    parts.append("")

    # Confidence components (JSON in the DB).
    components_raw = _col(hyp, "confidence_components")
    components = _parse_json(components_raw)
    if isinstance(components, dict) and components:
        parts.append("### Confidence components")
        parts.append("")
        for key in sorted(components):
            parts.append(f"- `{key}`: {components[key]}")
        parts.append("")

    # Context.
    context_hypotheses = _parse_json(_col(hyp, "context_hypotheses"))
    context_domains = _parse_json(_col(hyp, "context_domains"))
    if (isinstance(context_hypotheses, list) and context_hypotheses) or (
        isinstance(context_domains, list) and context_domains
    ):
        parts.append("## Context")
        parts.append("")
        if isinstance(context_domains, list) and context_domains:
            links = ", ".join(
                f"[{d}](../domains/{d}.md)" for d in sorted(set(context_domains))
            )
            parts.append(f"- domains: {links}")
        if isinstance(context_hypotheses, list) and context_hypotheses:
            links = ", ".join(_hyp_link(h) for h in context_hypotheses)
            parts.append(f"- related hypotheses: {links}")
        parts.append("")

    # Description.
    if description:
        parts.append("## Description")
        parts.append("")
        parts.append(description)
        parts.append("")

    # Author-supplied evidence narrative (if any).
    if evidence:
        parts.append("## Evidence narrative")
        parts.append("")
        parsed = _parse_json(evidence)
        if isinstance(parsed, list) and all(isinstance(x, str) for x in parsed):
            for item in parsed:
                item = item.strip()
                if item:
                    parts.append(f"- {item}")
        else:
            parts.append(evidence)
        parts.append("")

    # Supporting / challenging memories.
    parts.append("## Supporting memories")
    parts.append("")
    if not supporting:
        parts.append("_None recorded._")
    else:
        for row in supporting:
            parts.append(_format_memory_row(row))
    parts.append("")

    parts.append("## Challenging memories")
    parts.append("")
    if not challenging:
        parts.append("_None recorded._")
    else:
        for row in challenging:
            parts.append(_format_memory_row(row))
    parts.append("")

    # Open evidence requests.
    open_requests = [
        r for r in evidence_requests if (r["status"] or "").lower() == "pending"
    ]
    if open_requests:
        parts.append("## Open evidence requests")
        parts.append("")
        for row in open_requests:
            ident = row["id"]
            text = (row["request_text"] or "").strip().replace("\n", " ")
            priority = row["priority"] or "medium"
            created = row["created_at"] or ""
            parts.append(
                f"- `evr:{ident}` [{priority}] {text}"
                + (f"  _({created})_" if created else "")
            )
        parts.append("")

    # Council decisions — most recent first, last 10.
    if decisions:
        parts.append("## Council decisions")
        parts.append("")
        for row in decisions[:10]:
            ts = row["timestamp"] or "?"
            decision = row["decision"] or "?"
            score = row["final_score"]
            score_str = f" (score {score:.3f})" if score is not None else ""
            merged_with = row["merged_with"]
            tail = (
                f" merged_with={_hyp_link(merged_with)}" if merged_with else ""
            )
            reasoning = (row["reasoning"] or "").strip().replace("\n", " ")
            parts.append(f"- **{ts}** — `{decision}`{score_str}{tail}")
            if reasoning:
                parts.append(f"    - _{reasoning}_")
        parts.append("")

    # Confidence history.
    if confidence_history:
        parts.append("## Confidence history")
        parts.append("")
        parts.append("| timestamp | confidence | source | reason |")
        parts.append("|---|---|---|---|")
        for row in confidence_history:
            ts = row["timestamp"] or ""
            conf = row["confidence"]
            src = row["source"] or ""
            reason = (row["reason"] or "").replace("|", "\\|").replace("\n", " ")
            conf_str = f"{conf:.3f}" if conf is not None else ""
            parts.append(f"| {ts} | {conf_str} | {src} | {reason} |")
        parts.append("")

    # Trailer so consumers can detect the generator.
    parts.append("---")
    parts.append("")
    parts.append("_Regenerate via `manatuabon.wiki.hypothesis_mirror`._")

    # Normalize trailing whitespace and ensure single trailing newline.
    body = "\n".join(parts).rstrip() + "\n"
    return body


def _format_memory_row(row: sqlite3.Row) -> str:
    mem_id = row["id"]
    content = (row["content"] or "").strip().replace("\n", " ")
    if len(content) > 240:
        content = content[:237] + "..."
    trust = _col(row, "source_trust")
    trust_str = f" _(trust {trust:.2f})_" if isinstance(trust, (int, float)) else ""
    domain_tags = _parse_json(_col(row, "domain_tags"))
    tag_str = ""
    if isinstance(domain_tags, list) and domain_tags:
        tag_str = " tags=" + ",".join(f"`{t}`" for t in domain_tags)
    return f"- `mem:{mem_id}`{trust_str}{tag_str} — {content}"


def _col(row: sqlite3.Row, name: str):
    """Safely access a column that may or may not exist."""
    try:
        return row[name]
    except (IndexError, KeyError):
        return None


def _hyp_link(value: str) -> str:
    """Render a hypothesis reference.

    When ``value`` is a well-formed id we produce ``[`hyp:<id>`](<id>.md)``.
    Otherwise we emit plain quoted text, since forging a ``hyp:`` canonical
    ref would make the lint worker flag it as a broken link.
    """
    if not value:
        return ""
    value = str(value).strip()
    if _VALID_HYP_ID.match(value):
        return f"[`hyp:{value}`]({value}.md)"
    return f"`{value}`"


def _parse_json(raw):
    if not raw:
        return None
    if not isinstance(raw, str):
        return raw
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None


if __name__ == "__main__":  # pragma: no cover — manual entry point
    logging.basicConfig(level=logging.INFO)
    summary = write_all_hypothesis_mirrors()
    print(json.dumps(summary, indent=2))

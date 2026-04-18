"""Deterministic regenerator for ``wiki/index.md``.

The index is a human-readable catalog of everything the wiki projects
from the database plus everything that exists on disk under ``wiki/``.
See wiki/AGENTS.md §3.4.

No LLM is involved. The output is a function of:
  - the ``hypotheses`` table (status, title)
  - the ``memories`` table (aggregate counts by ``domain_tags``)
  - the set of files already present in ``wiki/domains/`` and
    ``wiki/entities/``

Running this generator is idempotent: the same DB + filesystem state
produces the same ``index.md`` byte-for-byte (modulo the generated-at
timestamp, which is isolated on one line so diffs stay tiny).
"""

from __future__ import annotations

import json
import sqlite3
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from manatuabon import PROJECT_ROOT
from manatuabon.schema_constants import (
    HYPOTHESIS_TERMINAL_STATUSES,
    HYP_ACCEPTED,
    HYP_ACTIVE,
    HYP_HELD,
    HYP_PROPOSED,
)

_DEFAULT_DB_PATH = PROJECT_ROOT / "manatuabon.db"
_DEFAULT_WIKI_PATH = PROJECT_ROOT / "wiki"

# Render order for hypothesis sections. Terminal statuses are collapsed
# into a single "Terminal" group at the bottom so the index stays short.
_HYP_ORDER = (HYP_ACTIVE, HYP_PROPOSED, HYP_ACCEPTED, HYP_HELD)


def _parse_domain_tags(raw: str | None) -> list[str]:
    """Parse a memories.domain_tags value into a list of tag strings.

    Accepts JSON arrays or comma-separated strings; returns [] on any
    parse failure. Mirrors how memory importers store the field.
    """
    if not raw:
        return []
    raw = raw.strip()
    if raw.startswith("["):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return []
        return [str(x).strip() for x in parsed if str(x).strip()]
    return [part.strip() for part in raw.split(",") if part.strip()]


def _collect_hypotheses(conn: sqlite3.Connection) -> dict[str, list[sqlite3.Row]]:
    """Group hypotheses by status for the index table."""
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT id, title, status FROM hypotheses ORDER BY id"
    ).fetchall()
    grouped: dict[str, list[sqlite3.Row]] = {}
    for row in rows:
        grouped.setdefault(row["status"] or "unknown", []).append(row)
    return grouped


def _collect_domain_counts(conn: sqlite3.Connection) -> Counter[str]:
    """Count memories per domain tag (one memory may contribute to many)."""
    counts: Counter[str] = Counter()
    for (raw,) in conn.execute("SELECT domain_tags FROM memories"):
        for tag in _parse_domain_tags(raw):
            counts[tag] += 1
    return counts


def _scan_pages(wiki_path: Path, subdir: str) -> list[Path]:
    """Return markdown files under ``wiki_path / subdir`` sorted by name."""
    root = wiki_path / subdir
    if not root.exists():
        return []
    return sorted(p for p in root.rglob("*.md") if p.is_file())


def _render_hypothesis_table(grouped: dict[str, list[sqlite3.Row]]) -> list[str]:
    lines: list[str] = []
    # Known non-terminal statuses, in render order.
    for status in _HYP_ORDER:
        rows = grouped.get(status, [])
        if not rows:
            continue
        lines.append(f"### {status} ({len(rows)})")
        lines.append("")
        for row in rows:
            title = (row["title"] or "").strip() or "(untitled)"
            lines.append(f"- `hyp:{row['id']}` — {title}")
        lines.append("")

    # Everything else: terminal, unknown, governance edge cases.
    other = sorted(
        k for k in grouped
        if k not in _HYP_ORDER
    )
    for status in other:
        rows = grouped[status]
        marker = " (terminal)" if status in HYPOTHESIS_TERMINAL_STATUSES else ""
        lines.append(f"### {status}{marker} ({len(rows)})")
        lines.append("")
        for row in rows:
            title = (row["title"] or "").strip() or "(untitled)"
            lines.append(f"- `hyp:{row['id']}` — {title}")
        lines.append("")
    return lines


def _render_domain_pages(
    wiki_path: Path, counts: Counter[str]
) -> list[str]:
    pages = _scan_pages(wiki_path, "domains")
    if not pages and not counts:
        return ["_No domain pages or domain-tagged memories yet._", ""]

    seen_slugs = {p.stem for p in pages}
    all_domains = sorted(set(counts) | seen_slugs)

    lines = ["| Domain | Page | Memories |", "|---|---|---|"]
    for domain in all_domains:
        page = wiki_path / "domains" / f"{domain}.md"
        page_cell = (
            f"[domains/{domain}.md](domains/{domain}.md)"
            if page.exists()
            else "_(missing)_"
        )
        lines.append(f"| {domain} | {page_cell} | {counts.get(domain, 0)} |")
    lines.append("")
    return lines


def _render_entity_pages(wiki_path: Path) -> list[str]:
    pages = _scan_pages(wiki_path, "entities")
    if not pages:
        return ["_No entity pages yet._", ""]
    lines: list[str] = []
    current_type: str | None = None
    for page in pages:
        rel = page.relative_to(wiki_path)
        # Expected layout: entities/<type>/<slug>.md
        parts = rel.parts
        entity_type = parts[1] if len(parts) >= 3 else "_misc_"
        if entity_type != current_type:
            lines.append(f"### {entity_type}")
            lines.append("")
            current_type = entity_type
        slug = page.stem
        rel_posix = rel.as_posix()
        lines.append(f"- `entity:{entity_type}/{slug}` — [{rel_posix}]({rel_posix})")
    lines.append("")
    return lines


def render_index(
    *,
    db_path: Path | str | None = None,
    wiki_path: Path | str | None = None,
    now: datetime | None = None,
) -> str:
    """Render the full ``index.md`` as a single string.

    Pure function of DB state + wiki tree; safe to call in tests.
    """
    db = Path(db_path) if db_path else _DEFAULT_DB_PATH
    wiki = Path(wiki_path) if wiki_path else _DEFAULT_WIKI_PATH
    stamp = (now or datetime.now(timezone.utc)).isoformat(timespec="seconds")

    out: list[str] = [
        "# Manatuabon Wiki Index",
        "",
        "_Deterministically regenerated. Never hand-edit — see "
        "[AGENTS.md](AGENTS.md) §3.4._",
        "",
        f"generated_at: {stamp}",
        "",
    ]

    if db.exists():
        conn = sqlite3.connect(str(db))
        try:
            grouped = _collect_hypotheses(conn)
            counts = _collect_domain_counts(conn)
        finally:
            conn.close()
    else:
        grouped, counts = {}, Counter()
        out.extend([
            f"_Database not found at `{db}` — DB-sourced sections omitted._",
            "",
        ])

    out.append("## Hypotheses")
    out.append("")
    if grouped:
        out.extend(_render_hypothesis_table(grouped))
    else:
        out.extend(["_No hypotheses registered yet._", ""])

    out.append("## Domains")
    out.append("")
    out.extend(_render_domain_pages(wiki, counts))

    out.append("## Entities")
    out.append("")
    out.extend(_render_entity_pages(wiki))

    return "\n".join(out).rstrip() + "\n"


def write_index(
    *,
    db_path: Path | str | None = None,
    wiki_path: Path | str | None = None,
    dry_run: bool = False,
    now: datetime | None = None,
) -> tuple[Path, str]:
    """Render and persist ``wiki/index.md``.

    Returns ``(target_path, content)``. When ``dry_run=True`` the file
    is not written.
    """
    wiki = Path(wiki_path) if wiki_path else _DEFAULT_WIKI_PATH
    target = wiki / "index.md"
    content = render_index(db_path=db_path, wiki_path=wiki, now=now)
    if not dry_run:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    return target, content


if __name__ == "__main__":  # pragma: no cover — manual entry point
    import logging

    logging.basicConfig(level=logging.INFO)
    path, _ = write_index()
    print(f"wrote {path}")

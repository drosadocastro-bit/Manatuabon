"""Append-only writer for ``wiki/log.md``.

The log is the observatory's human-readable timeline, greppable by a
consistent header prefix (see wiki/AGENTS.md §3.4)::

    ## [YYYY-MM-DD] <kind> | <title>

Any worker can call :func:`log_event` to append one entry. The writer
is intentionally tiny and deterministic — no templating engine, no
LLM, no DB access.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from manatuabon import PROJECT_ROOT

# Set of event kinds called out in wiki/AGENTS.md §3.4.
ALLOWED_KINDS: frozenset[str] = frozenset({
    "ingest",
    "lint",
    "synthesis",
    "hypothesis_update",
    "council_decision",
    "evidence_request",
})

# Environment override for the default log path. Tests use this to
# redirect writes into a tmp directory without touching call sites.
_ENV_LOG_PATH = "MANATUABON_WIKI_LOG_PATH"


def _resolve_default_log_path() -> Path:
    override = os.environ.get(_ENV_LOG_PATH)
    if override:
        return Path(override)
    return PROJECT_ROOT / "wiki" / "log.md"

_LOG_HEADER = (
    "# Manatuabon Wiki Log\n\n"
    "Append-only timeline of observatory events. Never hand-edit.\n"
    "See [AGENTS.md](AGENTS.md) §3.4.\n\n"
)


def log_event(
    kind: str,
    title: str,
    *,
    refs: Iterable[str] | None = None,
    detail: str | None = None,
    log_path: Path | str | None = None,
    when: datetime | None = None,
) -> Path:
    """Append a single entry to ``wiki/log.md``.

    Parameters
    ----------
    kind
        One of :data:`ALLOWED_KINDS`.
    title
        One-line human-readable title. Newlines are stripped.
    refs
        Optional iterable of canonical IDs (``mem:123``, ``hyp:foo``,
        ``evr:7``). Rendered as a bullet line under the entry.
    detail
        Optional short prose (one paragraph). Newlines collapsed.
    log_path
        Override target file. Defaults to ``<repo>/wiki/log.md``.
    when
        Override event timestamp (UTC). Defaults to ``datetime.now(UTC)``.

    Returns
    -------
    Path
        The file that was written to.

    Raises
    ------
    ValueError
        If ``kind`` is not in :data:`ALLOWED_KINDS`.
    """
    if kind not in ALLOWED_KINDS:
        raise ValueError(
            f"log_event: unknown kind {kind!r}; "
            f"allowed: {sorted(ALLOWED_KINDS)}"
        )

    target = Path(log_path) if log_path else _resolve_default_log_path()
    target.parent.mkdir(parents=True, exist_ok=True)

    stamp = (when or datetime.now(timezone.utc)).strftime("%Y-%m-%d")
    clean_title = " ".join(title.strip().splitlines())[:200]

    lines = [f"## [{stamp}] {kind} | {clean_title}", ""]
    if detail:
        clean_detail = " ".join(detail.strip().splitlines())
        lines.extend([clean_detail, ""])
    if refs:
        ref_list = [r for r in refs if r]
        if ref_list:
            lines.append("- refs: " + ", ".join(ref_list))
            lines.append("")

    entry = "\n".join(lines) + "\n"

    if not target.exists() or target.stat().st_size == 0:
        target.write_text(_LOG_HEADER + entry, encoding="utf-8")
    else:
        with target.open("a", encoding="utf-8") as fh:
            fh.write(entry)
    return target

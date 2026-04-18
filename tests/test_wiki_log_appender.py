"""Tests for manatuabon.wiki.log_appender."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from manatuabon.wiki.log_appender import ALLOWED_KINDS, log_event


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_first_call_creates_header_and_entry(tmp_path: Path) -> None:
    log = tmp_path / "log.md"
    when = datetime(2026, 4, 17, 12, 0, tzinfo=timezone.utc)
    log_event(
        "ingest",
        "MAST bundle 42 persisted",
        refs=["mem:100", "hyp:sgra_007"],
        detail="21 memories added, 2 hypotheses updated.",
        log_path=log,
        when=when,
    )
    content = _read(log)
    assert content.startswith("# Manatuabon Wiki Log")
    assert "## [2026-04-17] ingest | MAST bundle 42 persisted" in content
    assert "21 memories added, 2 hypotheses updated." in content
    assert "- refs: mem:100, hyp:sgra_007" in content


def test_subsequent_calls_append_without_rewriting_header(tmp_path: Path) -> None:
    log = tmp_path / "log.md"
    when1 = datetime(2026, 4, 17, 8, 0, tzinfo=timezone.utc)
    when2 = datetime(2026, 4, 17, 9, 0, tzinfo=timezone.utc)
    log_event("ingest", "first", log_path=log, when=when1)
    log_event("lint", "second", log_path=log, when=when2)

    content = _read(log)
    # Header present exactly once.
    assert content.count("# Manatuabon Wiki Log") == 1
    # Both entries present, in order.
    idx1 = content.index("## [2026-04-17] ingest | first")
    idx2 = content.index("## [2026-04-17] lint | second")
    assert idx1 < idx2


def test_rejects_unknown_kind(tmp_path: Path) -> None:
    log = tmp_path / "log.md"
    with pytest.raises(ValueError):
        log_event("not_a_kind", "nope", log_path=log)
    assert not log.exists()


def test_allowed_kinds_exposed_as_frozenset() -> None:
    assert isinstance(ALLOWED_KINDS, frozenset)
    assert {"ingest", "lint", "council_decision"}.issubset(ALLOWED_KINDS)


def test_title_newlines_collapsed(tmp_path: Path) -> None:
    log = tmp_path / "log.md"
    log_event(
        "ingest",
        "line one\nline two",
        log_path=log,
        when=datetime(2026, 4, 17, tzinfo=timezone.utc),
    )
    content = _read(log)
    assert "## [2026-04-17] ingest | line one line two" in content


def test_empty_refs_list_does_not_render_line(tmp_path: Path) -> None:
    log = tmp_path / "log.md"
    log_event(
        "lint",
        "quiet sweep",
        refs=[],
        log_path=log,
        when=datetime(2026, 4, 17, tzinfo=timezone.utc),
    )
    assert "- refs:" not in _read(log)

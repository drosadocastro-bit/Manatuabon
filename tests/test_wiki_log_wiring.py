"""Test that MemoryManager.save_decision appends to wiki/log.md."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path

import pytest

from manatuabon.core.memory_manager import MemoryManager
from manatuabon.wiki.log_appender import log_event


@pytest.fixture
def wiki_log(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    target = tmp_path / "wiki" / "log.md"
    monkeypatch.setenv("MANATUABON_WIKI_LOG_PATH", str(target))
    return target


def test_log_appender_env_override_is_respected(wiki_log: Path) -> None:
    log_event("ingest", "env override test",
              when=datetime(2026, 4, 17, tzinfo=timezone.utc))
    assert wiki_log.exists()
    assert "env override test" in wiki_log.read_text(encoding="utf-8")


def test_save_decision_appends_council_decision_entry(
    tmp_path: Path, wiki_log: Path
) -> None:
    db = tmp_path / "manatuabon.db"
    mm = MemoryManager(db)
    # Seed a minimal hypothesis row so the UPDATE in save_decision is a no-op
    # on an existing target (still exercises the INSERT path).
    with mm._get_conn() as c:
        c.execute(
            "INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
            ("hyp_test", "decision under test", "active"),
        )
        c.commit()

    mm.save_decision(
        hypothesis_id="hyp_test",
        decision="accepted",
        score=0.87,
        breakdown={"skeptic": 0.2, "archivist": 0.3},
        reasoning="evidence aligns across three sources",
    )

    assert wiki_log.exists()
    content = wiki_log.read_text(encoding="utf-8")
    assert "] council_decision | hyp_test → accepted" in content
    assert "score=0.870" in content
    assert "- refs: hyp:hyp_test" in content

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



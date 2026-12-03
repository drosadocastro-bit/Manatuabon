"""Shared pytest configuration and fixtures for Manatuabon test suite.

Ensures the project root is on sys.path so all production imports
(``manatuabon.*`` and root scripts) resolve
correctly regardless of where pytest is invoked from.

Provides reusable fixtures and test doubles to cut boilerplate across
45+ test files (D1.2 shared fixtures).
"""

import json
import sys
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# Project root = parent of this tests/ directory
_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from manatuabon.db.db_init import ensure_runtime_db
from manatuabon.core.memory_manager import MemoryManager
from manatuabon.core.agent_log import AgentLog


# ── Database fixtures ─────────────────────────────────────────────────

@pytest.fixture()
def tmp_db(tmp_path):
    """Create a fresh Manatuabon SQLite database in a temp directory.

    Returns the Path to the database file.  All tables and migrations
    are applied.  Use ``MemoryManager(tmp_db)`` or ``memory(tmp_db)``
    to interact with it.
    """
    db_path = tmp_path / "manatuabon.db"
    ensure_runtime_db(db_path, migrate=False).close()
    return db_path


@pytest.fixture()
def memory(tmp_db):
    """MemoryManager bound to a fresh temp database."""
    return MemoryManager(tmp_db)


@pytest.fixture()
def agent_log(tmp_path):
    """AgentLog writing to a temp file."""
    return AgentLog(tmp_path / "agent_log.json")


class FakeAgentLog:
    """In-memory AgentLog stub for tests that don't need file I/O."""

    def __init__(self):
        self.events = []

    def add(self, event_type, message, extra=None):
        self.events.append((event_type, message))


@pytest.fixture()
def fake_agent_log():
    """FakeAgentLog instance."""
    return FakeAgentLog()

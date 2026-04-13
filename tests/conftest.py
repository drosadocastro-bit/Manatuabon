"""Shared pytest configuration and fixtures for Manatuabon test suite.

Ensures the project root is on sys.path so all production imports
(both ``manatuabon.*`` and backward-compatible root wrappers) resolve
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

from db_init import ensure_runtime_db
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


# ── Nemotron stubs ────────────────────────────────────────────────────

class GuardNemotron:
    """Nemotron stub that fails if called — for structured-ingest tests."""

    def chat_json(self, *args, **kwargs):
        raise AssertionError("structured ingest should not call Nemotron")

    def chat(self, *args, **kwargs):
        raise AssertionError("structured ingest should not call Nemotron")


@pytest.fixture()
def guard_nemotron():
    """Nemotron stub that asserts if called (structured ingest tests)."""
    return GuardNemotron()


@pytest.fixture()
def mock_nemotron():
    """MagicMock NemotronClient with deterministic chat_json responses."""
    nemotron = MagicMock()
    nemotron.chat_json = MagicMock(return_value={
        "summary": "Test observation summary",
        "entities": ["Sgr A*"],
        "topics": ["galactic center"],
        "anomalies": [],
        "significance": 0.5,
        "supports_hypothesis": None,
        "challenges_hypothesis": None,
        "new_hypothesis": None,
    })
    nemotron.chat = MagicMock(return_value="Analysis complete.")
    return nemotron


# ── Council test doubles ──────────────────────────────────────────────

class FakeMemory:
    """In-memory MemoryManager stub for council pipeline tests.

    Superset of methods used across 7 council/governance test files.
    Tracks calls for assertion without touching SQLite.
    """

    def __init__(self, *, material_evidence=None):
        self.reviews = []
        self.decisions = []
        self.added = []
        self.memories_by_id = {}
        self.synced_requests = []
        self.dismissed = []
        self.material_evidence = material_evidence or []
        # For graph/re-evaluation tests
        self.held_rows = []
        self.request_rows = []
        self.hypothesis_rows = {}

    def add_auto_hypothesis(self, hyp):
        self.added.append(hyp["id"])

    def save_review(self, hypothesis_id, agent_name, review):
        self.reviews.append((hypothesis_id, agent_name, review))

    def save_decision(self, hypothesis_id, decision, score, breakdown, reasoning, merged_with=None):
        self.decisions.append((hypothesis_id, decision, score, breakdown, reasoning, merged_with))

    def get_hypothesis_titles_and_bodies(self):
        return []

    def get_memories_by_ids(self, memory_ids):
        return [self.memories_by_id[mid] for mid in memory_ids if mid in self.memories_by_id]

    def sync_evidence_requests_for_hypothesis(self, hypothesis_id, requests, triggering_decision="held"):
        self.synced_requests.append((hypothesis_id, requests, triggering_decision))
        return [{"hypothesis_id": hypothesis_id, **req, "status": "pending"} for req in requests]

    def dismiss_pending_evidence_requests(self, hypothesis_id, reason=""):
        self.dismissed.append((hypothesis_id, reason))
        return 1

    def get_material_evidence_since(self, hypothesis_id, since_timestamp, limit=20):
        return list(self.material_evidence)[:limit]

    def get_all_decisions(self, status_filter=None):
        return list(self.held_rows)

    def get_evidence_requests(self, status="pending", hypothesis_id=None, limit=100):
        rows = list(self.request_rows)
        if hypothesis_id:
            rows = [r for r in rows if r["hypothesis_id"] == hypothesis_id]
        if status and status != "all":
            rows = [r for r in rows if r["status"] == status]
        return rows[:limit]

    def get_decision_for_hypothesis(self, hypothesis_id):
        for item in reversed(self.decisions):
            if item[0] == hypothesis_id:
                return {
                    "decision": item[1], "final_score": item[2],
                    "merged_with": item[5],
                    "timestamp": datetime.now().isoformat(),
                }
        for item in self.held_rows:
            if item["hypothesis_id"] == hypothesis_id:
                return {"decision": "held", "final_score": 0.4, "merged_with": None, "timestamp": item.get("timestamp")}
        return None

    def get_founding_hypotheses(self):
        return []


class FakeAgentLog:
    """In-memory AgentLog stub for tests that don't need file I/O."""

    def __init__(self):
        self.events = []

    def add(self, event_type, message, extra=None):
        self.events.append((event_type, message))


class StubAgent:
    """Council agent stub that returns a fixed payload."""

    def __init__(self, payload):
        self.payload = payload

    def review(self, *args, **kwargs):
        return dict(self.payload)


class RecordingReflectionAgent:
    """Reflection agent that records call count and returns deterministic output."""

    def __init__(self, *, evidence_requests=None, verdict="hold_for_evidence"):
        self.calls = 0
        self._evidence_requests = evidence_requests or []
        self._verdict = verdict

    def review(self, hyp, skeptic_review, archivist_review, judge_review, decision, final_score, breakdown):
        self.calls += 1
        return {
            "agent": "reflection",
            "verdict": self._verdict,
            "reasoning": "Reflection output for testing.",
            "objections": [],
            "score_contributions": {
                "readiness": round(final_score, 3),
                "evidence_support": round(breakdown.get("evidence_support", 0.5), 3),
                "testability": round(breakdown.get("testability", 0.5), 3),
            },
            "recommended_decision": decision,
            "rerun_worthy": decision == "needs_revision",
            "blockers": [],
            "concrete_revisions": [],
            "evidence_requests": list(self._evidence_requests),
        }


@pytest.fixture()
def fake_memory():
    """FakeMemory instance for council pipeline tests."""
    return FakeMemory()


@pytest.fixture()
def fake_agent_log():
    """FakeAgentLog instance."""
    return FakeAgentLog()

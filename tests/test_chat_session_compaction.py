"""Tests for chat session rollover and compact summaries.

The goal is to keep raw chat history for audit while bounding the active chat
window used by the bridge.
"""
from __future__ import annotations

import json

from manatuabon.core.memory_manager import MemoryManager


def test_add_chat_message_attaches_active_session(tmp_path):
    memory = MemoryManager(tmp_path / "chat.db")

    memory.add_chat_message("user", "What did we learn about Sgr A*?", {"ui": "journal"})

    history = memory.get_chat_history(limit=5)
    assert len(history) == 1
    assert history[0]["session_id"].startswith("chat-")
    assert history[0]["metadata"] == {"ui": "journal"}


def test_rollover_archives_raw_session_and_starts_new_active_session(tmp_path):
    memory = MemoryManager(tmp_path / "chat.db")
    for idx in range(5):
        memory.add_chat_message("user", f"question {idx}")
        memory.add_chat_message("assistant", f"answer {idx}")

    summary = memory.enforce_chat_rollover(max_active_messages=6, reason="stress_test")

    assert summary is not None
    assert summary["message_count"] == 10
    assert summary["status"] == "archived"
    assert summary["summary_type"] == "deterministic_compaction_v1"
    assert "question 0" in summary["summary"]
    assert "answer 4" in summary["summary"]
    assert summary["source_message_range"] == {"first_message_id": 1, "last_message_id": 10}
    assert isinstance(summary["key_topics"], list)
    assert summary["hypotheses_mentioned"] == []
    assert summary["experiments_mentioned"] == []
    assert summary["open_questions"] == []
    assert summary["decisions"] == []
    assert "non_evidence_continuity_only" in summary["warnings"]

    active = memory.get_active_chat_session()
    assert active["session_id"] != summary["session_id"]
    assert active["status"] == "active"
    assert memory.get_active_chat_message_count() == 0

    raw_history = memory.get_chat_history(limit=20, include_archived=True)
    assert len(raw_history) == 10


def test_rollover_does_nothing_below_limit(tmp_path):
    memory = MemoryManager(tmp_path / "chat.db")
    memory.add_chat_message("user", "short session")

    assert memory.enforce_chat_rollover(max_active_messages=10) is None
    assert memory.get_active_chat_message_count() == 1


def test_recent_chat_summaries_are_chronological_and_bounded(tmp_path):
    memory = MemoryManager(tmp_path / "chat.db")
    for session_idx in range(3):
        memory.add_chat_message("user", f"session {session_idx} first")
        memory.add_chat_message("assistant", f"session {session_idx} last")
        memory.enforce_chat_rollover(max_active_messages=1, reason="test")

    summaries = memory.get_recent_chat_summaries(limit=2)

    assert [item["message_count"] for item in summaries] == [2, 2]
    assert "session 1 first" in summaries[0]["summary"]
    assert "session 2 first" in summaries[1]["summary"]
    assert all(item["summary_type"] == "deterministic_compaction_v1" for item in summaries)


def test_summary_extracts_structured_handles_without_inventing_evidence(tmp_path):
    memory = MemoryManager(tmp_path / "chat.db")
    memory.add_chat_message("user", "Let us revisit hypothesis H17 and memory #42 for CMB calibration.")
    memory.add_chat_message("assistant", "Decision: keep H17 held until DESI comparison. Open question: compare BAO residuals.")
    memory.add_chat_message("user", "Experiment idea: run stress test with Gaia bundle.")

    summary = memory.enforce_chat_rollover(max_active_messages=1, reason="test")

    assert summary["hypotheses_mentioned"] == ["H17"]
    assert summary["experiments_mentioned"] == ["run stress test with Gaia bundle"]
    assert summary["open_questions"] == ["compare BAO residuals"]
    assert summary["decisions"] == ["keep H17 held until DESI comparison"]
    assert summary["key_topics"]
    assert summary["source_message_range"]["first_message_id"] == 1
    assert summary["source_message_range"]["last_message_id"] == 3
    assert "not_scientific_evidence" in summary["warnings"]


def test_build_dialogue_query_uses_summaries_before_recent_messages():
    from manatuabon.bridge.manatuabon_bridge import build_dialogue_query

    query = build_dialogue_query(
        "current question",
        messages=[{"role": "user", "content": "recent note"}],
        summaries=[{
            "summary_type": "deterministic_compaction_v1",
            "summary": "Archived session: calibration decision",
            "message_count": 12,
            "source_message_range": {"first_message_id": 10, "last_message_id": 21},
            "warnings": ["non_evidence_continuity_only"],
        }],
    )

    assert "Layer 1 - Current user query" in query
    assert "Layer 2 - Recent active-session chat" in query
    assert "Layer 3 - Archived chat summaries" in query
    assert "continuity only; not evidence" in query
    assert "calibration decision" in query
    assert "messages 10-21" in query
    assert "current question" in query


def test_chat_session_tables_are_present(tmp_path):
    memory = MemoryManager(tmp_path / "chat.db")
    with memory._get_conn() as conn:
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        columns = {
            row["name"]
            for row in conn.execute("PRAGMA table_info(chat_history)").fetchall()
        }

    assert "chat_sessions" in tables
    assert "chat_session_summaries" in tables
    assert "session_id" in columns

"""Tests for WikiSynthesisWorker.

The LLM client is replaced with a FakeLLM that returns canned responses,
so these tests are fully offline and deterministic.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from manatuabon.workers.wiki_synthesis_worker import (
    WikiSynthesisWorker,
    _extract_json_object,
)


class FakeLLM:
    """Stand-in for NemotronClient. Returns a fixed string per call."""

    def __init__(self, response: str | Exception | None = ""):
        self.response = response
        self.calls: list[dict] = []
        self.model = "fake-test-model"

    def chat(self, *, system_prompt, user_prompt, temperature, max_tokens):
        self.calls.append({
            "system": system_prompt,
            "user": user_prompt,
            "temperature": temperature,
            "max_tokens": max_tokens,
        })
        if isinstance(self.response, Exception):
            raise self.response
        return self.response or ""


# ── fixtures ──────────────────────────────────────────────────────

@pytest.fixture
def env(tmp_path: Path, monkeypatch) -> dict:
    db = tmp_path / "db.sqlite"
    conn = sqlite3.connect(str(db))
    conn.executescript(
        """
        CREATE TABLE hypotheses (
            id TEXT PRIMARY KEY,
            title TEXT,
            description TEXT,
            evidence TEXT,
            status TEXT,
            tags TEXT,
            source TEXT,
            date TEXT,
            origin TEXT,
            parent_id TEXT,
            root_id TEXT,
            merged_into TEXT,
            created_at TEXT,
            updated_at TEXT,
            confidence REAL,
            confidence_components TEXT,
            confidence_source TEXT,
            context_hypotheses TEXT,
            context_domains TEXT
        );
        CREATE TABLE memories (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            content TEXT,
            concept_tags TEXT,
            significance INTEGER DEFAULT 1,
            supports_hypothesis TEXT,
            challenges_hypothesis TEXT,
            domain_tags TEXT,
            source_trust REAL DEFAULT 0.3
        );
        """
    )
    # sgra: 4 memories with domain_tags JSON array including "sgra"
    for i in range(1, 5):
        conn.execute(
            "INSERT INTO memories (timestamp, content, domain_tags, source_trust) "
            "VALUES (?,?,?,?)",
            (f"2026-04-0{i}T00:00:00+00:00",
             f"sgra memory {i}", json.dumps(["sgra"]), 0.8),
        )
    # pulsars: only 1 memory (below threshold)
    conn.execute(
        "INSERT INTO memories (timestamp, content, domain_tags, source_trust) "
        "VALUES (?,?,?,?)",
        ("2026-04-05", "pulsar memory", json.dumps(["pulsars"]), 0.8),
    )
    # one active hypothesis in sgra
    conn.execute(
        "INSERT INTO hypotheses (id, title, status, origin, context_domains, "
        "confidence, tags, updated_at) VALUES (?,?,?,?,?,?,?,?)",
        ("H-SGRA-1", "Sgr A* quiescence revisited", "active", "founding",
         json.dumps(["sgra"]), 0.5, json.dumps(["sgra"]),
         "2026-04-01T00:00:00+00:00"),
    )
    conn.commit()
    conn.close()

    wiki = tmp_path / "wiki"
    (wiki / "domains").mkdir(parents=True)
    # Pre-seed domain pages and backdate their mtime to 2026-01-01 so
    # the memories (2026-04-0X) are considered "new since last edit".
    for name in ("sgra.md", "pulsars.md", "gravitational_waves.md"):
        p = wiki / "domains" / name
        p.write_text(f"# {name}\n", encoding="utf-8")
    backdate = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
    for p in (wiki / "domains").glob("*.md"):
        os.utime(p, (backdate, backdate))

    monkeypatch.setenv("MANATUABON_WIKI_LOG_PATH", str(tmp_path / "log.md"))
    return {"db": db, "wiki": wiki}


# ── happy path ────────────────────────────────────────────────────

def test_writes_bundle_to_pending_when_llm_returns_valid(env):
    response = json.dumps({
        "operation": "append_section",
        "section_heading": "## Fresh synthesis",
        "new_content": "- `mem:1` shows activity; see `hyp:H-SGRA-1`.",
        "citations": [
            {"kind": "mem", "id": 1},
            {"kind": "hyp", "id": "H-SGRA-1"},
        ],
        "rationale": "Four new memories since last edit warrant a note.",
    })
    llm = FakeLLM(response=response)
    worker = WikiSynthesisWorker(
        db_path=env["db"], wiki_path=env["wiki"], llm_client=llm,
        min_new_memories=3,
    )
    summary = worker.run_once()
    assert summary["status"] == "proposed"
    assert summary["domain"] == "sgra"
    assert summary["operation"] == "append_section"
    assert summary["citations"] == 2
    pending = env["wiki"] / "proposals" / "pending"
    files = list(pending.glob("*.json"))
    assert len(files) == 1
    bundle = json.loads(files[0].read_text(encoding="utf-8"))
    # Worker forces deterministic fields:
    assert bundle["generator"] == "wiki_synthesis_worker"
    assert bundle["target_path"] == "domains/sgra.md"
    assert bundle["proposal_id"].startswith("prop_sgra_")


# ── candidate selection ──────────────────────────────────────────

def test_returns_idle_when_no_domain_has_enough_memories(env):
    llm = FakeLLM(response="should not be called")
    worker = WikiSynthesisWorker(
        db_path=env["db"], wiki_path=env["wiki"], llm_client=llm,
        min_new_memories=999,   # unreachable
    )
    summary = worker.run_once()
    assert summary["status"] == "idle"
    assert summary["reason"] == "no_eligible_domain"
    assert llm.calls == []


def test_selects_domain_with_most_new_memories(env):
    # Add lots of pulsars memories to swing the candidate.
    conn = sqlite3.connect(str(env["db"]))
    for i in range(10):
        conn.execute(
            "INSERT INTO memories (timestamp, content, domain_tags, source_trust) "
            "VALUES (?,?,?,?)",
            (f"2026-04-10T{i:02d}:00:00+00:00", f"extra pulsar {i}",
             json.dumps(["pulsars"]), 0.8),
        )
    conn.commit()
    conn.close()
    llm = FakeLLM(response="")   # empty → llm_empty status
    worker = WikiSynthesisWorker(
        db_path=env["db"], wiki_path=env["wiki"], llm_client=llm,
        min_new_memories=3,
    )
    summary = worker.run_once()
    assert summary["domain"] == "pulsars"


# ── LLM failure modes ────────────────────────────────────────────

def test_llm_exception_degrades_cleanly(env):
    llm = FakeLLM(response=RuntimeError("connection refused"))
    worker = WikiSynthesisWorker(
        db_path=env["db"], wiki_path=env["wiki"], llm_client=llm,
        min_new_memories=3,
    )
    summary = worker.run_once()
    assert summary["status"] == "llm_unreachable"
    assert "connection refused" in summary["reason"]
    pending = env["wiki"] / "proposals" / "pending"
    assert not pending.exists() or not list(pending.glob("*.json"))


def test_llm_empty_response_degrades_cleanly(env):
    worker = WikiSynthesisWorker(
        db_path=env["db"], wiki_path=env["wiki"],
        llm_client=FakeLLM(response="   "),
        min_new_memories=3,
    )
    summary = worker.run_once()
    assert summary["status"] == "llm_empty"


def test_unparseable_response_refused(env):
    worker = WikiSynthesisWorker(
        db_path=env["db"], wiki_path=env["wiki"],
        llm_client=FakeLLM(response="not json at all"),
        min_new_memories=3,
    )
    summary = worker.run_once()
    assert summary["status"] == "unparseable"


def test_response_with_fabricated_citation_refused(env):
    bad = json.dumps({
        "operation": "replace",
        "new_content": "body citing mem:1",
        "citations": [{"kind": "hyp", "id": "H-GHOST"}],
        "rationale": "synthesis",
    })
    worker = WikiSynthesisWorker(
        db_path=env["db"], wiki_path=env["wiki"],
        llm_client=FakeLLM(response=bad),
        min_new_memories=3,
    )
    summary = worker.run_once()
    assert summary["status"] == "rejected"
    assert "unresolved_citation_hyp" in summary["reason"]


def test_response_with_fabricated_content_ref_refused(env):
    bad = json.dumps({
        "operation": "replace",
        "new_content": "body cites mem:9999 which does not exist",
        "citations": [{"kind": "mem", "id": 1}],
        "rationale": "synthesis",
    })
    worker = WikiSynthesisWorker(
        db_path=env["db"], wiki_path=env["wiki"],
        llm_client=FakeLLM(response=bad),
        min_new_memories=3,
    )
    summary = worker.run_once()
    assert summary["status"] == "rejected"
    assert "unresolved_content_mem" in summary["reason"]


# ── dry_run ──────────────────────────────────────────────────────

def test_dry_run_does_not_write_bundle(env):
    response = json.dumps({
        "operation": "append_section",
        "section_heading": "## Fresh",
        "new_content": "`mem:1`",
        "citations": [{"kind": "mem", "id": 1}],
        "rationale": "synthesis",
    })
    worker = WikiSynthesisWorker(
        db_path=env["db"], wiki_path=env["wiki"],
        llm_client=FakeLLM(response=response),
        min_new_memories=3,
        dry_run=True,
    )
    summary = worker.run_once()
    assert summary["status"] == "proposed"
    pending = env["wiki"] / "proposals" / "pending"
    assert not pending.exists() or not list(pending.glob("*.json"))


# ── JSON extraction ──────────────────────────────────────────────

def test_extract_json_handles_markdown_fence():
    raw = 'Here is the proposal:\n```json\n{"a": 1, "b": [2, 3]}\n```\nEnjoy.'
    assert _extract_json_object(raw) == {"a": 1, "b": [2, 3]}


def test_extract_json_handles_surrounding_prose():
    raw = 'Sure. {"nested": {"x": "}"}, "done": true}  ← that\'s it'
    out = _extract_json_object(raw)
    assert out == {"nested": {"x": "}"}, "done": True}


def test_extract_json_returns_none_on_garbage():
    assert _extract_json_object("no json here") is None
    assert _extract_json_object("") is None
    assert _extract_json_object("{ unterminated") is None

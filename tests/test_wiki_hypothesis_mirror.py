"""Tests for the deterministic hypothesis-mirror generator."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from manatuabon.wiki.hypothesis_mirror import (
    HypothesisNotFound,
    hypothesis_page_path,
    render_hypothesis,
    write_all_hypothesis_mirrors,
    write_hypothesis_mirror,
)


def _init_db(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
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
            source_trust REAL DEFAULT 0.30
        );
        CREATE TABLE confidence_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            hypothesis_id TEXT NOT NULL,
            confidence REAL NOT NULL,
            source TEXT,
            reason TEXT,
            timestamp TEXT NOT NULL
        );
        CREATE TABLE hypothesis_decisions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            hypothesis_id TEXT NOT NULL,
            decision TEXT NOT NULL,
            final_score REAL,
            score_breakdown TEXT,
            merged_with TEXT,
            reasoning TEXT,
            timestamp TEXT NOT NULL
        );
        CREATE TABLE evidence_requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            hypothesis_id TEXT NOT NULL,
            request_text TEXT NOT NULL,
            priority TEXT NOT NULL DEFAULT 'medium',
            source_agent TEXT,
            source_context TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            triggering_decision TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            resolved_at TEXT,
            resolution_note TEXT,
            satisfied_by_memory_ids TEXT
        );
        """
    )
    return conn


def _seed(conn: sqlite3.Connection) -> None:
    conn.execute(
        "INSERT INTO hypotheses (id, title, description, status, origin, "
        "confidence, confidence_source, confidence_components, context_domains, "
        "context_hypotheses, created_at, updated_at) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "H-MIRROR-1",
            "Test mirror",
            "A hypothesis for mirror tests.",
            "active",
            "founding",
            0.42,
            "council",
            json.dumps({"prior": 0.3, "evidence": 0.12}),
            json.dumps(["sgra", "pulsars"]),
            json.dumps(["H-MIRROR-2"]),
            "2026-01-01T00:00:00+00:00",
            "2026-04-01T00:00:00+00:00",
        ),
    )
    # Supporting memory with JSON domain_tags.
    conn.execute(
        "INSERT INTO memories (timestamp, content, supports_hypothesis, "
        "domain_tags, source_trust) VALUES (?,?,?,?,?)",
        ("2026-02-01", "Supporting evidence content", "H-MIRROR-1",
         json.dumps(["sgra"]), 0.85),
    )
    # Challenging memory.
    conn.execute(
        "INSERT INTO memories (timestamp, content, challenges_hypothesis, "
        "source_trust) VALUES (?,?,?,?)",
        ("2026-02-10", "Counter-evidence content", "H-MIRROR-1", 0.50),
    )
    # Decision.
    conn.execute(
        "INSERT INTO hypothesis_decisions (hypothesis_id, decision, final_score, "
        "reasoning, timestamp) VALUES (?,?,?,?,?)",
        ("H-MIRROR-1", "accept", 0.71, "Solid prior support.",
         "2026-03-15T12:00:00+00:00"),
    )
    # Open + resolved evidence requests.
    conn.execute(
        "INSERT INTO evidence_requests (hypothesis_id, request_text, priority, "
        "status, created_at, updated_at) VALUES (?,?,?,?,?,?)",
        ("H-MIRROR-1", "Find Fermi-LAT coincidence", "high", "pending",
         "2026-03-01", "2026-03-01"),
    )
    conn.execute(
        "INSERT INTO evidence_requests (hypothesis_id, request_text, priority, "
        "status, created_at, updated_at) VALUES (?,?,?,?,?,?)",
        ("H-MIRROR-1", "Old closed request", "low", "resolved",
         "2026-02-01", "2026-02-05"),
    )
    # Confidence history.
    for ts, conf in [
        ("2026-03-15T12:00:00+00:00", 0.42),
        ("2026-02-15T12:00:00+00:00", 0.35),
    ]:
        conn.execute(
            "INSERT INTO confidence_history (hypothesis_id, confidence, source, "
            "reason, timestamp) VALUES (?,?,?,?,?)",
            ("H-MIRROR-1", conf, "council", "re-score", ts),
        )
    conn.commit()


# ─── tests ───────────────────────────────────────────────────────────

def test_render_includes_all_sections(tmp_path: Path) -> None:
    db = tmp_path / "db.sqlite"
    conn = _init_db(db)
    _seed(conn)
    conn.close()
    out = render_hypothesis("H-MIRROR-1", db_path=db)
    assert "# `hyp:H-MIRROR-1` — Test mirror" in out
    assert "| status | `active` |" in out
    assert "| confidence | 0.420 (source: `council`)" in out
    assert "### Confidence components" in out
    assert "- `prior`: 0.3" in out
    assert "[sgra](../domains/sgra.md)" in out
    assert "[`hyp:H-MIRROR-2`](H-MIRROR-2.md)" in out
    assert "## Supporting memories" in out
    assert "`mem:1`" in out and "Supporting evidence content" in out
    assert "## Challenging memories" in out
    assert "`mem:2`" in out and "Counter-evidence content" in out
    assert "## Open evidence requests" in out
    assert "`evr:1`" in out and "Fermi-LAT" in out
    assert "Old closed request" not in out   # resolved filtered out
    assert "## Council decisions" in out
    assert "`accept`" in out and "0.710" in out
    assert "## Confidence history" in out
    assert "0.420" in out and "0.350" in out


def test_render_missing_hypothesis_raises(tmp_path: Path) -> None:
    db = tmp_path / "db.sqlite"
    _init_db(db).close()
    with pytest.raises(HypothesisNotFound):
        render_hypothesis("does-not-exist", db_path=db)


def test_write_is_idempotent(tmp_path: Path) -> None:
    db = tmp_path / "db.sqlite"
    conn = _init_db(db)
    _seed(conn)
    conn.close()
    fixed_now = __import__("datetime").datetime(2026, 4, 17, 0, 0, 0,
                                                tzinfo=__import__("datetime").timezone.utc)
    wiki = tmp_path / "wiki"
    path, content1 = write_hypothesis_mirror(
        "H-MIRROR-1", db_path=db, wiki_path=wiki, now=fixed_now
    )
    content2 = path.read_text(encoding="utf-8")
    assert content1 == content2
    # Second call with the same fixed timestamp must produce byte-identical output.
    _, content3 = write_hypothesis_mirror(
        "H-MIRROR-1", db_path=db, wiki_path=wiki, now=fixed_now
    )
    assert content3 == content1


def test_write_dry_run_does_not_touch_disk(tmp_path: Path) -> None:
    db = tmp_path / "db.sqlite"
    conn = _init_db(db)
    _seed(conn)
    conn.close()
    wiki = tmp_path / "wiki"
    path, _ = write_hypothesis_mirror(
        "H-MIRROR-1", db_path=db, wiki_path=wiki, dry_run=True
    )
    assert not path.exists()


def test_page_path_sanitizes_unusual_ids(tmp_path: Path) -> None:
    wiki = tmp_path / "wiki"
    p = hypothesis_page_path("weird id/with spaces:and?chars", wiki_path=wiki)
    assert p.name.endswith(".md")
    # Only allowed chars in the stem.
    stem = p.stem
    assert all(c.isalnum() or c in "._-" for c in stem)


def test_write_all_prunes_stale_and_skips_terminal(tmp_path: Path) -> None:
    db = tmp_path / "db.sqlite"
    conn = _init_db(db)
    _seed(conn)
    # Add a terminal hypothesis — should be skipped by default.
    conn.execute(
        "INSERT INTO hypotheses (id, title, status, origin) VALUES (?,?,?,?)",
        ("H-DONE", "old rejected one", "rejected", "founding"),
    )
    # And a live one.
    conn.execute(
        "INSERT INTO hypotheses (id, title, status, origin) VALUES (?,?,?,?)",
        ("H-LIVE", "still open", "active", "founding"),
    )
    conn.commit()
    conn.close()

    wiki = tmp_path / "wiki"
    # Pre-seed a stale mirror that should get pruned.
    (wiki / "hypotheses").mkdir(parents=True)
    stale_file = wiki / "hypotheses" / "H-STALE.md"
    stale_file.write_text("old content", encoding="utf-8")

    summary = write_all_hypothesis_mirrors(db_path=db, wiki_path=wiki)
    assert summary["written"] == 2   # H-MIRROR-1 + H-LIVE
    assert summary["skipped_terminal"] == 1
    assert summary["removed_stale"] == 1
    assert summary["total"] == 3
    assert not stale_file.exists()
    assert (wiki / "hypotheses" / "H-MIRROR-1.md").exists()
    assert (wiki / "hypotheses" / "H-LIVE.md").exists()
    assert not (wiki / "hypotheses" / "H-DONE.md").exists()


def test_render_empty_sections_are_graceful(tmp_path: Path) -> None:
    db = tmp_path / "db.sqlite"
    conn = _init_db(db)
    conn.execute(
        "INSERT INTO hypotheses (id, title, status, origin) VALUES (?,?,?,?)",
        ("H-BARE", "Bare hypothesis", "proposed", "founding"),
    )
    conn.commit()
    conn.close()
    out = render_hypothesis("H-BARE", db_path=db)
    assert "## Supporting memories" in out
    assert "_None recorded._" in out
    assert "## Council decisions" not in out   # omitted when no rows
    assert "## Confidence history" not in out
    assert "## Open evidence requests" not in out


def test_merged_with_title_does_not_forge_hyp_ref(tmp_path: Path) -> None:
    """Legacy rows store titles in merged_with — must render as plain text,
    not a forged `hyp:` canonical ref that would fail lint."""
    db = tmp_path / "db.sqlite"
    conn = _init_db(db)
    conn.execute(
        "INSERT INTO hypotheses (id, title, status, origin) VALUES (?,?,?,?)",
        ("H-M1", "m1", "active", "founding"),
    )
    conn.execute(
        "INSERT INTO hypothesis_decisions (hypothesis_id, decision, final_score, "
        "merged_with, reasoning, timestamp) VALUES (?,?,?,?,?,?)",
        ("H-M1", "merged", 0.8, "The Silent Target Hypothesis",
         "merge", "2026-04-01T00:00:00+00:00"),
    )
    conn.commit()
    conn.close()
    out = render_hypothesis("H-M1", db_path=db)
    # Title rendered in backticks, not as `hyp:The`.
    assert "`The Silent Target Hypothesis`" in out
    assert "hyp:The" not in out

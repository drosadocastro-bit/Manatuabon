"""Tests for Phase 2B lint checks: stale confidence, broken id links, orphan pages."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from manatuabon.workers.wiki_lint_worker import WikiLintWorker


# ── helpers ─────────────────────────────────────────────────────────────────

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
            date TEXT
        );
        CREATE TABLE memories (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            content TEXT,
            concept_tags TEXT,
            significance INTEGER DEFAULT 1,
            domain_tags TEXT,
            supports_hypothesis TEXT,
            challenges_hypothesis TEXT
        );
        CREATE TABLE confidence_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            hypothesis_id TEXT NOT NULL,
            confidence REAL NOT NULL,
            source TEXT,
            reason TEXT,
            timestamp TEXT NOT NULL
        );
        """
    )
    conn.commit()
    return conn


def _make_worker(tmp_path: Path, **kwargs) -> WikiLintWorker:
    db = tmp_path / "manatuabon.db"
    inbox = tmp_path / "inbox"
    wiki = tmp_path / "wiki"
    inbox.mkdir()
    wiki.mkdir()
    return WikiLintWorker(db_path=db, inbox_path=inbox, wiki_path=wiki, **kwargs)


def _findings_by_check(report: dict, check: str) -> list[dict]:
    return [f for f in report["findings"] if f["check"] == check]


# ── stale_confidence ────────────────────────────────────────────────────────

def test_stale_confidence_flags_old_and_never_scored(tmp_path: Path) -> None:
    worker = _make_worker(tmp_path, stale_confidence_days=30)
    conn = _init_db(Path(worker.db_path))
    # supported hypothesis with recent confidence → not stale
    conn.execute("INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
                 ("hyp_fresh", "recent", "active"))
    conn.execute("INSERT INTO memories (timestamp, content, supports_hypothesis) "
                 "VALUES (?, ?, ?)", ("t", "m", "hyp_fresh"))
    recent = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
    conn.execute("INSERT INTO confidence_history "
                 "(hypothesis_id, confidence, source, timestamp) VALUES (?,?,?,?)",
                 ("hyp_fresh", 0.6, "test", recent))
    # hypothesis with very old confidence → stale
    conn.execute("INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
                 ("hyp_old", "old", "active"))
    conn.execute("INSERT INTO memories (timestamp, content, supports_hypothesis) "
                 "VALUES (?, ?, ?)", ("t", "m", "hyp_old"))
    old = (datetime.now(timezone.utc) - timedelta(days=120)).isoformat()
    conn.execute("INSERT INTO confidence_history "
                 "(hypothesis_id, confidence, source, timestamp) VALUES (?,?,?,?)",
                 ("hyp_old", 0.3, "test", old))
    # hypothesis with no confidence row → stale (but not terminal)
    conn.execute("INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
                 ("hyp_never", "never", "active"))
    conn.execute("INSERT INTO memories (timestamp, content, supports_hypothesis) "
                 "VALUES (?, ?, ?)", ("t", "m", "hyp_never"))
    # terminal hypothesis with no confidence → skipped
    conn.execute("INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
                 ("hyp_rej", "rejected", "rejected"))
    conn.commit()
    conn.close()

    report = worker.run_once()
    ids = {f["hypothesis_id"] for f in _findings_by_check(report, "stale_confidence")}
    assert ids == {"hyp_old", "hyp_never"}


# ── broken_id_links ─────────────────────────────────────────────────────────

def test_broken_id_links_detects_dangling_refs(tmp_path: Path) -> None:
    worker = _make_worker(tmp_path)
    conn = _init_db(Path(worker.db_path))
    conn.execute("INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
                 ("hyp_real", "real", "active"))
    conn.execute("INSERT INTO memories (timestamp, content, supports_hypothesis) "
                 "VALUES (?, ?, ?)", ("t", "m", "hyp_real"))
    real_mem_id = conn.execute(
        "SELECT id FROM memories WHERE supports_hypothesis='hyp_real'"
    ).fetchone()[0]
    conn.commit()
    conn.close()

    # A domain page that cites one real memory and one dangling hyp.
    page = tmp_path / "wiki" / "domains" / "sgra.md"
    page.parent.mkdir(parents=True, exist_ok=True)
    page.write_text(
        f"see mem:{real_mem_id} and also hyp:hyp_missing and mem:999999\n",
        encoding="utf-8",
    )
    report = worker.run_once()
    broken = _findings_by_check(report, "broken_id_link")
    refs = {f["ref"] for f in broken}
    assert "hyp:hyp_missing" in refs
    assert "mem:999999" in refs
    assert f"mem:{real_mem_id}" not in refs
    # page paths recorded
    for f in broken:
        assert f["pages"] == ["domains/sgra.md"]


def test_broken_id_links_empty_when_no_refs(tmp_path: Path) -> None:
    worker = _make_worker(tmp_path)
    _init_db(Path(worker.db_path)).close()
    (tmp_path / "wiki" / "domains").mkdir(parents=True)
    (tmp_path / "wiki" / "domains" / "sgra.md").write_text(
        "a page with no canonical refs", encoding="utf-8"
    )
    report = worker.run_once()
    assert _findings_by_check(report, "broken_id_link") == []


def test_broken_id_links_skips_generated_pages(tmp_path: Path) -> None:
    """log.md (append-only) and AGENTS.md (schema docs) must not lint."""
    worker = _make_worker(tmp_path)
    _init_db(Path(worker.db_path)).close()
    wiki = tmp_path / "wiki"
    # Refs inside log.md / AGENTS.md point at nonexistent IDs on purpose.
    (wiki / "log.md").write_text(
        "## [2026-01-01] council_decision | x\nrefs: hyp:long_dead_id\n",
        encoding="utf-8",
    )
    (wiki / "AGENTS.md").write_text(
        "example: link memories as `mem:48291` and hypotheses as `hyp:H42`.",
        encoding="utf-8",
    )
    report = worker.run_once()
    assert _findings_by_check(report, "broken_id_link") == []


# ── orphan_pages ────────────────────────────────────────────────────────────

def test_orphan_pages_skips_generated_and_hypothesis_mirrors(tmp_path: Path) -> None:
    worker = _make_worker(tmp_path)
    _init_db(Path(worker.db_path)).close()
    wiki = tmp_path / "wiki"
    (wiki / "domains").mkdir(parents=True)
    (wiki / "entities" / "pulsar").mkdir(parents=True)
    (wiki / "hypotheses").mkdir(parents=True)

    (wiki / "domains" / "sgra.md").write_text("linked", encoding="utf-8")
    (wiki / "domains" / "orphan.md").write_text("not linked", encoding="utf-8")
    (wiki / "entities" / "pulsar" / "J0740.md").write_text("entity", encoding="utf-8")
    (wiki / "hypotheses" / "hyp_x.md").write_text("mirror", encoding="utf-8")
    (wiki / "log.md").write_text("generated", encoding="utf-8")
    (wiki / "AGENTS.md").write_text("contract", encoding="utf-8")

    # index references sgra and the pulsar entity but NOT orphan.md
    (wiki / "index.md").write_text(
        "# idx\n- domains/sgra.md\n- entities/pulsar/J0740.md\n",
        encoding="utf-8",
    )

    report = worker.run_once()
    orphans = {f["page"] for f in _findings_by_check(report, "orphan_page")}
    assert orphans == {"domains/orphan.md"}


def test_orphan_pages_silent_without_index(tmp_path: Path) -> None:
    worker = _make_worker(tmp_path)
    _init_db(Path(worker.db_path)).close()
    wiki = tmp_path / "wiki"
    (wiki / "domains").mkdir(parents=True)
    (wiki / "domains" / "alone.md").write_text("x", encoding="utf-8")
    report = worker.run_once()
    assert _findings_by_check(report, "orphan_page") == []

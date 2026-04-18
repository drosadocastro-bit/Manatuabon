"""Tests for WikiLintWorker (see wiki/AGENTS.md §4.3).

Covers:
  - Happy path: no findings → report written, no inbox bundle.
  - Orphan hypothesis: finding emitted + evidence_request bundle dropped.
  - Missing DB: check degrades gracefully to zero findings.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from manatuabon.workers.wiki_lint_worker import WikiLintWorker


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
        """
    )
    conn.commit()
    return conn


def _make_worker(tmp_path: Path) -> WikiLintWorker:
    db = tmp_path / "manatuabon.db"
    inbox = tmp_path / "inbox"
    wiki = tmp_path / "wiki"
    inbox.mkdir()
    wiki.mkdir()
    return WikiLintWorker(db_path=db, inbox_path=inbox, wiki_path=wiki)


def test_no_findings_writes_report_and_no_inbox(tmp_path: Path) -> None:
    worker = _make_worker(tmp_path)
    conn = _init_db(Path(worker.db_path))
    # Hypothesis with a supporting memory → not orphan
    conn.execute(
        "INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
        ("hyp_ok", "Supported hypothesis", "active"),
    )
    conn.execute(
        "INSERT INTO memories (timestamp, content, supports_hypothesis) "
        "VALUES (?, ?, ?)",
        ("2026-04-17T00:00:00Z", "supporting evidence", "hyp_ok"),
    )
    conn.commit()
    conn.close()

    report = worker.run_once()

    assert report["findings_total"] == 0
    reports = list((tmp_path / "wiki" / "lint" / "reports").glob("*.json"))
    assert len(reports) == 1
    assert not list((tmp_path / "inbox").glob("wiki_lint_*.json"))
    # log.md appended with a lint entry
    log_md = (tmp_path / "wiki" / "log.md").read_text(encoding="utf-8")
    assert "] lint | wiki_lint sweep — 0 findings" in log_md


def test_orphan_active_hypothesis_emits_finding_and_bundle(tmp_path: Path) -> None:
    worker = _make_worker(tmp_path)
    conn = _init_db(Path(worker.db_path))
    conn.execute(
        "INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
        ("hyp_orphan", "Active but no support", "active"),
    )
    conn.execute(
        "INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
        ("hyp_rejected", "Rejected — should be skipped", "rejected"),
    )
    conn.commit()
    conn.close()

    report = worker.run_once()

    assert report["findings_total"] == 1
    finding = report["findings"][0]
    assert finding["check"] == "orphan_active_hypothesis"
    assert finding["hypothesis_id"] == "hyp_orphan"

    bundles = list((tmp_path / "inbox").glob("wiki_lint_*.json"))
    assert len(bundles) == 1
    bundle = json.loads(bundles[0].read_text(encoding="utf-8"))
    assert bundle["payload_type"] == "evidence_request_batch_v1"
    assert bundle["status"] == "pending"
    assert len(bundle["requests"]) == 1
    assert bundle["requests"][0]["hypothesis_id"] == "hyp_orphan"

    log_md = (tmp_path / "wiki" / "log.md").read_text(encoding="utf-8")
    assert "] lint | wiki_lint sweep — 1 finding" in log_md
    assert "- refs: hyp:hyp_orphan" in log_md


def test_missing_db_degrades_gracefully(tmp_path: Path) -> None:
    worker = _make_worker(tmp_path)
    # Do NOT initialize the DB — file does not exist.
    report = worker.run_once()

    assert report["findings_total"] == 0
    reports = list((tmp_path / "wiki" / "lint" / "reports").glob("*.json"))
    assert len(reports) == 1


def test_dry_run_writes_nothing(tmp_path: Path) -> None:
    db = tmp_path / "manatuabon.db"
    inbox = tmp_path / "inbox"
    wiki = tmp_path / "wiki"
    inbox.mkdir()
    wiki.mkdir()
    worker = WikiLintWorker(db_path=db, inbox_path=inbox, wiki_path=wiki, dry_run=True)

    conn = _init_db(db)
    conn.execute(
        "INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
        ("hyp_orphan", "Active but no support", "active"),
    )
    conn.commit()
    conn.close()

    report = worker.run_once()
    assert report["findings_total"] == 1
    assert not list((tmp_path / "wiki" / "lint" / "reports").glob("*.json"))
    assert not list((tmp_path / "inbox").glob("wiki_lint_*.json"))


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])

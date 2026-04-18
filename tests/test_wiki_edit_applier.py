"""Tests for WikiEditApplier."""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path

import pytest

from manatuabon.wiki.edit_applier import (
    APPLIED_DIR,
    APPROVED_DIR,
    REJECTED_DIR,
    WikiEditApplier,
)


@pytest.fixture
def env(tmp_path: Path, monkeypatch):
    """Set up db, wiki, and log override for isolation."""
    db = tmp_path / "db.sqlite"
    conn = sqlite3.connect(str(db))
    conn.executescript(
        """
        CREATE TABLE hypotheses (id TEXT PRIMARY KEY, title TEXT, status TEXT);
        CREATE TABLE memories (id INTEGER PRIMARY KEY AUTOINCREMENT, content TEXT);
        """
    )
    conn.execute("INSERT INTO hypotheses VALUES ('H-REAL','t','active')")
    conn.execute("INSERT INTO memories (content) VALUES ('m1')")
    conn.commit()
    conn.close()

    wiki = tmp_path / "wiki"
    (wiki / "domains").mkdir(parents=True)
    (wiki / "entities").mkdir(parents=True)
    (wiki / APPROVED_DIR).mkdir(parents=True)

    log_override = tmp_path / "wiki_log.md"
    monkeypatch.setenv("MANATUABON_WIKI_LOG_PATH", str(log_override))
    return {"db": db, "wiki": wiki, "log": log_override}


def _drop_bundle(approved_dir: Path, name: str, bundle: dict) -> Path:
    path = approved_dir / f"{name}.json"
    path.write_text(json.dumps(bundle), encoding="utf-8")
    return path


def _good_replace_bundle(pid="prop_1") -> dict:
    return {
        "proposal_id": pid,
        "target_path": "domains/sgra.md",
        "operation": "replace",
        "new_content": "# Sgr A*\n\nnew body citing mem:1 and hyp:H-REAL.\n",
        "citations": [
            {"kind": "mem", "id": 1},
            {"kind": "hyp", "id": "H-REAL"},
        ],
        "rationale": "synthesizes mem:1 into the sgra domain page",
        "generator": "wiki_synthesis_worker",
        "generator_model": "nemotron-nano-9b",
    }


def _good_append_bundle(pid="prop_app") -> dict:
    return {
        "proposal_id": pid,
        "target_path": "domains/sgra.md",
        "operation": "append_section",
        "section_heading": "## Recent evidence",
        "new_content": "- `mem:1` indicates a quiescence shift.\n",
        "citations": [{"kind": "mem", "id": 1}],
        "rationale": "appends a short evidence section.",
        "generator": "wiki_synthesis_worker",
        "generator_model": "nemotron-nano-9b",
    }


# ── happy path ────────────────────────────────────────────────────

def test_applier_replaces_file_and_moves_bundle(env):
    approved = env["wiki"] / APPROVED_DIR
    _drop_bundle(approved, "prop_1", _good_replace_bundle())
    applier = WikiEditApplier(wiki_path=env["wiki"], db_path=env["db"])
    result = applier.run_once()
    assert result.applied == ["prop_1"]
    assert result.rejected == []
    target = env["wiki"] / "domains" / "sgra.md"
    assert target.exists()
    assert "hyp:H-REAL" in target.read_text(encoding="utf-8")
    assert (env["wiki"] / APPLIED_DIR / "prop_1.json").exists()
    assert not (approved / "prop_1.json").exists()


def test_applier_appends_section_preserving_existing(env):
    target = env["wiki"] / "domains" / "sgra.md"
    target.write_text("# Sgr A*\n\noriginal body\n", encoding="utf-8")
    _drop_bundle(env["wiki"] / APPROVED_DIR, "prop_app", _good_append_bundle())
    result = WikiEditApplier(wiki_path=env["wiki"], db_path=env["db"]).run_once()
    assert result.applied == ["prop_app"]
    text = target.read_text(encoding="utf-8")
    assert text.startswith("# Sgr A*\n\noriginal body")
    assert "## Recent evidence" in text
    assert "mem:1" in text


def test_applier_emits_synthesis_log_entry(env):
    _drop_bundle(env["wiki"] / APPROVED_DIR, "prop_1", _good_replace_bundle())
    WikiEditApplier(wiki_path=env["wiki"], db_path=env["db"]).run_once()
    log_text = env["log"].read_text(encoding="utf-8")
    assert "synthesis" in log_text
    assert "prop_1" not in log_text   # proposal_id is not in title
    assert "domains/sgra.md" in log_text
    assert "mem:1" in log_text
    assert "hyp:H-REAL" in log_text


def test_applier_strips_duplicated_section_heading(env):
    """If LLM echoes the heading in new_content, don't double-print it."""
    target = env["wiki"] / "domains" / "sgra.md"
    target.write_text("# Sgr A*\n\noriginal body\n", encoding="utf-8")
    bundle = _good_append_bundle(pid="prop_dup")
    bundle["section_heading"] = "## Open questions"
    bundle["new_content"] = "## Open questions\n\n- Does Sgr A* flare periodically? See `mem:1`.\n"
    _drop_bundle(env["wiki"] / APPROVED_DIR, "prop_dup", bundle)
    result = WikiEditApplier(wiki_path=env["wiki"], db_path=env["db"]).run_once()
    assert result.applied == ["prop_dup"]
    text = target.read_text(encoding="utf-8")
    # Exactly one occurrence of the heading, not two.
    assert text.count("## Open questions") == 1


# ── rejection paths ────────────────────────────────────────────────

def test_applier_rejects_bundle_with_bad_target(env):
    bundle = _good_replace_bundle(pid="prop_bad")
    bundle["target_path"] = "hypotheses/H-REAL.md"   # mirror territory
    _drop_bundle(env["wiki"] / APPROVED_DIR, "prop_bad", bundle)
    result = WikiEditApplier(wiki_path=env["wiki"], db_path=env["db"]).run_once()
    assert result.applied == []
    assert len(result.rejected) == 1
    assert result.rejected[0]["code"] == "forbidden_target"
    rejected_path = env["wiki"] / REJECTED_DIR / "prop_bad.json"
    assert rejected_path.exists()
    sidecar = env["wiki"] / REJECTED_DIR / "prop_bad.error.json"
    assert sidecar.exists()
    sidecar_data = json.loads(sidecar.read_text(encoding="utf-8"))
    assert sidecar_data["code"] == "forbidden_target"


def test_applier_rejects_bundle_with_unresolved_citation(env):
    bundle = _good_replace_bundle(pid="prop_ghost")
    bundle["citations"] = [{"kind": "hyp", "id": "H-NOT-REAL"}]
    bundle["new_content"] = "no refs"
    _drop_bundle(env["wiki"] / APPROVED_DIR, "prop_ghost", bundle)
    result = WikiEditApplier(wiki_path=env["wiki"], db_path=env["db"]).run_once()
    assert result.applied == []
    assert result.rejected[0]["code"] == "unresolved_citation_hyp"
    # No file written.
    assert not (env["wiki"] / "domains" / "sgra.md").exists()


def test_applier_rejects_bad_json(env):
    bad = env["wiki"] / APPROVED_DIR / "prop_broken.json"
    bad.write_text("{not json", encoding="utf-8")
    result = WikiEditApplier(wiki_path=env["wiki"], db_path=env["db"]).run_once()
    assert result.applied == []
    assert result.rejected[0]["code"] == "bad_json"


# ── dry run + empty ───────────────────────────────────────────────

def test_applier_dry_run_writes_nothing(env):
    _drop_bundle(env["wiki"] / APPROVED_DIR, "prop_1", _good_replace_bundle())
    applier = WikiEditApplier(wiki_path=env["wiki"], db_path=env["db"], dry_run=True)
    result = applier.run_once()
    assert result.applied == ["prop_1"]
    assert not (env["wiki"] / "domains" / "sgra.md").exists()
    # Bundle stays in approved/ under dry_run.
    assert (env["wiki"] / APPROVED_DIR / "prop_1.json").exists()
    assert not (env["wiki"] / APPLIED_DIR).exists()


def test_applier_handles_empty_approved_dir(env):
    result = WikiEditApplier(wiki_path=env["wiki"], db_path=env["db"]).run_once()
    assert result.applied == []
    assert result.rejected == []


def test_applier_handles_missing_approved_dir(tmp_path, monkeypatch):
    # Minimal env — no approved dir at all.
    db = tmp_path / "db.sqlite"
    sqlite3.connect(str(db)).close()
    wiki = tmp_path / "wiki"
    wiki.mkdir()
    monkeypatch.setenv("MANATUABON_WIKI_LOG_PATH", str(tmp_path / "log.md"))
    result = WikiEditApplier(wiki_path=wiki, db_path=db).run_once()
    assert result.total == 0

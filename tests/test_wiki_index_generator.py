"""Tests for manatuabon.wiki.index_generator."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from manatuabon.wiki.index_generator import render_index, write_index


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
    return conn


def test_render_index_empty_db_and_wiki(tmp_path: Path) -> None:
    wiki = tmp_path / "wiki"
    wiki.mkdir()
    db = tmp_path / "manatuabon.db"
    _init_db(db).close()

    content = render_index(
        db_path=db,
        wiki_path=wiki,
        now=datetime(2026, 4, 17, 12, 0, tzinfo=timezone.utc),
    )
    assert "# Manatuabon Wiki Index" in content
    assert "generated_at: 2026-04-17T12:00:00+00:00" in content
    assert "_No hypotheses registered yet._" in content
    assert "_No entity pages yet._" in content


def test_render_index_hypotheses_grouped_by_status(tmp_path: Path) -> None:
    wiki = tmp_path / "wiki"
    wiki.mkdir()
    db = tmp_path / "manatuabon.db"
    conn = _init_db(db)
    conn.executemany(
        "INSERT INTO hypotheses (id, title, status) VALUES (?, ?, ?)",
        [
            ("hyp_a", "Active one", "active"),
            ("hyp_b", "Proposed one", "proposed"),
            ("hyp_c", "Old rejected", "rejected"),
        ],
    )
    conn.commit()
    conn.close()

    content = render_index(db_path=db, wiki_path=wiki)
    # Active must come before proposed, proposed before rejected (terminal).
    idx_active = content.index("### active (1)")
    idx_proposed = content.index("### proposed (1)")
    idx_rejected = content.index("### rejected (terminal) (1)")
    assert idx_active < idx_proposed < idx_rejected
    assert "`hyp:hyp_a` — Active one" in content
    assert "`hyp:hyp_c` — Old rejected" in content


def test_render_index_domain_counts_and_pages(tmp_path: Path) -> None:
    wiki = tmp_path / "wiki"
    (wiki / "domains").mkdir(parents=True)
    (wiki / "domains" / "sgra.md").write_text("stub", encoding="utf-8")
    db = tmp_path / "manatuabon.db"
    conn = _init_db(db)
    conn.executemany(
        "INSERT INTO memories (timestamp, content, domain_tags) VALUES (?, ?, ?)",
        [
            ("t", "m1", '["sgra"]'),
            ("t", "m2", '["sgra", "pulsars"]'),
            ("t", "m3", "pulsars, exoplanets"),  # comma form
        ],
    )
    conn.commit()
    conn.close()

    content = render_index(db_path=db, wiki_path=wiki)
    assert "| sgra | [domains/sgra.md](domains/sgra.md) | 2 |" in content
    assert "| pulsars | _(missing)_ | 2 |" in content
    assert "| exoplanets | _(missing)_ | 1 |" in content


def test_render_index_entity_pages_grouped_by_type(tmp_path: Path) -> None:
    wiki = tmp_path / "wiki"
    (wiki / "entities" / "pulsar").mkdir(parents=True)
    (wiki / "entities" / "event").mkdir(parents=True)
    (wiki / "entities" / "pulsar" / "J0740.md").write_text("x", encoding="utf-8")
    (wiki / "entities" / "event" / "GW150914.md").write_text("x", encoding="utf-8")
    db = tmp_path / "manatuabon.db"
    _init_db(db).close()

    content = render_index(db_path=db, wiki_path=wiki)
    assert "### event" in content
    assert "### pulsar" in content
    assert "`entity:pulsar/J0740`" in content
    assert "[entities/pulsar/J0740.md](entities/pulsar/J0740.md)" in content


def test_write_index_is_idempotent_except_timestamp(tmp_path: Path) -> None:
    wiki = tmp_path / "wiki"
    wiki.mkdir()
    db = tmp_path / "manatuabon.db"
    _init_db(db).close()
    fixed = datetime(2026, 4, 17, 12, 0, tzinfo=timezone.utc)

    path, first = write_index(db_path=db, wiki_path=wiki, now=fixed)
    assert path == wiki / "index.md"
    second = path.read_text(encoding="utf-8")
    assert first == second

    # Re-running with the same fixed timestamp yields byte-identical output.
    _, third = write_index(db_path=db, wiki_path=wiki, now=fixed)
    assert third == first


def test_write_index_dry_run_does_not_write(tmp_path: Path) -> None:
    wiki = tmp_path / "wiki"
    wiki.mkdir()
    db = tmp_path / "manatuabon.db"
    _init_db(db).close()

    path, content = write_index(
        db_path=db, wiki_path=wiki, dry_run=True,
        now=datetime(2026, 4, 17, tzinfo=timezone.utc),
    )
    assert content.startswith("# Manatuabon Wiki Index")
    assert not path.exists()


def test_render_index_missing_db(tmp_path: Path) -> None:
    wiki = tmp_path / "wiki"
    wiki.mkdir()
    db = tmp_path / "no_such.db"
    content = render_index(db_path=db, wiki_path=wiki)
    assert "Database not found" in content
    assert "## Hypotheses" in content  # section headers still rendered

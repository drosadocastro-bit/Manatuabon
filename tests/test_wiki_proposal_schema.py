"""Tests for the wiki proposal schema + validator."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from manatuabon.wiki.proposal_schema import (
    OP_APPEND_SECTION,
    OP_REPLACE,
    ProposalError,
    load_proposal_file,
    validate_proposal,
)


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    p = tmp_path / "db.sqlite"
    conn = sqlite3.connect(str(p))
    conn.executescript(
        """
        CREATE TABLE hypotheses (
            id TEXT PRIMARY KEY,
            title TEXT,
            status TEXT
        );
        CREATE TABLE memories (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            content TEXT
        );
        """
    )
    conn.execute("INSERT INTO hypotheses (id, title, status) VALUES "
                 "('H-REAL', 'real', 'active')")
    conn.execute("INSERT INTO memories (content) VALUES ('m1')")   # id=1
    conn.execute("INSERT INTO memories (content) VALUES ('m2')")   # id=2
    conn.commit()
    conn.close()
    return p


@pytest.fixture
def wiki_path(tmp_path: Path) -> Path:
    w = tmp_path / "wiki"
    (w / "domains").mkdir(parents=True)
    (w / "entities").mkdir(parents=True)
    return w


def _good_bundle(**overrides) -> dict:
    base = {
        "proposal_id": "prop_test_1",
        "target_path": "domains/sgra.md",
        "operation": OP_REPLACE,
        "new_content": "new body citing mem:1 and hyp:H-REAL",
        "citations": [
            {"kind": "mem", "id": 1},
            {"kind": "hyp", "id": "H-REAL"},
        ],
        "rationale": "because evidence",
        "generator": "wiki_synthesis_worker",
        "generator_model": "nemotron-nano-9b",
    }
    base.update(overrides)
    return base


# ── happy path ─────────────────────────────────────────────────────

def test_validate_accepts_well_formed_replace(db_path, wiki_path):
    proposal = validate_proposal(_good_bundle(), wiki_path=wiki_path, db_path=db_path)
    assert proposal.operation == OP_REPLACE
    assert proposal.relative_target == "domains/sgra.md"
    assert proposal.citations == (("mem", "1"), ("hyp", "H-REAL"))


def test_validate_accepts_append_section(db_path, wiki_path):
    bundle = _good_bundle(
        operation=OP_APPEND_SECTION,
        section_heading="## New findings",
        new_content="see mem:1 for details",
    )
    proposal = validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert proposal.operation == OP_APPEND_SECTION
    assert proposal.section_heading == "## New findings"


def test_append_section_detects_duplicate_heading(db_path, wiki_path):
    target = wiki_path / "domains" / "sgra.md"
    target.write_text("## Existing section\n\nbody\n", encoding="utf-8")
    bundle = _good_bundle(
        operation=OP_APPEND_SECTION,
        section_heading="## Existing section",
        new_content="mem:1",
    )
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "duplicate_heading"


# ── path safety ────────────────────────────────────────────────────

@pytest.mark.parametrize("bad_target,expected_code", [
    ("", "empty_target"),
    ("hypotheses/H1.md", "forbidden_target"),     # mirror territory
    ("index.md", "forbidden_target"),
    ("log.md", "forbidden_target"),
    ("AGENTS.md", "forbidden_target"),
    ("../secrets.md", "escape_target"),
    ("/etc/passwd", "absolute_target"),
    ("domains/sgra.txt", "not_markdown"),
])
def test_target_path_safety(bad_target, expected_code, db_path, wiki_path):
    with pytest.raises(ProposalError) as exc:
        validate_proposal(
            _good_bundle(target_path=bad_target),
            wiki_path=wiki_path, db_path=db_path,
        )
    assert exc.value.code == expected_code


# ── operation + schema shape ───────────────────────────────────────

def test_unknown_operation_refused(db_path, wiki_path):
    with pytest.raises(ProposalError) as exc:
        validate_proposal(_good_bundle(operation="delete_everything"),
                          wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "bad_operation"


def test_missing_required_field(db_path, wiki_path):
    bad = _good_bundle()
    del bad["rationale"]
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bad, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "missing_fields"


def test_proposal_id_with_path_separator_refused(db_path, wiki_path):
    with pytest.raises(ProposalError) as exc:
        validate_proposal(_good_bundle(proposal_id="../escape"),
                          wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "bad_proposal_id"


def test_append_section_requires_heading(db_path, wiki_path):
    bundle = _good_bundle(operation=OP_APPEND_SECTION)
    bundle.pop("section_heading", None)
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "missing_heading"


def test_malformed_heading_refused(db_path, wiki_path):
    bundle = _good_bundle(
        operation=OP_APPEND_SECTION,
        section_heading="not a heading",
        new_content="mem:1",
    )
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "bad_heading"


# ── citations ──────────────────────────────────────────────────────

def test_empty_citations_refused(db_path, wiki_path):
    with pytest.raises(ProposalError) as exc:
        validate_proposal(_good_bundle(citations=[]),
                          wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "no_citations"


def test_citation_to_nonexistent_mem_refused(db_path, wiki_path):
    bundle = _good_bundle(citations=[{"kind": "mem", "id": 99999}],
                          new_content="no refs")
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "unresolved_citation_mem"


def test_citation_to_nonexistent_hyp_refused(db_path, wiki_path):
    bundle = _good_bundle(citations=[{"kind": "hyp", "id": "H-GHOST"}],
                          new_content="no refs")
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "unresolved_citation_hyp"


def test_unknown_citation_kind_refused(db_path, wiki_path):
    bundle = _good_bundle(citations=[{"kind": "url", "id": "http://x"}])
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "bad_citation_kind"


# ── content ref resolution ────────────────────────────────────────

def test_content_ref_to_nonexistent_mem_refused(db_path, wiki_path):
    bundle = _good_bundle(new_content="cites mem:1 and also mem:9999")
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "unresolved_content_mem"


def test_content_ref_to_nonexistent_hyp_refused(db_path, wiki_path):
    bundle = _good_bundle(
        new_content="hyp:H-REAL is fine but hyp:H-NOPE is not",
    )
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "unresolved_content_hyp"


# ── size limits ────────────────────────────────────────────────────

def test_empty_content_refused(db_path, wiki_path):
    with pytest.raises(ProposalError) as exc:
        validate_proposal(_good_bundle(new_content="   "),
                          wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "empty_content"


def test_oversize_content_refused(db_path, wiki_path):
    bundle = _good_bundle(new_content="x" * 65_000)
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "content_too_large"


# ── file loader ────────────────────────────────────────────────────

def test_load_bad_json_raises(tmp_path: Path):
    p = tmp_path / "bad.json"
    p.write_text("not json", encoding="utf-8")
    with pytest.raises(ProposalError) as exc:
        load_proposal_file(p)
    assert exc.value.code == "bad_json"


# ── Phase 2C-3: in-text citation enforcement ──────────────────────

def test_rejects_when_no_citation_appears_in_body(db_path, wiki_path):
    """Citations must ground the body text — no `mem:`/`hyp:` tokens → refuse."""
    bundle = _good_bundle(
        new_content="Generic prose with no canonical references at all.",
        citations=[{"kind": "mem", "id": 1}],
    )
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "unused_citations"


def test_accepts_when_at_least_one_citation_appears_in_body(db_path, wiki_path):
    """Partial coverage is fine — only one of two citations in the body."""
    bundle = _good_bundle(
        new_content="Only mem:1 is mentioned in the body text.",
        citations=[
            {"kind": "mem", "id": 1},        # appears
            {"kind": "hyp", "id": "H-REAL"},  # supporting context only
        ],
    )
    # Should not raise.
    proposal = validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert proposal.operation == OP_REPLACE


# ── Phase 2C-3: near-duplicate rejection for replace ──────────────

def test_rejects_near_duplicate_replace(db_path, wiki_path):
    """Replacing a page with a near-identical regeneration is refused."""
    target = wiki_path / "domains" / "sgra.md"
    original = (
        "# Sgr A*\n\nThe supermassive black hole at the galactic center. "
        "Flares observed by Chandra. See mem:1 for details. hyp:H-REAL.\n"
    )
    target.write_text(original, encoding="utf-8")
    # Trivially reworded — same structure, same content. Ratio > 0.85.
    near_dup = (
        "# Sgr A*\n\nThe supermassive black hole at the galactic center. "
        "Flares observed by Chandra. See mem:1 for detail. hyp:H-REAL.\n"
    )
    bundle = _good_bundle(new_content=near_dup)
    with pytest.raises(ProposalError) as exc:
        validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert exc.value.code == "near_duplicate"


def test_accepts_substantially_new_replace(db_path, wiki_path):
    """Real rewrites pass the near-duplicate gate."""
    target = wiki_path / "domains" / "sgra.md"
    target.write_text(
        "# Sgr A*\n\nOld stub page with minimal content.\n",
        encoding="utf-8",
    )
    bundle = _good_bundle(new_content=(
        "# Sgr A* — quiescence and flares\n\n"
        "Multi-wavelength monitoring from Chandra, NuSTAR and the EHT "
        "consortium shows a quiescent thermal floor punctuated by bright "
        "flares on ~hour timescales. The accretion rate inferred from "
        "Faraday rotation is << Eddington. Evidence: mem:1 and hyp:H-REAL. "
        "Open questions: flare mechanism, duty cycle, G-object survival.\n"
    ))
    proposal = validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert proposal.operation == OP_REPLACE


def test_near_duplicate_skipped_for_append_section(db_path, wiki_path):
    """append_section is always additive — duplicate check shouldn't fire."""
    target = wiki_path / "domains" / "sgra.md"
    body = (
        "# Sgr A*\n\nThe supermassive black hole. See mem:1 and hyp:H-REAL.\n"
    )
    target.write_text(body, encoding="utf-8")
    bundle = _good_bundle(
        operation=OP_APPEND_SECTION,
        section_heading="## Echo section",
        new_content=body,   # literally the same text — still OK
    )
    # Should not raise.
    proposal = validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert proposal.operation == OP_APPEND_SECTION


def test_near_duplicate_skipped_when_target_missing(db_path, wiki_path):
    """First-write replace (target does not yet exist) must not be blocked."""
    bundle = _good_bundle(
        target_path="domains/brand_new.md",
        new_content="# Brand new\n\nFirst draft, mem:1, hyp:H-REAL.\n",
    )
    proposal = validate_proposal(bundle, wiki_path=wiki_path, db_path=db_path)
    assert proposal.relative_target == "domains/brand_new.md"


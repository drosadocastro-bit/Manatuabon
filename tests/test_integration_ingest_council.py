"""Integration test: ingest bundle → council review → decision (D1.3).

End-to-end test that proves a file ingested through IngestAgent produces
a memory, optionally generates a hypothesis, and that hypothesis receives
a council decision with correct scoring, contamination, and trust cap math.

Uses a temporary in-memory database and mocked Nemotron / EmbeddingSimilarity
to keep the test deterministic and fast (no GPU, no network).
"""

import json
import sqlite3
import tempfile
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from db_init import init_db
from manatuabon.core.memory_manager import MemoryManager
from manatuabon.core.agent_log import AgentLog
from manatuabon.core.ingest_agent import IngestAgent
from manatuabon.governance.hypothesis_council import (
    HypothesisCouncil,
    ScoringEngine,
    DecisionEngine,
)


# ── Fixtures ──────────────────────────────────────────────────────────

@pytest.fixture()
def tmp_dir(tmp_path):
    """Provides a temporary directory with required sub-paths."""
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    return tmp_path


@pytest.fixture()
def db_path(tmp_dir):
    """Create a fresh SQLite database with all Manatuabon tables."""
    path = tmp_dir / "test_manatuabon.db"
    conn = init_db(str(path))
    conn.close()
    return path


@pytest.fixture()
def memory(db_path):
    """MemoryManager bound to the temp database."""
    return MemoryManager(db_path)


@pytest.fixture()
def agent_log(tmp_dir):
    """AgentLog writing to a temp file."""
    return AgentLog(tmp_dir / "agent_log.json")


def _mock_nemotron():
    """Create a mock NemotronClient that returns deterministic JSON."""
    nemotron = MagicMock()

    # Default chat_json response — used by Skeptic, Archivist, Judge, Reflection
    def chat_json_side_effect(system_prompt, user_prompt, **kwargs):
        # Detect which agent is calling based on system prompt keywords
        prompt_lower = (system_prompt or "").lower()

        if "skeptic" in prompt_lower:
            return {
                "verdict": "plausible",
                "reasoning": "The hypothesis is logically consistent.",
                "objections": ["Needs observational confirmation"],
                "score_contributions": {"coherence": 0.75, "testability": 0.70},
            }
        elif "archivist" in prompt_lower:
            return {
                "verdict": "unique",
                "reasoning": "No existing hypothesis covers this claim.",
                "objections": [],
                "score_contributions": {"novelty": 0.80, "evidence_support": 0.65},
            }
        elif "judge" in prompt_lower:
            return {
                "verdict": "accepted",
                "reasoning": "Well-supported hypothesis with testable predictions.",
                "scores": {
                    "coherence": 0.80,
                    "evidence_support": 0.70,
                    "testability": 0.75,
                    "novelty": 0.65,
                    "redundancy_penalty": 0.10,
                },
                "final_score": 0.75,
                "merge_target": None,
            }
        elif "reflection" in prompt_lower:
            return {
                "verdict": "ready_for_rejudge",
                "reasoning": "Hypothesis is close to viable.",
                "objections": [],
                "score_contributions": {"readiness": 0.8, "evidence_support": 0.7, "testability": 0.7},
                "recommended_decision": "accepted",
                "rerun_worthy": False,
                "blockers": [],
                "concrete_revisions": [],
                "evidence_requests": [],
            }
        else:
            # Ingest agent prompt
            return {
                "summary": "Detected anomalous X-ray flux from Sgr A*",
                "entities": ["Sgr A*", "X-ray", "Chandra"],
                "topics": ["galactic center", "accretion"],
                "anomalies": ["Flux exceeded baseline by 3 sigma"],
                "significance": 0.7,
                "supports_hypothesis": None,
                "challenges_hypothesis": None,
                "new_hypothesis": {
                    "title": "Sgr A* accretion rate may be cyclically modulated",
                    "body": "The detected 3-sigma X-ray flare from Sgr A* suggests cyclical accretion bursts on timescales of months.",
                    "confidence": 0.55,
                },
            }

    nemotron.chat_json = MagicMock(side_effect=chat_json_side_effect)
    nemotron.chat = MagicMock(return_value="Analysis complete.")
    return nemotron


def _mock_embedder():
    """Mock EmbeddingSimilarity that returns random but deterministic vectors."""
    embedder = MagicMock()
    embedder.encode = MagicMock(side_effect=lambda text, **kw: np.random.RandomState(hash(text) % 2**31).rand(384).astype(np.float32))
    embedder.cosine_similarity = MagicMock(side_effect=lambda a, b: float(np.dot(a, b) / (np.linalg.norm(a) * np.linalg.norm(b))))
    embedder.text_similarity = MagicMock(return_value=0.15)  # low similarity = unique
    return embedder


# ── Tests ─────────────────────────────────────────────────────────────

class TestIngestToCouncilFlow:
    """Full pipeline: file ingest → memory → hypothesis → council → decision."""

    def test_ingest_creates_memory(self, tmp_dir, memory, agent_log):
        """Ingesting a JSON file creates a memory in the database."""
        nemotron = _mock_nemotron()
        ingest = IngestAgent(nemotron, memory, agent_log)

        # Create a test inbox file
        test_file = tmp_dir / "inbox" / "test_observation.json"
        test_file.write_text(json.dumps({
            "source": "chandra",
            "target": "Sgr A*",
            "flux": 3.2e-12,
            "timestamp": "2026-04-01T00:00:00Z",
        }), encoding="utf-8")

        result = ingest.ingest_file(test_file)

        assert result is not None
        assert result["id"] is not None
        assert "summary" in result

        # Verify memory persisted in DB
        memories = memory.get_memories()
        assert len(memories) >= 1
        assert any(m["id"] == result["id"] for m in memories)

    def test_ingest_with_council_produces_decision(self, tmp_dir, db_path, memory, agent_log):
        """Full flow: ingest → hypothesis generation → council review → decision saved."""
        nemotron = _mock_nemotron()
        embedder = _mock_embedder()

        ingest = IngestAgent(nemotron, memory, agent_log)

        # Patch EmbeddingSimilarity to avoid loading real model
        with patch(
            "manatuabon.governance.hypothesis_council.EmbeddingSimilarity",
            return_value=embedder,
        ):
            council = HypothesisCouncil(nemotron, memory, agent_log)
            ingest.set_council(council)

        test_file = tmp_dir / "inbox" / "chandra_sgra_flare.json"
        test_file.write_text(json.dumps({
            "source": "chandra",
            "target": "Sgr A*",
            "flux": 3.2e-12,
            "observation_id": "OBS-2026-04-01",
        }), encoding="utf-8")

        result = ingest.ingest_file(test_file)

        assert result is not None
        assert "hypothesis_generated" in result

        hyp = result.get("hypothesis_generated")
        if hyp:
            # Hypothesis was generated and reviewed
            assert "council_decision" in hyp
            assert hyp["council_decision"] in (
                "accepted", "needs_revision", "held", "rejected", "merged", "rejected_auto"
            )

            # Decision should be persisted in the database
            decision = memory.get_decision_for_hypothesis(hyp["id"])
            if hyp["council_decision"] != "rejected_auto":
                assert decision is not None
                assert decision["decision"] == hyp["council_decision"]
                assert "final_score" in decision
                assert 0.0 <= decision["final_score"] <= 1.0

    def test_council_decision_includes_score_breakdown(self, tmp_dir, db_path, memory, agent_log):
        """Council decision persists a score_breakdown with all 5 dimensions."""
        nemotron = _mock_nemotron()
        embedder = _mock_embedder()

        with patch(
            "manatuabon.governance.hypothesis_council.EmbeddingSimilarity",
            return_value=embedder,
        ):
            council = HypothesisCouncil(nemotron, memory, agent_log)

        # Prevent real cloud API calls — force local Nemotron path
        council.judge._get_cloud_llm = MagicMock(return_value=None)

        # Manually submit a hypothesis to the council (bypass ingest)
        hyp = {
            "id": "TEST-BREAKDOWN-001",
            "title": "Cyclical accretion flares in Sgr A*",
            "body": "X-ray monitoring reveals quasi-periodic accretion bursts.",
            "claim": "X-ray monitoring reveals quasi-periodic accretion bursts.",
            "predictions": ["Next flare in 60-90 days", "Flux increase by 2x"],
            "evidence": ["Chandra 3-sigma detection 2026-04-01"],
            "confidence": 0.55,
            "context_domains": ["sgra"],
            "source_memory_ids": [],
        }

        result = council.review(hyp)
        assert result["decision"] in ("accepted", "needs_revision", "held", "rejected")

        decision = memory.get_decision_for_hypothesis("TEST-BREAKDOWN-001")
        assert decision is not None
        breakdown = decision.get("score_breakdown") or {}
        # ScoringEngine produces all 5 dimensions
        for dim in ("coherence", "evidence_support", "testability", "novelty", "redundancy_penalty"):
            assert dim in breakdown, f"Missing dimension '{dim}' in breakdown"


class TestCouncilContaminationInIntegration:
    """Verify contamination and trust cap flow through the real council pipeline."""

    def test_trust_cap_applied_when_evidence_is_low_trust(self, tmp_dir, db_path, memory, agent_log):
        """Hypothesis linked to Tier F memory gets trust-capped."""
        nemotron = _mock_nemotron()
        embedder = _mock_embedder()

        # Pre-insert a low-trust memory
        mem_id = memory.add_memory({
            "timestamp": datetime.now().isoformat(),
            "summary": "User-submitted observation of unusual star brightness",
            "entities": ["unknown star"],
            "confidence": 0.5,
            "source_trust": 0.30,  # Tier F
            "domain_tags": ["sgra"],
        })

        with patch(
            "manatuabon.governance.hypothesis_council.EmbeddingSimilarity",
            return_value=embedder,
        ):
            council = HypothesisCouncil(nemotron, memory, agent_log)

        # Prevent real cloud API calls — force local Nemotron path
        council.judge._get_cloud_llm = MagicMock(return_value=None)

        hyp = {
            "id": "TEST-TRUST-CAP",
            "title": "Unusual star brightness linked to accretion",
            "body": "Brightness anomaly may indicate accretion activity near Sgr A*.",
            "claim": "Brightness anomaly may indicate accretion activity near Sgr A*.",
            "predictions": ["Follow-up NIR observation within 30 days"],
            "evidence": ["User-submitted observation"],
            "confidence": 0.55,
            "context_domains": ["sgra"],
            "source_memory_ids": [mem_id],
        }

        result = council.review(hyp)

        # The base judge score should be high (~0.72+), but trust cap at 0.30
        # should force the decision down to "held"
        decision = memory.get_decision_for_hypothesis("TEST-TRUST-CAP")
        assert decision is not None
        breakdown = decision.get("score_breakdown") or {}

        # Trust cap should be present in breakdown
        assert "evidence_trust_cap" in breakdown
        assert breakdown["evidence_trust_cap"] == 0.30
        assert decision["final_score"] <= 0.30

    def test_contamination_penalty_when_circular_evidence(self, tmp_dir, db_path, memory, agent_log):
        """Hypothesis whose evidence references itself gets a contamination penalty."""
        nemotron = _mock_nemotron()
        embedder = _mock_embedder()

        # Pre-insert a memory whose content contains the hypothesis ID
        mem_id = memory.add_memory({
            "timestamp": datetime.now().isoformat(),
            "summary": "Simulation output from test-circ-hyp analysis shows interesting pattern",
            "entities": ["Sgr A*"],
            "confidence": 0.6,
            "source_trust": 0.50,
            "domain_tags": ["sgra"],
        })

        with patch(
            "manatuabon.governance.hypothesis_council.EmbeddingSimilarity",
            return_value=embedder,
        ):
            council = HypothesisCouncil(nemotron, memory, agent_log)

        # Prevent real cloud API calls — force local Nemotron path
        council.judge._get_cloud_llm = MagicMock(return_value=None)

        hyp = {
            "id": "TEST-CIRC-HYP",
            "title": "Accretion cycle modulation theory",
            "body": "Cyclical patterns in Sgr A* accretion detected via simulation.",
            "claim": "Cyclical patterns in Sgr A* accretion detected via simulation.",
            "predictions": ["Next accretion peak in 90 days"],
            "evidence": ["Simulation output from test-circ-hyp analysis"],
            "confidence": 0.55,
            "context_domains": ["sgra"],
            "source_memory_ids": [mem_id],
        }

        result = council.review(hyp)

        decision = memory.get_decision_for_hypothesis("TEST-CIRC-HYP")
        assert decision is not None
        breakdown = decision.get("score_breakdown") or {}

        # Circular evidence should produce a contamination penalty
        assert "contamination_penalty" in breakdown
        assert breakdown["contamination_penalty"] > 0


class TestMCPWriteToolsIntegration:
    """Verify MCP write tools operate correctly against a real database."""

    def test_review_link_proposal_approve(self, db_path):
        """Approving a link proposal creates the memory-hypothesis link."""
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        now = datetime.now().isoformat()

        # Insert a hypothesis and memory
        conn.execute(
            "INSERT INTO hypotheses (id, title, description, status, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("HYP-MCP-TEST", "Test Hypothesis", "Test desc", "active", now, now),
        )
        conn.execute(
            "INSERT INTO memories (timestamp, content, concept_tags, significance, domain_tags, source_trust) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (now, "Test memory content", "[]", 0.5, "[]", 0.50),
        )
        mem_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]

        # Insert a pending link proposal
        conn.execute(
            "INSERT INTO memory_link_proposals (memory_id, hypothesis_id, relation, score, rationale, status, proposed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (mem_id, "HYP-MCP-TEST", "support", 5.0, "Strong overlap", "pending", now),
        )
        proposal_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
        conn.commit()
        conn.close()

        # Call the MCP tool
        from manatuabon.mcp import mcp_server
        original_db = mcp_server._DB_PATH
        mcp_server._DB_PATH = db_path
        try:
            result_json = mcp_server.review_link_proposal(
                proposal_id=proposal_id,
                decision="approved",
                reviewer_note="Confirmed by MCP integration test",
            )
            result = json.loads(result_json)
            assert result["decision"] == "approved"
            assert result["link_created"] is True

            # Verify the memory now supports the hypothesis
            conn = sqlite3.connect(str(db_path))
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT supports_hypothesis FROM memories WHERE id=?", (mem_id,)).fetchone()
            assert row["supports_hypothesis"] == "HYP-MCP-TEST"
            conn.close()
        finally:
            mcp_server._DB_PATH = original_db

    def test_review_link_proposal_reject(self, db_path):
        """Rejecting a proposal does NOT create a link."""
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        now = datetime.now().isoformat()

        conn.execute(
            "INSERT INTO hypotheses (id, title, description, status, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("HYP-MCP-REJ", "Reject test", "Desc", "active", now, now),
        )
        conn.execute(
            "INSERT INTO memories (timestamp, content, concept_tags, significance, domain_tags, source_trust) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (now, "Reject test memory", "[]", 0.5, "[]", 0.50),
        )
        mem_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
        conn.execute(
            "INSERT INTO memory_link_proposals (memory_id, hypothesis_id, relation, score, rationale, status, proposed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (mem_id, "HYP-MCP-REJ", "support", 2.0, "Weak overlap", "pending", now),
        )
        proposal_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
        conn.commit()
        conn.close()

        from manatuabon.mcp import mcp_server
        original_db = mcp_server._DB_PATH
        mcp_server._DB_PATH = db_path
        try:
            result = json.loads(mcp_server.review_link_proposal(proposal_id=proposal_id, decision="rejected"))
            assert result["decision"] == "rejected"
            assert "link_created" not in result

            conn = sqlite3.connect(str(db_path))
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT supports_hypothesis FROM memories WHERE id=?", (mem_id,)).fetchone()
            assert row["supports_hypothesis"] is None
            conn.close()
        finally:
            mcp_server._DB_PATH = original_db

    def test_override_hypothesis_decision(self, db_path):
        """Override tool changes hypothesis status with audit trail."""
        conn = sqlite3.connect(str(db_path))
        now = datetime.now().isoformat()
        conn.execute(
            "INSERT INTO hypotheses (id, title, description, status, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("HYP-OVERRIDE", "Override test", "Desc", "held", now, now),
        )
        conn.commit()
        conn.close()

        from manatuabon.mcp import mcp_server
        original_db = mcp_server._DB_PATH
        mcp_server._DB_PATH = db_path
        try:
            result = json.loads(mcp_server.override_hypothesis_decision(
                hypothesis_id="HYP-OVERRIDE",
                new_status="accepted",
                rationale="New Chandra data confirms the prediction from April 2026",
            ))
            assert result["previous_status"] == "held"
            assert result["new_status"] == "accepted"
            assert result["actor"] == "mcp_override"
        finally:
            mcp_server._DB_PATH = original_db

    def test_override_rejects_short_rationale(self, db_path):
        """Override with rationale < 12 chars is rejected."""
        from manatuabon.mcp import mcp_server
        original_db = mcp_server._DB_PATH
        mcp_server._DB_PATH = db_path
        try:
            result = json.loads(mcp_server.override_hypothesis_decision(
                hypothesis_id="HYP-X",
                new_status="accepted",
                rationale="too short",
            ))
            assert "error" in result
        finally:
            mcp_server._DB_PATH = original_db

    def test_submit_evidence(self, db_path):
        """Submit evidence creates a memory linked to the hypothesis."""
        conn = sqlite3.connect(str(db_path))
        now = datetime.now().isoformat()
        conn.execute(
            "INSERT INTO hypotheses (id, title, description, status, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            ("HYP-EVIDENCE", "Evidence test", "Desc", "active", now, now),
        )
        conn.commit()
        conn.close()

        from manatuabon.mcp import mcp_server
        original_db = mcp_server._DB_PATH
        mcp_server._DB_PATH = db_path
        try:
            result = json.loads(mcp_server.submit_evidence(
                hypothesis_id="HYP-EVIDENCE",
                evidence_text="Chandra observation shows 2.5-sigma X-ray excess at Sgr A* position",
                relation="support",
            ))
            assert result["memory_id"] > 0
            assert result["source_trust"] == 0.30  # Tier F default
            assert result["relation"] == "support"

            # Verify memory exists and is linked
            conn = sqlite3.connect(str(db_path))
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT * FROM memories WHERE id=?", (result["memory_id"],)).fetchone()
            assert row["supports_hypothesis"] == "HYP-EVIDENCE"
            assert row["source_trust"] == 0.30
            conn.close()
        finally:
            mcp_server._DB_PATH = original_db

    def test_submit_evidence_rejects_missing_hypothesis(self, db_path):
        """Evidence for a nonexistent hypothesis is rejected."""
        from manatuabon.mcp import mcp_server
        original_db = mcp_server._DB_PATH
        mcp_server._DB_PATH = db_path
        try:
            result = json.loads(mcp_server.submit_evidence(
                hypothesis_id="DOES-NOT-EXIST",
                evidence_text="This evidence has nowhere to go",
            ))
            assert "error" in result
        finally:
            mcp_server._DB_PATH = original_db

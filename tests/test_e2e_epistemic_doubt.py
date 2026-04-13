"""E2E integration test: source trust + contamination affect hypothesis decisions.

Proves that ADR-008 (source trust cap) and ADR-009 (contamination penalty) alter
the trajectory of council decisions when applied to realistic scoring scenarios.
These tests exercise the real ScoringEngine, DecisionEngine, and penalty math
without mocking the scoring/decision logic itself.
"""

import pytest

from manatuabon.governance.hypothesis_council import ScoringEngine, DecisionEngine
from manatuabon.governance.source_trust import compute_evidence_trust_cap
from manatuabon.governance.contamination import (
    detect_contamination,
    MAX_PENALTY,
    CIRCULAR_PENALTY,
    DUPLICATE_PENALTY,
    MONOCULTURE_PENALTY,
    STALE_PENALTY,
)


# ── Helpers ───────────────────────────────────────────────────────────

def _judge_scores(coherence=0.8, evidence_support=0.7, testability=0.8,
                  novelty=0.6, redundancy_penalty=0.1):
    """Build a judge_scores dict with configurable defaults."""
    return {
        "coherence": coherence,
        "evidence_support": evidence_support,
        "testability": testability,
        "novelty": novelty,
        "redundancy_penalty": redundancy_penalty,
    }


def _apply_pipeline(judge_scores, contamination_penalty=0.0,
                    source_trust_scores=None, archivist_verdict="unique",
                    merge_target=None):
    """Replay the full _finalize_review_cycle math: score → penalty → cap → decide."""
    final_score, breakdown = ScoringEngine.compute(judge_scores)

    # ADR-009: contamination penalty
    if contamination_penalty > 0:
        breakdown["contamination_penalty"] = contamination_penalty
        final_score = max(0.0, final_score - contamination_penalty)

    # ADR-008: evidence trust cap
    if source_trust_scores is not None:
        cap, reason = compute_evidence_trust_cap(source_trust_scores)
        if cap < final_score:
            breakdown["evidence_trust_cap"] = cap
            final_score = cap

    decision = DecisionEngine.decide(final_score, archivist_verdict, merge_target)
    return decision, round(final_score, 3), breakdown


# ── Scenario 1: Clean evidence → accepted ────────────────────────────

class TestCleanEvidenceAccepted:
    """Baseline: high-quality scores + clean evidence → accepted."""

    def test_high_scores_no_penalties_accepted(self):
        decision, score, _ = _apply_pipeline(
            _judge_scores(coherence=0.85, evidence_support=0.80,
                          testability=0.85, novelty=0.70, redundancy_penalty=0.05),
        )
        assert score >= 0.70
        assert decision == "accepted"

    def test_high_scores_tier_a_evidence_still_accepted(self):
        """Tier A evidence (trust=0.90) should not reduce a 0.80 score."""
        decision, score, breakdown = _apply_pipeline(
            _judge_scores(coherence=0.85, evidence_support=0.80,
                          testability=0.85, novelty=0.70, redundancy_penalty=0.05),
            source_trust_scores=[0.90, 0.90],
        )
        assert score >= 0.70
        assert decision == "accepted"
        assert "evidence_trust_cap" not in breakdown  # cap above score


# ── Scenario 2: Contamination penalty changes outcome ────────────────

class TestContaminationPenalty:
    """ADR-009: contamination reduces score enough to change the decision."""

    def test_borderline_accepted_drops_to_needs_revision(self):
        """Score ~0.72 with 0.10 contamination → ~0.62 → needs_revision."""
        scores = _judge_scores(coherence=0.80, evidence_support=0.70,
                               testability=0.75, novelty=0.60, redundancy_penalty=0.10)
        base_score, _ = ScoringEngine.compute(scores)
        assert base_score >= 0.70, f"Baseline should be ≥0.70, got {base_score}"

        decision, final, _ = _apply_pipeline(scores, contamination_penalty=0.10)
        assert final < 0.70
        assert decision == "needs_revision"

    def test_borderline_needs_revision_drops_to_held(self):
        """Score ~0.55 with 0.10 contamination → ~0.45 → held."""
        scores = _judge_scores(coherence=0.60, evidence_support=0.55,
                               testability=0.60, novelty=0.45, redundancy_penalty=0.20)
        base_score, _ = ScoringEngine.compute(scores)
        assert 0.50 <= base_score < 0.70, f"Baseline should be in [0.50, 0.70), got {base_score}"

        decision, final, _ = _apply_pipeline(scores, contamination_penalty=0.10)
        assert final < 0.50
        assert decision == "held"

    def test_max_penalty_cap_respected(self):
        """Even a massive penalty cannot exceed MAX_PENALTY."""
        scores = _judge_scores(coherence=0.90, evidence_support=0.90,
                               testability=0.90, novelty=0.90, redundancy_penalty=0.0)
        base_score, _ = ScoringEngine.compute(scores)

        # Apply MAX_PENALTY (0.35) — worst possible contamination
        decision, final, _ = _apply_pipeline(scores, contamination_penalty=MAX_PENALTY)
        assert final >= base_score - MAX_PENALTY - 0.001
        assert final >= 0.0

    def test_zero_penalty_no_effect(self):
        """Zero contamination does not alter the score."""
        scores = _judge_scores()
        base_score, _ = ScoringEngine.compute(scores)
        _, final, _ = _apply_pipeline(scores, contamination_penalty=0.0)
        assert abs(final - base_score) < 0.001


# ── Scenario 3: Source trust cap changes outcome ─────────────────────

class TestSourceTrustCap:
    """ADR-008: low-trust evidence caps hypothesis confidence."""

    def test_tier_f_evidence_caps_accepted_to_held(self):
        """High judge score (0.80+) but Tier F evidence (0.30) → held."""
        scores = _judge_scores(coherence=0.85, evidence_support=0.80,
                               testability=0.85, novelty=0.70, redundancy_penalty=0.05)
        base_score, _ = ScoringEngine.compute(scores)
        assert base_score >= 0.70

        decision, final, breakdown = _apply_pipeline(
            scores, source_trust_scores=[0.30],
        )
        assert final == 0.30
        assert decision == "held"
        assert breakdown["evidence_trust_cap"] == 0.30

    def test_tier_d_evidence_caps_accepted_to_needs_revision(self):
        """High score + simulation evidence (0.50) → needs_revision."""
        scores = _judge_scores(coherence=0.85, evidence_support=0.80,
                               testability=0.85, novelty=0.70, redundancy_penalty=0.05)

        decision, final, _ = _apply_pipeline(
            scores, source_trust_scores=[0.50],
        )
        assert decision == "needs_revision"
        assert 0.50 <= final < 0.70

    def test_mixed_sources_use_mean(self):
        """Mean of [0.90, 0.30] = 0.60 — caps high-scoring hypothesis."""
        scores = _judge_scores(coherence=0.85, evidence_support=0.80,
                               testability=0.85, novelty=0.70, redundancy_penalty=0.05)

        decision, final, _ = _apply_pipeline(
            scores, source_trust_scores=[0.90, 0.30],
        )
        assert final == 0.60
        assert decision == "needs_revision"

    def test_cap_above_score_has_no_effect(self):
        """If trust cap is higher than the computed score, score is unchanged."""
        scores = _judge_scores(coherence=0.55, evidence_support=0.50,
                               testability=0.55, novelty=0.40, redundancy_penalty=0.30)
        base_score, _ = ScoringEngine.compute(scores)

        _, final, breakdown = _apply_pipeline(
            scores, source_trust_scores=[0.90],
        )
        assert abs(final - base_score) < 0.001
        assert "evidence_trust_cap" not in breakdown


# ── Scenario 4: Combined contamination + trust cap ───────────────────

class TestCombinedPenalties:
    """Both ADR-008 and ADR-009 interact to change the decision."""

    def test_contamination_then_trust_cap_double_downgrade(self):
        """Score ~0.72, contamination -0.10 → 0.62, trust cap at 0.50 → 0.50 → needs_revision."""
        scores = _judge_scores(coherence=0.80, evidence_support=0.70,
                               testability=0.75, novelty=0.60, redundancy_penalty=0.10)
        base_score, _ = ScoringEngine.compute(scores)
        assert base_score >= 0.70

        decision, final, breakdown = _apply_pipeline(
            scores,
            contamination_penalty=0.10,
            source_trust_scores=[0.50],
        )
        # Contamination drops to ~0.62, then trust cap clips to 0.50
        assert final == 0.50
        assert decision == "needs_revision"
        assert "contamination_penalty" in breakdown
        assert "evidence_trust_cap" in breakdown

    def test_contamination_alone_sufficient_cap_redundant(self):
        """When contamination already drops score below cap, cap is redundant."""
        scores = _judge_scores(coherence=0.80, evidence_support=0.70,
                               testability=0.75, novelty=0.60, redundancy_penalty=0.10)

        decision, final, breakdown = _apply_pipeline(
            scores,
            contamination_penalty=MAX_PENALTY,  # 0.35 — forces well below 0.50
            source_trust_scores=[0.90],
        )
        # Contamination drops to ~0.37, cap at 0.90 is above → no cap applied
        assert "evidence_trust_cap" not in breakdown
        assert decision == "held"

    def test_full_corruption_accepted_to_rejected(self):
        """Extreme scenario: max contamination + Tier F → rejected."""
        scores = _judge_scores(coherence=0.70, evidence_support=0.60,
                               testability=0.70, novelty=0.50, redundancy_penalty=0.10)
        base_score, _ = ScoringEngine.compute(scores)
        assert base_score >= 0.50

        decision, final, _ = _apply_pipeline(
            scores,
            contamination_penalty=MAX_PENALTY,
            source_trust_scores=[0.30],
        )
        assert decision in ("rejected", "held")
        assert final <= 0.30


# ── Scenario 5: DecisionEngine edge cases ────────────────────────────

class TestDecisionEngineEdges:
    """Verify threshold boundaries under penalty conditions."""

    def test_exactly_at_070_accepted(self):
        decision = DecisionEngine.decide(0.70, "unique")
        assert decision == "accepted"

    def test_just_below_070_needs_revision(self):
        decision = DecisionEngine.decide(0.699, "unique")
        assert decision == "needs_revision"

    def test_exactly_at_050_needs_revision(self):
        decision = DecisionEngine.decide(0.50, "unique")
        assert decision == "needs_revision"

    def test_just_below_050_held(self):
        decision = DecisionEngine.decide(0.499, "unique")
        assert decision == "held"

    def test_exactly_at_030_held(self):
        decision = DecisionEngine.decide(0.30, "unique")
        assert decision == "held"

    def test_just_below_030_rejected(self):
        decision = DecisionEngine.decide(0.299, "unique")
        assert decision == "rejected"

    def test_duplicate_forces_merge(self):
        decision = DecisionEngine.decide(0.90, "duplicate", "HYP-EXISTING")
        assert decision == "merged"


# ── Scenario 6: Real contamination detector → penalty math ───────────

class TestRealContaminationDetector:
    """Integration with detect_contamination() using synthetic evidence."""

    def test_circular_evidence_penalty(self):
        """A memory whose summary references its own hypothesis ID → circular flag."""
        hyp = {"id": "HYP-CIRC", "domain_tags": ["pulsars"]}
        memories = [
            {
                "id": 1,
                "summary": "Simulation run seeded by hyp-circ parameters",
                "source_trust": 0.50,
                "domain_tags": ["pulsars"],
                "timestamp": "2026-03-01T00:00:00Z",
                "supports_hypothesis": None,
                "challenges_hypothesis": None,
            },
        ]
        result = detect_contamination(hyp, memories, embedder=None)
        assert result["total_penalty"] >= CIRCULAR_PENALTY
        assert any(f["type"] == "circular_evidence" for f in result["flags"])

    def test_monoculture_penalty(self):
        """All evidence from the same source trust tier → monoculture flag."""
        hyp = {"id": "HYP-MONO", "domain_tags": ["sgra"]}
        memories = [
            {
                "id": i,
                "summary": f"Observation {i}",
                "source_trust": 0.30,  # all Tier F
                "domain_tags": ["sgra"],
                "timestamp": "2026-03-01T00:00:00Z",
                "supports_hypothesis": None,
                "challenges_hypothesis": None,
            }
            for i in range(1, 4)
        ]
        result = detect_contamination(hyp, memories, embedder=None)
        assert any(f["type"] == "single_source_monoculture" for f in result["flags"])

    def test_cross_domain_penalty(self):
        """Evidence with no domain overlap to hypothesis → cross-domain flag."""
        hyp = {"id": "HYP-CROSS", "domain_tags": ["pulsars"]}
        memories = [
            {
                "id": 1,
                "summary": "Exoplanet transit data",
                "source_trust": 0.75,
                "domain_tags": ["exoplanets"],
                "timestamp": "2026-03-01T00:00:00Z",
                "supports_hypothesis": None,
                "challenges_hypothesis": None,
            },
        ]
        result = detect_contamination(hyp, memories, embedder=None)
        assert any(f["type"] == "cross_domain_contamination" for f in result["flags"])

    def test_contamination_into_scoring_pipeline(self):
        """Prove penalty from real detector feeds into scoring and changes decision."""
        hyp = {"id": "HYP-INT", "domain_tags": ["pulsars"]}
        memories = [
            {
                "id": 1,
                "summary": "Derived from hyp-int simulation output",
                "source_trust": 0.50,
                "domain_tags": ["pulsars"],
                "timestamp": "2026-03-01T00:00:00Z",
                "supports_hypothesis": None,
                "challenges_hypothesis": None,
            },
        ]
        result = detect_contamination(hyp, memories, embedder=None)
        penalty = result["total_penalty"]
        assert penalty > 0

        # Borderline accepted score (~0.72) minus real penalty → should downgrade
        scores = _judge_scores(coherence=0.80, evidence_support=0.70,
                               testability=0.75, novelty=0.60, redundancy_penalty=0.10)
        decision, final, _ = _apply_pipeline(scores, contamination_penalty=penalty)
        assert decision != "accepted"


# ── Scenario 7: Evidence trust cap integration ───────────────────────

class TestEvidenceTrustCapIntegration:
    """Integration with compute_evidence_trust_cap() using realistic trust profiles."""

    def test_no_evidence_returns_default(self):
        cap, _ = compute_evidence_trust_cap([])
        assert cap == 0.30  # SOURCE_TRUST_DEFAULT = TIER_F

    def test_single_tier_a_returns_090(self):
        cap, _ = compute_evidence_trust_cap([0.90])
        assert cap == 0.90

    def test_corroboration_raises_cap(self):
        """Multiple high-trust sources produce a higher cap than single low-trust."""
        cap_single, _ = compute_evidence_trust_cap([0.50])
        cap_multi, _ = compute_evidence_trust_cap([0.50, 0.90, 0.75])
        assert cap_multi > cap_single

    def test_trust_cap_into_scoring_pipeline(self):
        """Tier F evidence caps a well-scoring hypothesis to 0.30, forcing held."""
        scores = _judge_scores(coherence=0.85, evidence_support=0.80,
                               testability=0.85, novelty=0.70, redundancy_penalty=0.05)
        decision, final, _ = _apply_pipeline(
            scores, source_trust_scores=[0.30],
        )
        assert final == 0.30
        assert decision == "held"

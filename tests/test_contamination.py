"""Tests for evidence contamination detector (ADR-009)."""

from datetime import datetime, timedelta, timezone

import pytest

from manatuabon.governance.contamination import (
    CIRCULAR_PENALTY,
    CROSS_DOMAIN_PENALTY,
    DUPLICATE_PENALTY,
    DUPLICATE_SIM_THRESHOLD,
    MAX_PENALTY,
    MONOCULTURE_PENALTY,
    STALE_DAYS,
    STALE_PENALTY,
    detect_contamination,
    _detect_circular,
    _detect_cross_domain,
    _detect_duplicates,
    _detect_monoculture,
    _detect_stale,
)


def _mem(
    id: int,
    summary: str = "Some observation",
    source_trust: float = 0.50,
    domain_tags: list[str] | None = None,
    timestamp: str | None = None,
    supports_hypothesis: str | None = None,
) -> dict:
    """Build a minimal memory dict for testing."""
    return {
        "id": id,
        "summary": summary,
        "source_trust": source_trust,
        "domain_tags": domain_tags or [],
        "timestamp": timestamp or datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
        "supports_hypothesis": supports_hypothesis,
        "challenges_hypothesis": None,
    }


def _hyp(
    id: str = "H42",
    title: str = "Test hypothesis about pulsars",
    domain_tags: list[str] | None = None,
) -> dict:
    return {
        "id": id,
        "title": title,
        "domain_tags": domain_tags or ["pulsars"],
    }


# ── Fake embedder for duplicate tests ────────────────────────────────

class FakeEmbedder:
    """Returns pre-configured similarity scores for memory pair testing."""

    def __init__(self, similarity: float = 0.95):
        self._similarity = similarity

    def text_similarity(self, text_a: str, text_b: str) -> float:
        # Return high sim if texts are identical or nearly so
        if text_a == text_b:
            return 1.0
        return self._similarity


class DissimilarEmbedder:
    """Always returns low similarity."""

    def text_similarity(self, text_a: str, text_b: str) -> float:
        return 0.10


# ── Duplicate Evidence Tests ─────────────────────────────────────────


class TestDuplicateDetection:

    def test_no_duplicates_when_dissimilar(self):
        mems = [_mem(1, "Gaia parallax data"), _mem(2, "JWST spectroscopy results")]
        flags = _detect_duplicates(mems, DissimilarEmbedder())
        assert flags == []

    def test_duplicate_flagged_when_similar(self):
        mems = [_mem(1, "Same observation"), _mem(2, "Same observation")]
        flags = _detect_duplicates(mems, FakeEmbedder(0.95))
        assert len(flags) == 1
        assert flags[0]["type"] == "duplicate_evidence"
        assert flags[0]["severity"] == DUPLICATE_PENALTY
        assert 1 in flags[0]["memory_ids"] and 2 in flags[0]["memory_ids"]

    def test_no_duplicates_without_embedder(self):
        mems = [_mem(1, "A"), _mem(2, "A")]
        flags = _detect_duplicates(mems, None)
        assert flags == []

    def test_no_duplicates_single_memory(self):
        flags = _detect_duplicates([_mem(1)], FakeEmbedder())
        assert flags == []

    def test_multiple_duplicate_pairs(self):
        # 3 identical memories → 3 pairs
        mems = [_mem(1, "X"), _mem(2, "X"), _mem(3, "X")]
        flags = _detect_duplicates(mems, FakeEmbedder(0.95))
        assert len(flags) == 3  # (1,2), (1,3), (2,3)

    def test_below_threshold_not_flagged(self):
        mems = [_mem(1, "A"), _mem(2, "B")]
        flags = _detect_duplicates(mems, FakeEmbedder(DUPLICATE_SIM_THRESHOLD - 0.01))
        assert flags == []


# ── Circular Evidence Tests ──────────────────────────────────────────


class TestCircularDetection:

    def test_no_circular_when_unrelated(self):
        hyp = _hyp(id="H42")
        mem = _mem(1, summary="Gaia parallax observation of nearby stars")
        flags = _detect_circular(hyp, [mem])
        assert flags == []

    def test_circular_detected_by_id(self):
        hyp = _hyp(id="H42")
        mem = _mem(1, summary="Simulation output based on h42 parameters")
        flags = _detect_circular(hyp, [mem])
        assert len(flags) == 1
        assert flags[0]["type"] == "circular_evidence"
        assert flags[0]["severity"] == CIRCULAR_PENALTY

    def test_circular_detected_by_title(self):
        hyp = _hyp(id="H99", title="Vela pulsar crustal memory glitch recovery model")
        mem = _mem(
            1,
            summary="Simulation confirms vela pulsar crustal memory glitch recovery model predictions",
        )
        flags = _detect_circular(hyp, [mem])
        assert len(flags) == 1
        assert flags[0]["type"] == "circular_evidence"

    def test_short_title_not_false_positive(self):
        # Title < 15 chars should NOT trigger title match
        hyp = _hyp(id="H99", title="Dark matter")
        mem = _mem(1, summary="Dark matter halo observation in NGC 1234")
        flags = _detect_circular(hyp, [mem])
        assert flags == []

    def test_empty_hypothesis_id(self):
        hyp = {"id": "", "title": "test"}
        flags = _detect_circular(hyp, [_mem(1)])
        assert flags == []


# ── Single-Source Monoculture Tests ──────────────────────────────────


class TestMonocultureDetection:

    def test_no_monoculture_with_diverse_tiers(self):
        mems = [
            _mem(1, source_trust=0.90, domain_tags=["sgra"]),
            _mem(2, source_trust=0.50, domain_tags=["sgra"]),
        ]
        flags = _detect_monoculture(mems)
        assert flags == []

    def test_monoculture_same_tier_few_domains(self):
        mems = [
            _mem(1, source_trust=0.50, domain_tags=["sgra"]),
            _mem(2, source_trust=0.50, domain_tags=["sgra"]),
            _mem(3, source_trust=0.50, domain_tags=["sgra"]),
        ]
        flags = _detect_monoculture(mems)
        assert len(flags) == 1
        assert flags[0]["type"] == "single_source_monoculture"

    def test_no_monoculture_many_domains(self):
        mems = [
            _mem(1, source_trust=0.50, domain_tags=["sgra"]),
            _mem(2, source_trust=0.50, domain_tags=["pulsars"]),
            _mem(3, source_trust=0.50, domain_tags=["cosmology"]),
        ]
        flags = _detect_monoculture(mems)
        assert flags == []

    def test_no_monoculture_single_memory(self):
        flags = _detect_monoculture([_mem(1)])
        assert flags == []


# ── Cross-Domain Contamination Tests ─────────────────────────────────


class TestCrossDomainDetection:

    def test_no_flag_when_domains_overlap(self):
        hyp = _hyp(domain_tags=["pulsars"])
        mem = _mem(1, domain_tags=["pulsars", "sgra"])
        flags = _detect_cross_domain(hyp, [mem])
        assert flags == []

    def test_flag_when_no_overlap(self):
        hyp = _hyp(domain_tags=["pulsars"])
        mem = _mem(1, domain_tags=["cosmology"])
        flags = _detect_cross_domain(hyp, [mem])
        assert len(flags) == 1
        assert flags[0]["type"] == "cross_domain_contamination"
        assert flags[0]["severity"] == CROSS_DOMAIN_PENALTY

    def test_no_flag_when_memory_untagged(self):
        hyp = _hyp(domain_tags=["pulsars"])
        mem = _mem(1, domain_tags=[])
        flags = _detect_cross_domain(hyp, [mem])
        assert flags == []

    def test_no_flag_when_hypothesis_untagged(self):
        hyp = _hyp(domain_tags=[])
        mem = _mem(1, domain_tags=["pulsars"])
        flags = _detect_cross_domain(hyp, [mem])
        assert flags == []

    def test_multiple_cross_domain_flags(self):
        hyp = _hyp(domain_tags=["pulsars"])
        mems = [
            _mem(1, domain_tags=["cosmology"]),
            _mem(2, domain_tags=["exoplanets"]),
            _mem(3, domain_tags=["pulsars"]),  # this one overlaps
        ]
        flags = _detect_cross_domain(hyp, mems)
        assert len(flags) == 2


# ── Stale Evidence Tests ─────────────────────────────────────────────


class TestStaleDetection:

    def test_no_stale_when_all_fresh(self):
        now = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
        mems = [_mem(1, timestamp=now), _mem(2, timestamp=now)]
        flags = _detect_stale(mems)
        assert flags == []

    def test_stale_flagged_when_old_with_newer_sibling(self):
        old_ts = (datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=STALE_DAYS + 10)).isoformat()
        new_ts = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
        mems = [_mem(1, timestamp=old_ts), _mem(2, timestamp=new_ts)]
        flags = _detect_stale(mems)
        assert len(flags) == 1
        assert flags[0]["type"] == "stale_evidence"
        assert flags[0]["memory_ids"] == [1]

    def test_no_stale_when_all_old(self):
        # When ALL evidence is old, that's not a staleness problem
        # (it's a monoculture/absence-of-fresh-data issue)
        old_ts = (datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=STALE_DAYS + 10)).isoformat()
        mems = [_mem(1, timestamp=old_ts), _mem(2, timestamp=old_ts)]
        flags = _detect_stale(mems)
        assert flags == []

    def test_no_stale_with_empty_memories(self):
        flags = _detect_stale([])
        assert flags == []

    def test_no_stale_with_null_timestamp(self):
        mems = [_mem(1, timestamp=None)]
        flags = _detect_stale(mems)
        assert flags == []


# ── Full detect_contamination Integration Tests ──────────────────────


class TestDetectContamination:

    def test_clean_evidence_returns_no_flags(self):
        hyp = _hyp(domain_tags=["pulsars"])
        mems = [
            _mem(1, summary="Pulsar observation A", source_trust=0.90, domain_tags=["pulsars"]),
            _mem(2, summary="Pulsar observation B", source_trust=0.50, domain_tags=["pulsars"]),
        ]
        result = detect_contamination(hyp, mems, embedder=DissimilarEmbedder())
        assert result["total_penalty"] == 0.0
        assert result["flags"] == []
        assert result["memory_count"] == 2

    def test_empty_memories_returns_zero(self):
        result = detect_contamination(_hyp(), [])
        assert result["total_penalty"] == 0.0
        assert result["memory_count"] == 0

    def test_combined_penalties_accumulate(self):
        old_ts = (datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=STALE_DAYS + 10)).isoformat()
        new_ts = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
        hyp = _hyp(id="H42", domain_tags=["pulsars"])
        mems = [
            # Stale + cross-domain
            _mem(1, summary="Old cosmology data", source_trust=0.50,
                 domain_tags=["cosmology"], timestamp=old_ts),
            # Fresh + correct domain + references hypothesis ID
            _mem(2, summary="Simulation based on h42 parameters", source_trust=0.50,
                 domain_tags=["pulsars"], timestamp=new_ts),
        ]
        result = detect_contamination(hyp, mems, embedder=DissimilarEmbedder())
        flag_types = {f["type"] for f in result["flags"]}
        assert "stale_evidence" in flag_types
        assert "cross_domain_contamination" in flag_types
        assert "circular_evidence" in flag_types
        assert result["total_penalty"] > 0

    def test_penalty_capped_at_max(self):
        # Create enough flags to exceed MAX_PENALTY
        hyp = _hyp(id="H99", title="A really long hypothesis title for testing circular detection")
        # 5 identical memories referencing hypothesis → circular + duplicate + monoculture
        mems = [
            _mem(
                i,
                summary=f"Simulation from h99 confirming a really long hypothesis title for testing circular detection",
                source_trust=0.50,
                domain_tags=["pulsars"],
            )
            for i in range(1, 6)
        ]
        result = detect_contamination(hyp, mems, embedder=FakeEmbedder(0.95))
        # Should have many flags but penalty capped
        assert result["total_penalty"] <= MAX_PENALTY
        assert result["total_penalty"] == MAX_PENALTY  # enough flags to hit cap

    def test_no_embedder_skips_duplicates(self):
        hyp = _hyp()
        mems = [_mem(1, summary="A"), _mem(2, summary="A")]
        result = detect_contamination(hyp, mems, embedder=None)
        flag_types = {f["type"] for f in result["flags"]}
        assert "duplicate_evidence" not in flag_types

    def test_context_domains_field_used(self):
        # hypothesis uses context_domains instead of domain_tags
        hyp = {"id": "H1", "title": "Test", "context_domains": ["sgra"]}
        mem = _mem(1, domain_tags=["cosmology"])
        result = detect_contamination(hyp, [mem])
        flag_types = {f["type"] for f in result["flags"]}
        assert "cross_domain_contamination" in flag_types


# ── Severity Constants Tests ─────────────────────────────────────────


class TestSeverityConstants:

    def test_duplicate_penalty_value(self):
        assert DUPLICATE_PENALTY == 0.10

    def test_circular_penalty_value(self):
        assert CIRCULAR_PENALTY == 0.25

    def test_monoculture_penalty_value(self):
        assert MONOCULTURE_PENALTY == 0.08

    def test_cross_domain_penalty_value(self):
        assert CROSS_DOMAIN_PENALTY == 0.05

    def test_stale_penalty_value(self):
        assert STALE_PENALTY == 0.03

    def test_max_penalty_value(self):
        assert MAX_PENALTY == 0.35

    def test_sim_threshold_value(self):
        assert DUPLICATE_SIM_THRESHOLD == 0.92

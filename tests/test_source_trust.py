"""Tests for source trust scoring (ADR-008).

Covers:
  - score_source_trust: single/multiple catalogs, payload_type, unknown sources
  - compute_evidence_trust_cap: no evidence, single, multiple, mixed tiers
  - _lookup_source: case-insensitive, substring, miss
"""

import pytest
from manatuabon.governance.source_trust import (
    score_source_trust,
    compute_evidence_trust_cap,
    _lookup_source,
)
from manatuabon.schema_constants import (
    TRUST_TIER_A,
    TRUST_TIER_B,
    TRUST_TIER_C,
    TRUST_TIER_D,
    TRUST_TIER_E,
    TRUST_TIER_F,
    SOURCE_TRUST_DEFAULT,
)


# ── score_source_trust ────────────────────────────────────────────────

class TestScoreSourceTrust:

    def test_unknown_source_returns_default(self):
        score, reason = score_source_trust(source_catalogs=["mystery_catalog"])
        assert score == SOURCE_TRUST_DEFAULT
        assert "no recognized" in reason

    def test_none_inputs_return_default(self):
        score, reason = score_source_trust()
        assert score == SOURCE_TRUST_DEFAULT

    def test_empty_catalogs_return_default(self):
        score, reason = score_source_trust(source_catalogs=[])
        assert score == SOURCE_TRUST_DEFAULT

    def test_single_peer_reviewed_catalog(self):
        score, _ = score_source_trust(source_catalogs=["gaia"])
        assert score == TRUST_TIER_A

    def test_single_archive_catalog(self):
        score, _ = score_source_trust(source_catalogs=["mast"])
        assert score == TRUST_TIER_B

    def test_single_preprint(self):
        score, _ = score_source_trust(source_catalogs=["arxiv"])
        assert score == TRUST_TIER_C

    def test_simulation_payload_type(self):
        score, _ = score_source_trust(payload_type="simulation_bundle_accretion_physics")
        assert score == TRUST_TIER_D

    def test_anomaly_derived(self):
        score, _ = score_source_trust(payload_type="gaia_panstarrs_anomaly")
        assert score == TRUST_TIER_E

    def test_best_source_wins_with_multiple(self):
        """If a bundle cites both arXiv and Gaia, trust the best one."""
        score, reason = score_source_trust(source_catalogs=["arxiv", "gaia"])
        assert score == TRUST_TIER_A
        assert "gaia" in reason.lower()

    def test_payload_type_supplements_catalogs(self):
        score, _ = score_source_trust(
            source_catalogs=["arxiv"],
            payload_type="gaia_snapshot",
        )
        assert score == TRUST_TIER_A  # gaia wins over arxiv

    def test_case_insensitive_matching(self):
        score, _ = score_source_trust(source_catalogs=["GAIA"])
        assert score == TRUST_TIER_A

    def test_real_world_bundle_source_catalogs(self):
        """Matches the format used by actual importers."""
        score, _ = score_source_trust(
            source_catalogs=["Manatuabon simulation_worker.py"]
        )
        assert score == TRUST_TIER_D

    def test_reason_includes_source_names(self):
        _, reason = score_source_trust(source_catalogs=["gaia", "arxiv"])
        assert "gaia" in reason.lower()
        assert "arxiv" in reason.lower()


# ── compute_evidence_trust_cap ────────────────────────────────────────

class TestComputeEvidenceTrustCap:

    def test_no_evidence_returns_default(self):
        cap, reason = compute_evidence_trust_cap([])
        assert cap == SOURCE_TRUST_DEFAULT
        assert "no linked" in reason

    def test_single_source_returns_that_trust(self):
        cap, reason = compute_evidence_trust_cap([TRUST_TIER_A])
        assert cap == TRUST_TIER_A
        assert "single source" in reason

    def test_two_same_tier_returns_same(self):
        cap, _ = compute_evidence_trust_cap([TRUST_TIER_B, TRUST_TIER_B])
        assert cap == TRUST_TIER_B

    def test_mixed_tiers_returns_mean(self):
        cap, reason = compute_evidence_trust_cap([TRUST_TIER_A, TRUST_TIER_C])
        expected = round((TRUST_TIER_A + TRUST_TIER_C) / 2, 3)
        assert cap == expected
        assert "2 sources" in reason

    def test_many_sources_corroboration(self):
        scores = [TRUST_TIER_A, TRUST_TIER_B, TRUST_TIER_C]
        cap, reason = compute_evidence_trust_cap(scores)
        expected = round(sum(scores) / len(scores), 3)
        assert cap == expected
        assert "3 sources" in reason

    def test_all_low_trust_stays_low(self):
        cap, _ = compute_evidence_trust_cap([TRUST_TIER_F, TRUST_TIER_F])
        assert cap == TRUST_TIER_F

    def test_cap_never_exceeds_one(self):
        cap, _ = compute_evidence_trust_cap([1.0, 1.0, 1.0])
        assert cap <= 1.0

    def test_cap_never_below_zero(self):
        cap, _ = compute_evidence_trust_cap([0.0])
        assert cap >= 0.0


# ── _lookup_source (internal) ─────────────────────────────────────────

class TestLookupSource:

    def test_exact_match(self):
        assert _lookup_source("gaia") == TRUST_TIER_A

    def test_case_insensitive(self):
        assert _lookup_source("ARXIV") == TRUST_TIER_C

    def test_substring_match(self):
        assert _lookup_source("simulation_worker.py") == TRUST_TIER_D

    def test_no_match_returns_none(self):
        assert _lookup_source("completely_unknown") is None

    def test_whitespace_stripped(self):
        assert _lookup_source("  gaia  ") == TRUST_TIER_A

    def test_partial_catalog_match(self):
        """'fermi_lat' contains 'fermi' — should match Tier B."""
        result = _lookup_source("fermi_lat")
        assert result == TRUST_TIER_B

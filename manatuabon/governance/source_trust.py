"""Source trust scoring for Manatuabon memories (ADR-008).

Computes a trust score (0.0–1.0) for each ingested memory based on its data
provenance.  The score propagates to hypothesis confidence via evidence-trust
capping in the council scoring engine.

Design:
  - Lookup-based: matches bundle metadata against SOURCE_TRUST_REGISTRY
  - Deterministic: no network, no LLM, no side effects
  - Conservative: unknown sources default to TRUST_TIER_F (0.30)
"""

from __future__ import annotations

import statistics
from manatuabon.schema_constants import (
    SOURCE_TRUST_REGISTRY,
    SOURCE_TRUST_DEFAULT,
)


def score_source_trust(
    source_catalogs: list[str] | None = None,
    payload_type: str | None = None,
) -> tuple[float, str]:
    """Derive a source trust score from bundle metadata.

    Args:
        source_catalogs: List of source identifiers from the bundle
            (e.g. ["Gaia DR3", "arXiv"]).
        payload_type: The payload_type field from the bundle
            (e.g. "arxiv_snapshot_query", "simulation_bundle_accretion_physics").

    Returns:
        (trust_score, reason) — trust_score clamped to [0.0, 1.0].
    """
    matched: list[tuple[str, float]] = []

    # Match source_catalogs entries against registry
    if source_catalogs:
        for catalog in source_catalogs:
            trust = _lookup_source(catalog)
            if trust is not None:
                matched.append((catalog, trust))

    # Match payload_type against registry
    if payload_type:
        trust = _lookup_source(payload_type)
        if trust is not None:
            matched.append((payload_type, trust))

    if not matched:
        return SOURCE_TRUST_DEFAULT, "no recognized source metadata"

    # Best source wins (scientific data is as good as its best provenance)
    best_name, best_trust = max(matched, key=lambda x: x[1])
    names = ", ".join(f"{n} ({t:.2f})" for n, t in matched)
    return best_trust, f"source trust from: {names}; best: {best_name}"


def compute_evidence_trust_cap(
    source_trust_scores: list[float],
) -> tuple[float, str]:
    """Compute the evidence-trust ceiling for a hypothesis (ADR-008 §3).

    Args:
        source_trust_scores: List of source_trust values from linked memories.

    Returns:
        (cap, reason) — the maximum effective confidence for the hypothesis.

    Rules:
        - No evidence → cap = SOURCE_TRUST_DEFAULT (maximum doubt)
        - Single source → cap = that source's trust (no corroboration)
        - Multiple sources → cap = mean(scores) (corroboration rewarded)
    """
    if not source_trust_scores:
        return SOURCE_TRUST_DEFAULT, "no linked evidence"

    if len(source_trust_scores) == 1:
        cap = source_trust_scores[0]
        return cap, f"single source evidence (trust={cap:.2f})"

    cap = round(statistics.mean(source_trust_scores), 3)
    n = len(source_trust_scores)
    lo = min(source_trust_scores)
    hi = max(source_trust_scores)
    return cap, f"{n} sources, mean trust={cap:.3f} (range {lo:.2f}–{hi:.2f})"


# ── Internal ──────────────────────────────────────────────────────────

def _lookup_source(identifier: str) -> float | None:
    """Case-insensitive partial match against SOURCE_TRUST_REGISTRY."""
    normed = identifier.lower().strip()

    # Direct key hit
    for key, trust in SOURCE_TRUST_REGISTRY.items():
        if key.lower() == normed:
            return trust

    # Substring match — e.g. "Manatuabon simulation_worker.py" contains "simulation_worker"
    for key, trust in SOURCE_TRUST_REGISTRY.items():
        if key.lower() in normed or normed in key.lower():
            return trust

    return None

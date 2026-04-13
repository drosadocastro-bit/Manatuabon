"""Evidence contamination detector for Manatuabon hypotheses (ADR-009).

Analyzes linked evidence for structural quality problems that can inflate
hypothesis confidence.  Runs during council review to produce contamination
flags and an evidence integrity penalty.

Detection categories:
  - duplicate_evidence     : near-identical memories (cosine sim >= threshold)
  - circular_evidence      : memory generated from the hypothesis it supports
  - single_source_monoculture : all evidence from a single source type/tier
  - cross_domain_contamination : evidence with no domain overlap to hypothesis
  - stale_evidence         : old data with no fresh corroboration

Design:
  - Deterministic: no LLM, no network
  - Conservative: penalty capped at MAX_PENALTY (0.35)
  - Auditable: every flag includes a human-readable reason
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

log = logging.getLogger("manatuabon.council")

# ── Severity weights (ADR-009 §1) ────────────────────────────────────

DUPLICATE_PENALTY = 0.10        # per duplicate pair
CIRCULAR_PENALTY = 0.25         # per circular link
MONOCULTURE_PENALTY = 0.08      # once, if all evidence is same source type
CROSS_DOMAIN_PENALTY = 0.05     # per memory with no domain overlap
STALE_PENALTY = 0.03            # per stale memory

MAX_PENALTY = 0.35              # absolute cap on total penalty

DUPLICATE_SIM_THRESHOLD = 0.92  # cosine similarity to count as duplicate
STALE_DAYS = 180                # memories older than this are "stale"


def detect_contamination(
    hypothesis: dict,
    linked_memories: list[dict],
    embedder=None,
) -> dict:
    """Detect evidence quality problems for a hypothesis.

    Args:
        hypothesis: The hypothesis dict (must have 'id', 'domain_tags').
        linked_memories: List of memory dicts from get_memories_by_ids().
            Each must have keys: id, summary, source_trust, domain_tags,
            timestamp, supports_hypothesis, challenges_hypothesis.
        embedder: Optional EmbeddingSimilarity instance for duplicate detection.
            If None, duplicate detection is skipped (graceful degradation).

    Returns:
        Dict with keys:
          flags: list of {type, severity, reason, memory_ids}
          total_penalty: float (clamped to [0.0, MAX_PENALTY])
          memory_count: int
    """
    flags: list[dict] = []

    if not linked_memories:
        return {"flags": [], "total_penalty": 0.0, "memory_count": 0}

    # Run each detector
    flags.extend(_detect_duplicates(linked_memories, embedder))
    flags.extend(_detect_circular(hypothesis, linked_memories))
    flags.extend(_detect_monoculture(linked_memories))
    flags.extend(_detect_cross_domain(hypothesis, linked_memories))
    flags.extend(_detect_stale(linked_memories))

    total = sum(f["severity"] for f in flags)
    clamped = round(min(total, MAX_PENALTY), 3)

    return {
        "flags": flags,
        "total_penalty": clamped,
        "memory_count": len(linked_memories),
    }


# ── Duplicate evidence ───────────────────────────────────────────────

def _detect_duplicates(
    memories: list[dict],
    embedder,
) -> list[dict]:
    """Flag near-identical memory pairs (cosine sim >= threshold)."""
    if embedder is None or len(memories) < 2:
        return []

    flags = []
    seen_pairs: set[tuple[int, int]] = set()

    for i, m_a in enumerate(memories):
        for j, m_b in enumerate(memories):
            if j <= i:
                continue
            pair = (m_a["id"], m_b["id"])
            if pair in seen_pairs:
                continue
            seen_pairs.add(pair)

            text_a = m_a.get("summary", "")
            text_b = m_b.get("summary", "")
            if not text_a or not text_b:
                continue

            sim = embedder.text_similarity(text_a, text_b)
            if sim >= DUPLICATE_SIM_THRESHOLD:
                flags.append({
                    "type": "duplicate_evidence",
                    "severity": DUPLICATE_PENALTY,
                    "reason": (
                        f"Memories #{m_a['id']} and #{m_b['id']} are near-identical "
                        f"(cosine sim={sim:.3f} >= {DUPLICATE_SIM_THRESHOLD})"
                    ),
                    "memory_ids": [m_a["id"], m_b["id"]],
                })

    return flags


# ── Circular evidence ────────────────────────────────────────────────

def _detect_circular(
    hypothesis: dict,
    memories: list[dict],
) -> list[dict]:
    """Flag memories whose content references its own hypothesis ID/title."""
    hyp_id = str(hypothesis.get("id", "")).lower().strip()
    hyp_title = (hypothesis.get("title") or "").lower().strip()
    flags = []

    if not hyp_id:
        return []

    for mem in memories:
        content = (mem.get("summary") or "").lower()
        if not content:
            continue

        # Check if the memory was generated FROM this hypothesis
        # (e.g., simulation runs seeded by hypothesis parameters)
        is_circular = False

        # Direct ID reference in content — strong signal of derivation
        if hyp_id in content:
            is_circular = True

        # Title substring match (min 15 chars to avoid false positives)
        if not is_circular and hyp_title and len(hyp_title) >= 15:
            if hyp_title in content:
                is_circular = True

        if is_circular:
            flags.append({
                "type": "circular_evidence",
                "severity": CIRCULAR_PENALTY,
                "reason": (
                    f"Memory #{mem['id']} references hypothesis "
                    f"'{hyp_id}' in its content — possible circular evidence"
                ),
                "memory_ids": [mem["id"]],
            })

    return flags


# ── Single-source monoculture ────────────────────────────────────────

def _detect_monoculture(memories: list[dict]) -> list[dict]:
    """Flag when all evidence comes from the same source tier and type."""
    if len(memories) < 2:
        return []

    trust_scores = {m.get("source_trust", 0.30) for m in memories}
    # Count unique "source types" by trust tier — a coarse proxy
    # for diverse provenance when we don't have explicit source labels
    if len(trust_scores) > 1:
        return []  # At least two different tiers → not monoculture

    # Also check domain diversity — if memories span multiple domains,
    # that's a different kind of diversity
    all_domains: set[str] = set()
    for m in memories:
        for d in (m.get("domain_tags") or []):
            all_domains.add(d)

    if len(all_domains) > 2:
        return []  # Diverse domains → not monoculture

    return [{
        "type": "single_source_monoculture",
        "severity": MONOCULTURE_PENALTY,
        "reason": (
            f"All {len(memories)} linked memories share trust tier "
            f"{list(trust_scores)[0]:.2f} with <= 2 domain types — "
            f"evidence lacks source diversity"
        ),
        "memory_ids": [m["id"] for m in memories],
    }]


# ── Cross-domain contamination ───────────────────────────────────────

def _detect_cross_domain(
    hypothesis: dict,
    memories: list[dict],
) -> list[dict]:
    """Flag memories whose domains don't overlap with the hypothesis."""
    hyp_domains = set(hypothesis.get("domain_tags") or hypothesis.get("context_domains") or [])
    if not hyp_domains:
        return []  # No declared domains → can't check overlap

    flags = []
    for mem in memories:
        mem_domains = set(mem.get("domain_tags") or [])
        if not mem_domains:
            continue  # Untagged memory — benefit of the doubt
        if not mem_domains & hyp_domains:
            flags.append({
                "type": "cross_domain_contamination",
                "severity": CROSS_DOMAIN_PENALTY,
                "reason": (
                    f"Memory #{mem['id']} domains {sorted(mem_domains)} have no overlap "
                    f"with hypothesis domains {sorted(hyp_domains)}"
                ),
                "memory_ids": [mem["id"]],
            })

    return flags


# ── Stale evidence ───────────────────────────────────────────────────

def _detect_stale(memories: list[dict]) -> list[dict]:
    """Flag memories older than STALE_DAYS with no newer corroboration."""
    if not memories:
        return []

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    cutoff = now - timedelta(days=STALE_DAYS)

    # Find the newest memory timestamp as a reference
    newest_ts = None
    for m in memories:
        ts = _parse_ts(m.get("timestamp"))
        if ts and (newest_ts is None or ts > newest_ts):
            newest_ts = ts

    flags = []
    for mem in memories:
        ts = _parse_ts(mem.get("timestamp"))
        if ts is None:
            continue
        if ts < cutoff:
            # Only flag if there IS newer evidence (otherwise ALL evidence
            # is old, which is a monoculture problem, not a staleness problem)
            if newest_ts and newest_ts > cutoff:
                flags.append({
                    "type": "stale_evidence",
                    "severity": STALE_PENALTY,
                    "reason": (
                        f"Memory #{mem['id']} is from {ts.date()} "
                        f"(>{STALE_DAYS} days old) while newer evidence exists"
                    ),
                    "memory_ids": [mem["id"]],
                })

    return flags


def _parse_ts(raw) -> datetime | None:
    """Parse ISO timestamp, returning None on failure."""
    if not raw:
        return None
    try:
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00").replace("+00:00", ""))
    except (ValueError, TypeError):
        return None

# ADR-008: Source Trust Scoring (Epistemic Doubt)

**Status:** Accepted  
**Date:** April 13, 2026  
**Authors:** Danny + Nova  
**Supersedes:** None  
**Related:** ADR-005 (confidence decay), ADR-007 (zero-trust ingestion)

---

## Context

Manatuabon's hypothesis pipeline currently scores confidence based on:

1. **LLM-derived significance** at ingestion (format bonuses, entity count)
2. **Council-scored dimensions** at review (coherence, evidence_support, testability, novelty)
3. **Time-based decay** post-review (3% per 30 days, floor 0.10)

None of these layers evaluate **the quality or trustworthiness of the underlying
data sources**. A hypothesis built on a single unverified arXiv pre-print receives
the same treatment as one corroborated by Gaia DR3 and NANOGrav.

This creates a blind spot: the system can be highly confident in conclusions
that rest on weak or potentially contaminated inputs.

### Problem Statement

> "My data is correct by default" is not how science works.

Real astrophysics requires:
- Source provenance tracking
- Trust differentiation by catalog/instrument
- Corroboration requirements (independent observations)
- Confidence capping based on weakest critical evidence

---

## Decision

Introduce a **source trust scoring layer** with three components:

### 1. Source Trust Registry (`SOURCE_TRUST_TIERS`)

Each data source gets a default trust score (0.0–1.0) based on provenance:

| Tier | Trust | Sources | Rationale |
|------|-------|---------|-----------|
| A — Peer-reviewed catalog | 0.90 | Gaia DR3, NANOGrav, SDSS DR17, GraceDB | Multi-pipeline, peer-reviewed |
| B — Institutional archive | 0.75 | MAST/JWST, Fermi LAT, MAXI | Calibrated but single-instrument |
| C — Pre-print / unreviewed | 0.60 | arXiv snapshots | Not yet peer-reviewed |
| D — Simulation output | 0.50 | Manatuabon simulation_worker | Model-dependent, synthetic |
| E — Cross-match / derived | 0.45 | Anomaly detectors, cross-correlator | Derived from other sources |
| F — User-submitted / unknown | 0.30 | Manual inbox drops, unknown format | Unverified provenance |

### 2. Memory-Level Source Trust

Each memory gets a `source_trust` score (0.0–1.0) computed at ingestion:

- Derived from the bundle's `source_catalogs` field or `payload_type`
- If multiple sources: `source_trust = max(individual_trust_scores)`
- If no source metadata: defaults to Tier F (0.30)
- Stored as a new column in the `memories` table

### 3. Hypothesis Confidence Capping

At council decision time, after the scoring engine computes `final_score`:

```
effective_confidence = min(final_score, evidence_trust_cap)
```

Where `evidence_trust_cap` is derived from the hypothesis's linked evidence:

- Gather all `approved` memory link proposals for the hypothesis
- Look up each memory's `source_trust`
- `evidence_trust_cap = mean(source_trust_scores)` if ≥ 2 sources
- `evidence_trust_cap = min(source_trust_scores)` if only 1 source
- If no linked evidence: `evidence_trust_cap = 0.30` (maximum doubt)

This means a hypothesis can never be more confident than its evidence warrants.

---

## Consequences

### Positive

- Hypotheses built on weak evidence get naturally lower confidence
- System explicitly tracks WHERE its knowledge comes from
- Corroboration across multiple sources is rewarded
- Single-source hypotheses are structurally limited
- Aligns with Governance §1: "Evidence over fluency"

### Negative

- Existing memories lack `source_trust` — requires backfill migration
- Source trust tiers need periodic review as new catalogs are added
- Adds one more column to `memories` table

### Migration

- Add `source_trust REAL DEFAULT 0.30` column to `memories` table
- Backfill existing memories using `payload_type` / `concept_tags` heuristic
- New memories get `source_trust` at ingestion time

---

## Compliance

- **ADR-002**: No queue table changes
- **ADR-003**: Offline-only — no network calls
- **ADR-005**: Confidence decay operates on effective_confidence
- **ADR-007**: Ingestion guard still validates at boundary; source trust is a downstream enrichment
- **GOVERNANCE.md §13**: This is a structural change to confidence scoring; documented here per governance requirement

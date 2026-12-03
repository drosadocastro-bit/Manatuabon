# ADR-004: Council Reviewer Count and Composition

## Status
Superseded (December 2026): the hypothesis engine, including this component, was removed. Kept as a historical record.

## Date
2026-04-12

## Context
The hypothesis council is the governance gate for every hypothesis in
Manatuabon.  A hypothesis cannot be accepted, rejected, or revised without
passing through the council pipeline.  The original design (Phase 7) used
three LLM-based agents: Skeptic, Archivist, and Judge.  Over Phases 8–14 the
council grew to **six reviewers** plus two pre-processing stages.

Key tensions:

- **Too few reviewers** → groupthink, missed failure modes, rubber-stamping.
- **Too many reviewers** → latency, token cost, contradicting verdicts that
  paralyse decisions.
- **All LLM-based** → hallucination risk amplified (hallucination × N).
- **All rule-based** → can't evaluate nuance, metaphor, or narrative quality.

The system runs offline-first on a single machine (Nemotron 30B via vLLM),
so per-review latency matters: each LLM call costs ~2–8 seconds of GPU time.

## Decision
Use a **hybrid council of 6 specialised reviewers** plus 2 pre-processing
gates, arranged in a fixed sequential pipeline:

```
Hypothesis → Normalizer → Auto-reject gate
           → Skeptic (LLM)
           → Archivist (LLM + embeddings)
           → Evidence Reviewer (deterministic)
           → Quant Reviewer (deterministic)
           → Judge (LLM, Claude fallback)
           → Reflection (LLM, advisory only)
           → Final Decision
```

### Reviewer Roles

| # | Agent | Engine | Responsibility |
|---|---|---|---|
| 1 | Skeptic | Nemotron (local) | Attempts to falsify; challenges coherence |
| 2 | Archivist | Nemotron + MiniLM | Checks for duplicate/overlapping hypotheses via embedding similarity |
| 3 | Evidence Reviewer | Deterministic | Classifies evidence into Tier A (direct), B (contextual), C (speculative); caps decisions by tier |
| 4 | Quant Reviewer | Deterministic | Validates numerical claims, unit consistency, physics constraints |
| 5 | Judge | Claude (fallback: Nemotron) | Renders final verdict using all prior reviewer inputs |
| 6 | Reflection | Nemotron (local) | Advisory pass for borderline/held cases only; does not override Judge |

### Pre-Processing Gates

| Gate | Logic | Effect |
|---|---|---|
| Normalizer | Schema enforcement | Cleans and standardises input fields |
| Auto-reject | Confidence < 0.15 | Hard rejection without full council review |

### Design Constraints

- **Three LLM reviewers** (Skeptic, Archivist, Judge) provide qualitative
  assessment; kept to three to bound latency at ~6–24 seconds total.
- **Two deterministic reviewers** (Evidence, Quant) provide reproducible,
  auditable checks immune to hallucination.
- **Reflection is advisory only** — it cannot override the Judge. This
  prevents infinite re-evaluation loops.
- **Pipeline is sequential** — each reviewer sees the output of all prior
  reviewers, building cumulative evidence.

## Alternatives Considered

### Three-agent council (original design)
- Pros: Faster, simpler
- Cons: No deterministic evidence tier classification; Quant errors went
  unchecked; no deduplication
- Rejected: Insufficient coverage for safety-critical astrophysics claims

### Parallel independent voting (N agents vote, majority wins)
- Pros: Simple aggregation, fault-tolerant
- Cons: LLMs tend to agree on plausible-sounding nonsense; no specialisation;
  no cumulative evidence building
- Rejected: Independent votes don't compound evidence the way sequential
  review does

### Single powerful model (Claude Opus or GPT-4 as sole reviewer)
- Pros: Fewest API calls, strongest reasoning
- Cons: Single point of failure; violates offline-first mandate; no
  deterministic cross-check; cost prohibitive at scale
- Rejected: Contradicts FORCE_OFFLINE and hallucination defence principles

### Nine-agent council with meta-reviewer
- Pros: Maximum coverage
- Cons: 30+ seconds latency per hypothesis; token cost excessive; diminishing
  returns past 6 reviewers
- Rejected: Over-engineering for current hypothesis volume (~20 active)

## Consequences
- Each hypothesis receives 4–6 distinct reviewer assessments before decision
- Deterministic reviewers catch numerical errors that LLMs miss
- Evidence tier classification provides auditable, reproducible scoring
- Pipeline latency is bounded at ~6–24 seconds (offline) or ~8–30 seconds
  (with Claude Judge fallback)
- Adding a 7th reviewer requires updating the pipeline in `hypothesis_council.py`
  and this ADR

## Governance Impact
This decision directly implements GOVERNANCE.md §4 (Council Authority) and §5
(Evidence Standards).  The Evidence Reviewer's tier classification enforces the
governance-mandated evidence quality gates.  Any change to reviewer count or
roles must be reviewed against full governance charter.

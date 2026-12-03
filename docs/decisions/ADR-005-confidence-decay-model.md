# ADR-005: Confidence Decay Model

## Status
Superseded (December 2026): the hypothesis engine, including this component, was removed. Kept as a historical record.

## Date
2026-04-12

## Context
Hypotheses in Manatuabon carry a confidence score (0.0–1.0) that reflects
current evidential support.  Without a decay mechanism, a hypothesis that was
well-supported in 2022 but has received no new evidence since then retains the
same confidence as one actively accumulating evidence today.  This creates a
stale-but-confident failure mode where the system presents outdated conclusions
with unwarranted certainty.

Requirements:

- Hypotheses with no new evidence should **gradually** lose confidence
- Decay must be **auditable** (every change logged)
- Hypotheses must **never fully die** from decay alone — only explicit council
  rejection can terminate a hypothesis
- Recent evidence should provide **immunity** from decay
- Closed hypotheses (accepted, rejected, merged) must be excluded

## Decision
Use **exponential time-decay with a floor** applied by the
`ConfidenceDecayWorker` on a daily schedule.

### Formula

$$\text{new\_confidence} = \text{current\_confidence} \times (1 - r)^{p}$$

Where:
- $r$ = `DECAY_RATE_PER_PERIOD` = **0.03** (3% per period)
- $p$ = `days_since_last_evidence / DECAY_PERIOD_DAYS`
- `DECAY_PERIOD_DAYS` = **30 days**
- Result is clamped to $[\text{DECAY\_FLOOR},\; 1.0]$

### Parameters

| Constant | Value | Rationale |
|---|---|---|
| `DECAY_PERIOD_DAYS` | 30 | Monthly granularity matches astrophysics publication cadence |
| `DECAY_RATE_PER_PERIOD` | 0.03 | 3% per month is gentle — a hypothesis loses ~17% over 6 months of silence |
| `DECAY_FLOOR` | 0.10 | 10% floor ensures hypotheses remain visible for potential revival |
| `GRACE_DAYS` | 60 | 2-month immunity window — new Tier A evidence resets the clock |

### Decay Examples

| Time Without Evidence | Confidence Retained | Loss |
|---|---|---|
| 30 days (1 period) | 97.0% | 3.0% |
| 90 days (3 periods) | 91.3% | 8.7% |
| 180 days (6 periods) | 83.5% | 16.5% |
| 365 days (12 periods) | 69.4% | 30.6% |
| 730 days (24 periods) | 48.1% | 51.9% |

All values clamp at floor (10%).

### Exclusions

Decay is **never applied** to hypotheses with:
- Status in `{accepted, rejected, rejected_auto, merged}`
- Tier A evidence added within `GRACE_DAYS` (60 days)

### Audit Trail

Every decay event is logged to `confidence_decay_log`:
```
(hypothesis_id, old_confidence, new_confidence, periods_elapsed,
 days_since_evidence, applied_at)
```

## Alternatives Considered

### Linear decay (fixed amount per period)
- Formula: `confidence -= 0.05 per month`
- Pros: Simple, predictable
- Cons: Destroys low-confidence hypotheses too fast (0.30 → 0.00 in 6 months);
  high-confidence ones barely affected
- Rejected: Exponential decay affects all hypotheses proportionally

### Step-function decay (binary: fresh vs. stale)
- Formula: If no evidence in 90 days, confidence = 0.20
- Pros: Dead simple
- Cons: No gradual signal; hypothesis jumps from confident to nearly dead
  overnight; no audit granularity
- Rejected: Violates "gradual, reversible" principle

### No decay (rely on council revision only)
- Pros: No additional mechanism to maintain
- Cons: Council only reviews hypotheses when triggered; stale hypotheses
  accumulate silently; confidence becomes a historical artifact, not a
  current assessment
- Rejected: Defeats the purpose of confidence as a live signal

### Bayesian decay (update with null-evidence prior)
- Formula: Posterior confidence given "no new evidence arrived"
- Pros: Mathematically principled
- Cons: Requires specifying a prior over evidence arrival rate per domain;
  over-engineering for the current hypothesis count (~20)
- Rejected: Exponential decay approximates the Bayesian result with far less
  complexity; can revisit if hypothesis volume exceeds 100

## Consequences
- System automatically identifies hypotheses losing relevance
- Confidence scores remain **current assessments**, not historical snapshots
- Hypotheses can recover: a single Tier A evidence upload restarts the grace
  period, and future council review can increase confidence
- The decay log provides a complete audit trail for governance review
- Parameter tuning requires updating constants in `confidence_decay.py` and
  this ADR

## Governance Impact
Implements GOVERNANCE.md §8 (Confidence Integrity).  Decay is a maintenance
mechanism, not a verdict — only the council can reject a hypothesis.  The
0.10 floor ensures that decayed hypotheses remain eligible for council
re-evaluation.  Any change to decay parameters must be recorded here.

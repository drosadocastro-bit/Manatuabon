# Manatuabon — AI Debt Remediation Plan

> **December 2026:** the hypothesis engine (LLM ingest linking, council, revision loop, confidence decay, evidence requests) was removed. Sections about hypotheses and the council are historical.

**Status:** Active  
**Date:** April 14, 2026  
**Owner:** Danny + Copilot  
**Review Cadence:** Monthly sweep

---

## What Is AI Debt?

AI debt is technical debt created or amplified by AI-assisted development:
- Code generated faster than it can be reviewed
- Patterns duplicated across files without shared abstractions
- Decisions made in-context but never recorded
- Tests that look complete but miss real coverage
- Architecture that grew without a plan

Manatuabon is a personal research system treated as production-grade.
This plan tracks known debt and prioritizes remediation.

---

## Debt Inventory

### D1: Test Architecture Debt

**Severity:** HIGH  
**Status:** ✅ Fully Remediated (R1.1–R1.5 complete)  
**Found:** April 11, 2026

| Issue | Detail |
|---|---|
| ~~11 of 36 test files use script-style `check()`~~ | **Fixed** — all 7 script-style files converted to `def test_*()` |
| No shared test fixtures | **Fixed** — `conftest.py` expanded with 8 shared fixtures/classes; 8 test files refactored |
| ~~No integration tests~~ | **Fixed** — `test_integration_ingest_council.py` covers full flow (11 tests) |
| Encoding bugs on Windows | **Fixed** — AST audit of all `.py` files; `agent_worker.py` and `mission_worker.py` corrected |

**Remediation:**

- [x] R1.1: Convert all `check()` scripts to `def test_*()` — 7 files, 162 tests (Phase 19)
- [x] R1.2: Create `tests/conftest.py` with `tmp_db`, `mock_memory` fixtures (Phase 33 — 8 fixtures/classes, 8 test files deduped)
- [x] R1.3: Add one integration test: ingest bundle → council review → decision (Phase 32 — 11 tests)
- [x] R1.4: Audit all `open()` calls for explicit `encoding="utf-8"` (Phase 33 — 2 fixes: agent_worker.py, mission_worker.py)
- [x] R1.5: Add pytest to pre-commit hook (Phase 34 — `.pre-commit-config.yaml` + CI migrated to pytest)

**Verification:** `python -m pytest -v` — 487 passed, 0 failed (2 skipped: test_sql_agent, test_anthropic — external APIs).

---

### D2: Schema Drift Debt

**Severity:** HIGH  
**Status:** ✅ Resolved (Phase 22)  
**Found:** April 10, 2026 | Fixed: radio_queue + simulations aligned  
**Resolved:** April 12, 2026

| Issue | Detail |
|---|---|
| Workers built independently | Each worker assumed its own schema conventions |
| Status inconsistency | `completed` vs `done` across tables |
| Missing columns | `radio_queue` lacked `attempts`/`last_run` |
| No schema contract | Column names/types not enforced by a shared definition |

**Remediation (done):**

- [x] R2.1: Add `attempts`/`last_run` to radio_queue and simulations
- [x] R2.2: Normalize status values to `done` everywhere
- [x] R2.3: Add migration logic in `db_init.py`

**Remediation (remaining → completed Phase 22):**

- [x] R2.4: Define schema contract as Python constants — `schema_constants.py` (Phase 22)
- [x] R2.5: Schema validation test — `test_schema_contract.py`, 20 tests (Phase 22)
- [x] R2.6: Document table schemas in ADR-002 — updated with full catalog (Phase 22)
- [x] R2.7: Fix `dequeue_simulation()` using `'processing'` instead of `'running'` (Phase 22)

---

### D3: Decision Amnesia

**Severity:** MEDIUM  
**Status:** ✅ Resolved (Phase 21)  
**Found:** April 11, 2026  
**Resolved:** April 12, 2026

| Issue | Detail |
|---|---|
| No ADRs | Zero architecture decision records |
| No record of "why" | Why exponential confidence decay? Why 3 council reviewers? Why FORCE_OFFLINE? |
| Re-debating decisions | Same questions arise across sessions |

**Remediation:**

- [x] R3.1: Create `docs/decisions/` with initial ADRs (see Seed ADRs below) — Phase 18
- [x] R3.2: ADR-001: Modularization decision — Phase 18
- [x] R3.3: ADR-002: Queue schema contract — Phase 18
- [x] R3.4: ADR-003: Offline-first architecture — Phase 18
- [x] R3.5: ADR-004: Council reviewer count and composition — Phase 21
- [x] R3.6: ADR-005: Confidence decay model (exponential + floor) — Phase 21
- [x] R3.7: Going forward, write an ADR for any non-obvious decision

---

### D4: Worker Inconsistency

**Severity:** MEDIUM  
**Status:** ✅ Resolved (Phase 20)  
**Found:** April 11, 2026  
**Resolved:** June 10, 2025

| Issue | Detail |
|---|---|
| 5+ workers with no shared base class | Duplicated polling, retry, status update logic |
| Different retry strategies | mast=3, radio=1, simulation=0, transient=N/A |
| Different logging formats | Inconsistent structured logging |
| Different poll intervals | Hardcoded magic numbers |

**Remediation:**

- [x] R4.1: Create `BaseWorker` ABC with shared poll/retry/status contract → `base_worker.py`
- [x] R4.2: Migrate mast_worker as first adopter → `MastWorker(BaseWorker)` with dynamic sleep, MAX_RETRIES constant
- [x] R4.3: Migrate remaining workers incrementally → all 8 workers now inherit BaseWorker
- [x] R4.4: Test base class independently → `test_base_worker.py` (23 tests)
- [x] R4.5: Document worker contract (inline docstrings + BaseWorker ABC is self-documenting)

**Migration summary (8 workers):**

| Worker | Class | Notes |
|---|---|---|
| mast_worker | `MastWorker` | Converted from procedural; dynamic sleep loop override; `process_target` backward-compat alias |
| radio_worker | `RadioWorker` | Converted from procedural; `process_queue` backward-compat wrapper |
| transient_worker | `TransientWorker` | Added `run_once()` delegating to `run_cycle()`; fixed missing `from pathlib import Path` |
| mission_worker | `MissionWorker` | Uses BaseWorker loop; MemoryManager kept |
| simulation_worker | `SimulationWorker` | `_conn()` → `get_db_conn()`; `drop_bundle` renamed to `drop_simulation_bundle` |
| confidence_decay | `ConfidenceDecayWorker` | `_open()` uses `get_db_conn()`; removed duplicate loop |
| galactic_center_monitor | `GalacticCenterMonitor` | No DB; uses BaseWorker loop; removed duplicate loop |
| vela_glitch_watch | `VelaGlitchWatch` | No DB; custom loop override (24h sleep after verdict) |

---

### D5: Monolith Debt

**Severity:** MEDIUM  
**Status:** ✅ Resolved (M1-M7 complete — Phase 23-24)  
**Found:** April 11, 2026

| Issue | Detail |
|---|---|
| `manatuabon_agent.py` = ~~2,685~~ 124 lines | Re-export wrapper + main() only |
| All files in root directory | Package structure created |
| Circular dependency risk | Agent imports bridge, bridge imports agent |
| 15+ importers duplicating patterns | No base class or shared utilities |

**Remediation:**

- [x] R5.1a: M1 — Package skeleton (`manatuabon/`, `manatuabon/workers/`, `PROJECT_ROOT`, `schema_constants`)
- [x] R5.1b: M4 — Workers extracted (`mast`, `radio`, `transient`, `mission`, `simulation` → `manatuabon/workers/`)
- [x] R5.1c: M2 — All 5 classes extracted to `manatuabon/core/` (MemoryManager, IngestAgent, ConsolidateAgent, NemotronClient, AgentLog)
- [x] R5.1d: M3 — Governance extracted (`hypothesis_council`, `evidence_hunter`, `confidence_decay`, `hypothesis_revision_loop` → `manatuabon/governance/`; `galactic_center_monitor`, `vela_glitch_watch` → `manatuabon/monitors/`)
- [x] R5.1e: M5 — Fetchers + importers extracted (3 fetchers → `manatuabon/fetchers/`, 13 importers → `manatuabon/importers/`, 5 anomaly workers → `manatuabon/importers/anomaly/`)
- [x] R5.1f: M6 — Bridge + DB + MCP + Graph extracted (`manatuabon/bridge/`, `manatuabon/db/`, `manatuabon/mcp/`, + council_graph/graph_state → `manatuabon/governance/`, agent_worker → `manatuabon/workers/`)
- [x] R5.1g: M7 — Test consolidation → `tests/` (39 test files, conftest.py, 6 path-dependent files fixed)
- [x] R5.2: No root-level .py file exceeds 500 lines after split (Phase 34 — 5 bloated wrappers trimmed: hypothesis_council 1469→16, evidence_hunter 703→4, galactic_center_monitor 673→10, vela_glitch_watch 561→10, hypothesis_revision_loop 530→10)
- [x] R5.3: Backward-compatible re-export wrappers during migration

---

### D6: Prompt/Instruction Drift

**Severity:** LOW  
**Status:** ✅ Resolved (Phase 22)  
**Found:** April 11, 2026  
**Resolved:** April 12, 2026

| Issue | Detail |
|---|---|
| Copilot instructions are static | Don't reflect new constraints (chat validation, queue alignment) |
| No per-module instructions | No `.instructions.md` for specific areas |
| No skills until today | Agent had no structured workflows |

**Remediation:**

- [x] R6.1: Create 5 adapted agent skills in `skills/` — Phase 18
- [x] R6.2: Update Copilot instructions to reference skills and current architecture — Phase 22
- [x] R6.3: Review instructions quarterly or after major phases — Phase 22 (post D1–D4, D7, D2)

---

### D7: Error Response Inconsistency

**Severity:** LOW  
**Status:** ✅ Resolved (Phase 21)  
**Found:** April 11, 2026  
**Resolved:** April 12, 2026

| Issue | Detail |
|---|---|
| Bridge uses mixed error shapes | Some return `{"error": msg}`, others `{"status": "error"}` |
| No documented API contract | UI and MCP depend on undocumented response shapes |
| No HTTP status code consistency | Some errors return 200 with error body |

**Remediation:**

- [x] R7.1: Define standard error response shape: `{"error": "<code>", "detail": "<msg>"}` — Phase 21
- [x] R7.2: Audit all bridge handlers for consistent error returns — Phase 21 (32 endpoints, 49 error sites migrated)
- [x] R7.3: Document all endpoints in ADR or dedicated API doc — ADR-006 (Phase 21)

---

### D8: Importer Duplication

**Severity:** LOW  
**Status:** ✅ Resolved (Phase 25)  
**Found:** April 11, 2026

| Issue | Detail |
|---|---|
| 15+ importers, ~400 lines each | All repeat: parse, validate, build bundle, ingest |
| Copy-paste from templates | Bug fixes must be applied to each copy separately |
| 3 anomaly detectors near-identical | gaia_panstarrs, gaia_sdss, gaia_ztf |

**Remediation:**

- [x] R8.1: Create `base_snapshot_importer.py` with shared parse/bundle/ingest
- [x] R8.2: Create `base_anomaly_detector.py` with shared cross-match/flag/score
- [x] R8.3: Migrate all 14 importers to use base classes (~560 lines removed)

---

## Priority Matrix

```
         HIGH SEVERITY              LOW SEVERITY
    ┌─────────────────────┬─────────────────────┐
    │                     │                     │
H   │  D1: Test Arch      │  D6: Prompt Drift   │
I   │  D2: Schema Drift   │                     │
G   │                     │                     │
H   ├─────────────────────┼─────────────────────┤
    │                     │                     │
L   │  D3: Decision Amnesia│  D7: Error Shapes   │
O   │  D4: Worker Incon.  │  D8: Importer Dup.  │
W   │  D5: Monolith       │                     │
    │                     │                     │
    └─────────────────────┴─────────────────────┘
         HIGH IMPACT              LOW IMPACT
```

## Recommended Execution Order

| Order | Debt | Why First |
|---|---|---|
| 1 | D1 (Test Architecture) | Need reliable tests before any refactoring |
| 2 | D3 (Decision Amnesia) | Seed ADRs — low effort, high future value |
| 3 | D4 (Worker Inconsistency) | BaseWorker unblocks modularization Phase M1 |
| 4 | D5 (Monolith) | MODULARIZATION.md phases M1-M7 |
| 5 | D2 (Schema Drift) | Schema contract + validation test |
| 6 | D8 (Importer Duplication) | Base classes during modularization Phase M5 |
| 7 | D7 (Error Response) | Standardize during bridge extraction Phase M6 |
| 8 | D6 (Prompt Drift) | Ongoing — review after each major phase |

---

## Monthly Sweep Checklist

Every ~30 days or after a major phase:

- [ ] Run full test suite — any new failures?
- [ ] Check for new script-style test files (should be zero)
- [ ] Review `schema.py` — any undocumented migrations?
- [ ] Check for files > 500 lines in the package
- [ ] Any decisions made without ADRs?
- [ ] Any new workers not inheriting BaseWorker?
- [ ] Update this remediation plan with new findings

---

## Governance Note

This remediation plan operates under GOVERNANCE.md §13 (Change Management):

> Routine UI and ergonomics work can proceed without formal governance review.
> Structural changes to hypothesis lifecycle, scoring, lineage, or authority
> boundaries should reference this charter.

Modularization is a structural change but does not alter governance logic.
It should proceed with tests as the safety net, not governance review gates.

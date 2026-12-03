# Manatuabon — Modularization Plan

> **December 2026:** the hypothesis engine (LLM ingest linking, council, revision loop, confidence decay, evidence requests) was removed. Sections about hypotheses and the council are historical.

**Status:** Complete (M1-M7)  
**Date:** April 11, 2026  
**Owner:** Danny + Copilot  
**ADR:** docs/decisions/ADR-001.md

---

## Problem

Manatuabon has grown organically from a single-file prototype to ~25 Python
modules with ~12,000 lines of code. The root directory contains every file flat,
with no package structure. Key concerns:

| Symptom | Impact |
|---|---|
| `manatuabon_agent.py` is 2,685 lines with 5 classes | Hard to navigate, impossible to test in isolation |
| 12+ workers in root with no shared base class | Duplicated polling, retry, and status logic |
| 15+ importers repeating the same pattern | Copy-paste propagates bugs silently |
| 36 test files in root alongside source code | No separation of tests from production code |
| No `__init__.py` or package structure | Can't use relative imports or proper namespacing |

## Target Architecture

```
manatuabon/                          # Python package root
├── __init__.py
├── core/                            # Brain — the central agent
│   ├── __init__.py
│   ├── memory_manager.py            # MemoryManager (1,367 lines → own module)
│   ├── ingest_agent.py              # IngestAgent + WatcherHandler
│   ├── consolidate_agent.py         # ConsolidateAgent
│   ├── agent_log.py                 # AgentLog
│   └── nemotron_client.py           # NemotronClient (LM Studio adapter)
│
├── governance/                      # Council + evidence review
│   ├── __init__.py
│   ├── council.py                   # HypothesisCouncil orchestrator
│   ├── scoring.py                   # ScoringEngine + DecisionEngine
│   ├── agents/                      # Individual council agents
│   │   ├── __init__.py
│   │   ├── skeptic.py
│   │   ├── archivist.py
│   │   ├── judge.py
│   │   ├── evidence_reviewer.py
│   │   ├── quant_reviewer.py
│   │   └── reflection.py
│   ├── evidence_hunter.py           # Active evidence seeking
│   ├── hypothesis_revision_loop.py  # Continuous re-review
│   └── confidence_decay.py          # Confidence auto-decay
│
├── workers/                         # Queue-based task processors
│   ├── __init__.py
│   ├── base_worker.py               # BaseWorker ABC (shared poll + retry)
│   ├── mast_worker.py
│   ├── radio_worker.py
│   ├── transient_worker.py
│   ├── mission_worker.py
│   └── simulation/
│       ├── __init__.py
│       ├── simulation_worker.py     # SimulationWorker dispatch
│       ├── orbital.py               # Orbital confinement engine
│       ├── accretion.py             # Bondi accretion engine
│       ├── pulsar_glitch.py         # Vela crustal stress engine
│       └── bayesian.py              # Generic Bayesian update
│
├── fetchers/                        # External data ingestion
│   ├── __init__.py
│   ├── base_fetcher.py              # Shared fetch + rate-limit + offline guard
│   ├── ligo.py
│   ├── arxiv.py
│   ├── sdss.py
│   ├── gaia.py
│   ├── exoplanets.py
│   ├── swift_bat.py
│   ├── fermi_lat.py
│   └── maxi.py
│
├── importers/                       # Snapshot importers + anomaly detectors
│   ├── __init__.py
│   ├── base_snapshot_importer.py    # Shared: parse, bundle, ingest
│   ├── base_anomaly_detector.py     # Shared: cross-match, flag, score
│   ├── arxiv_importer.py
│   ├── gaia_importer.py
│   ├── sdss_importer.py
│   ├── mast_importer.py
│   ├── gracedb_importer.py
│   ├── ztf_importer.py
│   ├── panstarrs_importer.py
│   └── anomaly/
│       ├── __init__.py
│       ├── gaia_panstarrs.py
│       ├── gaia_sdss.py
│       ├── gaia_ztf.py
│       └── cross_survey.py
│
├── db/                              # Database layer
│   ├── __init__.py
│   ├── schema.py                    # CREATE TABLE + migrations (from db_init.py)
│   └── seeds.py                     # Foundational hypotheses H14-H18
│
├── bridge/                          # HTTP API server
│   ├── __init__.py
│   ├── server.py                    # Main HTTP server + routing
│   ├── handlers.py                  # Endpoint handlers
│   └── constants.py                 # Status enums, error shapes, limits
│
├── monitors/                        # Long-running observers
│   ├── __init__.py
│   ├── galactic_center_monitor.py
│   └── vela_glitch_watch.py
│
└── mcp/                             # Model Context Protocol server
    ├── __init__.py
    └── server.py

tests/                               # All tests in dedicated directory
├── conftest.py                      # Shared fixtures (tmp_db, mock_memory, etc.)
├── test_core/
│   ├── test_memory_manager.py
│   ├── test_ingest_agent.py
│   └── test_consolidate_agent.py
├── test_governance/
│   ├── test_council.py
│   ├── test_evidence_policy.py
│   ├── test_evidence_hunter.py
│   └── test_scoring.py
├── test_workers/
│   ├── test_base_worker.py
│   ├── test_mast_worker.py
│   ├── test_simulation_worker.py
│   └── test_worker_retries.py
├── test_importers/
│   ├── test_arxiv_importer.py
│   ├── test_gaia_importer.py
│   └── ...
├── test_bridge/
│   └── test_endpoints.py
└── test_integration/
    └── test_ingest_to_council.py

# Root-level files (kept in root)
start_manatuabon.ps1                 # Launcher
start_manatuabon.bat                 # Launcher (Windows)
manatuabon_observatory.html          # Dashboard UI
manatuabon_v5.html                   # Main UI
GOVERNANCE.md                        # Charter
DECISION_POLICY.md
CHANGE_POLICY.md
GOVERNANCE_RISK_REVIEW.md
MODULARIZATION.md                    # This file
REMEDIATION.md                       # AI debt tracker
README.md
SETUP.md
WALKTHROUGH.md
```

---

## Execution Strategy

### Guiding Principles

1. **Never break the running system.** Every phase must leave `start_manatuabon.ps1` functional.
2. **Backward-compatible imports.** Old import paths work via re-exports until fully migrated.
3. **One module extraction per phase.** Don't extract everything at once.
4. **Tests first.** Convert script-style tests to pytest before moving them.
5. **Verify after every extraction.** Full test suite + manual startup check.

### Phase M1: Foundation (Package Skeleton + BaseWorker)

**Risk:** Low  
**Effort:** Small  
**Dependency:** None  
**Status:** ✅ COMPLETE (Phase 23)

1. ✅ Created `manatuabon/` package with `__init__.py` (exports `PROJECT_ROOT`)
2. ✅ Created `manatuabon/workers/base_worker.py` with `BaseWorker` ABC
3. ✅ `test_base_worker.py` — 23 tests (from Phase 20/D4)
4. ✅ All 8 workers inherit `BaseWorker` (from Phase 20/D4)
5. ✅ Moved `schema_constants.py` → `manatuabon/schema_constants.py`
6. ✅ Root files replaced with thin re-export wrappers
7. ✅ Verified: 328 passed, startup check OK

### Phase M2: Extract MemoryManager

**Risk:** High (most-imported class)  
**Effort:** Medium  
**Dependency:** M1  
**Status:** ✅ COMPLETE (Phase 23)

1. ✅ Created `manatuabon/core/` package with `__init__.py`
2. ✅ Extracted all 5 classes + 2 system prompts + `parse_filename_metadata`:
   - `manatuabon/core/memory_manager.py` — MemoryManager (1,272 lines)
   - `manatuabon/core/ingest_agent.py` — IngestAgent + WatcherHandler (808 lines)
   - `manatuabon/core/consolidate_agent.py` — ConsolidateAgent (222 lines)
   - `manatuabon/core/nemotron_client.py` — NemotronClient (46 lines)
   - `manatuabon/core/agent_log.py` — AgentLog (36 lines)
3. ✅ `manatuabon_agent.py` reduced from 2,685 → 124 lines (re-exports + main)
4. ✅ All 35+ consumers resolve via backward-compatible re-exports
5. ✅ Constants (SUPPORTED_EXTENSIONS, MEMORY_DOMAIN_KEYWORDS, etc.)
   moved to `ingest_agent.py` to avoid circular imports
6. ✅ Verified: 328 passed

### Phase M3: Extract Governance

**Risk:** Medium  
**Effort:** Medium  
**Dependency:** M2  
**Status:** ✅ COMPLETE (Phase 24)

1. ✅ Created `manatuabon/governance/` package
2. ✅ Moved `hypothesis_council.py` → `manatuabon/governance/hypothesis_council.py`
   - Kept as single file (no class >200 lines warrants splitting; HypothesisCouncil
     at 717 lines is a unified orchestrator)
   - Fixed `Path(__file__)` → `PROJECT_ROOT` for `.env` and model paths
3. ✅ Moved `evidence_hunter.py` → `manatuabon/governance/evidence_hunter.py`
   - Internal lazy import updated to `manatuabon.governance.hypothesis_council`
4. ✅ Moved `confidence_decay.py` → `manatuabon/governance/confidence_decay.py`
   - `BaseWorker` import updated to `manatuabon.workers.base_worker`
5. ✅ Moved `hypothesis_revision_loop.py` → `manatuabon/governance/hypothesis_revision_loop.py`
6. ✅ Created `manatuabon/monitors/` package
7. ✅ Moved `galactic_center_monitor.py` → `manatuabon/monitors/galactic_center_monitor.py`
   - `BaseWorker` import updated to `manatuabon.workers.base_worker`
8. ✅ Moved `vela_glitch_watch.py` → `manatuabon/monitors/vela_glitch_watch.py`
   - `BaseWorker` import updated to `manatuabon.workers.base_worker`
9. ✅ All 6 root files replaced with thin re-export wrappers preserving `__main__` blocks
10. ✅ 10 downstream consumers (5 prod + 5 test) work unchanged via re-export wrappers
11. ✅ Verified: 328 passed

### Phase M4: Extract Workers

**Risk:** Low  
**Effort:** Small  
**Dependency:** M1  
**Status:** ✅ COMPLETE (Phase 23)

1. ✅ All 5 queue workers inherit `BaseWorker` (from Phase 20/D4)
2. ✅ Moved `mast_worker`, `radio_worker`, `transient_worker`,
   `mission_worker`, `simulation_worker` → `manatuabon/workers/`
3. ✅ Package workers use relative imports (`from .base_worker`)
   and `PROJECT_ROOT` for path resolution
4. ✅ Root files replaced with thin re-export wrappers preserving
   `__main__` entrypoints for `start_manatuabon.ps1`
5. ✅ `__all__` added to `simulation_worker` for `_classify` re-export
6. ✅ Verified: 328 passed

### Phase M5: Extract Fetchers + Importers

**Risk:** Low  
**Effort:** Medium  
**Dependency:** M2  
**Status:** ✅ COMPLETE (Phase 24)

1. ✅ Created `manatuabon/fetchers/` package (3 files):
   - `data_fetch_agent.py` — LIGO/arXiv/SDSS/Gaia/Exoplanets/Swift/Fermi/MAXI
   - `cross_correlator.py` — cross-correlation engine
   - `extinction_lookup.py` — galactic E(B-V) lookup
2. ✅ Created `manatuabon/importers/` package (13 files):
   - `pulsar_glitch_importer.py` — critical hub (16+ downstream consumers)
   - 9 snapshot importers (arxiv, gaia, ztf, panstarrs, sdss, mast, gwosc, gracedb, openuniverse)
   - `pulsar_recovery_paper_importer.py`
   - `openuniverse_catalog_normalizer.py` + `openuniverse_catalog_pipeline.py`
3. ✅ Created `manatuabon/importers/anomaly/` sub-package (5 files):
   - `gaia_ztf_anomaly_worker.py`, `gaia_sdss_anomaly_worker.py`,
     `gaia_panstarrs_anomaly_worker.py`, `cross_survey_catalog_anomaly_worker.py`,
     `anomaly_benchmark_worker.py`
4. ✅ All `Path(__file__)` → `PROJECT_ROOT` (hub + 2 fetchers)
5. ✅ All 21 root files replaced with thin re-export wrappers
   - `def main()` files: direct import + call
   - Inline `__main__` files: `runpy.run_module()` for correct invocation
6. ✅ Verified: 328 passed

### Phase M6: Extract Bridge + DB + MCP + Graph

**Risk:** Medium  
**Effort:** Small  
**Dependency:** M2  
**Status:** ✅ COMPLETE (Phase 24)

1. ✅ Created `manatuabon/bridge/` package:
   - `manatuabon_bridge.py` (1,024 lines) — HTTP bridge server
   - `_BASE_DIR` → `PROJECT_ROOT` for path resolution
2. ✅ Created `manatuabon/db/` package:
   - `db_init.py` (441 lines) — DB schema + migrations
   - 31+ downstream consumers work unchanged via root re-export wrapper
3. ✅ Created `manatuabon/mcp/` package:
   - `mcp_server.py` (580 lines) — Model Context Protocol server
   - `_BASE_DIR`/`_DB_PATH` → `PROJECT_ROOT`
4. ✅ Moved `council_graph.py` + `graph_state.py` → `manatuabon/governance/`
   - LangGraph council runner (357 lines) + state dataclasses (77 lines)
5. ✅ Moved `agent_worker.py` → `manatuabon/workers/`
   - Mock Colab simulation worker (50 lines)
6. ✅ All 6 root files replaced with thin re-export wrappers
7. ✅ Updated `test_bridge_errors.py` to inspect canonical module path
8. ✅ Verified: 328 passed

### Phase M7: Test Consolidation

**Risk:** Low  
**Effort:** Medium  
**Dependency:** M1-M6  
**Status:** ✅ COMPLETE (Phase 24)

1. ✅ Created `tests/` directory with `conftest.py`:
   - Ensures project root is on `sys.path` for all test imports
2. ✅ Moved all 39 `test_*.py` files from root → `tests/`
3. ✅ Fixed 6 path-dependent files:
   - Removed `sys.path.insert(0, str(Path(__file__).resolve().parent))` (redundant with conftest)
   - Fixed `test_mcp_server.py` DB path: `parent` → `parent.parent`
   - Cleaned up unused `import sys` in all 6 files
4. ✅ No cross-test dependencies — all files moved independently
5. ✅ `python -m pytest tests/ --tb=short -q` → 328 passed

---

## Migration Safety Net

For each extraction, the old file becomes a thin re-export wrapper:

```python
# manatuabon_agent.py (after M2)
# DEPRECATED: import from manatuabon.core instead
from manatuabon.core.memory_manager import MemoryManager
from manatuabon.core.ingest_agent import IngestAgent
from manatuabon.core.consolidate_agent import ConsolidateAgent
from manatuabon.core.agent_log import AgentLog
from manatuabon.core.nemotron_client import NemotronClient
```

This ensures nothing breaks during migration. Wrapper files are removed only after
all consumers are updated.

---

## Success Criteria

- [ ] All code lives in `manatuabon/` package with proper `__init__.py` files
- [ ] All workers inherit from `BaseWorker`
- [ ] All tests live in `tests/` and are pytest-discoverable
- [ ] `start_manatuabon.ps1` launches successfully
- [ ] Full test suite passes
- [ ] No file in the package exceeds 500 lines
- [ ] `manatuabon_agent.py` no longer exists (or is only a re-export wrapper)

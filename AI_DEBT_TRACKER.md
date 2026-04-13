# Manatuabon — AI Debt Tracker (Live)

**Status:** Active  
**Updated:** April 13, 2026 (Phase 34)  
**Purpose:** Continuous tracking of emerging AI debt during development

---

## Active Debt Items

| ID | Area | Description | Severity | Detected In | Action | Status |
|----|------|------------|----------|-------------|--------|--------|

(No open debt items.)

---

## Resolved Debt (Closed)

| ID | Area | Description | Resolved In | Resolution |
|----|------|------------|-------------|------------|
| D1.1 | Tests | 11 test files used script-style `check()` | Phase 19 | Converted to `def test_*()` |
| D2 | Schema | Workers used inconsistent schema conventions | Phase 22 | `schema_constants.py` + ADR-002 |
| D3 | Decisions | No Architecture Decision Records | Phase 21 | ADR-001 through ADR-005 created |
| D4 | Workers | 5+ workers with no shared base class | Phase 20 | `BaseWorker` ABC, 8 workers migrated |
| D5 | Architecture | Monolith — all code in root directory | Phase 24 | Package structure (`manatuabon/`) |
| D6 | Prompts | Copilot instructions stale, no skills | Phase 22 | 5 skills + updated instructions |
| D7 | Bridge | Mixed error response shapes | Phase 21 | ADR-006 + `error_response()` envelope |
| D8 | Importers | 15+ importers duplicating parse/bundle/ingest | Phase 25 | `base_snapshot_importer.py` + `base_anomaly_detector.py` |
| D1.3 | Tests | No integration test: ingest → council → decision | Phase 32 | `test_integration_ingest_council.py` — 11 tests covering full flow |
| D9 | MCP | MCP server is read-only — no write tools | Phase 32 | 4 write tools: review_link_proposal, review_evidence_request, override_hypothesis_decision, submit_evidence |
| D1.2 | Tests | No shared test fixtures (`conftest.py` is path-setup only) | Phase 33 | Expanded `conftest.py` with 8 fixtures/classes; refactored 8 test files to use shared doubles |
| D1.4 | Tests | `open()` calls without `encoding="utf-8"` on Windows | Phase 33 | AST audit of all `.py` files; fixed `agent_worker.py` and `mission_worker.py` |
| D1.5 | Tests | No pre-commit hook for pytest | Phase 34 | `.pre-commit-config.yaml` + pre-commit installed; CI workflow migrated to pytest |
| D5.2 | Architecture | Root-level `.py` file size not audited post-split | Phase 34 | Trimmed 5 bloated root wrappers (3,936 → 50 lines); CI regression workflow modernized |

---

## Detection Rules (Heuristics)

Flag new debt when:

- A module cannot be explained in one sentence
- Code requires "and" to describe its responsibility
- Logic is duplicated across 2+ files
- Hardcoded values appear where constants exist
- Tests are skipped or bypassed without reason
- A feature works but is not understood clearly

---

## Intervention Triggers

Pause and refactor when:

- 2+ HIGH severity items exist
- 5+ total open debt items accumulate
- A core module exceeds readability (subjective signal)
- Copilot suggestions begin duplicating patterns
- A bug is fixed in more than one place

---

## Monthly Sweep

- [ ] Review all OPEN items
- [ ] Close resolved debt
- [ ] Reclassify severity if needed
- [ ] Identify patterns (recurring issues)
- [ ] Promote repeated patterns into rules or base abstractions

---

## Philosophy

AI debt is expected in an agentic system.

The goal is not to eliminate it completely, but to:
- detect it early
- understand its impact
- resolve it before it compounds

A clean system is not one without debt —  
it is one where debt is visible, controlled, and intentional.

---

## Patterns Emerging

Track repeated types of debt:

- **Duplication pattern** — resolved via base classes (D4, D8)
- **Schema drift pattern** — resolved via schema_constants (D2)
- **Worker inconsistency pattern** — resolved via BaseWorker (D4)
- **Decision amnesia pattern** — resolved via ADRs (D3)
- **Read-only API pattern** — resolved via MCP write tools (D9, Phase 32)

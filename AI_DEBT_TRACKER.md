# Manatuabon — AI Debt Tracker (Live)

**Status:** Active  
**Updated:** December 3, 2026 (main-branch debt review)
**Purpose:** Continuous tracking of emerging AI debt during development

---

## Active Debt Items

| ID | Area | Description | Severity | Detected In | Action | Status |
|----|------|------------|----------|-------------|--------|--------|
| D13 | Tests | 3 `test_evidence_hunter.py` tests (`test_skips_tier_c_memory`, `test_does_not_relink_already_linked_memory`, `test_auto_rejects_stale_hypothesis`) make real network calls to arXiv. They pass/fail based on what the live arXiv search returns for the test's query text. Flaky in CI and pre-commit. | Medium | Phase 2E pre-commit run (April 17, 2026) | Mock `EvidenceHunter._query_arxiv` (pattern already used by `TestExternalAPISearch` in the same file). | Open |

---

### December 3, 2026 review

- **D13 remains open on `main` (`9d5e39c`).** The three named tests still call `hunt()` without the arXiv mock used by the external-search tests. PR #3 would remove that code and its tests, but is not merged.
- **D14 is retired on this baseline.** The named test and the `mesa_reader` dependency are absent from the tracked code at `9d5e39c`. This does not demonstrate a fix for the old importer or its environment.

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
| D10 | Wiki/LLM | Proposal validator accepted bundles whose citations never appeared in the body text | Phase 2C-3 | `_validate_citations_used_in_content` in `proposal_schema.py` — new `unused_citations` error code |
| D11 | Wiki/LLM | Proposal validator accepted near-duplicate regenerations of an existing page | Phase 2C-3 | `_reject_if_near_duplicate` using `difflib.SequenceMatcher` (threshold 0.85) — new `near_duplicate` error code |
| D12 | Governance | AI Debt Tracker had no automated staleness/drift check | Phase 2C-3 | `tests/test_ai_debt_tracker_live.py` — enforces `Updated:` freshness + cross-checks against REMEDIATION.md |
| D14 | Importers | Historical MESA test required `mesa-reader` | December 3 debt review | Retired: the named test is no longer present on `main` |
| D15 | CI | `pytest` was absent from `requirements.txt` and not installed in the `deterministic-regressions` workflow; job failed with `No module named pytest` before any test could run | Phase 2C-4 | Added explicit `python -m pip install pytest` to the Install dependencies step in `.github/workflows/regressions.yml` |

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

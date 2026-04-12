# ADR-002: Queue Schema Contract

## Status
Accepted — Enforced (Phase 22)

## Date
2026-04-11 (accepted) | 2026-04-12 (enforced)

## Context
Manatuabon uses three queue tables (`mast_queue`, `radio_queue`, `simulations`)
for different workers. These were created independently over multiple phases:

- `mast_queue` had `attempts` and `last_run` columns; others didn't
- `simulations` used `status='completed'` while others used `status='done'`
- `radio_queue` lacked retry columns entirely

This caused the reject endpoint bug (wrong status string) and made it impossible
to write a generic `BaseWorker` that works across all queues.

## Decision
All queue tables must conform to a shared schema contract:

**Required columns for any queue table:**
| Column | Type | Purpose |
|---|---|---|
| `id` | INTEGER PRIMARY KEY | Unique task identifier |
| `status` | TEXT | One of: `pending`, `running`, `done`, `failed` |
| `attempts` | INTEGER DEFAULT 0 | Retry counter |
| `last_run` | TEXT | ISO timestamp of last execution |
| `queued_at` | TEXT | ISO timestamp of when task was created |

**Status enum (all queues):**
- `pending` — waiting to be processed
- `running` — currently being processed
- `done` — completed successfully
- `failed` — failed (may be retried if attempts < max)

No other status values are permitted in queue tables. Hypothesis statuses
(accepted, held, rejected, etc.) are a separate domain governed by GOVERNANCE.md §6.

## Alternatives Considered

### Per-worker custom schemas
- Pros: Each worker gets exactly what it needs
- Cons: No shared BaseWorker possible, inconsistencies accumulate silently
- Rejected: Already caused bugs; consistency is worth the constraint

### NoSQL / JSON columns for flexible schema
- Pros: No migration needed, each worker stores what it wants
- Cons: No type safety, no shared contract, harder to query
- Rejected: SQLite's flexibility is sufficient; structure prevents drift

## Consequences
- All queue workers can share a `BaseWorker` class
- Schema migrations in `db_init.py` enforce the contract
- New workers must include all required columns
- Status constants are defined in `schema_constants.py` and enforced by `test_schema_contract.py`

### Enforcement (Phase 22)

- **`schema_constants.py`**: Single source of truth for `QUEUE_TABLES`, `QUEUE_REQUIRED_COLUMNS`, `QUEUE_STATUSES`, plus hypothesis, evidence request, and proposal status enums
- **`test_schema_contract.py`** (20 tests): Validates table structure, column presence, defaults, no legacy statuses, and no `'processing'` regression
- **`db_init.py`**: Migration normalizes `'processing'` → `'running'` and `'completed'` → `'done'`
- **Bug fix**: `manatuabon_agent.py` `dequeue_simulation()` was setting `status='processing'` — now uses `'running'` per this ADR

### Full Table Catalog

| Table | Type | ADR-002 Scoped? | Notes |
|---|---|---|---|
| `mast_queue` | Queue | Yes | Fully compliant |
| `radio_queue` | Queue | Yes | Compliant after migration |
| `simulations` | Queue | Yes | Compliant after Phase 22 fix |
| `hypotheses` | Data | No | Governed by GOVERNANCE.md §6 |
| `memories` | Data | No | |
| `metadata` | Data | No | |
| `confidence_history` | Audit | No | Append-only |
| `dead_letters` | Operational | No | |
| `hypothesis_reviews` | Audit | No | Append-only |
| `hypothesis_decisions` | Audit | No | Append-only |
| `hypothesis_overrides` | Audit | No | Append-only |
| `memory_link_proposals` | Workflow | No | Own status enum in `schema_constants.py` |
| `evidence_requests` | Workflow | No | Own status enum in `schema_constants.py` |
| `transients` | Data | No | |
| `missions` | Data | No | |
| `chat_history` | Data | No | |

## Governance Impact
None — queue schema is operational infrastructure, not governance-sensitive.

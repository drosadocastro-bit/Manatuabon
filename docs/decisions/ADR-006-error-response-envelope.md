# ADR-006: Standard Error Response Envelope

**Status:** Accepted  
**Date:** April 12, 2026  
**Author:** Danny + Copilot

---

## Context

The Manatuabon HTTP bridge (`manatuabon_bridge.py`) grew from 4 to 32 endpoints
across Phases 1–20.  Error responses were added ad-hoc by each handler, producing
three competing shapes:

| Shape | Example | Prevalence |
|-------|---------|------------|
| `{"error": "<free-text>"}` | `{"error": "Missing hyp_id"}` | ~45 call sites |
| `{"status": "error", ...}` | occasional one-offs | 2 handlers |
| HTTP 200 with error body | Nemotron fallback in `/query` | 1 handler |

Additional issues:

- **204 with JSON body:** `/consolidate` and `/simulations/dequeue` returned
  `status=204` with a JSON payload, violating HTTP semantics (204 = No Content).
- **7 handlers with no try/except:** `/status`, `/memories`, `/hypotheses`,
  `/agent_log`, `/simulations`, `/api/viz/timeline`, `/api/viz/hypotheses`,
  `/api/viz/network` would crash to an unformatted 500 on any exception.
- **No machine-readable error codes:** Clients parsed human-readable strings to
  detect error types.

The UI (`manatuabon_observatory.html`) and MCP server both depend on error
shape for conditional logic.

---

## Decision

All bridge error responses MUST use the standard envelope:

```json
{
  "error": "<snake_case_code>",
  "detail": "<human-readable explanation>"
}
```

Implemented via a single helper:

```python
def error_response(code: str, detail: str, status: int = 500):
    return json_response({"error": code, "detail": detail}, status=status)
```

### Allowed Error Codes

| Code | HTTP Status | Usage |
|------|------------|-------|
| `bad_request` | 400 | Missing/invalid parameters, malformed JSON |
| `not_found` | 404 | Resource does not exist |
| `internal_error` | 500 | Unhandled exception (catch-all) |
| `bad_gateway` | 502 | Upstream network failure (Anthropic API) |
| `service_unavailable` | 503 | Required subsystem not running (e.g., council) |

### Additional Rules

1. **Every handler MUST have a try/except** returning `error_response("internal_error", ...)` on unexpected exceptions.
2. **No 204 with JSON body.** Use 200 with a clear status indicator (e.g., `{"status": "empty"}`).
3. **Nemotron fallback** in `/query` returns 200 with `confidence: 0.0` — this is intentional degraded-mode behavior, not an error.
4. **Cloud passthrough** in `/cloud` may return upstream HTTP status codes directly (Anthropic's response), not wrapped in our envelope.

---

## Alternatives Considered

### A: RFC 7807 Problem Details (`application/problem+json`)

Full standard with `type`, `title`, `status`, `detail`, `instance` fields.
**Rejected:** Over-engineered for a single-client observatory with 32 endpoints.
Can upgrade later if MCP consumers multiply.

### B: Wrap all responses in `{"ok": bool, "data": ..., "error": ...}`

**Rejected:** Breaks existing UI contract on all success responses.  Would
require frontend migration with no safety benefit.

### C: Keep free-text `{"error": "..."}`

**Rejected:** Not machine-parseable.  Different handlers used different
phrasing for the same error class (`"Missing hyp_id"` vs `"Missing ?hyp_id= parameter"`).

---

## Consequences

**Positive:**
- UI can switch on `response.error` code instead of string-matching messages
- MCP server gets predictable error contract
- New handlers have a one-liner pattern to follow
- All 32 handlers now have try/except protection

**Negative:**
- Frontend code that checks `data.error` as a string must now check `data.error` (code) or `data.detail` (message) — minor migration
- Slightly more verbose than bare `{"error": msg}`

**Risks:**
- Cloud passthrough responses don't follow our envelope (by design)
- Adding new error codes without updating this ADR creates drift

---

## Governance Impact

- **§3 (Change Policy):** Error contract is now a documented API surface; changes require ADR amendment.
- **§8 (Decision Traceability):** Error codes are auditable — log messages include the code.

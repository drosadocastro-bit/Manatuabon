# ADR-007: Zero-Trust Ingestion Guard

| Field        | Value                      |
| ------------ | -------------------------- |
| Status       | Accepted                   |
| Date         | 2026-04-12                 |
| Phase        | 26                         |
| Decision     | Validate all external data at system boundaries |

## Context

Manatuabon ingests data from multiple sources: HTTP APIs (LIGO, arXiv, Gaia,
SDSS, etc.), file watchers (inbox/), CLI-provided bundle paths, JSONL catalogs,
and replay manifests.  Prior to this ADR, ingestion validation was ad hoc:

- **Path traversal**: CLI bundle paths (`--bundle`, `--left`, `--right`) were
  passed directly to `open()` without canonicalization. An attacker (or a
  malformed manifest) could read arbitrary files via `../../etc/passwd`.
- **Unbounded payloads**: `json.load()` was called without file-size checks.
  A multi-GB JSON file would exhaust memory.
- **Filename injection**: `save_to_inbox()` accepted filenames with directory
  separators, allowing writes outside the inbox directory.
- **Malformed JSONL**: The catalog loader crashed on the first bad line instead
  of skipping it.
- **Manifest DoS**: No limit on manifest step count — a manifest with 1M steps
  would hang the system.

## Decision

Introduce a zero-trust ingestion guard (`manatuabon.core.ingestion_guard`)
that enforces six boundary checks:

| Check                     | Function                  | Default Limit     |
| ------------------------- | ------------------------- | ----------------- |
| Path traversal            | `validate_path()`         | Must resolve under allowed dirs |
| Filename injection        | `validate_filename()`     | Basename only, no `..` |
| JSON size                 | `safe_json_load()`        | 50 MB             |
| JSONL size + error safety | `safe_jsonl_load()`       | 100 MB, skip bad lines |
| Bundle schema             | `validate_bundle_schema()`| Required keys + type checks |
| Manifest DoS              | `validate_manifest_steps()`| 1,000 steps      |

Wire the guard into every ingestion entry point:

1. `save_to_inbox()` — filename validation
2. `load_structured_bundle()` — path validation + size-limited JSON load
3. `load_catalog_rows()` — size-limited JSON/JSONL with error handling
4. `load_manifest()` — step count limit + bundle path validation
5. `_extract_structured_ingest_payload()` — schema validation (already had
   basic checks; guard adds formal contract)

## Consequences

- **Path traversal eliminated** at all CLI and manifest entry points.
- **Memory exhaustion risk reduced** — 50 MB cap on single JSON, 100 MB on JSONL.
- **Inbox writes confined** — filenames sanitized to basename only.
- **JSONL resilience** — malformed lines logged and skipped, not crashed.
- **Manifest bounded** — max 1,000 steps by default.
- **Backward compatible** — all guard functions accept optional kwargs to
  override defaults; existing callers without `allowed_dir` get no path check
  (opt-in hardening for CLI paths).
- **29 new tests** covering happy path, adversarial inputs, and edge cases.

## Anti-Rationalization

| Temptation | Why Wrong |
| --- | --- |
| "We're offline-first, who would attack us?" | Malformed data files from external APIs are the primary risk, not human attackers |
| "Just validate at the UI layer" | The bridge, CLI, file watcher, and manifest are all distinct entry points |
| "json.load() handles errors fine" | It handles syntax errors, not 4 GB files filling RAM |

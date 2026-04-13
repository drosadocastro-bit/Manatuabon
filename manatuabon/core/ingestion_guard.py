"""Zero-trust ingestion guard — validates all external data at system boundaries.

Every path, filename, file size, and payload schema is verified before the
system acts on it.  Path traversal, oversized payloads, and malformed data are
rejected with clear error messages rather than silently accepted.

Design principles (see ADR-007):
  * Validate at the boundary, not deep in business logic.
  * Canonicalize paths before comparison.
  * Fail loud — raise, don't warn.
  * Keep limits configurable but conservative by default.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Defaults — importers / callers can override per use-case
# ---------------------------------------------------------------------------
MAX_JSON_BYTES: int = 50 * 1024 * 1024        # 50 MB
MAX_JSONL_BYTES: int = 100 * 1024 * 1024       # 100 MB
MAX_MANIFEST_STEPS: int = 1_000
MAX_INGEST_TEXT_BYTES: int = 512 * 1024         # 512 KB (matches bridge client limit)

# Structured ingest v1 — required top-level keys
_REQUIRED_BUNDLE_KEYS = frozenset({"manatuabon_schema", "target", "summary"})
_ALLOWED_BUNDLE_KEYS = frozenset({
    "manatuabon_schema", "manatuabon_ingest_schema",
    "target", "summary", "entities", "topics", "anomalies",
    "significance", "supports_hypothesis", "challenges_hypothesis",
    "new_hypothesis", "domain_tags", "payload_type",
    "source_catalogs", "structured_evidence", "evidence_bundle",
    "publication", "key_results",
})


# ---------------------------------------------------------------------------
# Path validation
# ---------------------------------------------------------------------------

class PathTraversalError(ValueError):
    """Raised when a path escapes its allowed directory."""


def validate_path(path: str | Path, *allowed_dirs: str | Path) -> Path:
    """Resolve *path* and assert it lives under one of *allowed_dirs*.

    Raises ``PathTraversalError`` if the resolved path escapes all allowed
    directories.  Symlinks are resolved before comparison.
    """
    resolved = Path(path).resolve()
    for allowed in allowed_dirs:
        allowed_resolved = Path(allowed).resolve()
        try:
            resolved.relative_to(allowed_resolved)
            return resolved
        except ValueError:
            continue
    raise PathTraversalError(
        f"Path '{path}' resolves to '{resolved}' which is outside allowed "
        f"directories: {[str(Path(d).resolve()) for d in allowed_dirs]}"
    )


def validate_filename(name: str) -> str:
    """Sanitize a filename: strip directory separators and reject traversal.

    Returns the basename only — never a path with separators.
    """
    # os.path.basename handles both / and \\ on Windows
    base = os.path.basename(name)
    if not base or base in (".", "..") or ".." in base:
        raise PathTraversalError(f"Invalid filename: '{name}'")
    return base


# ---------------------------------------------------------------------------
# Size-limited I/O
# ---------------------------------------------------------------------------

class PayloadTooLargeError(ValueError):
    """Raised when a file exceeds the allowed size limit."""


def safe_json_load(path: Path, *, max_bytes: int = MAX_JSON_BYTES) -> dict | list:
    """Load JSON with a file-size check *before* parsing."""
    size = path.stat().st_size
    if size > max_bytes:
        raise PayloadTooLargeError(
            f"{path.name} is {size:,} bytes, exceeding the {max_bytes:,} byte limit"
        )
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def safe_jsonl_load(
    path: Path,
    *,
    max_bytes: int = MAX_JSONL_BYTES,
    max_rows: int | None = None,
) -> list[dict]:
    """Load JSONL with size + row limits and per-line error handling.

    Malformed lines are logged and skipped rather than crashing the pipeline.
    """
    size = path.stat().st_size
    if size > max_bytes:
        raise PayloadTooLargeError(
            f"{path.name} is {size:,} bytes, exceeding the {max_bytes:,} byte limit"
        )
    rows: list[dict] = []
    skipped = 0
    with open(path, "r", encoding="utf-8") as handle:
        for lineno, line in enumerate(handle, 1):
            text = line.strip()
            if not text:
                continue
            try:
                item = json.loads(text)
            except json.JSONDecodeError:
                skipped += 1
                log.warning("JSONL %s line %d: malformed JSON, skipping", path.name, lineno)
                continue
            if isinstance(item, dict):
                rows.append(item)
            if max_rows is not None and len(rows) >= max_rows:
                log.info("JSONL %s: hit row limit (%d), stopping", path.name, max_rows)
                break
    if skipped:
        log.warning("JSONL %s: skipped %d malformed lines out of %d total", path.name, skipped, skipped + len(rows))
    return rows


# ---------------------------------------------------------------------------
# Bundle schema validation
# ---------------------------------------------------------------------------

class BundleSchemaError(ValueError):
    """Raised when a structured bundle fails schema validation."""


def validate_bundle_schema(data: dict) -> None:
    """Enforce structural invariants on a ``structured_ingest_v1`` bundle.

    Checks:
      * ``manatuabon_schema`` is present and correct
      * Required keys exist
      * ``structured_evidence`` (if present) is a dict
      * ``significance`` (if present) is a number in [0, 1]
    """
    schema = str(data.get("manatuabon_schema") or data.get("manatuabon_ingest_schema") or "").strip().lower()
    if schema != "structured_ingest_v1":
        raise BundleSchemaError(f"Unsupported schema: '{schema}' (expected 'structured_ingest_v1')")

    missing = _REQUIRED_BUNDLE_KEYS - set(data.keys())
    if missing:
        raise BundleSchemaError(f"Bundle missing required keys: {sorted(missing)}")

    evidence = data.get("structured_evidence")
    if evidence is not None and not isinstance(evidence, dict):
        raise BundleSchemaError(
            f"'structured_evidence' must be a dict, got {type(evidence).__name__}"
        )

    sig = data.get("significance")
    if sig is not None:
        try:
            sig_f = float(sig)
        except (TypeError, ValueError):
            raise BundleSchemaError(f"'significance' must be numeric, got {sig!r}")
        if not (0.0 <= sig_f <= 1.0):
            raise BundleSchemaError(f"'significance' must be in [0, 1], got {sig_f}")


# ---------------------------------------------------------------------------
# Manifest validation
# ---------------------------------------------------------------------------

def validate_manifest_steps(manifest: dict, *, max_steps: int = MAX_MANIFEST_STEPS) -> None:
    """Reject manifests with too many steps (DoS guard)."""
    steps = manifest.get("steps", [])
    if len(steps) > max_steps:
        raise PayloadTooLargeError(
            f"Manifest has {len(steps)} steps, exceeding the {max_steps} limit"
        )

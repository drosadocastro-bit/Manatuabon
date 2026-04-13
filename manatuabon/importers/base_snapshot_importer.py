"""Shared utilities and base class for Manatuabon snapshot importers.

Consolidates boilerplate duplicated across all 9 snapshot importers (D8).
Each concrete importer only needs to implement domain-specific logic:
collect, build_bundle, and parse_args.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from db_init import ensure_runtime_db
from manatuabon_agent import AGENT_LOG_FILE, AgentLog, IngestAgent, MemoryManager
from pulsar_glitch_importer import DEFAULT_DB_PATH, DEFAULT_INBOX_DIR, write_bundle


# ---------------------------------------------------------------------------
# Shared utilities
# ---------------------------------------------------------------------------

class StructuredBundleOnlyNemotron:
    """Dummy LLM client that prevents accidental Nemotron calls during structured ingest."""

    def chat_json(self, *args, **kwargs):
        raise AssertionError("structured ingest should not call Nemotron")


def iso_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def sanitize_filename(text: str, fallback: str = "snapshot") -> str:
    return "".join(ch if ch.isalnum() else "_" for ch in text).strip("_") or fallback


def _coerce_float(value):
    if value in (None, "", "null", "None"):
        return None
    return float(value)


# ---------------------------------------------------------------------------
# File I/O
# ---------------------------------------------------------------------------

def write_snapshot_files(
    raw_data: dict,
    bundle: dict,
    output_dir: Path,
    label: str,
    *,
    filename_prefix: str,
) -> tuple[Path, Path, Path]:
    """Atomic-write raw snapshot + structured bundle to *output_dir*.

    Returns ``(raw_path, bundle_json_path, bundle_md_path)``.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    safe_label = sanitize_filename(label)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    raw_path = output_dir / f"{filename_prefix}_raw_{safe_label}_{stamp}.json"
    raw_tmp = raw_path.with_suffix(raw_path.suffix + ".tmp")
    with open(raw_tmp, "w", encoding="utf-8") as handle:
        json.dump(raw_data, handle, indent=2, ensure_ascii=False)
    raw_tmp.replace(raw_path)

    bundle_json, bundle_md = write_bundle(
        bundle, output_dir, label, filename_prefix=f"{filename_prefix}_bundle"
    )
    return raw_path, bundle_json, bundle_md


# ---------------------------------------------------------------------------
# Ingest
# ---------------------------------------------------------------------------

def ingest_bundle(bundle_path: Path, *, db_path: Path, agent_log_path: Path) -> dict:
    """Ingest a structured bundle into the runtime DB and return the memory dict."""
    ensure_runtime_db(db_path, migrate=False).close()
    memory = MemoryManager(db_path)
    agent = IngestAgent(StructuredBundleOnlyNemotron(), memory, AgentLog(agent_log_path))
    result = agent.ingest_file(bundle_path)
    if result is None:
        raise RuntimeError(f"Structured ingest returned no memory for {bundle_path.name}")
    return result


# ---------------------------------------------------------------------------
# Argparse helpers
# ---------------------------------------------------------------------------

def add_common_snapshot_args(parser: argparse.ArgumentParser) -> None:
    """Append the standard snapshot CLI arguments shared by all importers."""
    parser.add_argument(
        "--supports-hypothesis", default=None,
        help="Existing hypothesis ID to link the snapshot bundle to",
    )
    parser.add_argument(
        "--hypothesis-focus", default=None,
        help="Optional hypothesis focus label stored in bundle context",
    )
    parser.add_argument(
        "--evidence-only", action="store_true",
        help="Write the snapshot bundle as evidence only without generating a new hypothesis",
    )
    parser.add_argument(
        "--inbox", default=str(DEFAULT_INBOX_DIR),
        help="Output directory for raw snapshot and structured bundle files",
    )
    parser.add_argument(
        "--db", default=str(DEFAULT_DB_PATH),
        help="SQLite runtime DB path for optional direct ingest",
    )
    parser.add_argument(
        "--agent-log", default=str(AGENT_LOG_FILE),
        help="Agent log path used when --ingest is enabled",
    )
    parser.add_argument(
        "--ingest", action="store_true",
        help="After writing the structured bundle, ingest it directly into the runtime DB",
    )


# ---------------------------------------------------------------------------
# Main loop helper
# ---------------------------------------------------------------------------

def run_ingest_cli(
    args: argparse.Namespace,
    bundle_json: Path,
    *,
    raw_path: Path,
    bundle_md: Path,
    raw_label: str = "Raw snapshot",
) -> int:
    """Print standard output lines and optionally ingest into the DB.

    Call this from each importer's ``main()`` after writing files.
    """
    print(f"{raw_label} written: {raw_path}")
    print(f"Structured bundle written: {bundle_json}")
    print(f"Companion report written: {bundle_md}")
    if args.ingest:
        ingested = ingest_bundle(
            bundle_json,
            db_path=Path(args.db),
            agent_log_path=Path(args.agent_log),
        )
        print(f"Ingested memory #{ingested['id']} into DB: {Path(args.db)}")
        print(f"Ingest summary: {ingested['summary']}")
        generated = ingested.get("hypothesis_generated") or {}
        if generated.get("id") and generated.get("title"):
            print(f"Generated hypothesis: {generated['id']} - {generated['title']}")
    return 0

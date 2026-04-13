"""One-time source trust backfill for existing memories (ADR-008 §4).

Scans content and concept_tags of all memories at the default trust tier
(TRUST_TIER_F = 0.30) and upgrades them to the correct tier based on
recognized source patterns from SOURCE_TRUST_REGISTRY.

Design:
  - Idempotent: only touches memories at SOURCE_TRUST_DEFAULT
  - Deterministic: scans registry keys, no LLM, no network
  - Auditable: returns per-tier change counts and a full change log
  - Dry-run capable: preview mode that reports without writing
"""

from __future__ import annotations

import json
import logging
import sqlite3

from manatuabon.schema_constants import (
    SOURCE_TRUST_DEFAULT,
    SOURCE_TRUST_REGISTRY,
)

log = logging.getLogger("manatuabon")


def backfill_source_trust(
    db_path: str,
    *,
    dry_run: bool = False,
) -> dict:
    """Backfill source_trust for all memories still at the default tier.

    Args:
        db_path: Path to the Manatuabon SQLite database.
        dry_run: If True, compute changes but do not write them.

    Returns:
        Audit dict with keys: total_scanned, total_upgraded, tier_counts,
        changes (list of {id, old_trust, new_trust, reason}).
    """
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row

    rows = conn.execute(
        "SELECT id, content, concept_tags, source_trust "
        "FROM memories WHERE source_trust = ?",
        (SOURCE_TRUST_DEFAULT,),
    ).fetchall()

    changes: list[dict] = []

    for row in rows:
        mem_id = row["id"]
        content = (row["content"] or "").lower()
        tags_raw = row["concept_tags"] or "[]"
        try:
            tags = json.loads(tags_raw) if tags_raw else []
        except (json.JSONDecodeError, TypeError):
            tags = []

        best_trust = SOURCE_TRUST_DEFAULT
        best_reason = "no match"

        # Scan content against every registry key
        for key, trust in SOURCE_TRUST_REGISTRY.items():
            if key.lower() in content and trust > best_trust:
                best_trust = trust
                best_reason = f"content match: {key}"

        # Scan each tag against registry keys
        for tag in tags:
            tag_lower = tag.lower() if isinstance(tag, str) else ""
            for key, trust in SOURCE_TRUST_REGISTRY.items():
                key_lower = key.lower()
                if (key_lower in tag_lower or tag_lower in key_lower) and trust > best_trust:
                    best_trust = trust
                    best_reason = f"tag match: {tag} -> {key}"

        if best_trust > SOURCE_TRUST_DEFAULT:
            changes.append({
                "id": mem_id,
                "old_trust": SOURCE_TRUST_DEFAULT,
                "new_trust": best_trust,
                "reason": best_reason,
            })

    if not dry_run and changes:
        for change in changes:
            conn.execute(
                "UPDATE memories SET source_trust = ? WHERE id = ?",
                (change["new_trust"], change["id"]),
            )
        conn.commit()
        log.info(
            "Source trust backfill: upgraded %d / %d memories",
            len(changes), len(rows),
        )

    conn.close()

    # Build tier summary
    tier_counts: dict[float, int] = {}
    for c in changes:
        tier_counts[c["new_trust"]] = tier_counts.get(c["new_trust"], 0) + 1

    return {
        "total_scanned": len(rows),
        "total_upgraded": len(changes),
        "tier_counts": tier_counts,
        "changes": changes,
        "dry_run": dry_run,
    }


if __name__ == "__main__":
    import sys
    from pathlib import Path

    db = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("manatuabon.db")
    if not db.exists():
        print(f"DB not found: {db}")
        sys.exit(1)

    print(f"=== Backfill dry run on {db} ===")
    result = backfill_source_trust(str(db), dry_run=True)
    print(f"Scanned: {result['total_scanned']}")
    print(f"Would upgrade: {result['total_upgraded']}")
    for tier, count in sorted(result["tier_counts"].items(), reverse=True):
        print(f"  trust={tier:.2f}: {count} memories")

    if result["total_upgraded"] > 0:
        answer = input("\nApply changes? [y/N] ")
        if answer.strip().lower() == "y":
            result = backfill_source_trust(str(db), dry_run=False)
            print(f"Done — upgraded {result['total_upgraded']} memories.")
        else:
            print("Aborted.")

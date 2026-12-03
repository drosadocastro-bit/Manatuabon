"""
Manatuabon MCP Server — exposes agent memories as Model Context Protocol
tools for any MCP-compatible client.

Runs over stdio (default) or SSE transport.
Usage:
    python -m manatuabon.mcp.mcp_server              # stdio transport (for IDE / Claude Desktop)
    python -m manatuabon.mcp.mcp_server --sse 8808   # SSE transport on port 8808
"""

import json
import logging
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

from mcp.server.fastmcp import FastMCP

from manatuabon import PROJECT_ROOT

# ---------------------------------------------------------------------------
# Paths — resolved relative to project root
# ---------------------------------------------------------------------------
_BASE_DIR = PROJECT_ROOT
_DB_PATH = _BASE_DIR / "manatuabon.db"

log = logging.getLogger("manatuabon.mcp")

# ---------------------------------------------------------------------------
# Lightweight DB helpers (read-only where possible, no MemoryManager import
# needed — keeps the MCP server self-contained and avoids circular deps)
# ---------------------------------------------------------------------------

def _conn():
    """Open a read-only SQLite connection with Row factory."""
    conn = sqlite3.connect(f"file:{_DB_PATH}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def _rw_conn():
    """Open a read-write SQLite connection with Row factory."""
    conn = sqlite3.connect(str(_DB_PATH))
    conn.row_factory = sqlite3.Row
    return conn


def _rows_to_dicts(rows):
    return [dict(r) for r in rows]


def _parse_json_field(value, default=None):
    if default is None:
        default = []
    if not value:
        return default
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, (list, dict)) else default
    except (json.JSONDecodeError, TypeError):
        return default


def _clamp(val, lo=0.0, hi=1.0, default=0.5):
    try:
        return round(min(max(float(val), lo), hi), 3)
    except (TypeError, ValueError):
        return default


def _confidence_label(score: float) -> str:
    if score >= 0.75:
        return "high"
    if score >= 0.45:
        return "medium"
    return "low"


def _safe_int(val, default=0):
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


# ---------------------------------------------------------------------------
# MCP Server
# ---------------------------------------------------------------------------

mcp = FastMCP(
    "Manatuabon",
    instructions=(
        "Manatuabon is an offline-first astrophysics RAG observatory. "
        "Use these tools to search and list agent memories. "
        "All confidence scores are 0.0–1.0. Domain tags include: "
        "sgra, pulsars, gravitational_waves, exoplanets, cosmology, etc. "
        "Treat retrieval results as probabilistic evidence, not ground truth."
    ),
)

# ── Memory Tools ──────────────────────────────────────────────────────────

@mcp.tool()
def search_memories(
    query: str,
    domain: str | None = None,
    limit: int = 20,
) -> str:
    """Search agent memories by keyword.  Returns matching memories sorted by
    recency.  Optionally filter by domain tag (e.g. 'sgra', 'pulsars').

    Use this as the primary retrieval tool — always check memory evidence
    before generating claims about astrophysics data.
    """
    limit = min(max(limit, 1), 100)
    with _conn() as conn:
        # FTS is not available; use LIKE-based keyword search across content
        words = [w.strip() for w in query.split() if w.strip()]
        if not words:
            return json.dumps({"error": "Empty query"})

        conditions = ["(" + " OR ".join(
            ["content LIKE ?"] * len(words)
        ) + ")"]
        params: list = [f"%{w}%" for w in words]

        if domain:
            conditions.append("domain_tags LIKE ?")
            params.append(f'%"{domain}"%')

        sql = (
            "SELECT id, timestamp, content, concept_tags, significance, "
            "domain_tags "
            f"FROM memories WHERE {' AND '.join(conditions)} "
            "ORDER BY id DESC LIMIT ?"
        )
        params.append(limit)
        rows = conn.execute(sql, params).fetchall()

    results = []
    for r in rows:
        results.append({
            "id": r["id"],
            "timestamp": r["timestamp"],
            "summary": r["content"],
            "entities": _parse_json_field(r["concept_tags"]),
            "domain_tags": _parse_json_field(r["domain_tags"]),
            "confidence": _clamp(r["significance"]),
            "confidence_label": _confidence_label(_clamp(r["significance"])),
        })

    return json.dumps({
        "query": query,
        "domain_filter": domain,
        "count": len(results),
        "memories": results,
    }, default=str)


@mcp.tool()
def get_memory(memory_id: int) -> str:
    """Retrieve a single memory by ID with full detail."""
    with _conn() as conn:
        row = conn.execute(
            "SELECT id, timestamp, content, concept_tags, significance, "
            "domain_tags "
            "FROM memories WHERE id=?",
            (memory_id,),
        ).fetchone()

    if not row:
        return json.dumps({"error": f"Memory #{memory_id} not found"})

    return json.dumps({
        "id": row["id"],
        "timestamp": row["timestamp"],
        "summary": row["content"],
        "entities": _parse_json_field(row["concept_tags"]),
        "domain_tags": _parse_json_field(row["domain_tags"]),
        "confidence": _clamp(row["significance"]),
        "confidence_label": _confidence_label(_clamp(row["significance"])),
    }, default=str)


@mcp.tool()
def list_memories(
    domain: str | None = None,
    min_confidence: float = 0.0,
    limit: int = 50,
) -> str:
    """List recent agent memories with optional filters.

    - domain: filter by domain tag (e.g. 'sgra', 'pulsars')
    - min_confidence: minimum confidence threshold (0.0–1.0)
    - limit: max results (1–100)
    """
    limit = min(max(limit, 1), 100)
    conditions = []
    params: list = []

    if domain:
        conditions.append("domain_tags LIKE ?")
        params.append(f'%"{domain}"%')

    if min_confidence > 0.0:
        conditions.append("significance >= ?")
        params.append(min_confidence)

    where = f"WHERE {' AND '.join(conditions)}" if conditions else ""

    with _conn() as conn:
        rows = conn.execute(
            f"SELECT id, timestamp, content, concept_tags, significance, "
            f"domain_tags "
            f"FROM memories {where} ORDER BY id DESC LIMIT ?",
            params + [limit],
        ).fetchall()

    results = []
    for r in rows:
        results.append({
            "id": r["id"],
            "timestamp": r["timestamp"],
            "summary": (r["content"] or "")[:200],
            "domain_tags": _parse_json_field(r["domain_tags"]),
            "confidence": _clamp(r["significance"]),
            "confidence_label": _confidence_label(_clamp(r["significance"])),
        })

    return json.dumps({"count": len(results), "memories": results}, default=str)


# ── Summary / Stats ───────────────────────────────────────────────────────

@mcp.tool()
def observatory_stats() -> str:
    """Get a high-level summary of the Manatuabon observatory state:
    total memories and pending simulations."""
    with _conn() as conn:
        mem_count = conn.execute("SELECT COUNT(*) FROM memories").fetchone()[0]
        pending_sims = conn.execute(
            "SELECT COUNT(*) FROM simulations WHERE status='pending'"
        ).fetchone()[0]

    return json.dumps({
        "total_memories": mem_count,
        "pending_simulations": pending_sims,
    })


# ── Resources ─────────────────────────────────────────────────────────────

@mcp.resource("manatuabon://observatory/stats")
def resource_stats() -> str:
    """Live observatory statistics as a readable resource."""
    return observatory_stats()


# ── Entrypoint ────────────────────────────────────────────────────────────

def main():
    transport = "stdio"
    port = None

    if "--sse" in sys.argv:
        transport = "sse"
        idx = sys.argv.index("--sse")
        if idx + 1 < len(sys.argv):
            port = int(sys.argv[idx + 1])
        else:
            port = 8808

    if transport == "sse":
        import uvicorn
        log.info("MCP server starting on SSE transport, port %d", port)
        uvicorn.run(mcp.sse_app(), host="127.0.0.1", port=port)
    else:
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()

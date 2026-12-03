"""
MANATUABON BRIDGE — HTTP API for the Agent
=============================================
Exposes the agent's brain to the HTML frontend.
Runs on port 7777 (default), started by ``python -m manatuabon``.

Endpoints:
  GET  /status       → agent health + memory count
  GET  /memories     → all agent memories
  GET  /query?q=...  → Nemotron query with memory context
  POST /ingest       → manual text ingest { text, source }
  GET  /agent_log    → last 50 activities
"""

import asyncio, json, logging
from pathlib import Path
from aiohttp import web
import aiohttp as aiohttp_client

log = logging.getLogger("manatuabon.bridge")

# These are injected by run_bridge() at startup
_ingest_agent = None
_memory = None
_agent_log = None
_nemotron = None
_start_time = None

from manatuabon import PROJECT_ROOT
from manatuabon.audit.agent_k import audit_answer
from manatuabon.schema_constants import (
    CHAT_ACTIVE_MESSAGE_LIMIT,
    CHAT_RECENT_MESSAGE_LIMIT,
    CHAT_SUMMARY_CONTEXT_LIMIT,
)

_BASE_DIR = PROJECT_ROOT


def clamp_confidence(value, default=0.5):
    try:
        return round(min(max(float(value), 0.0), 1.0), 3)
    except (TypeError, ValueError):
        return default


def confidence_label(score: float) -> str:
    if score >= 0.75:
        return "high"
    if score >= 0.45:
        return "medium"
    return "low"


def build_query_confidence(referenced_memories: list, response_text: str) -> dict:
    import re

    sentences = max(1, len([part for part in re.split(r"[.!?]+", response_text or "") if part.strip()]))
    citation_mentions = len(re.findall(r"(?:\[?Memory\s*#(\d+)\]?|#(\d+))", response_text or "", flags=re.IGNORECASE))
    citation_density = min(citation_mentions / sentences, 1.0)

    if not referenced_memories:
        unsupported_synthesis_penalty = 0.18 if len((response_text or "").split()) > 40 else 0.08
        score = clamp_confidence((0.26 if response_text else 0.0) - unsupported_synthesis_penalty)
        return {
            "score": score,
            "label": confidence_label(score),
            "reason": "No specific memories were cited in the answer.",
            "factors": {
                "referenced_memories": 0,
                "average_memory_confidence": 0.0,
                "citation_density": 0.0,
                "fallback_penalty": 1.0 if not response_text else 0.0,
                "unsupported_synthesis_penalty": unsupported_synthesis_penalty,
            },
        }

    avg_memory_confidence = sum(clamp_confidence(m.get("confidence", 0.5)) for m in referenced_memories) / len(referenced_memories)
    coverage_score = min(len(referenced_memories) / 3, 1.0)
    cited_with_ids = 1.0 if citation_mentions else 0.0
    low_quality_penalty = 0.15 if any("AI analysis unavailable" in m.get("summary", "") for m in referenced_memories) else 0.0
    unsupported_synthesis_penalty = 0.12 if citation_density < 0.34 and len((response_text or "").split()) > 80 else 0.0

    score = clamp_confidence(
        0.1
        + 0.42 * avg_memory_confidence
        + 0.2 * coverage_score
        + 0.18 * citation_density
        + 0.1 * cited_with_ids
        - low_quality_penalty
        - unsupported_synthesis_penalty
    )
    reason = f"Based on {len(referenced_memories)} cited memorie(s) with average evidence confidence {avg_memory_confidence:.2f} and citation density {citation_density:.2f}."
    if low_quality_penalty:
        reason += " Penalized because at least one cited memory lacks AI extraction."
    if unsupported_synthesis_penalty:
        reason += " Penalized because the answer makes broad claims with too few citations per sentence."

    return {
        "score": score,
        "label": confidence_label(score),
        "reason": reason,
        "factors": {
            "referenced_memories": len(referenced_memories),
            "average_memory_confidence": round(avg_memory_confidence, 3),
            "coverage_score": round(coverage_score, 3),
            "citation_density": round(citation_density, 3),
            "citation_mentions": citation_mentions,
            "low_quality_penalty": low_quality_penalty,
            "unsupported_synthesis_penalty": unsupported_synthesis_penalty,
        },
    }


def build_dialogue_query(prompt: str, messages: list | None = None, summaries: list | None = None) -> str:
    summary_lines = []
    for item in (summaries or [])[-CHAT_SUMMARY_CONTEXT_LIMIT:]:
        summary = (item.get("summary") or "").strip()
        if summary:
            source_range = item.get("source_message_range") or {}
            first_id = source_range.get("first_message_id")
            last_id = source_range.get("last_message_id")
            range_label = f"messages {first_id}-{last_id}" if first_id is not None and last_id is not None else "raw range unavailable"
            summary_type = item.get("summary_type", "unknown_summary")
            warnings = ", ".join(item.get("warnings") or ["continuity_only"])
            summary_lines.append(
                f"- {summary_type}; {range_label}; warnings={warnings}; summary={summary}"
            )

    if not messages and not summary_lines:
        return prompt

    transcript = []
    for entry in messages[-8:]:
        role = (entry.get("role") or "user").strip().lower()
        content = (entry.get("content") or "").strip()
        if role not in {"user", "assistant"} or not content:
            continue
        transcript.append(f"{role.title()}: {content}")

    if not transcript and not summary_lines:
        return prompt

    sections = [
        "Context policy: old chat is continuity only; not evidence. "
        "Ground every factual claim in Layer 4 memory records, not in archived chat summaries. "
        "Layer 5 raw archive retrieval is disabled unless explicitly requested."
    ]

    sections.append(f"Layer 1 - Current user query:\n{prompt}")


    if transcript:
        sections.append("Layer 2 - Recent active-session chat:\n" + "\n".join(transcript))

    if summary_lines:
        sections.append(
            "Layer 3 - Archived chat summaries (continuity only; not evidence):\n"
            + "\n".join(summary_lines)
        )

    sections.append("Layer 4 - Memory records: supplied separately in the system prompt.")
    sections.append("Layer 5 - Optional raw archive retrieval: unavailable unless the user explicitly asks for archived raw chat.")
    return "\n\n".join(sections)


def memory_context_items() -> list[str]:
    memories = _memory.get_memories()
    return [f"Memory #{m['id']} ({m['timestamp'][:10]}): {m['summary']}" for m in memories[-20:]]


AGENT_INSTRUCTIONS = (
    "Answer Danny's question using your memory context. Cite every factual claim you rely on with exact "
    "memory references in the form [Memory #ID]. If the memory bank is insufficient, say that explicitly "
    "instead of guessing."
)


async def audit_llm_answer(route: str, model: str, user_prompt: str, answer: str) -> dict:
    return await asyncio.get_running_loop().run_in_executor(
        None, audit_answer, route, model, [AGENT_INSTRUCTIONS], user_prompt, memory_context_items(), answer,
    )


def build_agent_context():
    items = memory_context_items()
    mem_context = "\n".join(items) if items else "No agent memories yet."


    system_prompt = f"""You are MANATUABON, an astrophysics intelligence built by Danny from Bayamón, Puerto Rico.
You have access to a memory bank of archive observations and analyses.
{AGENT_INSTRUCTIONS}

MEMORY BANK (recent):
{mem_context}"""

    return system_prompt


def extract_referenced_memories(response_text: str) -> list[int]:
    import re

    return sorted({
        int(match)
        for groups in re.findall(r"(?:\[?Memory\s*#(\d+)\]?|#(\d+))", response_text or "", flags=re.IGNORECASE)
        for match in groups
        if match
    })


def extract_cloud_text(data: dict) -> str:
    content = data.get("content") or []
    chunks = []
    for item in content:
        if item.get("type") == "text" and item.get("text"):
            chunks.append(item["text"])
    return "\n".join(chunks).strip()


# Trusted origins for CORS (localhost variants used by the HTML frontends)
_ALLOWED_ORIGINS = {
    "http://127.0.0.1:8765", "http://localhost:8765",
    "http://127.0.0.1:8766", "http://localhost:8766",
    "http://127.0.0.1:7777", "http://localhost:7777",
    "null",  # file:// origin sent by browsers opening local .html files
}


def cors_headers(origin: str = ""):
    allowed = origin if origin in _ALLOWED_ORIGINS else ""
    return {
        "Access-Control-Allow-Origin": allowed,
        "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type",
    }


@web.middleware
async def cors_middleware(request, handler):
    """Inject CORS headers into every response based on the request Origin."""
    origin = request.headers.get("Origin", "")
    resp = await handler(request)
    for key, value in cors_headers(origin).items():
        resp.headers[key] = value
    return resp


def safe_limit(value, default: int = 50, max_limit: int = 1000) -> int:
    """Clamp a user-supplied limit to [1, max_limit]."""
    try:
        return max(1, min(int(value), max_limit))
    except (ValueError, TypeError):
        return default


def json_response(data, status=200):
    return web.json_response(data, status=status)


def error_response(code: str, detail: str, status: int = 500):
    """Standard error envelope per ADR-006."""
    return json_response({"error": code, "detail": detail}, status=status)


# ─── HANDLERS ────────────────────────────────────────────────────────

async def handle_options(request):
    """Handle CORS preflight requests."""
    origin = request.headers.get("Origin", "")
    return web.Response(status=204, headers=cors_headers(origin))


async def handle_status(request):
    """GET /status → agent health."""
    try:
        stats = _memory.get_stats()
        logs = _agent_log.recent(5)
        last_ingest = None
        for entry in reversed(logs):
            if entry["action"] in ("ingest_complete", "manual_ingest"):
                last_ingest = entry["timestamp"]
                break

        return json_response({
            "running": True,
            "memories": stats["total_memories"],
            "pending_simulations": stats["pending_simulations"],
            "last_ingest": last_ingest,
            "uptime_since": _start_time,
        })
    except Exception as e:
        log.error("status error: %s", e)
        return error_response("internal_error", "Internal server error", 500)


async def handle_memories(request):
    """GET /memories → all agent memories."""
    try:
        memories = _memory.get_memories()
        return json_response(memories)
    except Exception as e:
        log.error("memories error: %s", e)
        return error_response("internal_error", "Internal server error", 500)


async def handle_query(request):
    """GET/POST /query → Nemotron answers with memory context."""
    messages = []
    query = ""

    if request.method == "POST":
        try:
            body = await request.json()
        except Exception:
            return error_response("bad_request", "Invalid JSON body", 400)

        query = (body.get("prompt") or body.get("q") or "").strip()
        messages = body.get("messages") or []
        if not query and messages:
            for entry in reversed(messages):
                if (entry.get("role") or "").strip().lower() == "user":
                    query = (entry.get("content") or "").strip()
                    if query:
                        break
    else:
        query = request.query.get("q", "").strip()

    if not query:
        return error_response("bad_request", "Missing query text", 400)

    system_prompt = build_agent_context()

    try:
        _memory.enforce_chat_rollover(max_active_messages=CHAT_ACTIVE_MESSAGE_LIMIT, reason="query_context_limit")
        summaries = _memory.get_recent_chat_summaries(limit=CHAT_SUMMARY_CONTEXT_LIMIT)
    except Exception as e:
        log.warning("chat rollover unavailable: %s", e)
        summaries = []

    dialogue_query = build_dialogue_query(query, messages, summaries=summaries)
    response_text = _nemotron.chat(system_prompt, dialogue_query, temperature=0.5, max_tokens=2048)
    if not response_text:
        return json_response({
            "answer": "Could not reach Nemotron. Is LM Studio running?",
            "sources": [],
            "confidence": 0.0,
            "confidence_details": {
                "score": 0.0,
                "label": "low",
                "reason": "Local model did not return a response.",
                "factors": {
                    "referenced_memories": 0,
                    "average_memory_confidence": 0.0,
                    "coverage_score": 0.0,
                    "citation_density": 0.0,
                    "low_quality_penalty": 0.0,
                },
            },
        })

    referenced = extract_referenced_memories(response_text)
    referenced_memories = _memory.get_memories_by_ids(referenced)
    confidence = build_query_confidence(referenced_memories, response_text)
    audit = await audit_llm_answer("query", getattr(_nemotron, "model", "local"), dialogue_query, response_text)

    return json_response({
        "answer": response_text,
        "sources": referenced,
        "confidence": confidence["score"],
        "confidence_details": confidence,
        "audit": audit,
    })


async def handle_ingest(request):
    """POST /ingest → manual text ingest."""
    try:
        body = await request.json()
    except Exception:
        return error_response("bad_request", "Invalid JSON body", 400)

    text = body.get("text", "").strip()
    source = body.get("source", "manual")
    if not text:
        return error_response("bad_request", "Missing 'text' field", 400)

    memory_obj = _ingest_agent.ingest_text(text, source)
    if memory_obj:
        return json_response({
            "memory_id": memory_obj["id"],
            "summary": memory_obj["summary"],
            "entities": memory_obj["entities"],
            "confidence": memory_obj.get("confidence", memory_obj.get("importance", 0.5)),
            "confidence_label": confidence_label(memory_obj.get("confidence", memory_obj.get("importance", 0.5))),
            "confidence_reason": memory_obj.get("confidence_reason", "No confidence reason recorded."),
        })
    return error_response("internal_error", "Ingest failed", 500)


async def handle_agent_log(request):
    """GET /agent_log → last 50 activities."""
    try:
        entries = _agent_log.recent(50)
        return json_response(entries)
    except Exception as e:
        log.error("agent-log error: %s", e)
        return error_response("internal_error", "Internal server error", 500)


async def handle_simulations(request):
    """GET /simulations → get all queued simulations."""
    try:
        queue = _memory.get_simulation_queue()
        return json_response(queue)
    except Exception as e:
        log.error("simulations error: %s", e)
        return error_response("internal_error", "Internal server error", 500)

async def handle_dequeue_simulation(request):
    """POST /simulations/dequeue → Colab pulls next pending task."""
    try:
        task = _memory.dequeue_simulation()
        if task:
            return json_response(task)
        return json_response({"status": "empty"})
    except Exception as e:
        log.error("dequeue-simulation error: %s", e)
        return error_response("internal_error", "Internal server error", 500)


async def handle_cloud_proxy(request):
    """POST /cloud → proxy Anthropic API calls from the browser.
    Body: { api_key: str, body: dict }
    This avoids CORS / mixed-content issues by making the call server-side.
    """
    try:
        payload = await request.json()
    except Exception:
        return error_response("bad_request", "Invalid JSON body", 400)

    api_key = payload.get("api_key", "").strip()
    anthropic_body = payload.get("body")

    if not api_key:
        return error_response("bad_request", "Missing api_key", 400)
    if not anthropic_body:
        return error_response("bad_request", "Missing body", 400)

    anthropic_url = "https://api.anthropic.com/v1/messages"
    headers = {
        "Content-Type": "application/json",
        "x-api-key": api_key,
        "anthropic-version": "2023-06-01",
    }

    try:
        async with aiohttp_client.ClientSession() as session:
            async with session.post(anthropic_url, headers=headers,
                                    json=anthropic_body, timeout=aiohttp_client.ClientTimeout(total=60)) as resp:
                resp_body = await resp.text()
                return web.Response(
                    text=resp_body,
                    status=resp.status,
                    content_type="application/json",
                )
    except aiohttp_client.ClientError as e:
        log.error("Cloud proxy network error: %s", e)
        return error_response("bad_gateway", "Cloud proxy network error", 502)
    except Exception as e:
        log.error("Cloud proxy error: %s", e)
        return error_response("internal_error", "Internal server error", 500)


async def handle_cloud_query(request):
    """POST /cloud/query → grounded Anthropic query with source/confidence scoring."""
    try:
        payload = await request.json()
    except Exception:
        return error_response("bad_request", "Invalid JSON body", 400)

    api_key = (payload.get("api_key") or "").strip()
    prompt = (payload.get("prompt") or "").strip()
    messages = payload.get("messages") or []

    if not api_key:
        return error_response("bad_request", "Missing api_key", 400)
    if not prompt and messages:
        for entry in reversed(messages):
            if (entry.get("role") or "").strip().lower() == "user":
                prompt = (entry.get("content") or "").strip()
                if prompt:
                    break
    if not prompt:
        return error_response("bad_request", "Missing prompt", 400)

    system_prompt = build_agent_context()
    dialogue_query = build_dialogue_query(prompt, messages)

    anthropic_url = "https://api.anthropic.com/v1/messages"
    headers = {
        "Content-Type": "application/json",
        "x-api-key": api_key,
        "anthropic-version": "2023-06-01",
    }
    anthropic_body = {
        "model": payload.get("model") or "claude-sonnet-4-20250514",
        "max_tokens": int(payload.get("max_tokens") or 1000),
        "system": system_prompt,
        "messages": [{"role": "user", "content": dialogue_query}],
    }

    try:
        async with aiohttp_client.ClientSession() as session:
            async with session.post(
                anthropic_url,
                headers=headers,
                json=anthropic_body,
                timeout=aiohttp_client.ClientTimeout(total=90),
            ) as resp:
                resp_text = await resp.text()
                if resp.status >= 400:
                    return web.Response(
                        text=resp_text,
                        status=resp.status,
                        content_type="application/json",
                    )
                data = json.loads(resp_text)
    except aiohttp_client.ClientError as e:
        log.error("Cloud grounded query network error: %s", e)
        return error_response("bad_gateway", "Cloud query network error", 502)
    except Exception as e:
        log.error("Cloud grounded query error: %s", e)
        return error_response("internal_error", "Internal server error", 500)

    answer = extract_cloud_text(data)
    referenced = extract_referenced_memories(answer)
    referenced_memories = _memory.get_memories_by_ids(referenced)
    confidence = build_query_confidence(referenced_memories, answer)
    audit = await audit_llm_answer("cloud_query", anthropic_body["model"], dialogue_query, answer)
    return json_response({
        "answer": answer,
        "sources": referenced,
        "confidence": confidence["score"],
        "confidence_details": confidence,
        "audit": audit,
        "provider": "anthropic",
        "raw": data,
    })

# ─── PERSISTENT CHAT HISTORY HANDLERS ─────────────────────────────────

async def handle_get_chat(request):
    """GET /api/chat → fetch recent chat history."""
    try:
        limit = safe_limit(
            request.query.get("limit", str(CHAT_RECENT_MESSAGE_LIMIT)),
            default=CHAT_RECENT_MESSAGE_LIMIT,
            max_limit=200,
        )
        include_archived = request.query.get("include_archived", "false").lower() == "true"
        history = _memory.get_chat_history(limit=limit, include_archived=include_archived)
        return json_response(history)
    except Exception as e:
        log.error("get-chat error: %s", e)
        return error_response("internal_error", "Internal server error", 500)

async def handle_post_chat(request):
    """POST /api/chat → push a new message to SQL history."""
    try:
        body = await request.json()
        role = (body.get("role") or "").strip()
        content = (body.get("content") or "").strip()
        if not role or not content:
            return error_response("bad_request", "Missing role or content", 400)
        _memory.add_chat_message(role, content, body.get("metadata"))
        rollover = _memory.enforce_chat_rollover(max_active_messages=CHAT_ACTIVE_MESSAGE_LIMIT, reason="chat_message_limit")
        payload = {"status": "ok"}
        if rollover:
            payload["archived_session"] = rollover
        return json_response(payload)
    except ValueError as e:
        return error_response("bad_request", str(e), 400)
    except Exception as e:
        log.error("post-chat error: %s", e)
        return error_response("internal_error", "Internal server error", 500)

async def handle_viz_transients(request):
    """GET /api/viz/transients?target=...&limit=20 → High-energy monitor data."""
    try:
        target = request.query.get("target", "Sgr A*")
        limit = safe_limit(request.query.get("limit", "20"), default=20, max_limit=500)
        transients = _memory.get_transients(target=target, limit=limit)
        return json_response(transients)
    except Exception as e:
        log.error("viz/transients error: %s", e)
        return error_response("internal_error", "Internal server error", 500)

# ─── OBSERVATORY VIZ HANDLERS ─────────────────────────────────────────

async def handle_viz_timeline(request):
    """GET /api/viz/timeline → MAST queue history for observation timeline."""
    try:
        queue = _memory.get_mast_queue_stats()
        return json_response(queue)
    except Exception as e:
        log.error("viz/timeline error: %s", e)
        return error_response("internal_error", "Internal server error", 500)


async def handle_viz_skymap(request):
    """GET /api/viz/skymap → RA/Dec positions from completed MAST targets."""
    import glob
    skymap_points = []
    inbox = _BASE_DIR / "inbox"
    for f in inbox.glob("STScI_Data_*.json"):
        try:
            with open(f, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            coords = data.get("coordinates", {})
            if coords.get("ra") and coords.get("dec"):
                skymap_points.append({
                    "target": data.get("target", "unknown"),
                    "ra": coords["ra"],
                    "dec": coords["dec"],
                    "obs_count": data.get("obs_count", 0),
                    "instruments": data.get("instruments", []),
                    "collections": data.get("collections", []),
                })
        except Exception:
            pass
    return json_response(skymap_points)


# ─── APP FACTORY ─────────────────────────────────────────────────────

def create_bridge_app():
    app = web.Application(
        middlewares=[cors_middleware],
        client_max_size=1024 * 512,  # 512 KB max request body
    )

    # CORS preflight for all routes
    app.router.add_route("OPTIONS", "/{path:.*}", handle_options)

    # API endpoints
    app.router.add_get("/status", handle_status)
    app.router.add_get("/memories", handle_memories)
    app.router.add_get("/query", handle_query)
    app.router.add_post("/query", handle_query)
    app.router.add_post("/ingest", handle_ingest)
    app.router.add_get("/agent_log", handle_agent_log)
    app.router.add_get("/simulations", handle_simulations)
    app.router.add_post("/simulations/dequeue", handle_dequeue_simulation)
    app.router.add_post("/cloud", handle_cloud_proxy)
    app.router.add_post("/cloud/query", handle_cloud_query)
    
    # Persistent Chat Sync
    app.router.add_get("/api/chat", handle_get_chat)
    app.router.add_post("/api/chat", handle_post_chat)
    
    # Observatory visualization endpoints
    app.router.add_get("/api/viz/timeline", handle_viz_timeline)
    app.router.add_get("/api/viz/skymap", handle_viz_skymap)

    # High-Energy Transients (Phase 19)
    app.router.add_get("/api/viz/transients", handle_viz_transients)

    return app


def run_bridge(port, ingest_agent, memory, agent_log, nemotron):
    """Start the bridge server (called from ``python -m manatuabon`` in a thread)."""
    global _ingest_agent, _memory, _agent_log, _nemotron, _start_time
    _ingest_agent = ingest_agent
    _memory = memory
    _agent_log = agent_log
    _nemotron = nemotron

    from datetime import datetime
    _start_time = datetime.now().isoformat()

    app = create_bridge_app()
    log.info("Bridge API starting on http://127.0.0.1:%d", port)
    web.run_app(app, host="127.0.0.1", port=port, print=None, handle_signals=False)

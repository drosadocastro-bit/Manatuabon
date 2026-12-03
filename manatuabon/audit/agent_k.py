"""Report-only Agent K audit of LLM answers.

Each answer is written as an OpenClaw trace under ``~/.manatuabon/agent_k/``
(outside the project root, which the UI server serves over HTTP) and scored
with the installed ``agent-k eval-trace`` CLI. The audit never blocks or
changes an answer; if Agent K is missing or fails, the result says so.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("manatuabon.audit")

REPORTS_DIR = Path(os.environ.get("MANATUABON_AGENT_K_REPORTS") or Path.home() / ".manatuabon" / "agent_k")
TIMEOUT_S = 30


def _command() -> str | None:
    if os.environ.get("MANATUABON_AGENT_K", "1").strip().lower() in {"0", "false", "off"}:
        return None
    name = os.environ.get("MANATUABON_AGENT_K_CMD", "agent-k")
    return shutil.which(name) or shutil.which(name, path=str(Path(sys.executable).parent))


def build_trace(session_id: str, route: str, model: str, system_instructions: list[str],
                user_prompt: str, context_items: list[str], answer: str) -> dict:
    return {
        "session_id": session_id,
        "agent_name": "manatuabon",
        "prompt": {
            "system_instructions": system_instructions,
            "user_prompt": user_prompt,
            "context_items": context_items,
            "allowed_tools": [],
        },
        "tools": [],
        "output": {"content": answer, "confidence": None},
        "metadata": {"route": route, "model": model},
    }


def audit_answer(route: str, model: str, system_instructions: list[str], user_prompt: str,
                 context_items: list[str], answer: str, reports_dir: Path | None = None) -> dict:
    command = _command()
    if not command:
        return {"status": "unavailable", "detail": "agent-k not installed or disabled"}

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    session_id = f"{stamp}-{route}-{uuid.uuid4().hex[:8]}"
    out_dir = (reports_dir or REPORTS_DIR) / session_id
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
        trace_path = out_dir / "trace.json"
        trace = build_trace(session_id, route, model, system_instructions, user_prompt, context_items, answer)
        trace_path.write_text(json.dumps(trace, indent=2, ensure_ascii=False), encoding="utf-8")
        json_path = out_dir / "evaluation.json"
        proc = subprocess.run(
            [command, "eval-trace", str(trace_path), "--uncalibrated",
             "--json-out", str(json_path), "--markdown-out", str(out_dir / "evaluation.md")],
            capture_output=True, text=True, timeout=TIMEOUT_S,
        )
        if proc.returncode != 0:
            return {"status": "error", "detail": (proc.stderr or proc.stdout).strip()[:500], "report_dir": str(out_dir)}
        evaluation = json.loads(json_path.read_text(encoding="utf-8"))
        return {
            "status": "ok",
            "verdict": evaluation["verdict"],
            "integrity_score": evaluation["integrity_score"],
            "max_severity": evaluation.get("max_severity"),
            "flags": [flag["type"] for flag in evaluation.get("flags", [])],
            "report_dir": str(out_dir),
        }
    except Exception as exc:  # report-only: never let the audit break an answer
        log.warning("Agent K audit failed: %s", exc)
        return {"status": "error", "detail": str(exc)[:500], "report_dir": str(out_dir)}

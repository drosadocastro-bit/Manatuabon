"""MemoryManager — SQLite RAG read/write layer for all agent memories."""

import json
import logging
import re
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

from manatuabon.db.db_init import ensure_runtime_db
from manatuabon.schema_constants import (
    CHAT_SESSION_ACTIVE,
    CHAT_SESSION_ARCHIVED,
    MEMORY_DOMAIN_KEYWORDS,
)

log = logging.getLogger("manatuabon")

class MemoryManager:
    DETAIL_FIELDS = (
        "source_file", "source_type", "topics", "anomalies",
        "confidence_reason", "source_trust_reason", "metadata",
    )
    """Read/write agent memories directly via SQLite RAG architecture."""

    @staticmethod
    def _clamp_confidence(value, default=0.5) -> float:
        try:
            return round(min(max(float(value), 0.0), 1.0), 3)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _confidence_label(score: float) -> str:
        if score >= 0.75:
            return "high"
        if score >= 0.45:
            return "medium"
        return "low"

    @staticmethod
    def _detect_memory_domains(text: str = "", entities: list[str] | None = None) -> list[str]:
        haystack = " ".join([text or "", " ".join(entities or [])]).lower()
        detected = []
        for domain, keywords in MEMORY_DOMAIN_KEYWORDS.items():
            if any(keyword in haystack for keyword in keywords):
                detected.append(domain)
        return sorted(set(detected))

    def __init__(self, db_path: Path):
        self.db_path = str(db_path)
        log.info(f"Memory Manager binding to SQL DB: {self.db_path}")
        self._ensure_tables()

    def _get_conn(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _ensure_tables(self):
        conn = ensure_runtime_db(self.db_path, migrate=False)
        conn.close()

    def add_memory(self, memory: dict):
        domain_tags = memory.get("domain_tags") or self._detect_memory_domains(memory.get("summary", ""), memory.get("entities", []))
        source_trust = memory.get("source_trust", 0.30)
        details = {key: memory[key] for key in self.DETAIL_FIELDS if memory.get(key) not in (None, "", [], {})}
        with self._get_conn() as c:
            cursor = c.execute('''
                INSERT INTO memories (timestamp, content, concept_tags, significance, domain_tags, source_trust, details)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', (
                memory['timestamp'], memory.get('summary', ''),
                json.dumps(memory.get('entities', [])), self._clamp_confidence(memory.get('confidence', memory.get('importance', 1))),
                json.dumps(domain_tags, ensure_ascii=False),
                round(float(source_trust), 3),
                json.dumps(details, ensure_ascii=False, default=str) if details else None,
            ))
            c.commit()
            memory_id = cursor.lastrowid
        log.info("SQL Memory #%s saved: %s", memory_id, memory.get("summary", "")[:60])
        return memory_id

    @staticmethod
    def _row_details(row) -> dict:
        raw = row["details"] if "details" in row.keys() else None
        try:
            return json.loads(raw) if raw else {}
        except (TypeError, ValueError):
            return {}

    def get_memories(self) -> list:
        with self._get_conn() as c:
            rows = c.execute("SELECT * FROM memories ORDER BY timestamp DESC LIMIT 100").fetchall()
            return [{
                "id": r["id"],
                "timestamp": r["timestamp"],
                "summary": r["content"],
                "entities": json.loads(r["concept_tags"]),
                "domain_tags": json.loads(r["domain_tags"]) if r["domain_tags"] else [],
                "confidence": self._clamp_confidence(r["significance"]),
                "confidence_label": self._confidence_label(self._clamp_confidence(r["significance"])),
                "source_trust": r["source_trust"] if r["source_trust"] is not None else 0.30,
                "source_file": self._row_details(r).get("source_file"),
                "anomalies": self._row_details(r).get("anomalies", []),
            } for r in rows]

    def get_memories_by_ids(self, memory_ids: list[int]) -> list:
        if not memory_ids:
            return []
        memory_ids = memory_ids[:200]  # Cap to prevent query explosion
        placeholders = ",".join("?" for _ in memory_ids)
        with self._get_conn() as c:
            rows = c.execute(
                f"SELECT * FROM memories WHERE id IN ({placeholders}) ORDER BY timestamp DESC",
                tuple(memory_ids),
            ).fetchall()
            return [{
                "id": r["id"],
                "timestamp": r["timestamp"],
                "summary": r["content"],
                "entities": json.loads(r["concept_tags"]),
                "domain_tags": json.loads(r["domain_tags"]) if r["domain_tags"] else [],
                "confidence": self._clamp_confidence(r["significance"]),
                "confidence_label": self._confidence_label(self._clamp_confidence(r["significance"])),
                "source_trust": r["source_trust"] if r["source_trust"] is not None else 0.30,
                "details": self._row_details(r),
            } for r in rows]

    def get_simulation_queue(self) -> list:
        with self._get_conn() as c:
            rows = c.execute("SELECT * FROM simulations ORDER BY queued_at DESC").fetchall()
            return [{"id": r["id"], "parameters": json.loads(r["parameters"]), 
                     "status": r["status"], "requested_at": r["queued_at"]} for r in rows]

    def add_simulation_task(self, task: dict):
        with self._get_conn() as c:
            c.execute('''
                INSERT INTO simulations (id, queued_at, parameters, status)
                VALUES (?, ?, ?, ?)
            ''', (
                task['id'], task.get('timestamp', datetime.now().isoformat()),
                json.dumps(task.get('recommendation', {})), task.get('status', 'pending')
            ))
            c.commit()
        log.info("SQL Simulation queued: %s", task.get("id"))

    def dequeue_simulation(self) -> dict | None:
        with self._get_conn() as c:
            row = c.execute("SELECT * FROM simulations WHERE status='pending' ORDER BY queued_at ASC LIMIT 1").fetchone()
            if row:
                c.execute("UPDATE simulations SET status='running' WHERE id=?", (row["id"],))
                c.commit()
                log.info("SQL Simulation dequeued: %s", row["id"])
                return {"id": row["id"], "parameters": json.loads(row["parameters"])}
        return None

    def queue_mast_targets(self, targets: list[str]):
        """Inject target strings into the DB to signal mast_worker.py"""
        self._ensure_tables()
        with self._get_conn() as c:
            for tgt in targets:
                # Deduplicate pending queries
                row = c.execute("SELECT id FROM mast_queue WHERE target_name=? AND status='pending'", (tgt,)).fetchone()
                if not row:
                    c.execute('''
                        INSERT INTO mast_queue (target_name, queued_at, status)
                        VALUES (?, ?, ?)
                    ''', (tgt, datetime.now().isoformat(), 'pending'))
                    log.info("SQL MAST Telescope Target Queued: %s", tgt)
            c.commit()

    def queue_radio_targets(self, targets: list):
        """Inject radio target dicts {'target': '...', 'type': 'ALMA'/'SETI'} into the DB for radio_worker.py"""
        self._ensure_tables()
        with self._get_conn() as c:
            for item in targets:
                tgt = item.get("target")
                tgt_type = item.get("type")
                if not tgt or not tgt_type: continue
                # Deduplicate pending queries
                row = c.execute("SELECT id FROM radio_queue WHERE target_name=? AND target_type=? AND status='pending'", (tgt, tgt_type)).fetchone()
                if not row:
                    c.execute('''
                        INSERT INTO radio_queue (target_name, target_type, queued_at, status)
                        VALUES (?, ?, ?, ?)
                    ''', (tgt, tgt_type, datetime.now().isoformat(), 'pending'))
                    log.info("SQL %s Radio Target Queued: %s", tgt_type, tgt)
            c.commit()

    _CHAT_ROLES = {"user", "assistant", "system"}
    _CHAT_CONTENT_MAX = 8000

    def _new_chat_session_id(self) -> str:
        return f"chat-{uuid.uuid4().hex[:16]}"

    def _row_to_chat_session(self, row) -> dict | None:
        if not row:
            return None
        return {
            "session_id": row["session_id"],
            "status": row["status"],
            "created_at": row["created_at"],
            "archived_at": row["archived_at"],
            "message_count": row["message_count"],
            "summary_id": row["summary_id"],
            "rollover_reason": row["rollover_reason"],
        }

    def _ensure_active_chat_session(self, conn: sqlite3.Connection) -> str:
        row = conn.execute(
            "SELECT * FROM chat_sessions WHERE status=? ORDER BY created_at DESC LIMIT 1",
            (CHAT_SESSION_ACTIVE,),
        ).fetchone()
        if row:
            return row["session_id"]
        session_id = self._new_chat_session_id()
        now = datetime.now().isoformat()
        conn.execute(
            """
            INSERT INTO chat_sessions (session_id, status, created_at, message_count)
            VALUES (?, ?, ?, 0)
            """,
            (session_id, CHAT_SESSION_ACTIVE, now),
        )
        return session_id

    def get_active_chat_session(self) -> dict:
        self._ensure_tables()
        with self._get_conn() as c:
            session_id = self._ensure_active_chat_session(c)
            c.commit()
            row = c.execute(
                "SELECT * FROM chat_sessions WHERE session_id=?",
                (session_id,),
            ).fetchone()
            return self._row_to_chat_session(row)

    def get_active_chat_message_count(self) -> int:
        self._ensure_tables()
        with self._get_conn() as c:
            session_id = self._ensure_active_chat_session(c)
            c.commit()
            row = c.execute(
                "SELECT COUNT(*) AS c FROM chat_history WHERE session_id=?",
                (session_id,),
            ).fetchone()
            return int(row["c"] if row else 0)

    def add_chat_message(self, role: str, content: str, metadata: dict | None = None):
        if role not in self._CHAT_ROLES:
            raise ValueError(f"Invalid chat role: {role!r}")
        content = (content or "")[:self._CHAT_CONTENT_MAX]
        self._ensure_tables()
        with self._get_conn() as c:
            session_id = self._ensure_active_chat_session(c)
            # Dedup: skip if the last message has identical role+content (flush retry guard)
            last = c.execute(
                "SELECT role, content FROM chat_history ORDER BY id DESC LIMIT 1"
            ).fetchone()
            if last and last["role"] == role and last["content"] == content:
                return
            c.execute(
                "INSERT INTO chat_history (session_id, timestamp, role, content, metadata) VALUES (?, ?, ?, ?, ?)",
                (session_id, datetime.now().isoformat(), role, content, json.dumps(metadata or {}, ensure_ascii=False)),
            )
            c.execute(
                "UPDATE chat_sessions SET message_count=message_count + 1 WHERE session_id=?",
                (session_id,),
            )
            c.commit()

    def get_chat_history(self, limit=20, *, include_archived: bool = False, session_id: str | None = None) -> list:
        self._ensure_tables()
        with self._get_conn() as c:
            # Get latest `limit` messages, but ordered chronologically overall
            params: list = []
            where = []
            if session_id:
                where.append("session_id=?")
                params.append(session_id)
            elif not include_archived:
                active_id = self._ensure_active_chat_session(c)
                where.append("session_id=?")
                params.append(active_id)
            where_sql = f"WHERE {' AND '.join(where)}" if where else ""
            rows = c.execute(
                f"SELECT * FROM chat_history {where_sql} ORDER BY id DESC LIMIT ?",
                (*params, limit),
            ).fetchall()
            # Reverse them to get them in chronological order
            history = []
            for row in reversed(rows):
                metadata = {}
                if row["metadata"]:
                    try:
                        metadata = json.loads(row["metadata"])
                    except json.JSONDecodeError:
                        metadata = {}
                history.append({
                    "id": row["id"],
                    "session_id": row["session_id"],
                    "role": row["role"],
                    "content": row["content"],
                    "timestamp": row["timestamp"],
                    "metadata": metadata,
                })
            return history

    _SUMMARY_STOPWORDS = {
        "about", "after", "again", "also", "because", "before", "chat", "could",
        "current", "decision", "experiment", "from", "have", "into", "memory",
        "message", "question", "should", "summary", "that", "their", "there", "this",
        "until", "user", "what", "when", "where", "with", "would",
    }

    @staticmethod
    def _unique_preserve_order(items: list[str]) -> list[str]:
        seen = set()
        result = []
        for item in items:
            clean = item.strip().strip(" .;:")
            if not clean or clean.lower() in seen:
                continue
            seen.add(clean.lower())
            result.append(clean)
        return result

    def _extract_chat_key_topics(self, rows: list[sqlite3.Row], limit: int = 8) -> list[str]:
        text = " ".join(row["content"] or "" for row in rows)
        tokens = re.findall(r"\b[A-Za-z][A-Za-z0-9*+-]{2,}\b", text)
        counts: dict[str, int] = {}
        display: dict[str, str] = {}
        for token in tokens:
            key = token.lower()
            if key in self._SUMMARY_STOPWORDS:
                continue
            counts[key] = counts.get(key, 0) + 1
            display.setdefault(key, token)
        ranked = sorted(counts, key=lambda item: (-counts[item], item))
        return [display[item] for item in ranked[:limit]]

    def _build_chat_summary_payload(self, rows: list[sqlite3.Row], reason: str, session_id: str, now: str) -> dict:
        if not rows:
            return {
                "session_id": session_id,
                "message_count": 0,
                "started_at": None,
                "ended_at": None,
                "summary_type": "deterministic_compaction_v1",
                "summary": "Archived empty chat session.",
                "key_topics": [],
                "hypotheses_mentioned": [],
                "experiments_mentioned": [],
                "open_questions": [],
                "decisions": [],
                "warnings": ["non_evidence_continuity_only", "not_scientific_evidence"],
                "source_message_range": {"first_message_id": None, "last_message_id": None},
            }
        user_turns = [row["content"].strip() for row in rows if row["role"] == "user" and row["content"].strip()]
        assistant_turns = [row["content"].strip() for row in rows if row["role"] == "assistant" and row["content"].strip()]
        first_user = user_turns[0][:280] if user_turns else "No user message recorded."
        last_user = user_turns[-1][:280] if user_turns else "No user message recorded."
        last_assistant = assistant_turns[-1][:280] if assistant_turns else "No assistant response recorded."
        all_text = "\n".join(row["content"] or "" for row in rows)
        hypotheses = self._unique_preserve_order(re.findall(r"\bH\d+\b", all_text, flags=re.IGNORECASE))
        experiments = self._unique_preserve_order(
            re.findall(r"(?:Experiment idea|Experiment|Test)\s*:\s*([^\n.]+)", all_text, flags=re.IGNORECASE)
        )[:8]
        questions = self._unique_preserve_order(
            re.findall(r"(?:Open question|Question)\s*:\s*([^\n.]+)", all_text, flags=re.IGNORECASE)
        )[:8]
        decisions = self._unique_preserve_order(
            re.findall(r"(?:Decision)\s*:\s*([^\n.]+)", all_text, flags=re.IGNORECASE)
        )[:8]
        summary_text = (
            f"Archived chat session ({len(rows)} messages, reason={reason}). "
            f"First user turn: {first_user} | Last user turn: {last_user} | "
            f"Last assistant turn: {last_assistant}"
        )
        return {
            "session_id": session_id,
            "message_count": len(rows),
            "started_at": rows[0]["timestamp"],
            "ended_at": rows[-1]["timestamp"],
            "summary_type": "deterministic_compaction_v1",
            "summary": summary_text,
            "key_topics": self._extract_chat_key_topics(rows),
            "hypotheses_mentioned": hypotheses,
            "experiments_mentioned": experiments,
            "open_questions": questions,
            "decisions": decisions,
            "warnings": [
                "non_evidence_continuity_only",
                "not_scientific_evidence",
                "use_source_message_range_for_raw_audit",
            ],
            "source_message_range": {
                "first_message_id": rows[0]["id"],
                "last_message_id": rows[-1]["id"],
            },
        }

    def enforce_chat_rollover(self, max_active_messages: int = 80, *, reason: str = "message_limit") -> dict | None:
        self._ensure_tables()
        with self._get_conn() as c:
            active_id = self._ensure_active_chat_session(c)
            rows = c.execute(
                "SELECT * FROM chat_history WHERE session_id=? ORDER BY id ASC",
                (active_id,),
            ).fetchall()
            if len(rows) <= max_active_messages:
                c.commit()
                return None

            now = datetime.now().isoformat()
            payload = self._build_chat_summary_payload(rows, reason, active_id, now)
            summary_text = payload["summary"]
            first_at = rows[0]["timestamp"] if rows else None
            last_at = rows[-1]["timestamp"] if rows else None
            metadata = {
                "reason": reason,
                "summary_type": payload["summary_type"],
                "first_message_id": rows[0]["id"] if rows else None,
                "last_message_id": rows[-1]["id"] if rows else None,
                "payload": payload,
            }
            cursor = c.execute(
                """
                INSERT INTO chat_session_summaries (
                    session_id, created_at, first_message_at, last_message_at,
                    message_count, summary, metadata
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    active_id,
                    now,
                    first_at,
                    last_at,
                    len(rows),
                    summary_text,
                    json.dumps(metadata, ensure_ascii=False),
                ),
            )
            summary_id = cursor.lastrowid
            c.execute(
                """
                UPDATE chat_sessions
                SET status=?, archived_at=?, message_count=?, summary_id=?, rollover_reason=?
                WHERE session_id=?
                """,
                (CHAT_SESSION_ARCHIVED, now, len(rows), summary_id, reason, active_id),
            )
            new_active = self._new_chat_session_id()
            c.execute(
                """
                INSERT INTO chat_sessions (session_id, status, created_at, message_count)
                VALUES (?, ?, ?, 0)
                """,
                (new_active, CHAT_SESSION_ACTIVE, now),
            )
            c.commit()
            return {
                "id": summary_id,
                "session_id": active_id,
                "status": CHAT_SESSION_ARCHIVED,
                "created_at": now,
                "first_message_at": first_at,
                "last_message_at": last_at,
                "message_count": len(rows),
                "summary": summary_text,
                "metadata": metadata,
                **payload,
            }

    def get_recent_chat_summaries(self, limit: int = 3) -> list[dict]:
        self._ensure_tables()
        with self._get_conn() as c:
            rows = c.execute(
                """
                SELECT * FROM chat_session_summaries
                ORDER BY id DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            summaries = []
            for row in reversed(rows):
                try:
                    metadata = json.loads(row["metadata"] or "{}")
                except json.JSONDecodeError:
                    metadata = {}
                payload = metadata.get("payload") if isinstance(metadata.get("payload"), dict) else {}
                base = {
                    "id": row["id"],
                    "session_id": row["session_id"],
                    "created_at": row["created_at"],
                    "first_message_at": row["first_message_at"],
                    "last_message_at": row["last_message_at"],
                    "message_count": row["message_count"],
                    "summary": row["summary"],
                    "metadata": metadata,
                }
                base.update(payload)
                summaries.append(base)
            return summaries

    def get_stats(self) -> dict:
        with self._get_conn() as c:
            mems = c.execute("SELECT COUNT(*) as c FROM memories").fetchone()["c"]
            pending_sims = c.execute("SELECT COUNT(*) as c FROM simulations WHERE status='pending'").fetchone()["c"]
            return {
                "total_memories": mems,
                "pending_simulations": pending_sims,
            }

    # ─── DEAD LETTER QUEUE ───────────────────────────────────────────
    def record_dead_letter(self, filename: str, error: str):
        """Track files that fail ingestion. Returns current attempt count."""
        self._ensure_tables()
        with self._get_conn() as c:
            existing = c.execute("SELECT id, attempts FROM dead_letters WHERE filename=?", (filename,)).fetchone()
            now = datetime.now().isoformat()
            if existing:
                new_attempts = existing["attempts"] + 1
                c.execute("UPDATE dead_letters SET attempts=?, last_seen=?, error=? WHERE id=?",
                          (new_attempts, now, error, existing["id"]))
                c.commit()
                return new_attempts
            else:
                c.execute("INSERT INTO dead_letters (filename, error, attempts, first_seen, last_seen) VALUES (?, ?, 1, ?, ?)",
                          (filename, error, now, now))
                c.commit()
                return 1

    def is_dead_letter(self, filename: str, max_attempts: int = 3) -> bool:
        """Check if a file has exceeded max ingestion attempts."""
        self._ensure_tables()
        with self._get_conn() as c:
            row = c.execute("SELECT attempts FROM dead_letters WHERE filename=?", (filename,)).fetchone()
            return row is not None and row["attempts"] >= max_attempts

    def get_mast_queue_stats(self) -> dict:
        """Get stats from the MAST queue for the observatory dashboard."""
        with self._get_conn() as c:
            self._ensure_tables()
            rows = c.execute("SELECT * FROM mast_queue ORDER BY queued_at DESC").fetchall()
            return [{"id": r["id"], "target": r["target_name"], "status": r["status"],
                     "queued_at": r["queued_at"]} for r in rows]

    # ─── HIGH-ENERGY TRANSIENTS (Phase 19) ───────────────────────────
    def add_transient_record(self, record: dict):
        """Persist a high-energy flux measurement."""
        self._ensure_tables()
        with self._get_conn() as c:
            c.execute('''
                INSERT INTO transients (source, target, flux, error, energy_band, timestamp)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', (
                record['source'], record['target'], record.get('flux'),
                record.get('error'), record.get('energy_band'),
                record.get('timestamp', datetime.now().isoformat())
            ))
            c.commit()
        log.info("SQL Transient record saved: %s | %s | %.4f", record['source'], record['target'], record.get('flux', 0))

    def get_transients(self, target: str = None, limit: int = 50) -> list:
        """Fetch historical transient data."""
        self._ensure_tables()
        with self._get_conn() as c:
            if target:
                rows = c.execute("SELECT * FROM transients WHERE target=? ORDER BY timestamp DESC LIMIT ?", (target, limit)).fetchall()
            else:
                rows = c.execute("SELECT * FROM transients ORDER BY timestamp DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    def get_latest_transient_flux(self, target: str, source: str) -> dict | None:
        """Fetch the most recent measurement for a specific target/source combination."""
        self._ensure_tables()
        with self._get_conn() as c:
            r = c.execute("SELECT * FROM transients WHERE target=? AND source=? ORDER BY timestamp DESC LIMIT 1", (target, source)).fetchone()
            return dict(r) if r else None


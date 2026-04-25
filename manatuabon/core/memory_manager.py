"""MemoryManager — SQLite RAG read/write layer for all agent memories."""

import json
import logging
import re
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

from db_init import ensure_runtime_db
from manatuabon.schema_constants import (
    CHAT_SESSION_ACTIVE,
    CHAT_SESSION_ARCHIVED,
    MEMORY_DOMAIN_KEYWORDS,
)

log = logging.getLogger("manatuabon")

class MemoryManager:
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
    def _normalize_origin(source: str | None, explicit_origin: str | None = None) -> str:
        if explicit_origin:
            return explicit_origin
        source_value = (source or "").strip().lower()
        if source_value == "agent auto":
            return "agent_auto"
        if source_value.startswith("manatuabon agent"):
            return "agent_auto"
        if source_value in {"manual", "manual_entry"}:
            return "manual"
        if source_value:
            return "founding"
        return "founding"

    def _get_hypothesis_signal_counts(self, hypothesis_id: str) -> tuple[int, int]:
        with self._get_conn() as c:
            support_count = c.execute(
                "SELECT COUNT(*) AS c FROM memories WHERE supports_hypothesis=?",
                (hypothesis_id,),
            ).fetchone()["c"]
            contradiction_count = c.execute(
                "SELECT COUNT(*) AS c FROM memories WHERE challenges_hypothesis=?",
                (hypothesis_id,),
            ).fetchone()["c"]
        return int(support_count or 0), int(contradiction_count or 0)

    @staticmethod
    def _detect_memory_domains(text: str = "", entities: list[str] | None = None) -> list[str]:
        haystack = " ".join([text or "", " ".join(entities or [])]).lower()
        detected = []
        for domain, keywords in MEMORY_DOMAIN_KEYWORDS.items():
            if any(keyword in haystack for keyword in keywords):
                detected.append(domain)
        return sorted(set(detected))

    @staticmethod
    def _memory_link_polarity(text: str) -> str | None:
        haystack = (text or "").lower()
        challenge_markers = (
            "contradict", "challenge", "artifact", "error", "failed", "null", "inconsistent",
            "no evidence", "spurious", "negative distance", "pipeline error"
        )
        support_markers = (
            "support", "consistent with", "evidence for", "corroborat", "aligned with", "matches",
            "confirms", "reveals"
        )
        if any(marker in haystack for marker in challenge_markers):
            return "challenge"
        if any(marker in haystack for marker in support_markers):
            return "support"
        return None

    def _infer_memory_hypothesis_link(self, text: str, entities: list[str] | None = None, hypotheses: list[dict] | None = None) -> tuple[str | None, str | None]:
        ranked = self._rank_memory_hypothesis_links(text, entities, hypotheses=hypotheses)
        if not ranked:
            return None, None

        best = ranked[0]
        auto_link_eligible = best["direct_reference"] or best["score"] >= 4.5
        if not auto_link_eligible:
            return None, None
        if best["relation"] == "support":
            return best["hypothesis_id"], None
        return None, best["hypothesis_id"]

    def _rank_memory_hypothesis_links(self, text: str, entities: list[str] | None = None, hypotheses: list[dict] | None = None) -> list[dict]:
        polarity = self._memory_link_polarity(text)
        if not polarity:
            return []

        raw_text = text or ""
        text_lower = raw_text.lower()
        tokens = {token for token in re.findall(r"[a-z0-9*+-]{4,}", text_lower)}
        memory_domains = set(self._detect_memory_domains(raw_text, entities))
        candidates = hypotheses if hypotheses is not None else self.get_all_hypotheses(normalized=True)
        ranked = []

        for hypothesis in candidates:
            hypothesis_blob = " ".join([
                hypothesis.get("id", ""),
                hypothesis.get("title", ""),
                hypothesis.get("text", ""),
                " ".join(hypothesis.get("tags", []) or []),
            ])
            hypothesis_terms = {token for token in re.findall(r"[a-z0-9*+-]{4,}", hypothesis_blob.lower())}
            overlap_terms = sorted(tokens & hypothesis_terms)
            direct_id = hypothesis.get("id", "").lower() in text_lower if hypothesis.get("id") else False
            direct_title = hypothesis.get("title", "").lower() in text_lower if hypothesis.get("title") else False
            hypothesis_domains = set(self._detect_memory_domains(
                f"{hypothesis.get('title', '')} {hypothesis.get('text', '')}",
                hypothesis.get("tags", []) or [],
            ))
            domain_overlap = sorted(memory_domains & hypothesis_domains)
            score = float(len(overlap_terms))
            if direct_id:
                score += 3.0
            if direct_title:
                score += 2.0
            if domain_overlap:
                score += 1.5 * len(domain_overlap)
            if score < 2.0:
                continue

            rationale_bits = []
            if direct_id:
                rationale_bits.append("explicit hypothesis id reference")
            if direct_title:
                rationale_bits.append("explicit title reference")
            if overlap_terms:
                rationale_bits.append("shared terms: " + ", ".join(overlap_terms[:5]))
            if domain_overlap:
                rationale_bits.append("domain overlap: " + ", ".join(domain_overlap))

            ranked.append({
                "hypothesis_id": hypothesis.get("id"),
                "hypothesis_title": hypothesis.get("title") or hypothesis.get("id"),
                "relation": polarity,
                "score": round(score, 3),
                "rationale": "; ".join(rationale_bits) or "lexical overlap with hypothesis text",
                "memory_domains": sorted(memory_domains),
                "domain_overlap": domain_overlap,
                "shared_terms": overlap_terms[:5],
                "direct_reference": bool(direct_id or direct_title),
            })

        ranked.sort(key=lambda item: (-item["score"], item["hypothesis_id"]))
        return ranked

    def _upsert_memory_link_proposal(self, conn: sqlite3.Connection, memory_id: int, candidate: dict, source: str = "backfill_review_v1") -> str | None:
        row = conn.execute(
            "SELECT id, status FROM memory_link_proposals WHERE memory_id=? AND hypothesis_id=? AND relation=?",
            (memory_id, candidate["hypothesis_id"], candidate["relation"]),
        ).fetchone()
        timestamp = datetime.now().isoformat()
        if row:
            if row["status"] in {"approved", "rejected", "superseded"}:
                return None
            conn.execute(
                "UPDATE memory_link_proposals SET score=?, rationale=?, status='pending', source=?, proposed_at=? WHERE id=?",
                (candidate["score"], candidate["rationale"], source, timestamp, row["id"]),
            )
            return "updated"

        conn.execute(
            "INSERT INTO memory_link_proposals (memory_id, hypothesis_id, relation, score, rationale, status, source, proposed_at) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)",
            (memory_id, candidate["hypothesis_id"], candidate["relation"], candidate["score"], candidate["rationale"], source, timestamp),
        )
        return "created"

    def _estimate_hypothesis_confidence_components(self, row: sqlite3.Row, latest_confidence: dict | None = None) -> dict:
        status = (row["status"] or "proposed").strip().lower()
        evidence_text = (row["evidence"] or "").strip()
        description_text = (row["description"] or "").strip()
        support_count, contradiction_count = self._get_hypothesis_signal_counts(row["id"])
        tags = []
        if row["tags"]:
            try:
                tags = json.loads(row["tags"])
            except json.JSONDecodeError:
                tags = []

        evidence_score = 0.25
        if evidence_text:
            evidence_score += 0.25
        evidence_score += min(support_count, 3) * 0.12
        evidence_score -= min(contradiction_count, 3) * 0.1
        if latest_confidence:
            evidence_score += min(latest_confidence["confidence"], 1.0) * 0.2

        testability_score = 0.3
        if any(keyword in description_text.lower() for keyword in ("predict", "test", "observe", "measure", "falsif")):
            testability_score += 0.3
        if status in {"accepted", "held", "needs_revision"}:
            testability_score += 0.1

        coherence_score = 0.3
        if description_text:
            coherence_score += 0.15
        coherence_score += min(support_count, 3) * 0.05
        coherence_score -= min(contradiction_count, 3) * 0.12
        if status in {"accepted", "held", "merged"}:
            coherence_score += 0.2
        elif status in {"rejected", "rejected_auto"}:
            coherence_score -= 0.15

        novelty_score = 0.35
        novelty_score += min(len(tags), 4) * 0.05
        if self._normalize_origin(row["source"], row["origin"]) == "agent_auto":
            novelty_score += 0.1

        return {
            "evidence_score": self._clamp_confidence(evidence_score),
            "testability_score": self._clamp_confidence(testability_score),
            "coherence_score": self._clamp_confidence(coherence_score),
            "novelty_score": self._clamp_confidence(novelty_score),
            "support_count": support_count,
            "contradiction_count": contradiction_count,
            "support_balance": round((support_count - contradiction_count) / max(support_count + contradiction_count, 1), 3),
        }

    def _weighted_hypothesis_confidence(self, components: dict) -> float:
        return self._clamp_confidence(
            0.35 * components.get("evidence_score", 0.0)
            + 0.25 * components.get("testability_score", 0.0)
            + 0.25 * components.get("coherence_score", 0.0)
            + 0.15 * components.get("novelty_score", 0.0)
        )

    def _canonical_hypothesis_from_row(self, row: sqlite3.Row) -> dict:
        latest_confidence = self.get_latest_confidence(row["id"])
        stored_components = {}
        if row["confidence_components"]:
            try:
                stored_components = json.loads(row["confidence_components"])
            except json.JSONDecodeError:
                stored_components = {}
        components = stored_components or self._estimate_hypothesis_confidence_components(row, latest_confidence)
        stored_confidence = row["confidence"]
        if stored_confidence is None:
            stored_confidence = latest_confidence["confidence"] if latest_confidence else self._weighted_hypothesis_confidence(components)
        confidence = self._clamp_confidence(stored_confidence)
        timestamp = row["updated_at"] or row["date"] or row["created_at"]
        return {
            "id": row["id"],
            "title": row["title"],
            "text": row["description"] or "",
            "status": row["status"] or "proposed",
            "confidence": confidence,
            "confidence_label": self._confidence_label(confidence),
            "confidence_source": row["confidence_source"] or (latest_confidence["confidence_source"] if latest_confidence else "backfill_v1"),
            "confidence_reason": latest_confidence["confidence_reason"] if latest_confidence else "Backfilled from canonical heuristic components.",
            "confidence_components": components,
            "timestamp": timestamp,
            "origin": self._normalize_origin(row["source"], row["origin"]),
            "parent_id": row["parent_id"],
            "root_id": row["root_id"] or row["id"],
            "merged_into": row["merged_into"],
            "created_at": row["created_at"] or row["date"] or timestamp,
            "updated_at": row["updated_at"] or timestamp,
            "legacy_source": row["source"],
            "evidence": row["evidence"],
            "tags": json.loads(row["tags"]) if row["tags"] else [],
            "context_hypotheses": json.loads(row["context_hypotheses"]) if row["context_hypotheses"] else [],
            "context_domains": json.loads(row["context_domains"]) if row["context_domains"] else [],
        }

    def __init__(self, db_path: Path):
        self.db_path = str(db_path)
        log.info(f"Memory Manager binding to SQL DB: {self.db_path}")
        self._ensure_tables()
        self.backfill_hypothesis_foundations()
        self.backfill_memory_foundations()

    def _get_conn(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _ensure_tables(self):
        conn = ensure_runtime_db(self.db_path, migrate=False)
        conn.close()

    def _sync_supported_hypothesis_material(self, conn: sqlite3.Connection, hypothesis_id: str | None):
        if not hypothesis_id:
            return

        row = conn.execute(
            "SELECT evidence, context_domains FROM hypotheses WHERE id=?",
            (hypothesis_id,),
        ).fetchone()
        if not row:
            return

        existing_evidence = []
        try:
            parsed = json.loads(row["evidence"] or "[]")
            if isinstance(parsed, list):
                existing_evidence = [str(item).strip() for item in parsed if str(item).strip()]
        except json.JSONDecodeError:
            existing_evidence = []

        domain_set = set()
        try:
            parsed_domains = json.loads(row["context_domains"] or "[]")
            if isinstance(parsed_domains, list):
                domain_set.update(str(item).strip() for item in parsed_domains if str(item).strip())
        except json.JSONDecodeError:
            pass

        support_rows = conn.execute(
            "SELECT content, domain_tags FROM memories WHERE supports_hypothesis=? ORDER BY id",
            (hypothesis_id,),
        ).fetchall()

        combined_evidence = []
        seen = set()
        for item in existing_evidence:
            if item not in seen:
                combined_evidence.append(item)
                seen.add(item)

        for support_row in support_rows:
            content = str(support_row["content"] or "").strip()
            if content and content not in seen:
                combined_evidence.append(content)
                seen.add(content)
            try:
                parsed_domains = json.loads(support_row["domain_tags"] or "[]")
                if isinstance(parsed_domains, list):
                    domain_set.update(str(item).strip() for item in parsed_domains if str(item).strip())
            except json.JSONDecodeError:
                continue

        conn.execute(
            "UPDATE hypotheses SET evidence=?, context_domains=?, updated_at=? WHERE id=?",
            (
                json.dumps(combined_evidence, ensure_ascii=False),
                json.dumps(sorted(domain_set), ensure_ascii=False),
                datetime.now().isoformat(),
                hypothesis_id,
            ),
        )

    def add_memory(self, memory: dict):
        domain_tags = memory.get("domain_tags") or self._detect_memory_domains(memory.get("summary", ""), memory.get("entities", []))
        supports = memory.get("supports_hypothesis")
        challenges = memory.get("challenges_hypothesis")
        if not supports and not challenges:
            supports, challenges = self._infer_memory_hypothesis_link(memory.get("summary", ""), memory.get("entities", []))
        source_trust = memory.get("source_trust", 0.30)
        with self._get_conn() as c:
            cursor = c.execute('''
                INSERT INTO memories (timestamp, content, concept_tags, significance, domain_tags, supports_hypothesis, challenges_hypothesis, source_trust)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                memory['timestamp'], memory.get('summary', ''),
                json.dumps(memory.get('entities', [])), self._clamp_confidence(memory.get('confidence', memory.get('importance', 1))),
                json.dumps(domain_tags, ensure_ascii=False),
                supports, challenges,
                round(float(source_trust), 3),
            ))
            self._sync_supported_hypothesis_material(c, supports)
            c.commit()
            memory_id = cursor.lastrowid
        log.info("SQL Memory #%s saved: %s", memory_id, memory.get("summary", "")[:60])
        return memory_id

    def add_auto_hypothesis(self, hypothesis: dict):
        timestamp = hypothesis.get('timestamp', datetime.now().isoformat())
        with self._get_conn() as c:
            c.execute('''
                INSERT INTO hypotheses (id, title, description, evidence, status, source, date, origin, parent_id, root_id, merged_into, created_at, updated_at, confidence, confidence_components, confidence_source, context_hypotheses, context_domains)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                hypothesis['id'], hypothesis['title'], hypothesis.get('body', ''),
                json.dumps(hypothesis.get('evidence', []), ensure_ascii=False),
                hypothesis.get('status', 'proposed'), 'Agent Auto', timestamp,
                hypothesis.get('origin', 'agent_auto'), hypothesis.get('parent_id'),
                hypothesis.get('root_id', hypothesis['id']), hypothesis.get('merged_into'),
                timestamp, timestamp, hypothesis.get('confidence'),
                json.dumps(hypothesis.get('confidence_components', {}), ensure_ascii=False),
                hypothesis.get('confidence_source', 'proposal'),
                json.dumps(hypothesis.get('context_hypotheses', []), ensure_ascii=False),
                json.dumps(hypothesis.get('context_domains', []), ensure_ascii=False),
            ))
            c.commit()
        confidence = hypothesis.get("confidence")
        if confidence is not None:
            self.record_confidence(
                hypothesis['id'],
                self._clamp_confidence(confidence),
                source="proposal",
                reason=hypothesis.get("confidence_reason", "Initial hypothesis proposal confidence"),
            )
        log.info("SQL Auto-hypothesis saved: %s", hypothesis["title"])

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
                "supports_hypothesis": r["supports_hypothesis"],
                "challenges_hypothesis": r["challenges_hypothesis"],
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
                "supports_hypothesis": r["supports_hypothesis"],
                "challenges_hypothesis": r["challenges_hypothesis"],
            } for r in rows]

    def get_latest_confidence(self, hypothesis_id: str) -> dict | None:
        with self._get_conn() as c:
            row = c.execute(
                "SELECT confidence, source, reason, timestamp FROM confidence_history WHERE hypothesis_id=? ORDER BY timestamp DESC LIMIT 1",
                (hypothesis_id,),
            ).fetchone()
            if not row:
                return None
            score = self._clamp_confidence(row["confidence"])
            return {
                "confidence": score,
                "confidence_label": self._confidence_label(score),
                "confidence_source": row["source"],
                "confidence_reason": row["reason"],
                "confidence_timestamp": row["timestamp"],
            }

    def get_auto_hypotheses(self) -> list:
        hypotheses = self.get_all_hypotheses(normalized=True, origin="agent_auto")
        return [{
            "id": h["id"],
            "title": h["title"],
            "content": h["text"],
            "body": h["text"],
            "status": h["status"],
            "timestamp": h["timestamp"],
            "origin": h["origin"],
            "parent_id": h["parent_id"],
            "root_id": h["root_id"],
            "merged_into": h["merged_into"],
            "confidence": h["confidence"],
            "confidence_label": h["confidence_label"],
            "confidence_source": h["confidence_source"],
            "confidence_reason": h["confidence_reason"],
            "confidence_components": h["confidence_components"],
            "context_hypotheses": h["context_hypotheses"],
            "context_domains": h["context_domains"],
        } for h in hypotheses]

    def backfill_memory_foundations(self) -> dict:
        self._ensure_tables()
        stats = {"updated": 0, "domains_inferred": 0, "supports_linked": 0, "challenges_linked": 0, "proposals_created": 0, "proposals_updated": 0}
        hypotheses = self.get_all_hypotheses(normalized=True)
        with self._get_conn() as c:
            rows = c.execute("SELECT * FROM memories").fetchall()
            for row in rows:
                entities = json.loads(row["concept_tags"]) if row["concept_tags"] else []
                domain_tags = json.loads(row["domain_tags"]) if row["domain_tags"] else []
                if not domain_tags:
                    domain_tags = self._detect_memory_domains(row["content"], entities)
                    if domain_tags:
                        stats["domains_inferred"] += 1

                supports = row["supports_hypothesis"]
                challenges = row["challenges_hypothesis"]
                if not supports and not challenges:
                    inferred_support, inferred_challenge = self._infer_memory_hypothesis_link(row["content"], entities, hypotheses=hypotheses)
                    supports = inferred_support or supports
                    challenges = inferred_challenge or challenges
                    if inferred_support:
                        stats["supports_linked"] += 1
                    if inferred_challenge:
                        stats["challenges_linked"] += 1

                if not supports and not challenges:
                    ranked = self._rank_memory_hypothesis_links(row["content"], entities, hypotheses=hypotheses)
                    if ranked:
                        top_candidate = ranked[0]
                        if top_candidate["score"] >= 2.5 and not top_candidate["direct_reference"]:
                            proposal_action = self._upsert_memory_link_proposal(c, row["id"], top_candidate)
                            if proposal_action == "created":
                                stats["proposals_created"] += 1
                            elif proposal_action == "updated":
                                stats["proposals_updated"] += 1

                c.execute(
                    "UPDATE memories SET domain_tags=?, supports_hypothesis=?, challenges_hypothesis=? WHERE id=?",
                    (json.dumps(domain_tags, ensure_ascii=False), supports, challenges, row["id"]),
                )
                stats["updated"] += 1
            c.commit()
        return stats

    def generate_memory_link_proposals(self, limit: int = 20, min_score: float = 2.5, memory_domain: str | None = None, relation: str | None = None) -> dict:
        self._ensure_tables()
        created = 0
        updated = 0
        scanned = 0
        hypotheses = self.get_all_hypotheses(normalized=True)
        with self._get_conn() as c:
            rows = c.execute("SELECT * FROM memories ORDER BY timestamp DESC").fetchall()
            for row in rows:
                if created + updated >= max(1, int(limit)):
                    break
                scanned += 1
                if row["supports_hypothesis"] or row["challenges_hypothesis"]:
                    continue
                entities = json.loads(row["concept_tags"]) if row["concept_tags"] else []
                domains = json.loads(row["domain_tags"]) if row["domain_tags"] else self._detect_memory_domains(row["content"], entities)
                if memory_domain and memory_domain != "all" and memory_domain not in domains:
                    continue
                ranked = self._rank_memory_hypothesis_links(row["content"], entities, hypotheses=hypotheses)
                for candidate in ranked:
                    if candidate["score"] < float(min_score):
                        continue
                    if candidate["direct_reference"] or candidate["score"] >= 4.5:
                        continue
                    if relation and relation != "all" and candidate["relation"] != relation:
                        continue
                    proposal_action = self._upsert_memory_link_proposal(c, row["id"], candidate)
                    if proposal_action == "created":
                        created += 1
                    elif proposal_action == "updated":
                        updated += 1
                    if proposal_action:
                        break
            c.commit()
        pending = len(self.get_memory_link_proposals(status="pending", domain=memory_domain, relation=relation, limit=500))
        return {"scanned": scanned, "created": created, "updated": updated, "pending": pending}

    def get_memory_link_proposals(self, status: str | None = "pending", domain: str | None = None, relation: str | None = None, limit: int = 50) -> list[dict]:
        self._ensure_tables()
        query = '''
            SELECT p.*, m.timestamp AS memory_timestamp, m.content AS memory_content, m.concept_tags, m.domain_tags,
                   m.significance, m.supports_hypothesis, m.challenges_hypothesis,
                   h.title AS hypothesis_title, h.status AS hypothesis_status, h.confidence AS hypothesis_confidence
            FROM memory_link_proposals p
            JOIN memories m ON m.id = p.memory_id
            LEFT JOIN hypotheses h ON h.id = p.hypothesis_id
        '''
        clauses = []
        params: list = []
        if status and status != "all":
            clauses.append("p.status=?")
            params.append(status)
        if relation and relation != "all":
            clauses.append("p.relation=?")
            params.append(relation)
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY CASE p.status WHEN 'pending' THEN 0 WHEN 'approved' THEN 1 WHEN 'rejected' THEN 2 ELSE 3 END, p.score DESC, p.proposed_at DESC LIMIT ?"
        params.append(int(limit))

        with self._get_conn() as c:
            rows = c.execute(query, tuple(params)).fetchall()

        proposals = []
        for row in rows:
            memory_domains = json.loads(row["domain_tags"]) if row["domain_tags"] else []
            if domain and domain != "all" and domain not in memory_domains:
                continue
            memory_confidence = self._clamp_confidence(row["significance"])
            proposals.append({
                "id": row["id"],
                "memory_id": row["memory_id"],
                "hypothesis_id": row["hypothesis_id"],
                "hypothesis_title": row["hypothesis_title"] or row["hypothesis_id"],
                "hypothesis_status": row["hypothesis_status"] or "unknown",
                "hypothesis_confidence": self._clamp_confidence(row["hypothesis_confidence"]),
                "relation": row["relation"],
                "score": round(float(row["score"] or 0.0), 3),
                "rationale": row["rationale"] or "",
                "status": row["status"],
                "source": row["source"],
                "proposed_at": row["proposed_at"],
                "reviewed_at": row["reviewed_at"],
                "reviewer_note": row["reviewer_note"],
                "memory_timestamp": row["memory_timestamp"],
                "memory_summary": row["memory_content"],
                "memory_entities": json.loads(row["concept_tags"]) if row["concept_tags"] else [],
                "memory_domains": memory_domains,
                "memory_confidence": memory_confidence,
                "memory_confidence_label": self._confidence_label(memory_confidence),
                "memory_linked_support": row["supports_hypothesis"],
                "memory_linked_challenge": row["challenges_hypothesis"],
            })
        return proposals

    def review_memory_link_proposal(self, proposal_id: int, decision: str, reviewer_note: str = "") -> dict | None:
        self._ensure_tables()
        normalized_decision = (decision or "").strip().lower()
        if normalized_decision not in {"approve", "reject"}:
            raise ValueError("decision must be 'approve' or 'reject'")

        with self._get_conn() as c:
            proposal = c.execute(
                "SELECT * FROM memory_link_proposals WHERE id=?",
                (int(proposal_id),),
            ).fetchone()
            if not proposal:
                return None

            reviewed_at = datetime.now().isoformat()
            final_status = "approved" if normalized_decision == "approve" else "rejected"
            c.execute(
                "UPDATE memory_link_proposals SET status=?, reviewed_at=?, reviewer_note=? WHERE id=?",
                (final_status, reviewed_at, reviewer_note, int(proposal_id)),
            )

            if normalized_decision == "approve":
                if proposal["relation"] == "support":
                    c.execute(
                        "UPDATE memories SET supports_hypothesis=? WHERE id=?",
                        (proposal["hypothesis_id"], proposal["memory_id"]),
                    )
                else:
                    c.execute(
                        "UPDATE memories SET challenges_hypothesis=? WHERE id=?",
                        (proposal["hypothesis_id"], proposal["memory_id"]),
                    )
                c.execute(
                    "UPDATE memory_link_proposals SET status='superseded', reviewed_at=?, reviewer_note=? WHERE memory_id=? AND relation=? AND status='pending' AND id != ?",
                    (reviewed_at, "Superseded by approved proposal", proposal["memory_id"], proposal["relation"], int(proposal_id)),
                )
            c.commit()

        refreshed = self.get_memory_link_proposals(status="all", limit=200)
        return next((item for item in refreshed if int(item["id"]) == int(proposal_id)), None)

    def _classify_evidence_text(self, text: str) -> tuple[str, str]:
        from hypothesis_council import EvidenceReviewerAgent

        reviewer = EvidenceReviewerAgent()
        return reviewer.classify_item(text or "")

    def sync_evidence_requests_for_hypothesis(self, hypothesis_id: str, requests: list[dict], triggering_decision: str = "held") -> list[dict]:
        self._ensure_tables()
        timestamp = datetime.now().isoformat()
        with self._get_conn() as c:
            for request in requests:
                request_text = (request.get("request_text") or "").strip()
                if not request_text:
                    continue
                source_context = json.dumps(request.get("source_context", {}), ensure_ascii=False)
                existing = c.execute(
                    "SELECT id FROM evidence_requests WHERE hypothesis_id=? AND request_text=?",
                    (hypothesis_id, request_text),
                ).fetchone()
                if existing:
                    c.execute(
                        """
                        UPDATE evidence_requests
                        SET priority=?, source_agent=?, source_context=?, status='pending',
                            triggering_decision=?, updated_at=?, resolved_at=NULL,
                            resolution_note=NULL, satisfied_by_memory_ids=NULL
                        WHERE id=?
                        """,
                        (
                            request.get("priority", "medium"),
                            request.get("source_agent"),
                            source_context,
                            triggering_decision,
                            timestamp,
                            existing["id"],
                        ),
                    )
                else:
                    c.execute(
                        """
                        INSERT INTO evidence_requests (
                            hypothesis_id, request_text, priority, source_agent, source_context,
                            status, triggering_decision, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?)
                        """,
                        (
                            hypothesis_id,
                            request_text,
                            request.get("priority", "medium"),
                            request.get("source_agent"),
                            source_context,
                            triggering_decision,
                            timestamp,
                            timestamp,
                        ),
                    )
            c.commit()
        return self.get_evidence_requests(status="pending", hypothesis_id=hypothesis_id, limit=50)

    def dismiss_pending_evidence_requests(self, hypothesis_id: str, reason: str = "") -> int:
        self._ensure_tables()
        timestamp = datetime.now().isoformat()
        with self._get_conn() as c:
            cursor = c.execute(
                """
                UPDATE evidence_requests
                SET status='dismissed', updated_at=?, resolved_at=?, resolution_note=COALESCE(NULLIF(?, ''), resolution_note)
                WHERE hypothesis_id=? AND status='pending'
                """,
                (timestamp, timestamp, reason, hypothesis_id),
            )
            c.commit()
            return cursor.rowcount or 0

    def get_material_evidence_since(self, hypothesis_id: str, since_timestamp: str | None, limit: int = 20) -> list[dict]:
        self._ensure_tables()
        query = (
            "SELECT * FROM memories WHERE (supports_hypothesis=? OR challenges_hypothesis=?)"
            + (" AND timestamp > ?" if since_timestamp else "")
            + " ORDER BY timestamp ASC LIMIT ?"
        )
        params: list = [hypothesis_id, hypothesis_id]
        if since_timestamp:
            params.append(since_timestamp)
        params.append(int(limit))

        with self._get_conn() as c:
            rows = c.execute(query, tuple(params)).fetchall()

        material = []
        for row in rows:
            tier, rationale = self._classify_evidence_text(row["content"] or "")
            if tier not in {"tier_a", "tier_b"}:
                continue
            confidence = self._clamp_confidence(row["significance"])
            material.append({
                "memory_id": row["id"],
                "timestamp": row["timestamp"],
                "summary": row["content"],
                "tier": tier,
                "rationale": rationale,
                "relation": "support" if row["supports_hypothesis"] == hypothesis_id else "challenge",
                "confidence": confidence,
                "confidence_label": self._confidence_label(confidence),
            })
        return material

    def get_evidence_requests(self, status: str | None = "pending", hypothesis_id: str | None = None, limit: int = 100) -> list[dict]:
        self._ensure_tables()
        query = """
            SELECT er.*, h.title AS hypothesis_title, h.status AS hypothesis_status
            FROM evidence_requests er
            LEFT JOIN hypotheses h ON h.id = er.hypothesis_id
        """
        clauses = []
        params: list = []
        if status and status != "all":
            clauses.append("er.status=?")
            params.append(status)
        if hypothesis_id:
            clauses.append("er.hypothesis_id=?")
            params.append(hypothesis_id)
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY CASE er.status WHEN 'pending' THEN 0 WHEN 'completed' THEN 1 WHEN 'dismissed' THEN 2 ELSE 3 END, CASE er.priority WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END, er.updated_at DESC LIMIT ?"
        params.append(int(limit))

        with self._get_conn() as c:
            rows = c.execute(query, tuple(params)).fetchall()

        requests = []
        for row in rows:
            latest_decision = self.get_decision_for_hypothesis(row["hypothesis_id"])
            material_evidence = self.get_material_evidence_since(row["hypothesis_id"], latest_decision["timestamp"] if latest_decision else None, limit=5)
            requests.append({
                "id": row["id"],
                "hypothesis_id": row["hypothesis_id"],
                "hypothesis_title": row["hypothesis_title"] or row["hypothesis_id"],
                "hypothesis_status": row["hypothesis_status"] or "unknown",
                "request_text": row["request_text"],
                "priority": row["priority"],
                "source_agent": row["source_agent"],
                "source_context": json.loads(row["source_context"]) if row["source_context"] else {},
                "status": row["status"],
                "triggering_decision": row["triggering_decision"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
                "resolved_at": row["resolved_at"],
                "resolution_note": row["resolution_note"],
                "satisfied_by_memory_ids": json.loads(row["satisfied_by_memory_ids"]) if row["satisfied_by_memory_ids"] else [],
                "ready_for_rereview": bool(material_evidence) and (row["hypothesis_status"] == "held"),
                "material_evidence": material_evidence,
            })
        return requests

    def review_evidence_request(self, request_id: int, decision: str, resolution_note: str = "", satisfied_memory_ids: list[int] | None = None) -> dict | None:
        self._ensure_tables()
        normalized = (decision or "").strip().lower()
        if normalized not in {"complete", "dismiss"}:
            raise ValueError("decision must be 'complete' or 'dismiss'")
        status = "completed" if normalized == "complete" else "dismissed"
        timestamp = datetime.now().isoformat()

        with self._get_conn() as c:
            existing = c.execute("SELECT id FROM evidence_requests WHERE id=?", (int(request_id),)).fetchone()
            if not existing:
                return None
            c.execute(
                """
                UPDATE evidence_requests
                SET status=?, updated_at=?, resolved_at=?, resolution_note=?, satisfied_by_memory_ids=?
                WHERE id=?
                """,
                (
                    status,
                    timestamp,
                    timestamp,
                    resolution_note,
                    json.dumps(satisfied_memory_ids or []),
                    int(request_id),
                ),
            )
            c.commit()

        refreshed = self.get_evidence_requests(status="all", limit=200)
        return next((item for item in refreshed if int(item["id"]) == int(request_id)), None)

    def get_evidence_request_summary(self) -> dict:
        self._ensure_tables()
        with self._get_conn() as c:
            total = c.execute("SELECT COUNT(*) AS c FROM evidence_requests").fetchone()["c"]
            pending = c.execute("SELECT COUNT(*) AS c FROM evidence_requests WHERE status='pending'").fetchone()["c"]
            completed = c.execute("SELECT COUNT(*) AS c FROM evidence_requests WHERE status='completed'").fetchone()["c"]
            dismissed = c.execute("SELECT COUNT(*) AS c FROM evidence_requests WHERE status='dismissed'").fetchone()["c"]
        return {
            "total": int(total or 0),
            "pending": int(pending or 0),
            "completed": int(completed or 0),
            "dismissed": int(dismissed or 0),
        }

    def set_auto_hypothesis_status(self, hypothesis_id: str, new_status: str) -> dict | None:
        """Update status for an agent-generated hypothesis and return summary info."""
        with self._get_conn() as c:
            row = c.execute(
                "SELECT id, title, status FROM hypotheses WHERE id=? AND source='Agent Auto'",
                (hypothesis_id,),
            ).fetchone()
            if not row:
                return None
            c.execute("UPDATE hypotheses SET status=?, updated_at=? WHERE id=?", (new_status, datetime.now().isoformat(), hypothesis_id))
            c.commit()
            status_confidence = {
                "accepted": 0.8,
                "needs_revision": 0.55,
                "held": 0.4,
                "rejected": 0.15,
                "rejected_auto": 0.0,
                "merged": 0.9,
            }.get(new_status)
            if status_confidence is not None:
                self.record_confidence(hypothesis_id, status_confidence, source="status_update", reason=f"Status changed to {new_status}")
            return {"id": row["id"], "title": row["title"], "previous_status": row["status"], "status": new_status}

    def get_founding_hypotheses(self) -> list:
        hypotheses = self.get_all_hypotheses(normalized=True)
        founding = [h for h in hypotheses if h["origin"] != "agent_auto"]
        return [{
            "id": h["id"],
            "title": h["title"],
            "desc": h["text"],
            "evidence": h["evidence"],
            "tags": h["tags"],
            "status": h["status"],
            "confidence": h["confidence"],
            "confidence_label": h["confidence_label"],
            "origin": h["origin"],
            "timestamp": h["timestamp"],
        } for h in founding]

    def get_all_hypotheses(self, normalized: bool = True, status: str | None = None, origin: str | None = None, root_id: str | None = None, active_only: bool = False) -> list:
        self._ensure_tables()
        query = "SELECT * FROM hypotheses"
        clauses = []
        params = []
        if status:
            clauses.append("status=?")
            params.append(status)
        if origin:
            clauses.append("origin=?")
            params.append(origin)
        if root_id:
            clauses.append("root_id=?")
            params.append(root_id)
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY COALESCE(updated_at, date, created_at) DESC, id DESC"
        with self._get_conn() as c:
            rows = c.execute(query, tuple(params)).fetchall()
        hypotheses = [self._canonical_hypothesis_from_row(row) if normalized else dict(row) for row in rows]
        if active_only:
            hypotheses = [h for h in hypotheses if h["status"] not in {"archived", "merged", "rejected", "rejected_auto"}]
        return hypotheses

    def backfill_hypothesis_foundations(self) -> dict:
        self._ensure_tables()
        stats = {"updated": 0, "confidence_seeded": 0}
        with self._get_conn() as c:
            rows = c.execute("SELECT * FROM hypotheses").fetchall()
            for row in rows:
                latest_confidence = self.get_latest_confidence(row["id"])
                origin = self._normalize_origin(row["source"], row["origin"])
                created_at = row["created_at"] or row["date"] or datetime.now().isoformat()
                updated_at = row["updated_at"] or latest_confidence["confidence_timestamp"] if latest_confidence else row["date"] or created_at
                parent_id = row["parent_id"]
                root_id = row["root_id"] or parent_id or row["id"]
                components = self._estimate_hypothesis_confidence_components(row, latest_confidence)
                if row["confidence"] is None:
                    confidence = latest_confidence["confidence"] if latest_confidence else self._weighted_hypothesis_confidence(components)
                    confidence_source = row["confidence_source"] or (latest_confidence["confidence_source"] if latest_confidence else "backfill_v1")
                    if not latest_confidence:
                        c.execute(
                            "INSERT INTO confidence_history (hypothesis_id, confidence, source, reason, timestamp) VALUES (?, ?, ?, ?, ?)",
                            (row["id"], confidence, "backfill_v1", "Sprint A canonical backfill seeded current confidence.", datetime.now().isoformat()),
                        )
                        stats["confidence_seeded"] += 1
                else:
                    confidence = row["confidence"]
                    confidence_source = row["confidence_source"] or (latest_confidence["confidence_source"] if latest_confidence else "backfill_v1")

                c.execute(
                    "UPDATE hypotheses SET origin=?, root_id=?, created_at=?, updated_at=?, confidence=?, confidence_components=?, confidence_source=? WHERE id=?",
                    (
                        origin,
                        root_id,
                        created_at,
                        updated_at,
                        self._clamp_confidence(confidence),
                        json.dumps(components, ensure_ascii=False),
                        confidence_source,
                        row["id"],
                    ),
                )
                stats["updated"] += 1
            c.commit()
        return stats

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
            hyps = c.execute("SELECT COUNT(*) as c FROM hypotheses WHERE source = 'Agent Auto'").fetchone()["c"]
            founding = c.execute("SELECT COUNT(*) as c FROM hypotheses WHERE source != 'Agent Auto'").fetchone()["c"]
            override_count = c.execute("SELECT COUNT(*) as c FROM hypothesis_overrides").fetchone()["c"]
            evidence_request_count = c.execute("SELECT COUNT(*) as c FROM evidence_requests WHERE status='pending'").fetchone()["c"]
            last_override = c.execute("SELECT timestamp FROM hypothesis_overrides ORDER BY timestamp DESC LIMIT 1").fetchone()
            return {
                "total_memories": mems,
                "total_auto_hypotheses": hyps,
                "founding_hypotheses": founding,
                "override_count": override_count,
                "pending_evidence_requests": evidence_request_count,
                "last_override_at": last_override["timestamp"] if last_override else None,
            }

    def get_override_summary(self) -> dict:
        self._ensure_tables()
        with self._get_conn() as c:
            total = c.execute("SELECT COUNT(*) as c FROM hypothesis_overrides").fetchone()["c"]
            latest = c.execute(
                "SELECT hypothesis_id, previous_status, new_status, rationale, actor, timestamp FROM hypothesis_overrides ORDER BY timestamp DESC LIMIT 1"
            ).fetchone()
            return {
                "total": total,
                "latest": {
                    "hypothesis_id": latest["hypothesis_id"],
                    "previous_status": latest["previous_status"],
                    "new_status": latest["new_status"],
                    "rationale": latest["rationale"],
                    "actor": latest["actor"],
                    "timestamp": latest["timestamp"],
                } if latest else None,
            }

    # ─── HYPOTHESIS EVOLUTION ────────────────────────────────────────
    def record_confidence(self, hypothesis_id: str, confidence: float, source: str = "consolidation", reason: str = ""):
        """Track a confidence data point for a hypothesis over time."""
        self._ensure_tables()
        with self._get_conn() as c:
            c.execute('INSERT INTO confidence_history (hypothesis_id, confidence, source, reason, timestamp) VALUES (?, ?, ?, ?, ?)',
                      (hypothesis_id, confidence, source, reason, datetime.now().isoformat()))
            c.execute(
                "UPDATE hypotheses SET confidence=?, confidence_source=?, updated_at=? WHERE id=?",
                (self._clamp_confidence(confidence), source, datetime.now().isoformat(), hypothesis_id),
            )
            c.commit()
        log.info("Confidence recorded: %s → %.2f (%s)", hypothesis_id, confidence, reason[:60] if reason else source)

    def get_confidence_history(self, hypothesis_id: str = None) -> list:
        """Return confidence history, optionally filtered by hypothesis."""
        self._ensure_tables()
        with self._get_conn() as c:
            if hypothesis_id:
                rows = c.execute("SELECT * FROM confidence_history WHERE hypothesis_id=? ORDER BY timestamp ASC", (hypothesis_id,)).fetchall()
            else:
                rows = c.execute("SELECT * FROM confidence_history ORDER BY timestamp DESC LIMIT 200").fetchall()
            return [{"id": r["id"], "hypothesis_id": r["hypothesis_id"],
                     "confidence": r["confidence"], "source": r["source"],
                     "reason": r["reason"], "timestamp": r["timestamp"]} for r in rows]

    def auto_promote_hypotheses(self):
        """Promote hypotheses with 3+ supporting memories; flag those with 2+ contradictions."""
        with self._get_conn() as c:
            hyps = c.execute("SELECT id, title, status FROM hypotheses").fetchall()
            for h in hyps:
                hid = h["id"]
                # Count supporting memories
                supports = c.execute("SELECT COUNT(*) as c FROM memories WHERE content LIKE ?", (f"%supports {hid}%",)).fetchone()["c"]
                # Count contradicting memories  
                contradicts = c.execute("SELECT COUNT(*) as c FROM memories WHERE content LIKE ?", (f"%challenges {hid}%",)).fetchone()["c"]
                
                if supports >= 3 and h["status"] not in ("promoted", "validated"):
                    c.execute("UPDATE hypotheses SET status='promoted' WHERE id=?", (hid,))
                    log.info("⬆ Auto-promoted hypothesis %s (%s) — %d supporting memories", hid, h["title"], supports)
                elif contradicts >= 2 and h["status"] not in ("flagged", "rejected"):
                    c.execute("UPDATE hypotheses SET status='flagged' WHERE id=?", (hid,))
                    log.warning("⚠ Auto-flagged hypothesis %s (%s) — %d contradictions", hid, h["title"], contradicts)
            c.commit()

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

    # ─── HYPOTHESIS REVIEW COUNCIL (Phase 18) ────────────────────────
    def save_review(self, hypothesis_id: str, agent_name: str, review: dict):
        """Persist a single council agent's review."""
        self._ensure_tables()
        review_details = {
            key: value
            for key, value in review.items()
            if key not in {"agent", "verdict", "reasoning", "objections", "score_contributions"}
        }
        with self._get_conn() as c:
            c.execute('''
                INSERT INTO hypothesis_reviews (hypothesis_id, agent_name, verdict, reasoning, objections, score_contributions, review_details, timestamp)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                hypothesis_id, agent_name, review.get('verdict', ''),
                review.get('reasoning', ''), json.dumps(review.get('objections', [])),
                json.dumps(review.get('score_contributions', {})),
                json.dumps(review_details, ensure_ascii=False),
                datetime.now().isoformat()
            ))
            c.commit()

    def save_decision(self, hypothesis_id: str, decision: str, score: float, breakdown: dict, reasoning: str, merged_with: str = None):
        """Persist the Judge's final decision."""
        self._ensure_tables()
        with self._get_conn() as c:
            c.execute('''
                INSERT INTO hypothesis_decisions (hypothesis_id, decision, final_score, score_breakdown, merged_with, reasoning, timestamp)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', (
                hypothesis_id, decision, score, json.dumps(breakdown),
                merged_with, reasoning, datetime.now().isoformat()
            ))
            # Also update the hypothesis status in the main table
            c.execute("UPDATE hypotheses SET status=?, merged_into=?, updated_at=? WHERE id=?", (decision, merged_with, datetime.now().isoformat(), hypothesis_id))
            c.commit()
        self.record_confidence(hypothesis_id, self._clamp_confidence(score), source="council_decision", reason=reasoning[:240])
        try:
            from manatuabon.wiki.log_appender import log_event
            log_event(
                "council_decision",
                f"{hypothesis_id} → {decision} (score={score:.3f})",
                refs=[f"hyp:{hypothesis_id}"],
            )
        except Exception as exc:  # pragma: no cover — best-effort
            log.debug("wiki log_event failed in save_decision: %s", exc)

    def get_reviews_for_hypothesis(self, hypothesis_id: str) -> list:
        """Return all council agent reviews for a hypothesis."""
        self._ensure_tables()
        with self._get_conn() as c:
            rows = c.execute("SELECT * FROM hypothesis_reviews WHERE hypothesis_id=? ORDER BY timestamp ASC", (hypothesis_id,)).fetchall()
            return [{
                "agent": r["agent_name"], "verdict": r["verdict"],
                "reasoning": r["reasoning"],
                "objections": json.loads(r["objections"]) if r["objections"] else [],
                "score_contributions": json.loads(r["score_contributions"]) if r["score_contributions"] else {},
                "details": json.loads(r["review_details"]) if "review_details" in r.keys() and r["review_details"] else {},
                "timestamp": r["timestamp"]
            } for r in rows]

    def get_decision_for_hypothesis(self, hypothesis_id: str) -> dict | None:
        """Return the latest decision for a hypothesis."""
        self._ensure_tables()
        with self._get_conn() as c:
            r = c.execute("SELECT * FROM hypothesis_decisions WHERE hypothesis_id=? ORDER BY timestamp DESC LIMIT 1", (hypothesis_id,)).fetchone()
            if not r:
                return None
            return {
                "decision": r["decision"], "final_score": r["final_score"],
                "score_breakdown": json.loads(r["score_breakdown"]) if r["score_breakdown"] else {},
                "merged_with": r["merged_with"], "reasoning": r["reasoning"],
                "timestamp": r["timestamp"]
            }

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

    # ─── MISSION TRACKER (Phase 20) ──────────────────────────────────
    def add_mission_record(self, record: dict):
        """Persist mission telemetry (Artemis II, etc.)."""
        self._ensure_tables()
        with self._get_conn() as c:
            c.execute('''
                INSERT INTO missions (mission_id, mission_name, timestamp, ra, dec, alt, az, dist_au, dist_mi, vel_km_s, vel_mph, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                record['mission_id'], record['mission_name'],
                record.get('timestamp', datetime.now().isoformat()),
                record.get('ra'), record.get('dec'),
                record.get('alt'), record.get('az'),
                record.get('dist_au'), record.get('dist_mi'),
                record.get('vel_km_s'), record.get('vel_mph'),
                record.get('status', 'active')
            ))
            c.commit()
        log.info("SQL Mission record saved: %s | Alt: %.2f", record['mission_name'], record.get('alt', 0))

    def get_missions(self, mission_name: str = None, limit: int = 20) -> list:
        """Fetch historical mission trajectory data."""
        self._ensure_tables()
        with self._get_conn() as c:
            if mission_name:
                rows = c.execute("SELECT * FROM missions WHERE mission_name=? ORDER BY timestamp DESC LIMIT ?", (mission_name, limit)).fetchall()
            else:
                rows = c.execute("SELECT * FROM missions ORDER BY timestamp DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    def get_latest_transient_flux(self, target: str, source: str) -> dict | None:
        """Fetch the most recent measurement for a specific target/source combination."""
        self._ensure_tables()
        with self._get_conn() as c:
            r = c.execute("SELECT * FROM transients WHERE target=? AND source=? ORDER BY timestamp DESC LIMIT 1", (target, source)).fetchone()
            return dict(r) if r else None

    def get_all_decisions(self, status_filter: str = None) -> list:
        """Return all hypothesis decisions, optionally filtered by status."""
        self._ensure_tables()
        with self._get_conn() as c:
            if status_filter:
                rows = c.execute("SELECT * FROM hypothesis_decisions WHERE decision=? ORDER BY timestamp DESC", (status_filter,)).fetchall()
            else:
                rows = c.execute("SELECT * FROM hypothesis_decisions ORDER BY timestamp DESC LIMIT 100").fetchall()
            return [{
                "hypothesis_id": r["hypothesis_id"], "decision": r["decision"],
                "final_score": r["final_score"],
                "score_breakdown": json.loads(r["score_breakdown"]) if r["score_breakdown"] else {},
                "merged_with": r["merged_with"], "reasoning": r["reasoning"],
                "timestamp": r["timestamp"]
            } for r in rows]

    def get_hypothesis_titles_and_bodies(self) -> list:
        """Return all hypothesis titles+descriptions for embedding comparison."""
        with self._get_conn() as c:
            rows = c.execute("SELECT id, title, description FROM hypotheses").fetchall()
            return [{"id": r["id"], "title": r["title"], "body": r["description"]} for r in rows]

    def update_hypothesis_status(self, hypothesis_id: str, new_status: str, rationale: str | None = None, actor: str = "human_override") -> dict | None:
        """Manually override a hypothesis status and optionally persist override rationale."""
        self._ensure_tables()
        with self._get_conn() as c:
            row = c.execute("SELECT id, title, status FROM hypotheses WHERE id=?", (hypothesis_id,)).fetchone()
            if not row:
                return None
            previous_status = row["status"]
            updated_at = datetime.now().isoformat()
            c.execute("UPDATE hypotheses SET status=?, updated_at=? WHERE id=?", (new_status, updated_at, hypothesis_id))
            if rationale:
                c.execute(
                    "INSERT INTO hypothesis_overrides (hypothesis_id, previous_status, new_status, rationale, actor, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
                    (hypothesis_id, previous_status, new_status, rationale, actor, updated_at),
                )
            c.commit()
        status_confidence = {
            "accepted": 0.8,
            "needs_revision": 0.55,
            "held": 0.4,
            "rejected": 0.15,
            "rejected_auto": 0.0,
            "merged": 0.9,
        }.get(new_status)
        if status_confidence is not None:
            confidence_reason = f"Status changed from {previous_status or 'unknown'} to {new_status}"
            if rationale:
                confidence_reason = f"{confidence_reason}. Override rationale: {rationale[:180]}"
            self.record_confidence(hypothesis_id, status_confidence, source="manual_override", reason=confidence_reason)
        log.info("Hypothesis %s status overridden to: %s", hypothesis_id, new_status)
        return {
            "id": row["id"],
            "title": row["title"],
            "previous_status": previous_status,
            "status": new_status,
            "rationale": rationale,
            "actor": actor,
        }



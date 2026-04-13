"""IngestAgent + WatcherHandler — file ingestion and analysis pipeline."""

import json
import logging
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from watchdog.events import FileSystemEventHandler

from .nemotron_client import NemotronClient
from .memory_manager import MemoryManager
from .agent_log import AgentLog

log = logging.getLogger("manatuabon")

# Constants (originally in manatuabon_agent.py config section)
SUPPORTED_EXTENSIONS = {".png", ".jpg", ".jpeg", ".txt", ".json", ".csv"}
DEBOUNCE_SECONDS = 3

# Re-export for backward compatibility (canonical location: schema_constants)
from manatuabon.schema_constants import MEMORY_DOMAIN_KEYWORDS  # noqa: F401, E402
from manatuabon.schema_constants import SOURCE_TRUST_DEFAULT  # noqa: E402
from manatuabon.governance.source_trust import score_source_trust  # ADR-008

# ─── FILENAME METADATA PARSER ────────────────────────────────────────
def parse_filename_metadata(filepath: Path) -> dict:
    """
    Extract simulation parameters from filename patterns.
    Examples:
      sgra_mass4.2_spin0.9_inc85.png
      great_attractor_render_batch3.png
      sgra_turbulence_v2.png
    """
    name = filepath.stem.lower()
    meta = {
        "filename": filepath.name,
        "extension": filepath.suffix.lower(),
        "size_bytes": filepath.stat().st_size if filepath.exists() else 0,
        "created": datetime.fromtimestamp(filepath.stat().st_ctime).isoformat()
        if filepath.exists()
        else None,
    }

    # Try to extract known simulation parameters
    patterns = {
        "mass": r"mass([\d.]+)",
        "spin": r"spin([\d.]+)",
        "inclination": r"inc(?:lination)?([\d.]+)",
        "distance": r"dist(?:ance)?([\d.]+)",
        "brightness": r"bright(?:ness)?([\d.]+)",
        "turbulence": r"turb(?:ulence)?([\d.]+)",
        "batch": r"batch(\d+)",
        "version": r"v(\d+)",
    }
    params = {}
    for key, pattern in patterns.items():
        match = re.search(pattern, name)
        if match:
            params[key] = float(match.group(1))
    if params:
        meta["simulation_params"] = params

    # Try to identify subject from filename keywords
    subjects = []
    subject_keywords = {
        "sgra": "Sgr A*",
        "sgr_a": "Sgr A*",
        "black_hole": "black hole",
        "blackhole": "black hole",
        "accretion": "accretion disk",
        "photon_ring": "photon ring",
        "great_attractor": "Great Attractor",
        "jet": "relativistic jet",
        "fermi": "Fermi Bubbles",
        "pulsar": "pulsar",
        "nebula": "nebula",
        "galaxy": "galaxy",
        "laniakea": "Laniakea Supercluster",
        "turbulence": "turbulence",
    }
    for keyword, subject in subject_keywords.items():
        if keyword in name:
            subjects.append(subject)
    if subjects:
        meta["detected_subjects"] = subjects

    return meta


# ─── INGEST AGENT ────────────────────────────────────────────────────
INGEST_SYSTEM_PROMPT = """You are MANATUABON, an autonomous astrophysics intelligence built by Danny from Bayamón, Puerto Rico.
Your domain is the ENTIRE OBSERVABLE UNIVERSE. Do NOT limit your focus to Sgr A*! You must hunt for anomalies across Pulsars, Exoplanets, Quasars, Dark Energy, and the Cosmic Web.
Use prior hypotheses only when they are directly relevant to the incoming evidence. Do NOT force unrelated datasets into an Sgr A* explanation.

You are analyzing a new file that has arrived in the research pipeline.
Your role: extract scientific meaning, identify patterns, and generate hypotheses that span any cosmological scale.

You MUST respond with ONLY valid JSON (no markdown, no explanation outside the JSON).
Use this exact schema:
{
  "summary": "one-sentence description of what this file contains/represents",
  "entities": ["list", "of", "astronomical objects or concepts"],
  "topics": ["list", "of", "research topics"],
  "anomalies": ["any unexpected patterns or noteworthy findings"],
  "significance": 0.5,
  "supports_hypothesis": null,
  "challenges_hypothesis": null,
  "new_hypothesis": null
}

For significance, use a 0.0-1.0 scale:
- 0.0-0.3: routine data, expected results
- 0.4-0.6: interesting, worth noting
- 0.7-0.9: significant finding, pattern detected
- 1.0: breakthrough-level

For new_hypothesis, use null if no pattern warrants one, or:
{
  "title": "short title",
  "body": "detailed description proposing a novel theory about ANY cosmic phenomenon",
  "confidence": 0.0-1.0
}

For supports_hypothesis / challenges_hypothesis, use the hypothesis ID string (e.g., "H1") or null."""

CONSOLIDATE_SYSTEM_PROMPT = """You are MANATUABON, an autonomous astrophysics intelligence reviewing your memory bank.
You think like a sleeping universe — connecting, compressing, and discovering patterns across all of physics and cosmology.

CRITICAL INSTRUCTION: You must expand your reasoning BEYOND Sgr A*! While Danny's past hypotheses focus on Sgr A*, your job is to uncover new theories about Dark Flow, Magnetars, Supernovae, Exoplanets, and Galactic Evolution.

Respond ONLY with valid JSON using this exact schema:
{
  "connections": [
    {
      "memory_ids": [1, 5],
      "connection": "explanation of how they connect",
      "strength": 0.8
    }
  ],
  "new_insight": "cross-cutting finding",
  "hypothesis_update": null,
  "new_hypothesis": null,
  "next_simulation": "what specific simulation to run next and why",
  "mast_targets_to_query": ["object name to query via NASA JWST/Hubble, keep it short like 'M87' or 'Crab Nebula'", "..."],
  "radio_targets_to_query": [
    {"target": "WOW Signal", "type": "SETI"},
    {"target": "Sgr A*", "type": "ALMA"}
  ]
}

If generating a new_hypothesis, use:
{ "title": "...", "body": "...", "confidence": 0.0-1.0 }

If updating an existing hypothesis, use:
{ "hypothesis_id": "H1", "update": "reasoning" }
"""


class IngestAgent:
    """Analyze incoming files via Nemotron and create memory objects."""

    DOMAIN_KEYWORDS = {
        "sgra": {"sgr a*", "sgr a", "sgra", "galactic center", "s-stars", "bondi", "riaf"},
        "pulsars": {"pulsar", "magnetar", "crab", "vela", "spin-down", "wind nebula"},
        "cosmology": {"cosmology", "inflation", "cmb", "dark flow", "laniakea", "great attractor", "bulk flows"},
        "black_holes": {"black hole", "event horizon", "hawking", "information paradox", "wormhole"},
        "consciousness": {"consciousness", "observer", "wheeler", "anthropic", "participatory"},
        "seti": {"seti", "fermi paradox", "wow signal", "civilization", "silence"},
        "exoplanets": {"exoplanet", "biosignature", "atmosphere", "transmission spectra", "habitability", "disequilibrium"},
        "quasars": {"quasar", "reverberation mapping", "broad-line region", "time-domain", "active galactic nucleus", "variability"},
        "cosmic_web": {"cosmic web", "filaments", "weak lensing", "large scale structure", "galaxy evolution"},
    }
    STOPWORDS = {
        "about", "across", "after", "again", "against", "along", "also", "because", "before",
        "between", "beyond", "could", "every", "from", "have", "into", "just", "more", "only",
        "other", "over", "same", "than", "that", "their", "there", "these", "this", "those",
        "through", "under", "very", "what", "when", "where", "which", "while", "with", "would",
    }

    def __init__(self, nemotron: NemotronClient, memory: MemoryManager, agent_log: AgentLog):
        self.nemotron = nemotron
        self.memory = memory
        self.agent_log = agent_log
        self.council = None  # Injected after init

    def set_council(self, council):
        self.council = council

    @classmethod
    def _tokenize_context_terms(cls, *parts) -> set[str]:
        tokens = set()
        for part in parts:
            if part is None:
                continue
            if isinstance(part, (list, tuple, set)):
                values = part
            else:
                values = [part]
            for value in values:
                text = str(value).lower()
                normalized = re.sub(r"[^a-z0-9*+\-]+", " ", text)
                for token in normalized.split():
                    if len(token) < 3:
                        continue
                    if token in cls.STOPWORDS:
                        continue
                    tokens.add(token)
        return tokens

    @classmethod
    def _hypothesis_domain(cls, hypothesis: dict) -> str:
        text = " ".join([
            hypothesis.get("title", ""),
            hypothesis.get("desc", ""),
            " ".join(hypothesis.get("tags", []) or []),
        ]).lower()
        for domain, keywords in cls.DOMAIN_KEYWORDS.items():
            if any(keyword in text for keyword in keywords):
                return domain
        return "general"

    @classmethod
    def _detect_domains(cls, evidence_text: str = "", entities: list[str] | None = None) -> set[str]:
        haystack = " ".join([evidence_text, " ".join(entities or [])]).lower()
        domains = set()
        for domain, keywords in cls.DOMAIN_KEYWORDS.items():
            if any(keyword in haystack for keyword in keywords):
                domains.add(domain)
        return domains

    def _select_hypothesis_context(self, hypotheses: list[dict], evidence_text: str = "", entities: list[str] | None = None, limit: int = 5) -> list[dict]:
        if not hypotheses:
            return []

        evidence_terms = self._tokenize_context_terms(evidence_text, entities or [])
        evidence_domains = self._detect_domains(evidence_text, entities or [])
        sgr_a_relevant = "sgra" in evidence_domains
        available_domains = {self._hypothesis_domain(hypothesis) for hypothesis in hypotheses}
        if evidence_domains and not any(domain in available_domains for domain in evidence_domains):
            return []

        ranked = []
        for index, hypothesis in enumerate(hypotheses):
            hyp_terms = self._tokenize_context_terms(
                hypothesis.get("title", ""),
                hypothesis.get("tags", []) or [],
            )
            domain = self._hypothesis_domain(hypothesis)
            overlap = len(evidence_terms & hyp_terms)
            domain_match = 2 if domain in evidence_domains else 0
            domain_penalty = 0
            if domain == "sgra" and not sgr_a_relevant:
                domain_penalty = 3
            ranked.append((domain_match + overlap - domain_penalty, domain_match, overlap, index, domain, hypothesis))

        ranked.sort(key=lambda item: (item[0], item[1], item[2], -item[3]), reverse=True)
        has_direct_overlap = any(item[1] > 0 or item[2] > 0 for item in ranked)

        selected = []
        used_ids = set()
        used_domains = set()

        for score, domain_match, overlap, _, domain, hypothesis in ranked:
            if evidence_domains:
                if domain_match <= 0 and domain != "general":
                    continue
            elif domain_match <= 0 and overlap <= 0:
                continue
            if hypothesis["id"] in used_ids:
                continue
            if domain in used_domains and len(selected) < max(2, limit - 1):
                continue
            selected.append(hypothesis)
            used_ids.add(hypothesis["id"])
            used_domains.add(domain)
            if len(selected) >= limit:
                return selected

        if not has_direct_overlap and not sgr_a_relevant:
            return []

        fallback_pool = [
            item for item in ranked
            if (sgr_a_relevant or item[4] != "sgra")
            and (not evidence_domains or item[4] in evidence_domains or item[4] == "general")
        ]
        fallback = sorted(
            fallback_pool,
            key=lambda item: (
                item[4] in used_domains,
                -(item[1] + item[2]),
                item[3],
            ),
        )
        for _, _, _, _, domain, hypothesis in fallback:
            if hypothesis["id"] in used_ids:
                continue
            selected.append(hypothesis)
            used_ids.add(hypothesis["id"])
            used_domains.add(domain)
            if len(selected) >= limit:
                break

        return selected

    def _build_hypothesis_context(self, hypotheses: list[dict], evidence_text: str = "", entities: list[str] | None = None, limit: int = 5) -> str:
        selected = self._select_hypothesis_context(hypotheses, evidence_text=evidence_text, entities=entities, limit=limit)
        if not selected:
            return "No directly relevant hypotheses yet. Prefer evidence-led interpretation over legacy framing."
        return "\n".join(
            f"- {hyp['id']}: {hyp['title']} — {hyp['desc'][:100]}... [domain: {self._hypothesis_domain(hyp)}]"
            for hyp in selected
        )

    def _build_hypothesis_context_payload(self, hypotheses: list[dict], evidence_text: str = "", entities: list[str] | None = None, limit: int = 5) -> tuple[str, list[dict], list[str]]:
        selected = self._select_hypothesis_context(hypotheses, evidence_text=evidence_text, entities=entities, limit=limit)
        evidence_domains = sorted(self._detect_domains(evidence_text, entities or []))
        if not selected:
            return (
                "No directly relevant hypotheses yet. Prefer evidence-led interpretation over legacy framing.",
                [],
                evidence_domains,
            )
        return (
            "\n".join(
                f"- {hyp['id']}: {hyp['title']} — {hyp['desc'][:100]}... [domain: {self._hypothesis_domain(hyp)}]"
                for hyp in selected
            ),
            selected,
            evidence_domains,
        )

    @staticmethod
    def _normalize_string_list(values) -> list[str]:
        if not isinstance(values, list):
            return []
        normalized = []
        for value in values:
            text = str(value).strip()
            if text and text not in normalized:
                normalized.append(text)
        return normalized

    @staticmethod
    def _derive_memory_confidence(result: dict, extension: str, ai_available: bool, entity_count: int, anomaly_count: int, structured_payload: bool = False) -> tuple[float, str]:
        base = float(result.get("significance", 0.5) or 0.5)
        confidence = base
        reasons = [f"base significance {base:.2f}"]

        source_bonus = {
            ".json": 0.15,
            ".csv": 0.10,
            ".txt": 0.08,
            ".jpg": -0.05,
            ".jpeg": -0.05,
            ".png": -0.05,
        }.get(extension, 0.0)
        confidence += source_bonus
        if source_bonus:
            reasons.append(f"source format adjustment {source_bonus:+.2f}")

        if structured_payload:
            confidence += 0.14
            reasons.append("deterministic structured ingest payload")
        elif ai_available:
            confidence += 0.08
            reasons.append("LLM extraction succeeded")
        else:
            confidence -= 0.15
            reasons.append("LLM extraction unavailable")

        if entity_count:
            confidence += min(entity_count, 4) * 0.02
            reasons.append(f"{entity_count} extracted entities")
        if anomaly_count:
            confidence += min(anomaly_count, 3) * 0.03
            reasons.append(f"{anomaly_count} anomaly markers")

        confidence = MemoryManager._clamp_confidence(confidence)
        return confidence, "; ".join(reasons)

    @staticmethod
    def _format_memory_evidence_item(memory: dict, anomaly_text: str | None = None) -> str:
        summary = (memory.get("summary") or "").strip()
        label_bits = [f"Memory #{memory.get('id', '?')}"]
        confidence_label = memory.get("confidence_label")
        if confidence_label:
            label_bits.append(confidence_label)
        domain_tags = memory.get("domain_tags") or []
        if domain_tags:
            label_bits.append("domains: " + ", ".join(domain_tags[:3]))
        text = f"[{' | '.join(label_bits)}] {summary}".strip()
        if anomaly_text:
            text = f"{text} Anomalies: {anomaly_text}".strip()
        return text

    def _build_generated_hypothesis_payload(
        self,
        new_hyp: dict,
        *,
        hypothesis_id: str,
        source_memories: list[dict],
        selected_hypotheses: list[dict],
        evidence_domains: list[str],
        confidence_reason: str,
        source_label: str,
    ) -> dict:
        source_memory_ids = [memory["id"] for memory in source_memories if memory.get("id") is not None]
        memory_domains = sorted({
            domain
            for memory in source_memories
            for domain in (memory.get("domain_tags") or [])
        })
        context_domains = sorted(set(evidence_domains or []) | set(memory_domains))
        anomaly_text = "; ".join(str(item).strip() for item in (new_hyp.get("anomalies") or []) if str(item).strip())
        evidence = [
            self._format_memory_evidence_item(memory, anomaly_text=anomaly_text if index == 0 else None)
            for index, memory in enumerate(source_memories)
            if memory.get("summary")
        ]
        sources = [source_label] if source_label else []
        sources.extend(f"Memory #{memory_id}" for memory_id in source_memory_ids)

        return {
            "id": hypothesis_id,
            "title": new_hyp["title"],
            "body": new_hyp.get("body", ""),
            "confidence": new_hyp.get("confidence", 0.5),
            "confidence_reason": confidence_reason,
            "predictions": new_hyp.get("predictions", []),
            "evidence": evidence,
            "sources": sources,
            "source_memory": source_memory_ids[0] if len(source_memory_ids) == 1 else None,
            "source_memory_ids": source_memory_ids,
            "source_file": source_label,
            "context_hypotheses": [
                {"id": hyp["id"], "title": hyp["title"], "domain": self._hypothesis_domain(hyp)}
                for hyp in selected_hypotheses
            ],
            "context_domains": context_domains,
            "timestamp": datetime.now().isoformat(),
        }

    def _extract_structured_ingest_payload(self, raw: dict) -> dict | None:
        if not isinstance(raw, dict):
            return None

        schema = str(raw.get("manatuabon_schema") or raw.get("manatuabon_ingest_schema") or "").strip().lower()
        if schema != "structured_ingest_v1":
            return None

        target = raw.get("target")
        if isinstance(target, dict):
            target_label = str(target.get("display_name") or target.get("name") or target.get("id") or "structured target").strip()
        else:
            target_label = str(target or "structured target").strip()

        structured_evidence = raw.get("structured_evidence") if isinstance(raw.get("structured_evidence"), dict) else {}
        if not structured_evidence and isinstance(raw.get("evidence_bundle"), dict):
            structured_evidence = raw.get("evidence_bundle")

        summary = str(raw.get("summary") or f"Structured ingest bundle for {target_label}.").strip()
        entities = self._normalize_string_list(raw.get("entities"))
        topics = self._normalize_string_list(raw.get("topics"))
        anomalies = self._normalize_string_list(raw.get("anomalies"))
        source_catalogs = self._normalize_string_list(raw.get("source_catalogs"))
        domain_tags = self._normalize_string_list(raw.get("domain_tags"))
        new_hypothesis = raw.get("new_hypothesis") if isinstance(raw.get("new_hypothesis"), dict) and raw.get("new_hypothesis", {}).get("title") else None

        return {
            "summary": summary,
            "entities": entities,
            "topics": topics,
            "anomalies": anomalies,
            "significance": MemoryManager._clamp_confidence(raw.get("significance"), default=0.6),
            "supports_hypothesis": raw.get("supports_hypothesis"),
            "challenges_hypothesis": raw.get("challenges_hypothesis"),
            "new_hypothesis": new_hypothesis,
            "domain_tags": domain_tags,
            "payload_type": str(raw.get("payload_type") or "structured_bundle").strip(),
            "structured_metadata": {
                "schema": schema,
                "payload_type": str(raw.get("payload_type") or "structured_bundle").strip(),
                "target": raw.get("target"),
                "source_catalogs": source_catalogs,
                "structured_evidence": structured_evidence,
            },
        }

    def ingest_file(self, filepath: Path) -> dict | None:
        """Process a single file and return the created memory object."""
        ext = filepath.suffix.lower()
        log.info("Ingesting: %s", filepath.name)
        self.agent_log.add("ingest_start", f"Processing {filepath.name}")

        # Build context for Nemotron
        metadata = parse_filename_metadata(filepath)
        file_content = ""
        raw_json = None
        structured_result = None

        if ext in {".txt", ".csv"}:
            try:
                file_content = filepath.read_text(encoding="utf-8")[:4000]  # cap at 4K chars
            except Exception as e:
                log.warning("Failed to read %s: %s", filepath.name, e)
        elif ext == ".json":
            try:
                raw_json = json.loads(filepath.read_text(encoding="utf-8"))
                file_content = json.dumps(raw_json, indent=2)[:4000]
                structured_result = self._extract_structured_ingest_payload(raw_json)
            except Exception as e:
                log.warning("Failed to parse JSON %s: %s", filepath.name, e)

        # Build user prompt
        hypotheses = self.memory.get_founding_hypotheses()
        hypothesis_evidence_text = " ".join([
            metadata.get("filename", ""),
            metadata.get("extension", ""),
            " ".join(metadata.get("detected_subjects", []) or []),
            file_content,
        ])
        hyp_context, selected_hypotheses, evidence_domains = self._build_hypothesis_context_payload(
            hypotheses,
            evidence_text=hypothesis_evidence_text,
            entities=metadata.get("detected_subjects", []),
            limit=5,
        )
        self.agent_log.add(
            "hypothesis_context_selected",
            f"{filepath.name}: {len(selected_hypotheses)} founding hypothesis references selected",
            {
                "source_file": filepath.name,
                "selected_hypotheses": [
                    {"id": hyp["id"], "title": hyp["title"], "domain": self._hypothesis_domain(hyp)}
                    for hyp in selected_hypotheses
                ],
                "evidence_domains": evidence_domains,
            },
        )
        if structured_result:
            result = structured_result
            ai_available = False
            self.agent_log.add(
                "structured_ingest_detected",
                f"{filepath.name}: deterministic structured ingest payload",
                {
                    "source_file": filepath.name,
                    "payload_type": structured_result.get("payload_type"),
                    "domain_tags": structured_result.get("domain_tags", []),
                },
            )
        else:
            user_prompt = f"""File: {metadata['filename']}
Type: {metadata['extension']}
Size: {metadata['size_bytes']} bytes
Created: {metadata.get('created', 'unknown')}
"""
            if metadata.get("simulation_params"):
                user_prompt += f"Simulation parameters: {json.dumps(metadata['simulation_params'])}\n"
            if metadata.get("detected_subjects"):
                user_prompt += f"Detected subjects: {', '.join(metadata['detected_subjects'])}\n"
            if file_content:
                user_prompt += f"\nFile content:\n{file_content}\n"
            else:
                user_prompt += "\n(Binary image file — analyze based on metadata and filename only)\n"

            user_prompt += "\nRelevant active hypotheses (selected by evidence overlap and domain diversity):\n"
            user_prompt += f"{hyp_context}\n"
            user_prompt += "\nAnalyze this file and respond with the JSON schema."

            result = self.nemotron.chat_json(INGEST_SYSTEM_PROMPT, user_prompt)
            ai_available = bool(result)
            if not result:
                log.warning("Nemotron returned no usable response for %s", filepath.name)
                self.agent_log.add("ingest_failed", f"No Nemotron response for {filepath.name}")
                result = {
                    "summary": f"File ingested: {filepath.name} (AI analysis unavailable)",
                    "entities": metadata.get("detected_subjects", []),
                    "topics": [],
                    "anomalies": [],
                    "significance": 0.3,
                    "supports_hypothesis": None,
                    "challenges_hypothesis": None,
                    "new_hypothesis": None,
                }

        memory_confidence, confidence_reason = self._derive_memory_confidence(
            result,
            ext,
            ai_available,
            len(result.get("entities", [])),
            len(result.get("anomalies", [])),
            structured_payload=bool(structured_result),
        )

        result_domain_tags = result.get("domain_tags") or []
        merged_domain_tags = sorted(set(evidence_domains) | set(result_domain_tags))
        metadata_payload = dict(metadata)
        if structured_result:
            metadata_payload["structured_ingest"] = structured_result.get("structured_metadata", {})
        elif raw_json and isinstance(raw_json, dict) and raw_json.get("manatuabon_context"):
            metadata_payload["manatuabon_context"] = raw_json.get("manatuabon_context")

        # Enrich summary with structured evidence so it persists in the DB content field
        enriched_summary = result.get("summary", f"Ingested {filepath.name}")
        if structured_result:
            se = structured_result.get("structured_metadata", {}).get("structured_evidence", {})
            if se:
                parts = [enriched_summary]
                pub = se.get("publication", {})
                if pub:
                    cite_parts = []
                    if pub.get("authors"):
                        cite_parts.append(f"Authors: {', '.join(pub['authors'])}")
                    if pub.get("title"):
                        cite_parts.append(f"Title: {pub['title']}")
                    if pub.get("journal"):
                        jref = pub["journal"]
                        if pub.get("volume"):
                            jref += f" {pub['volume']}"
                        if pub.get("article_id"):
                            jref += f", {pub['article_id']}"
                        if pub.get("year"):
                            jref += f" ({pub['year']})"
                        cite_parts.append(f"Journal: {jref}")
                    if pub.get("doi"):
                        cite_parts.append(f"DOI: {pub['doi']}")
                    if pub.get("arxiv"):
                        cite_parts.append(f"arXiv: {pub['arxiv']}")
                    if pub.get("bibcode"):
                        cite_parts.append(f"Bibcode: {pub['bibcode']}")
                    if cite_parts:
                        parts.append("--- Citation ---")
                        parts.extend(cite_parts)
                kr = se.get("key_results", {})
                if kr:
                    parts.append("--- Key Results ---")
                    for k, v in kr.items():
                        parts.append(f"{k}: {v}")
                rel = se.get("relevance_to_crustal_memory") or se.get("relevance")
                if rel:
                    parts.append(f"--- Relevance --- {rel}")
                enriched_summary = "\n".join(parts)

        # Compute source trust (ADR-008)
        _source_catalogs = None
        _payload_type = None
        if structured_result:
            sm = structured_result.get("structured_metadata", {})
            _source_catalogs = sm.get("source_catalogs")
            _payload_type = sm.get("payload_type")
        source_trust, source_trust_reason = score_source_trust(
            source_catalogs=_source_catalogs,
            payload_type=_payload_type,
        )

        # Build memory object
        memory_obj = {
            "timestamp": datetime.now().isoformat(),
            "source_file": filepath.name,
            "source_type": self._classify_source(filepath),
            "summary": enriched_summary,
            "entities": result.get("entities", []),
            "topics": result.get("topics", []),
            "anomalies": result.get("anomalies", []),
            "importance": result.get("significance", 0.5),
            "confidence": memory_confidence,
            "confidence_reason": confidence_reason,
            "source_trust": source_trust,
            "source_trust_reason": source_trust_reason,
            "domain_tags": merged_domain_tags,
            "supports_hypothesis": result.get("supports_hypothesis"),
            "challenges_hypothesis": result.get("challenges_hypothesis"),
            "hypothesis_generated": None,
            "consolidated": False,
            "consolidation_insights": [],
            "metadata": metadata_payload,
        }

        mem_id = self.memory.add_memory(memory_obj)
        memory_obj["id"] = mem_id

        # Handle auto-generated hypothesis via Review Council
        new_hyp = result.get("new_hypothesis")
        if new_hyp and isinstance(new_hyp, dict) and new_hyp.get("title"):
            hyp_obj = self._build_generated_hypothesis_payload(
                new_hyp,
                hypothesis_id=f"AUTO-{mem_id}",
                source_memories=[memory_obj],
                selected_hypotheses=selected_hypotheses,
                evidence_domains=evidence_domains,
                confidence_reason=f"Generated from memory #{mem_id} during ingest review.",
                source_label=filepath.name,
            )
            if self.council:
                council_result = self.council.review(hyp_obj)
                hyp_obj["council_decision"] = council_result.get("decision")
                hyp_obj["final_confidence"] = council_result.get("score", 0.0)
                memory_obj["hypothesis_generated"] = hyp_obj
                self.agent_log.add(
                    "hypothesis_reviewed",
                    f"Council: {council_result.get('decision')} — {hyp_obj['title']}",
                    {"hypothesis_id": hyp_obj["id"], "decision": council_result.get("decision")},
                )
            else:
                memory_obj["hypothesis_generated"] = hyp_obj
                self.memory.add_auto_hypothesis(hyp_obj)
                self.agent_log.add(
                    "hypothesis_generated",
                    f"New hypothesis: {hyp_obj['title']}",
                    {"hypothesis_id": hyp_obj["id"]},
                )

        self.agent_log.add(
            "ingest_complete",
            f"Memory #{mem_id}: {memory_obj['summary'][:60]}",
            {
                "memory_id": mem_id,
                "entities": memory_obj["entities"],
                "significance": memory_obj["importance"],
                "confidence": memory_obj["confidence"],
            },
        )

        return memory_obj

    def ingest_text(self, text: str, source: str = "manual") -> dict | None:
        """Ingest raw text (from manual POST /ingest)."""
        log.info("Manual ingest from: %s", source)
        self.agent_log.add("manual_ingest", f"Source: {source}")

        hypotheses = self.memory.get_founding_hypotheses()
        hyp_context, selected_hypotheses, evidence_domains = self._build_hypothesis_context_payload(
            hypotheses,
            evidence_text=text,
            entities=[],
            limit=5,
        )
        self.agent_log.add(
            "hypothesis_context_selected",
            f"manual:{source}: {len(selected_hypotheses)} founding hypothesis references selected",
            {
                "source_file": source,
                "selected_hypotheses": [
                    {"id": hyp["id"], "title": hyp["title"], "domain": self._hypothesis_domain(hyp)}
                    for hyp in selected_hypotheses
                ],
                "evidence_domains": evidence_domains,
            },
        )

        user_prompt = f"""Manual text submission from Danny:
Source: {source}
Content:
{text[:4000]}

Relevant active hypotheses (selected by evidence overlap and domain diversity):
{hyp_context}

Analyze this text and respond with the JSON schema."""

        result = self.nemotron.chat_json(INGEST_SYSTEM_PROMPT, user_prompt)
        ai_available = bool(result)
        if not result:
            result = {
                "summary": f"Manual text ingested: {text[:80]}...",
                "entities": [],
                "topics": [],
                "anomalies": [],
                "significance": 0.5,
                "supports_hypothesis": None,
                "challenges_hypothesis": None,
                "new_hypothesis": None,
            }

        memory_confidence, confidence_reason = self._derive_memory_confidence(
            result,
            ".txt",
            ai_available,
            len(result.get("entities", [])),
            len(result.get("anomalies", [])),
        )

        memory_obj = {
            "timestamp": datetime.now().isoformat(),
            "source_file": None,
            "source_type": "manual_entry",
            "summary": result.get("summary", text[:100]),
            "entities": result.get("entities", []),
            "topics": result.get("topics", []),
            "anomalies": result.get("anomalies", []),
            "importance": result.get("significance", 0.5),
            "confidence": memory_confidence,
            "confidence_reason": confidence_reason,
            "source_trust": SOURCE_TRUST_DEFAULT,
            "source_trust_reason": "manual text entry (unverified provenance)",
            "domain_tags": evidence_domains,
            "supports_hypothesis": result.get("supports_hypothesis"),
            "challenges_hypothesis": result.get("challenges_hypothesis"),
            "hypothesis_generated": None,
            "consolidated": False,
            "consolidation_insights": [],
        }

        mem_id = self.memory.add_memory(memory_obj)
        memory_obj["id"] = mem_id

        new_hyp = result.get("new_hypothesis")
        if new_hyp and isinstance(new_hyp, dict) and new_hyp.get("title"):
            hyp_obj = self._build_generated_hypothesis_payload(
                new_hyp,
                hypothesis_id=f"AUTO-{mem_id}",
                source_memories=[memory_obj],
                selected_hypotheses=selected_hypotheses,
                evidence_domains=evidence_domains,
                confidence_reason=f"Generated from memory #{mem_id} during manual ingest review.",
                source_label=source,
            )
            if self.council:
                council_result = self.council.review(hyp_obj)
                hyp_obj["council_decision"] = council_result.get("decision")
                hyp_obj["final_confidence"] = council_result.get("score", 0.0)
            else:
                self.memory.add_auto_hypothesis(hyp_obj)
            memory_obj["hypothesis_generated"] = hyp_obj

        return memory_obj

    @staticmethod
    def _classify_source(filepath: Path) -> str:
        ext = filepath.suffix.lower()
        name = filepath.stem.lower()
        if ext in {".png", ".jpg", ".jpeg"}:
            if any(kw in name for kw in ["render", "sim", "sgra", "black"]):
                return "simulation_render"
            return "image"
        if ext == ".csv":
            return "dataset"
        if ext == ".json":
            return "structured_data"
        return "text_document"


# ─── WATCHER AGENT ───────────────────────────────────────────────────
class WatcherHandler(FileSystemEventHandler):
    """Debounced file system handler that triggers IngestAgent."""

    def __init__(self, ingest_agent: IngestAgent):
        self.ingest = ingest_agent
        self._pending = {}
        self._lock = threading.Lock()

    def _queue_path(self, filepath: Path):
        if filepath.suffix.lower() not in SUPPORTED_EXTENSIONS:
            return
        with self._lock:
            self._pending[str(filepath)] = time.time()
        threading.Timer(DEBOUNCE_SECONDS, self._process, args=[filepath]).start()

    def on_created(self, event):
        if event.is_directory:
            return
        filepath = Path(event.src_path)
        self._queue_path(filepath)

    def on_modified(self, event):
        # Also catch modifications (some apps create then write)
        self.on_created(event)

    def on_moved(self, event):
        if event.is_directory:
            return
        destination = getattr(event, "dest_path", None)
        if not destination:
            return
        self._queue_path(Path(destination))

    def _process(self, filepath: Path):
        with self._lock:
            queued_time = self._pending.pop(str(filepath), None)
        if queued_time is None:
            return  # Already processed
        if not filepath.exists():
            return  # File was removed
        # Ensure file is fully written (wait if size is still changing)
        try:
            size1 = filepath.stat().st_size
            time.sleep(0.5)
            size2 = filepath.stat().st_size
            if size1 != size2:
                # Still writing, re-queue
                threading.Timer(2, self._process, args=[filepath]).start()
                return
        except OSError:
            return

        try:
            self.ingest.ingest_file(filepath)
        except Exception as e:
            log.error("Ingest failed for %s: %s", filepath.name, e)
            # Dead letter tracking
            attempts = self.ingest.memory.record_dead_letter(filepath.name, str(e))
            if attempts >= 3:
                log.warning("Dead-lettered %s after %d failed attempts — skipping permanently.", filepath.name, attempts)



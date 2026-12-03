"""IngestAgent + WatcherHandler — file ingestion and analysis pipeline."""

import json
import logging
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from watchdog.events import FileSystemEventHandler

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


class IngestAgent:
    """Store incoming files as memories without any LLM rewriting.

    ``structured_ingest_v1`` bundles written by the archive importers are
    stored with their own summary, entities and evidence. Any other file
    is stored as a plain excerpt of its content, labelled as unstructured.
    """

    def __init__(self, memory: MemoryManager, agent_log: AgentLog):
        self.memory = memory
        self.agent_log = agent_log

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
    def _derive_memory_confidence(result: dict, extension: str, entity_count: int, anomaly_count: int, structured_payload: bool = False) -> tuple[float, str]:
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
        else:
            confidence -= 0.15
            reasons.append("unstructured file stored as raw excerpt")

        if entity_count:
            confidence += min(entity_count, 4) * 0.02
            reasons.append(f"{entity_count} extracted entities")
        if anomaly_count:
            confidence += min(anomaly_count, 3) * 0.03
            reasons.append(f"{anomaly_count} anomaly markers")

        confidence = MemoryManager._clamp_confidence(confidence)
        return confidence, "; ".join(reasons)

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

        payload_type = str(raw.get("payload_type") or "structured_bundle").strip()
        return {
            "summary": str(raw.get("summary") or f"Structured ingest bundle for {target_label}.").strip(),
            "entities": self._normalize_string_list(raw.get("entities")),
            "topics": self._normalize_string_list(raw.get("topics")),
            "anomalies": self._normalize_string_list(raw.get("anomalies")),
            "significance": MemoryManager._clamp_confidence(raw.get("significance"), default=0.6),
            "domain_tags": self._normalize_string_list(raw.get("domain_tags")),
            "payload_type": payload_type,
            "structured_metadata": {
                "schema": schema,
                "payload_type": payload_type,
                "target": raw.get("target"),
                "source_catalogs": self._normalize_string_list(raw.get("source_catalogs")),
                "structured_evidence": structured_evidence,
            },
        }

    @staticmethod
    def _enrich_summary(summary: str, structured_evidence: dict) -> str:
        if not structured_evidence:
            return summary
        parts = [summary]
        pub = structured_evidence.get("publication", {})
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
            for key, label in (("doi", "DOI"), ("arxiv", "arXiv"), ("bibcode", "Bibcode")):
                if pub.get(key):
                    cite_parts.append(f"{label}: {pub[key]}")
            if cite_parts:
                parts.append("--- Citation ---")
                parts.extend(cite_parts)
        key_results = structured_evidence.get("key_results", {})
        if key_results:
            parts.append("--- Key Results ---")
            for k, v in key_results.items():
                parts.append(f"{k}: {v}")
        relevance = structured_evidence.get("relevance_to_crustal_memory") or structured_evidence.get("relevance")
        if relevance:
            parts.append(f"--- Relevance --- {relevance}")
        return "\n".join(parts)

    def _store(self, memory_obj: dict) -> dict:
        mem_id = self.memory.add_memory(memory_obj)
        memory_obj["id"] = mem_id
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

    def ingest_file(self, filepath: Path) -> dict | None:
        """Process a single file and return the created memory object."""
        ext = filepath.suffix.lower()
        log.info("Ingesting: %s", filepath.name)
        self.agent_log.add("ingest_start", f"Processing {filepath.name}")

        metadata = parse_filename_metadata(filepath)
        file_content = ""
        raw_json = None
        structured = None

        if ext in {".txt", ".csv"}:
            try:
                file_content = filepath.read_text(encoding="utf-8")[:4000]
            except Exception as e:
                log.warning("Failed to read %s: %s", filepath.name, e)
        elif ext == ".json":
            try:
                raw_json = json.loads(filepath.read_text(encoding="utf-8"))
                file_content = json.dumps(raw_json, indent=2)[:4000]
                structured = self._extract_structured_ingest_payload(raw_json)
            except Exception as e:
                log.warning("Failed to parse JSON %s: %s", filepath.name, e)

        metadata_payload = dict(metadata)
        if structured:
            result = structured
            sm = structured["structured_metadata"]
            metadata_payload["structured_ingest"] = sm
            summary = self._enrich_summary(structured["summary"], sm.get("structured_evidence") or {})
            source_trust, source_trust_reason = score_source_trust(
                source_catalogs=sm.get("source_catalogs"),
                payload_type=sm.get("payload_type"),
            )
            self.agent_log.add(
                "structured_ingest_detected",
                f"{filepath.name}: deterministic structured ingest payload",
                {"source_file": filepath.name, "payload_type": structured.get("payload_type"), "domain_tags": structured.get("domain_tags", [])},
            )
        else:
            result = {
                "entities": metadata.get("detected_subjects", []),
                "topics": [],
                "anomalies": [],
                "significance": 0.3,
                "domain_tags": [],
            }
            if raw_json and isinstance(raw_json, dict) and raw_json.get("manatuabon_context"):
                metadata_payload["manatuabon_context"] = raw_json.get("manatuabon_context")
            summary = f"Unstructured file {filepath.name} ({metadata['extension']}, {metadata['size_bytes']} bytes)."
            if file_content:
                summary += f"\n--- Excerpt ---\n{file_content[:1500]}"
            source_trust, source_trust_reason = score_source_trust(source_catalogs=None, payload_type=None)

        memory_confidence, confidence_reason = self._derive_memory_confidence(
            result, ext, len(result.get("entities", [])), len(result.get("anomalies", [])),
            structured_payload=bool(structured),
        )

        return self._store({
            "timestamp": datetime.now().isoformat(),
            "source_file": filepath.name,
            "source_type": self._classify_source(filepath),
            "summary": summary,
            "entities": result.get("entities", []),
            "topics": result.get("topics", []),
            "anomalies": result.get("anomalies", []),
            "importance": result.get("significance", 0.5),
            "confidence": memory_confidence,
            "confidence_reason": confidence_reason,
            "source_trust": source_trust,
            "source_trust_reason": source_trust_reason,
            "domain_tags": result.get("domain_tags") or [],
            "metadata": metadata_payload,
        })

    def ingest_text(self, text: str, source: str = "manual") -> dict | None:
        """Store manually entered text verbatim (capped at 4000 characters)."""
        result = {"significance": 0.5}
        memory_confidence, confidence_reason = self._derive_memory_confidence(result, ".txt", 0, 0)
        return self._store({
            "timestamp": datetime.now().isoformat(),
            "source_file": None,
            "source_type": "manual_entry",
            "summary": text[:4000],
            "entities": [],
            "topics": [],
            "anomalies": [],
            "importance": 0.5,
            "confidence": memory_confidence,
            "confidence_reason": confidence_reason,
            "source_trust": SOURCE_TRUST_DEFAULT,
            "source_trust_reason": f"manual text entry from {source} (unverified provenance)",
            "domain_tags": [],
            "metadata": {"source": source},
        })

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



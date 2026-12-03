import json
import sqlite3

from manatuabon.core.agent_log import AgentLog
from manatuabon.core.ingest_agent import IngestAgent
from manatuabon.core.memory_manager import MemoryManager


def _agent(tmp_path):
    memory = MemoryManager(tmp_path / "test.db")
    return IngestAgent(memory, AgentLog(tmp_path / "agent_log.json")), memory


def _bundle():
    return {
        "manatuabon_schema": "structured_ingest_v1",
        "payload_type": "mast_snapshot",
        "summary": "MAST snapshot for M87: 3 JWST observations.",
        "entities": ["M87", "JWST"],
        "topics": ["agn"],
        "anomalies": ["NIRCam flux 2x catalog value"],
        "significance": 0.7,
        "domain_tags": ["agn"],
        "target": {"name": "M87"},
        "source_catalogs": ["MAST"],
        "structured_evidence": {"obs_ids": ["jw01234"], "marker": "keep-me"},
    }


def test_structured_bundle_details_are_persisted(tmp_path):
    agent, memory = _agent(tmp_path)
    path = tmp_path / "bundle.json"
    path.write_text(json.dumps(_bundle()), encoding="utf-8")

    stored = agent.ingest_file(path)

    [row] = memory.get_memories_by_ids([stored["id"]])
    assert row["summary"].startswith("MAST snapshot for M87")
    assert row["entities"] == ["M87", "JWST"]
    details = row["details"]
    assert details["source_file"] == "bundle.json"
    assert details["anomalies"] == ["NIRCam flux 2x catalog value"]
    sm = details["metadata"]["structured_ingest"]
    assert sm["source_catalogs"] == ["MAST"]
    assert sm["target"] == {"name": "M87"}
    assert sm["structured_evidence"]["marker"] == "keep-me"
    [listed] = memory.get_memories()
    assert listed["anomalies"] == ["NIRCam flux 2x catalog value"]
    assert "hypothesis" not in json.dumps(row).lower()


def test_manual_text_is_stored_verbatim(tmp_path):
    agent, memory = _agent(tmp_path)
    stored = agent.ingest_text("Saw Vega at 21:00, seeing 3/5, café ☕", source="ui")
    [row] = memory.get_memories_by_ids([stored["id"]])
    assert row["summary"] == "Saw Vega at 21:00, seeing 3/5, café ☕"
    assert row["details"]["source_type"] == "manual_entry"


def test_unstructured_file_is_labelled_excerpt(tmp_path):
    agent, memory = _agent(tmp_path)
    path = tmp_path / "notes.txt"
    path.write_text("raw observing log line", encoding="utf-8")
    stored = agent.ingest_file(path)
    assert stored["summary"].startswith("Unstructured file notes.txt")
    assert "--- Excerpt ---\nraw observing log line" in stored["summary"]


def test_legacy_db_without_details_column_is_migrated(tmp_path):
    db = tmp_path / "legacy.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE memories (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT, content TEXT, concept_tags TEXT, significance INTEGER DEFAULT 1)")
    conn.execute("INSERT INTO memories (timestamp, content, concept_tags) VALUES ('2026-01-01', 'old', '[]')")
    conn.commit()
    conn.close()
    memory = MemoryManager(db)
    [old] = memory.get_memories()
    assert old["summary"] == "old" and old["anomalies"] == []

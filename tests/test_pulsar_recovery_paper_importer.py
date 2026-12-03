import json
import tempfile
from pathlib import Path

from conftest import FakeAgentLog
from manatuabon.db.db_init import ensure_runtime_db
from manatuabon.core.ingest_agent import IngestAgent
from manatuabon.core.memory_manager import MemoryManager
from manatuabon.importers.pulsar_glitch_importer import write_bundle
from manatuabon.importers.pulsar_recovery_paper_importer import VELA_RECOVERY_PAPER_2506_02100V1, build_recovery_paper_bundle


def test_build_recovery_paper_bundle_contains_time_domain_measurements():
    bundle = build_recovery_paper_bundle(VELA_RECOVERY_PAPER_2506_02100V1)

    assert bundle["manatuabon_schema"] == "structured_ingest_v1", bundle
    assert bundle["payload_type"] == "pulsar_recovery_paper_bundle", bundle
    assert "supports_hypothesis" not in bundle, bundle
    assert 616.34 in bundle["structured_evidence"]["time_domain_measurements"]["recovery_tau_days"], bundle
    assert 314.1 in bundle["structured_evidence"]["time_domain_measurements"]["residual_period_days"], bundle


def test_recovery_paper_bundle_ingests_as_memory():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        tmp_path = Path(tmpdir)
        db_path = tmp_path / "manatuabon.db"
        ensure_runtime_db(db_path, migrate=False).close()

        bundle = build_recovery_paper_bundle(VELA_RECOVERY_PAPER_2506_02100V1)
        json_path, _ = write_bundle(bundle, tmp_path, "PSR B0833-45", filename_prefix="pulsar_recovery_paper_bundle")

        memory = MemoryManager(db_path)
        agent = IngestAgent(memory, FakeAgentLog())
        result = agent.ingest_file(json_path)
        stored = memory.get_memories_by_ids([result["id"]])
        del agent
        del memory

    assert result is not None, result
    assert "pulsars" in result["domain_tags"], result
    assert stored[0]["summary"].startswith("Structured evidence bundle for Vela Pulsar from arXiv:2506.02100v1"), stored


def main():
    test_build_recovery_paper_bundle_contains_time_domain_measurements()
    test_recovery_paper_bundle_ingests_as_memory()
    print("pulsar recovery paper importer tests passed")


if __name__ == "__main__":
    main()
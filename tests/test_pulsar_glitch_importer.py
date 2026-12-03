import json
import sqlite3
import tarfile
import tempfile
from pathlib import Path

from manatuabon.core.ingest_agent import IngestAgent
from manatuabon.db.db_init import ensure_runtime_db
from manatuabon.importers.pulsar_glitch_importer import (
    build_evidence_bundle,
    extract_psrcat_package,
    write_bundle,
)


class FakeMemory:
    def __init__(self):
        self.memories = []

    def add_memory(self, memory):
        memory_id = len(self.memories) + 1
        self.memories.append(dict(memory, id=memory_id))
        return memory_id


class FakeAgentLog:
    def __init__(self):
        self.events = []

    def add(self, action, details="", extra=None):
        self.events.append((action, details, extra or {}))


def sample_atnf_rows():
    return [
        {
            "PSRJ": "J0835-4510",
            "PSRB": "B0833-45",
            "NAME": "Vela Pulsar",
            "P0": "0.08933",
            "P1": "1.25e-13",
            "AGE_KYR": "11.3",
            "DISTANCE_KPC": "0.29",
            "B_FIELD_GAUSS": "3.38e12",
        }
    ]


def sample_glitch_rows():
    return [
        {"pulsar": "B0833-45", "glitch_mjd": "40494", "delta_nu_over_nu": "2.3e-6", "permanent_fraction": "0.55", "reference": "Historic 1969 event"},
        {"pulsar": "B0833-45", "glitch_mjd": "51559", "delta_nu_over_nu": "3.1e-6", "permanent_fraction": "0.60", "reference": "Espinoza 2011"},
        {"pulsar": "Vela Pulsar", "glitch_mjd": "58859", "delta_nu_over_nu": "2.7e-6", "permanent_fraction": "0.66", "reference": "Lower 2021"},
    ]


def sample_psrcat_db_text():
    return """#CATALOGUE 2.7.0
PSRJ     J0835-4510                    ref1
PSRB     B0833-45                      ref1
P0       0.08933                       ref1
P1       1.25E-13                      ref1
DIST     0.29                          ref1
AGE      11300                         ref1
BSURF    3.38E12                       ref1
@-----------------------------------------------------------------
PSRJ     J0534+2200                    ref2
PSRB     B0531+21                      ref2
P0       0.033                         ref2
@-----------------------------------------------------------------
"""


def sample_glitch_db_text():
    return """Name                  J2000          Glitch Epoch    Frac Freq Incr Fract Freq Deriv Incr  Q              T_d            Ref.
                      Name              (MJD)           (E-9)              (E-3)                          (d)
____________________________________________________________________________________________________________________________________

B0833-45            J0835-4510        40494            2300(3)            -               0.55(2)       5.0(5)         ref1
B0833-45            J0835-4510        51559            3100(4)            -               0.60(2)       4.0(4)         ref2
B0833-45            J0835-4510        58859            2700(4)            -               0.66(3)       3.0(3)         ref3
"""


def test_build_evidence_bundle_generates_review_ready_payload():
    bundle = build_evidence_bundle(
        sample_atnf_rows(),
        sample_glitch_rows(),
        target="PSR B0833-45",
    )

    assert bundle["manatuabon_schema"] == "structured_ingest_v1", bundle
    assert bundle["payload_type"] == "pulsar_glitch_evidence_bundle", bundle
    assert bundle["target"]["psrb"] == "B0833-45", bundle
    assert bundle["structured_evidence"]["glitch_summary"]["glitch_count"] == 3, bundle
    assert "new_hypothesis" not in bundle, bundle
    assert "supports_hypothesis" not in bundle, bundle


def test_structured_bundle_ingests_without_llm():
    bundle = build_evidence_bundle(
        sample_atnf_rows(),
        sample_glitch_rows(),
        target="PSR B0833-45",
    )

    with tempfile.TemporaryDirectory() as tmpdir:
        inbox_dir = Path(tmpdir)
        json_path, _ = write_bundle(bundle, inbox_dir, "PSR B0833-45")

        memory = FakeMemory()
        agent = IngestAgent(memory, FakeAgentLog())
        result = agent.ingest_file(json_path)

    assert result is not None, result
    assert result["summary"].startswith("Structured evidence bundle for"), result
    assert result["domain_tags"] == ["pulsars"], result
    assert len(memory.memories) == 1, memory.memories
    assert "hypothesis_generated" not in result, result


def test_extract_psrcat_package_reads_embedded_databases():
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        package_path = tmp_path / "psrcat_pkg.tar.gz"
        source_dir = tmp_path / "psrcat_tar"
        source_dir.mkdir()
        (source_dir / "psrcat.db").write_text(sample_psrcat_db_text(), encoding="utf-8")
        (source_dir / "glitch.db").write_text(sample_glitch_db_text(), encoding="utf-8")

        with tarfile.open(package_path, "w:gz") as archive:
            archive.add(source_dir / "psrcat.db", arcname="psrcat_tar/psrcat.db")
            archive.add(source_dir / "glitch.db", arcname="psrcat_tar/glitch.db")

        atnf_rows, glitch_rows = extract_psrcat_package(package_path)
        bundle = build_evidence_bundle(atnf_rows, glitch_rows, target="PSR B0833-45")

    assert bundle["target"]["psrb"] == "B0833-45", bundle
    assert bundle["structured_evidence"]["glitch_summary"]["glitch_count"] == 3, bundle
    assert bundle["structured_evidence"]["glitch_summary"]["mean_permanent_fraction"] == 0.603, bundle


def main():
    test_build_evidence_bundle_generates_review_ready_payload()
    test_structured_bundle_ingests_without_llm()
    test_extract_psrcat_package_reads_embedded_databases()
    print("pulsar glitch importer tests passed")


if __name__ == "__main__":
    main()
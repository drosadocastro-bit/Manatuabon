"""Tests for source trust backfill migration (ADR-008 §4)."""

import json
import sqlite3

import pytest

from manatuabon.governance.source_trust_backfill import backfill_source_trust
from manatuabon.schema_constants import (
    SOURCE_TRUST_DEFAULT,
    TRUST_TIER_A,
    TRUST_TIER_B,
    TRUST_TIER_C,
    TRUST_TIER_D,
    TRUST_TIER_E,
)


@pytest.fixture()
def backfill_db(tmp_path):
    """Create a minimal memories table with test data."""
    db_path = str(tmp_path / "test_backfill.db")
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE memories (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            content TEXT,
            concept_tags TEXT,
            significance REAL,
            domain_tags TEXT,
            supports_hypothesis TEXT,
            challenges_hypothesis TEXT,
            source_trust REAL DEFAULT 0.30
        )
    """)
    conn.commit()
    conn.close()
    return db_path


def _insert_memory(db_path: str, content: str, tags: list[str],
                    source_trust: float = SOURCE_TRUST_DEFAULT) -> int:
    conn = sqlite3.connect(db_path)
    cursor = conn.execute(
        "INSERT INTO memories (timestamp, content, concept_tags, source_trust) "
        "VALUES (?, ?, ?, ?)",
        ("2025-01-01T00:00:00", content, json.dumps(tags), source_trust),
    )
    conn.commit()
    mem_id = cursor.lastrowid
    conn.close()
    return mem_id


def _get_trust(db_path: str, mem_id: int) -> float:
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT source_trust FROM memories WHERE id = ?", (mem_id,)
    ).fetchone()
    conn.close()
    return row[0]


# ── Basic upgrade tests ──────────────────────────────────────────────


class TestBackfillUpgrade:
    """Verify memories are upgraded to the correct tier."""

    def test_simulation_content_upgrades_to_tier_d(self, backfill_db):
        mid = _insert_memory(backfill_db, "Orbital confinement simulation for Sgr A*", ["Sgr A*"])
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_D
        assert result["total_upgraded"] == 1

    def test_jwst_tag_upgrades_to_tier_b(self, backfill_db):
        mid = _insert_memory(backfill_db, "Observations of Sgr A*", ["JWST", "Sgr A*"])
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_B

    def test_gaia_content_upgrades_to_tier_a(self, backfill_db):
        mid = _insert_memory(backfill_db, "Gaia DR3 parallax data for nearby stars", [])
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_A

    def test_sdss_tag_upgrades_to_tier_a(self, backfill_db):
        mid = _insert_memory(backfill_db, "Photometric survey results", ["SDSS DR17"])
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_A

    def test_arxiv_content_upgrades_to_tier_c(self, backfill_db):
        mid = _insert_memory(backfill_db, "arXiv preprint on dark matter models", ["dark matter"])
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_C

    def test_anomaly_content_upgrades_to_tier_e(self, backfill_db):
        mid = _insert_memory(backfill_db, "Photometric anomaly detected in ZTF field", ["anomaly"])
        # "ztf" in content → Tier A (0.90), "anomaly" in content → Tier E (0.45)
        # Best source wins → Tier A
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_A

    def test_pure_anomaly_upgrades_to_tier_e(self, backfill_db):
        mid = _insert_memory(backfill_db, "Spectral anomaly in unknown source", ["anomaly"])
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_E

    def test_fermi_content_upgrades_to_tier_b(self, backfill_db):
        mid = _insert_memory(backfill_db, "Fermi LAT gamma-ray detection", ["Fermi"])
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_B

    def test_crustal_memory_tag_upgrades_to_tier_d(self, backfill_db):
        mid = _insert_memory(
            backfill_db,
            "Vela pulsar crustal stress simulation",
            ["crustal memory", "Vela Pulsar"],
        )
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_D

    def test_cross_correlator_content_upgrades_to_tier_e(self, backfill_db):
        mid = _insert_memory(backfill_db, "Cross_correlator output for survey overlap", [])
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_E


# ── Priority / best-wins tests ───────────────────────────────────────


class TestBackfillPriority:
    """Verify that the highest-tier match wins when multiple patterns match."""

    def test_jwst_plus_simulation_picks_tier_b(self, backfill_db):
        # JWST (Tier B=0.75) > simulation (Tier D=0.50)
        mid = _insert_memory(
            backfill_db,
            "JWST simulation pipeline validation",
            ["JWST"],
        )
        backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_B

    def test_gaia_sdss_anomaly_tag_picks_tier_a(self, backfill_db):
        # Tag "gaia_sdss_anomaly" matches Tier E key, but "gaia" in content → Tier A
        mid = _insert_memory(
            backfill_db,
            "Gaia cross-match results",
            ["gaia_sdss_anomaly"],
        )
        backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_A

    def test_sdss_plus_anomaly_picks_tier_a(self, backfill_db):
        mid = _insert_memory(
            backfill_db,
            "SDSS photometric anomaly in field 4532",
            ["anomaly", "SDSS"],
        )
        backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_A


# ── No-change / idempotent tests ─────────────────────────────────────


class TestBackfillIdempotent:
    """Verify no-op scenarios and idempotence."""

    def test_no_match_stays_at_default(self, backfill_db):
        mid = _insert_memory(backfill_db, "Unknown ingested file", [])
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == SOURCE_TRUST_DEFAULT
        assert result["total_upgraded"] == 0

    def test_already_upgraded_not_touched(self, backfill_db):
        # Memory already at Tier A — should not be scanned or changed
        mid = _insert_memory(backfill_db, "Gaia parallax data", ["Gaia"], source_trust=TRUST_TIER_A)
        result = backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_A
        assert result["total_scanned"] == 0  # not in the WHERE clause

    def test_double_backfill_is_idempotent(self, backfill_db):
        mid = _insert_memory(backfill_db, "JWST observation of target alpha", ["JWST"])
        backfill_source_trust(backfill_db)
        assert _get_trust(backfill_db, mid) == TRUST_TIER_B
        # Second run: memory is now at Tier B, not at default → not scanned
        result = backfill_source_trust(backfill_db)
        assert result["total_scanned"] == 0
        assert result["total_upgraded"] == 0

    def test_empty_database_returns_zero(self, backfill_db):
        result = backfill_source_trust(backfill_db)
        assert result["total_scanned"] == 0
        assert result["total_upgraded"] == 0
        assert result["changes"] == []


# ── Dry run tests ────────────────────────────────────────────────────


class TestBackfillDryRun:
    """Verify dry run computes changes without writing."""

    def test_dry_run_does_not_write(self, backfill_db):
        mid = _insert_memory(backfill_db, "Accretion physics simulation results", [])
        result = backfill_source_trust(backfill_db, dry_run=True)
        # Should report the upgrade
        assert result["total_upgraded"] == 1
        assert result["dry_run"] is True
        # But the DB should be unchanged
        assert _get_trust(backfill_db, mid) == SOURCE_TRUST_DEFAULT

    def test_dry_run_reports_correct_tier(self, backfill_db):
        _insert_memory(backfill_db, "Gaia DR3 catalog entry", [])
        result = backfill_source_trust(backfill_db, dry_run=True)
        assert result["changes"][0]["new_trust"] == TRUST_TIER_A

    def test_dry_run_tier_counts(self, backfill_db):
        _insert_memory(backfill_db, "Simulation output Sgr A*", [])
        _insert_memory(backfill_db, "JWST NIRSpec observations", [])
        _insert_memory(backfill_db, "Gaia proper motion data", [])
        result = backfill_source_trust(backfill_db, dry_run=True)
        assert result["total_upgraded"] == 3
        assert result["tier_counts"][TRUST_TIER_D] == 1
        assert result["tier_counts"][TRUST_TIER_B] == 1
        assert result["tier_counts"][TRUST_TIER_A] == 1


# ── Audit trail tests ────────────────────────────────────────────────


class TestBackfillAudit:
    """Verify the audit dict returned by backfill."""

    def test_change_log_has_required_fields(self, backfill_db):
        _insert_memory(backfill_db, "Swift BAT trigger data", ["Swift"])
        result = backfill_source_trust(backfill_db)
        change = result["changes"][0]
        assert "id" in change
        assert "old_trust" in change
        assert "new_trust" in change
        assert "reason" in change
        assert change["old_trust"] == SOURCE_TRUST_DEFAULT

    def test_reason_indicates_match_type(self, backfill_db):
        _insert_memory(backfill_db, "Pure text no tags", [])
        _insert_memory(backfill_db, "Unknown data", ["SDSS"])
        # First will not match (no keyword), second matches via tag
        result = backfill_source_trust(backfill_db)
        assert result["total_upgraded"] == 1
        assert "tag match" in result["changes"][0]["reason"]

    def test_content_match_reason(self, backfill_db):
        _insert_memory(backfill_db, "LIGO gravitational wave event", [])
        result = backfill_source_trust(backfill_db)
        assert "content match" in result["changes"][0]["reason"]


# ── Edge case tests ──────────────────────────────────────────────────


class TestBackfillEdgeCases:
    """Edge cases: malformed data, NULL fields."""

    def test_null_content_handled(self, backfill_db):
        conn = sqlite3.connect(backfill_db)
        conn.execute(
            "INSERT INTO memories (timestamp, content, concept_tags, source_trust) "
            "VALUES (?, NULL, '[]', ?)",
            ("2025-01-01", SOURCE_TRUST_DEFAULT),
        )
        conn.commit()
        conn.close()
        result = backfill_source_trust(backfill_db)
        assert result["total_scanned"] == 1
        assert result["total_upgraded"] == 0

    def test_null_tags_handled(self, backfill_db):
        conn = sqlite3.connect(backfill_db)
        conn.execute(
            "INSERT INTO memories (timestamp, content, concept_tags, source_trust) "
            "VALUES (?, 'Gaia parallax', NULL, ?)",
            ("2025-01-01", SOURCE_TRUST_DEFAULT),
        )
        conn.commit()
        conn.close()
        result = backfill_source_trust(backfill_db)
        assert result["total_upgraded"] == 1

    def test_malformed_tags_json_handled(self, backfill_db):
        conn = sqlite3.connect(backfill_db)
        conn.execute(
            "INSERT INTO memories (timestamp, content, concept_tags, source_trust) "
            "VALUES (?, 'simulation data', 'not-json', ?)",
            ("2025-01-01", SOURCE_TRUST_DEFAULT),
        )
        conn.commit()
        conn.close()
        # Should still pick up "simulation" from content
        result = backfill_source_trust(backfill_db)
        assert result["total_upgraded"] == 1
        assert result["changes"][0]["new_trust"] == TRUST_TIER_D

    def test_mixed_upgraded_and_default_memories(self, backfill_db):
        # Some already upgraded, some at default
        mid1 = _insert_memory(backfill_db, "Gaia catalog", [], source_trust=TRUST_TIER_A)
        mid2 = _insert_memory(backfill_db, "SDSS photometry results", [])
        mid3 = _insert_memory(backfill_db, "Unknown file", [])

        result = backfill_source_trust(backfill_db)
        assert result["total_scanned"] == 2  # only mid2 and mid3
        assert result["total_upgraded"] == 1  # only mid2
        assert _get_trust(backfill_db, mid1) == TRUST_TIER_A
        assert _get_trust(backfill_db, mid2) == TRUST_TIER_A
        assert _get_trust(backfill_db, mid3) == SOURCE_TRUST_DEFAULT

"""Tests for D2: Schema contract enforcement.

Validates that all queue tables conform to ADR-002 and that
schema_constants.py is the single source of truth for status enums.
"""

import sqlite3
import tempfile
import os
import pytest
from pathlib import Path

from schema_constants import (
    QUEUE_TABLES, QUEUE_REQUIRED_COLUMNS, QUEUE_STATUSES,
    PENDING, RUNNING, DONE, FAILED,
    HYPOTHESIS_STATUSES, HYPOTHESIS_TERMINAL_STATUSES,
    EVIDENCE_REQUEST_STATUSES, MEMORY_LINK_PROPOSAL_STATUSES,
)


# ── Helpers ───────────────────────────────────────────────────────────

@pytest.fixture
def fresh_db(tmp_path):
    """Create a fresh database using db_init.init_db."""
    db_file = tmp_path / "test_schema.db"
    from db_init import init_db
    conn = init_db(db_file)
    yield conn
    conn.close()


def get_columns(conn, table: str) -> dict[str, str]:
    """Return {column_name: column_type} for a table."""
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return {row[1]: row[2] for row in rows}


def get_table_names(conn) -> set[str]:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    ).fetchall()
    return {row[0] for row in rows}


# ── Queue table structure tests (ADR-002) ────────────────────────────

class TestQueueSchemaContract:
    """Every queue table must have the required columns per ADR-002."""

    def test_all_queue_tables_exist(self, fresh_db):
        tables = get_table_names(fresh_db)
        for qt in QUEUE_TABLES:
            assert qt in tables, f"Queue table '{qt}' missing from database"

    @pytest.mark.parametrize("table", sorted(QUEUE_TABLES))
    def test_queue_has_required_columns(self, fresh_db, table):
        cols = get_columns(fresh_db, table)
        for col_name in QUEUE_REQUIRED_COLUMNS:
            assert col_name in cols, (
                f"Queue table '{table}' missing required column '{col_name}'"
            )

    @pytest.mark.parametrize("table", sorted(QUEUE_TABLES))
    def test_queue_has_id_column(self, fresh_db, table):
        cols = get_columns(fresh_db, table)
        assert "id" in cols, f"Queue table '{table}' missing 'id' column"

    @pytest.mark.parametrize("table", sorted(QUEUE_TABLES))
    def test_attempts_defaults_to_zero(self, fresh_db, table):
        """Insert a row and verify attempts defaults to 0."""
        if table == "mast_queue":
            fresh_db.execute(
                "INSERT INTO mast_queue (target_name, queued_at, status) VALUES (?, ?, ?)",
                ("test_target", "2026-01-01T00:00:00", PENDING),
            )
        elif table == "radio_queue":
            fresh_db.execute(
                "INSERT INTO radio_queue (target_name, target_type, queued_at, status) VALUES (?, ?, ?, ?)",
                ("test_target", "pulsar", "2026-01-01T00:00:00", PENDING),
            )
        elif table == "simulations":
            fresh_db.execute(
                "INSERT INTO simulations (id, queued_at, parameters, status) VALUES (?, ?, ?, ?)",
                ("SIM-TEST", "2026-01-01T00:00:00", "{}", PENDING),
            )
        fresh_db.commit()
        row = fresh_db.execute(f"SELECT attempts FROM {table} ORDER BY rowid DESC LIMIT 1").fetchone()
        assert row[0] == 0, f"attempts should default to 0 in '{table}'"


# ── No illegal status values in DB ───────────────────────────────────

class TestNoIllegalStatuses:
    """Verify no legacy status values survive in the database after init."""

    LEGACY_QUEUE_STATUSES = {"completed", "processing"}

    @pytest.mark.parametrize("table", sorted(QUEUE_TABLES))
    def test_no_legacy_queue_statuses_after_migration(self, fresh_db, table):
        """After init_db migrations, no legacy values remain."""
        rows = fresh_db.execute(
            f"SELECT DISTINCT status FROM {table}"
        ).fetchall()
        statuses = {row[0] for row in rows}
        illegal = statuses - QUEUE_STATUSES
        assert not illegal, (
            f"Table '{table}' has illegal status values: {illegal}. "
            f"Allowed: {QUEUE_STATUSES}"
        )


# ── Constants module integrity ────────────────────────────────────────

class TestSchemaConstants:
    """Validate schema_constants.py is internally consistent."""

    def test_queue_statuses_are_four(self):
        assert QUEUE_STATUSES == {"pending", "running", "done", "failed"}

    def test_terminal_is_subset_of_hypothesis(self):
        assert HYPOTHESIS_TERMINAL_STATUSES <= HYPOTHESIS_STATUSES

    def test_evidence_request_statuses(self):
        assert EVIDENCE_REQUEST_STATUSES == {"pending", "completed", "dismissed"}

    def test_proposal_statuses(self):
        assert MEMORY_LINK_PROPOSAL_STATUSES == {
            "pending", "superseded", "approved", "rejected",
        }

    def test_no_overlap_queue_and_hypothesis_namespaces(self):
        """Queue 'done'/'failed' should not appear as hypothesis statuses."""
        overlap = QUEUE_STATUSES & HYPOTHESIS_STATUSES
        # 'pending' legitimately appears in both domains but with different semantics
        assert overlap <= {"pending"}, (
            f"Unexpected overlap between queue and hypothesis statuses: {overlap}"
        )


# ── Inline hardcoding regression check ───────────────────────────────

class TestNoProcessingRegression:
    """The 'processing' bug (D2) must not return."""

    def test_no_processing_in_agent(self):
        with open("manatuabon_agent.py", "r", encoding="utf-8") as f:
            source = f.read()
        assert "status='processing'" not in source, (
            "manatuabon_agent.py still uses 'processing' — violates ADR-002"
        )

    def test_no_processing_in_simulation_worker(self):
        with open("simulation_worker.py", "r", encoding="utf-8") as f:
            source = f.read()
        assert "status='processing'" not in source, (
            "simulation_worker.py still uses 'processing' — violates ADR-002"
        )

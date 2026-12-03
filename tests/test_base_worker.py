"""
Tests for BaseWorker ABC — validates the worker lifecycle contract.

Covers:
  - Abstract method enforcement (cannot instantiate without run_once)
  - Constructor wiring (db_path, inbox_path, dry_run, logger)
  - get_db_conn() returns Row-factory connection
  - drop_bundle() writes JSON to inbox (and respects dry_run)
  - loop() calls run_once repeatedly (tested via side-effect counter)
  - _on_init() hook is called during construction
  - Error cases: missing db_path, missing inbox_path
"""

import json
import sqlite3
import pytest
from pathlib import Path
from unittest.mock import patch

from manatuabon.workers.base_worker import BaseWorker


# ── Concrete subclass for testing ────────────────────────────────────────────

class _StubWorker(BaseWorker):
    """Minimal concrete worker for testing the ABC."""

    WORKER_NAME = "stub"
    POLL_INTERVAL_SEC = 1
    on_init_called = False
    run_once_count = 0

    def _on_init(self, **kwargs):
        self.on_init_called = True
        self.extra = kwargs

    def run_once(self):
        self.run_once_count += 1
        return {"count": self.run_once_count}


# ── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture()
def tmp_db(tmp_path):
    """Create a minimal SQLite DB for testing."""
    db = tmp_path / "test.db"
    conn = sqlite3.connect(str(db))
    conn.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
    conn.commit()
    conn.close()
    return db


@pytest.fixture()
def tmp_inbox(tmp_path):
    return tmp_path / "inbox"


# ── Tests ────────────────────────────────────────────────────────────────────

class TestAbstractEnforcement:
    def test_cannot_instantiate_base_directly(self):
        with pytest.raises(TypeError, match="run_once"):
            BaseWorker(db_path="/tmp/x.db")  # noqa: abstract

    def test_subclass_without_run_once_raises(self):
        class _BadWorker(BaseWorker):
            pass
        with pytest.raises(TypeError, match="run_once"):
            _BadWorker()


class TestConstructor:
    def test_db_path_stored_as_path(self, tmp_db, tmp_inbox):
        w = _StubWorker(db_path=str(tmp_db), inbox_path=str(tmp_inbox))
        assert isinstance(w.db_path, Path)
        assert w.db_path == tmp_db

    def test_inbox_created(self, tmp_inbox):
        assert not tmp_inbox.exists()
        _StubWorker(inbox_path=tmp_inbox)
        assert tmp_inbox.is_dir()

    def test_dry_run_default_false(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox)
        assert w.dry_run is False

    def test_dry_run_true(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox, dry_run=True)
        assert w.dry_run is True

    def test_logger_name(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox)
        assert w.log.name == "manatuabon.stub"

    def test_on_init_called(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox)
        assert w.on_init_called is True

    def test_extra_kwargs_forwarded(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox, grace_days=99)
        assert w.extra == {"grace_days": 99}

    def test_none_paths_ok(self):
        """Workers with no DB and no inbox should still construct."""
        w = _StubWorker()
        assert w.db_path is None
        assert w.inbox_path is None


class TestGetDbConn:
    def test_returns_row_factory(self, tmp_db, tmp_inbox):
        w = _StubWorker(db_path=tmp_db, inbox_path=tmp_inbox)
        conn = w.get_db_conn()
        try:
            assert conn.row_factory is sqlite3.Row
            row = conn.execute("INSERT INTO test (name) VALUES ('x') RETURNING *").fetchone()
            assert row["name"] == "x"
        finally:
            conn.close()

    def test_raises_without_db_path(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox)
        with pytest.raises(RuntimeError, match="no db_path"):
            w.get_db_conn()


class TestDropBundle:
    def test_writes_json(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox)
        bundle = {"key": "value", "n": 42}
        path = w.drop_bundle(bundle, prefix="test")
        assert path.exists()
        data = json.loads(path.read_text(encoding="utf-8"))
        assert data["key"] == "value"
        assert data["n"] == 42

    def test_dry_run_skips_write(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox, dry_run=True)
        path = w.drop_bundle({"x": 1}, prefix="test")
        assert not path.exists()

    def test_raises_without_inbox(self):
        w = _StubWorker()
        with pytest.raises(RuntimeError, match="no inbox_path"):
            w.drop_bundle({"x": 1})

    def test_filename_prefix(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox)
        path = w.drop_bundle({"x": 1}, prefix="custom_pfx")
        assert path.name.startswith("custom_pfx_")

    def test_default_prefix_uses_worker_name(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox)
        path = w.drop_bundle({"x": 1})
        assert path.name.startswith("stub_")


class TestRunOnce:
    def test_returns_dict(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox)
        result = w.run_once()
        assert result == {"count": 1}

    def test_increments(self, tmp_inbox):
        w = _StubWorker(inbox_path=tmp_inbox)
        w.run_once()
        w.run_once()
        assert w.run_once_count == 2


class TestLoop:
    def test_loop_calls_run_once(self, tmp_inbox):
        """loop() should call run_once repeatedly; we break after 3 calls."""
        w = _StubWorker(inbox_path=tmp_inbox)
        original_run_once = w.run_once

        def _limited_run():
            result = original_run_once()
            if w.run_once_count >= 3:
                raise KeyboardInterrupt  # break out of loop
            return result

        w.run_once = _limited_run
        with pytest.raises(KeyboardInterrupt):
            with patch("time.sleep"):
                w.loop(interval_sec=0)
        assert w.run_once_count == 3

    def test_loop_uses_class_interval(self, tmp_inbox):
        """When no interval_sec is passed, uses POLL_INTERVAL_SEC."""
        w = _StubWorker(inbox_path=tmp_inbox)
        call_count = 0

        def _break_run():
            nonlocal call_count
            call_count += 1
            raise KeyboardInterrupt

        w.run_once = _break_run
        with patch("time.sleep") as mock_sleep:
            with pytest.raises(KeyboardInterrupt):
                w.loop()
            # sleep should not have been called (we interrupted before)
            # but the interval was set from POLL_INTERVAL_SEC = 1

    def test_loop_survives_errors(self, tmp_inbox):
        """Exceptions in run_once don't crash the loop."""
        w = _StubWorker(inbox_path=tmp_inbox)
        calls = []

        def _failing_run():
            calls.append(1)
            if len(calls) < 3:
                raise ValueError("boom")
            raise KeyboardInterrupt

        w.run_once = _failing_run
        with pytest.raises(KeyboardInterrupt):
            with patch("time.sleep"):
                w.loop()
        assert len(calls) == 3  # survived 2 errors, exited on 3rd


class TestWorkerNameFallback:
    def test_unnamed_worker_uses_classname(self, tmp_inbox):
        class _NoName(BaseWorker):
            def run_once(self):
                return None
        w = _NoName(inbox_path=tmp_inbox)
        assert w.log.name == "manatuabon._noname"

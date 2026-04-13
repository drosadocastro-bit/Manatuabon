"""Tests for manatuabon.core.ingestion_guard — zero-trust ingestion validation."""

import json
import os
import tempfile
from pathlib import Path

import pytest

from manatuabon.core.ingestion_guard import (
    BundleSchemaError,
    PathTraversalError,
    PayloadTooLargeError,
    safe_json_load,
    safe_jsonl_load,
    validate_bundle_schema,
    validate_filename,
    validate_manifest_steps,
    validate_path,
)


# ---------------------------------------------------------------------------
# validate_path
# ---------------------------------------------------------------------------

class TestValidatePath:

    def test_valid_path_inside_allowed_dir(self, tmp_path):
        target = tmp_path / "inbox" / "bundle.json"
        target.parent.mkdir()
        target.touch()
        result = validate_path(target, tmp_path)
        assert result == target.resolve()

    def test_rejects_traversal_outside_allowed_dir(self, tmp_path):
        evil = tmp_path / ".." / "etc" / "passwd"
        with pytest.raises(PathTraversalError, match="outside allowed"):
            validate_path(evil, tmp_path / "safe_only")

    def test_multiple_allowed_dirs(self, tmp_path):
        dir_a = tmp_path / "a"
        dir_b = tmp_path / "b"
        dir_a.mkdir()
        dir_b.mkdir()
        target = dir_b / "data.json"
        target.touch()
        result = validate_path(target, dir_a, dir_b)
        assert result == target.resolve()

    def test_rejects_all_dirs(self, tmp_path):
        outside = tmp_path / ".." / "somewhere_else"
        with pytest.raises(PathTraversalError):
            validate_path(outside, tmp_path / "a", tmp_path / "b")


# ---------------------------------------------------------------------------
# validate_filename
# ---------------------------------------------------------------------------

class TestValidateFilename:

    def test_simple_filename(self):
        assert validate_filename("bundle.json") == "bundle.json"

    def test_strips_directory_traversal(self):
        assert validate_filename("../../../evil.json") == "evil.json"

    def test_strips_absolute_path(self):
        result = validate_filename("/etc/passwd")
        assert result == "passwd"

    def test_rejects_dotdot(self):
        with pytest.raises(PathTraversalError, match="Invalid filename"):
            validate_filename("..")

    def test_rejects_empty(self):
        with pytest.raises(PathTraversalError, match="Invalid filename"):
            validate_filename("")

    @pytest.mark.skipif(os.name != "nt", reason="Windows path separator test")
    def test_strips_windows_traversal(self):
        result = validate_filename("..\\..\\evil.json")
        assert result == "evil.json"


# ---------------------------------------------------------------------------
# safe_json_load
# ---------------------------------------------------------------------------

class TestSafeJsonLoad:

    def test_loads_valid_json(self, tmp_path):
        path = tmp_path / "data.json"
        path.write_text('{"key": "value"}', encoding="utf-8")
        result = safe_json_load(path)
        assert result == {"key": "value"}

    def test_rejects_oversized_file(self, tmp_path):
        path = tmp_path / "big.json"
        path.write_text('{"x": 1}', encoding="utf-8")
        with pytest.raises(PayloadTooLargeError, match="exceeding"):
            safe_json_load(path, max_bytes=5)

    def test_raises_on_invalid_json(self, tmp_path):
        path = tmp_path / "bad.json"
        path.write_text("not json {{{", encoding="utf-8")
        with pytest.raises(json.JSONDecodeError):
            safe_json_load(path)


# ---------------------------------------------------------------------------
# safe_jsonl_load
# ---------------------------------------------------------------------------

class TestSafeJsonlLoad:

    def test_loads_valid_jsonl(self, tmp_path):
        path = tmp_path / "data.jsonl"
        path.write_text('{"a": 1}\n{"b": 2}\n', encoding="utf-8")
        rows = safe_jsonl_load(path)
        assert rows == [{"a": 1}, {"b": 2}]

    def test_skips_malformed_lines(self, tmp_path):
        path = tmp_path / "mixed.jsonl"
        path.write_text('{"ok": 1}\nBAD LINE\n{"ok": 2}\n', encoding="utf-8")
        rows = safe_jsonl_load(path)
        assert len(rows) == 2

    def test_rejects_oversized_file(self, tmp_path):
        path = tmp_path / "big.jsonl"
        path.write_text('{"x": 1}\n' * 100, encoding="utf-8")
        with pytest.raises(PayloadTooLargeError):
            safe_jsonl_load(path, max_bytes=50)

    def test_respects_max_rows(self, tmp_path):
        path = tmp_path / "many.jsonl"
        path.write_text('{"n": 1}\n' * 100, encoding="utf-8")
        rows = safe_jsonl_load(path, max_rows=5)
        assert len(rows) == 5

    def test_skips_blank_lines(self, tmp_path):
        path = tmp_path / "blanks.jsonl"
        path.write_text('\n{"a": 1}\n\n{"b": 2}\n\n', encoding="utf-8")
        rows = safe_jsonl_load(path)
        assert rows == [{"a": 1}, {"b": 2}]


# ---------------------------------------------------------------------------
# validate_bundle_schema
# ---------------------------------------------------------------------------

class TestValidateBundleSchema:

    def _minimal_bundle(self, **overrides):
        bundle = {
            "manatuabon_schema": "structured_ingest_v1",
            "target": "Sgr A*",
            "summary": "Test bundle",
        }
        bundle.update(overrides)
        return bundle

    def test_valid_minimal_bundle(self):
        validate_bundle_schema(self._minimal_bundle())

    def test_valid_full_bundle(self):
        validate_bundle_schema(self._minimal_bundle(
            significance=0.85,
            structured_evidence={"stars": []},
            entities=["Sgr A*"],
        ))

    def test_rejects_wrong_schema(self):
        with pytest.raises(BundleSchemaError, match="Unsupported schema"):
            validate_bundle_schema({"manatuabon_schema": "evil_v1", "target": "x", "summary": "x"})

    def test_rejects_missing_required_keys(self):
        with pytest.raises(BundleSchemaError, match="missing required"):
            validate_bundle_schema({"manatuabon_schema": "structured_ingest_v1"})

    def test_rejects_non_dict_evidence(self):
        with pytest.raises(BundleSchemaError, match="must be a dict"):
            validate_bundle_schema(self._minimal_bundle(structured_evidence="not a dict"))

    def test_rejects_significance_out_of_range(self):
        with pytest.raises(BundleSchemaError, match="must be in"):
            validate_bundle_schema(self._minimal_bundle(significance=1.5))

    def test_rejects_significance_negative(self):
        with pytest.raises(BundleSchemaError, match="must be in"):
            validate_bundle_schema(self._minimal_bundle(significance=-0.1))

    def test_rejects_non_numeric_significance(self):
        with pytest.raises(BundleSchemaError, match="must be numeric"):
            validate_bundle_schema(self._minimal_bundle(significance="high"))


# ---------------------------------------------------------------------------
# validate_manifest_steps
# ---------------------------------------------------------------------------

class TestValidateManifestSteps:

    def test_accepts_small_manifest(self):
        validate_manifest_steps({"steps": [{"worker": "gaia_sdss"}] * 10})

    def test_rejects_too_many_steps(self):
        with pytest.raises(PayloadTooLargeError, match="1001 steps"):
            validate_manifest_steps({"steps": [{}] * 1001})

    def test_custom_limit(self):
        with pytest.raises(PayloadTooLargeError):
            validate_manifest_steps({"steps": [{}] * 6}, max_steps=5)

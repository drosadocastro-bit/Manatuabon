"""Tests for bridge error_response contract (D7: Error Response Inconsistency).

Validates that all error responses follow the ADR-006 standard envelope:
    {"error": "<code>", "detail": "<msg>"}
"""

import json
import pytest
from unittest.mock import MagicMock, AsyncMock, patch
from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase, unittest_run_loop

# ---------------------------------------------------------------------------
# Unit tests for error_response helper
# ---------------------------------------------------------------------------

def test_error_response_shape():
    """error_response returns the standard {error, detail} envelope."""
    from manatuabon.bridge.manatuabon_bridge import error_response
    resp = error_response("bad_request", "Missing field", 400)
    body = json.loads(resp.body)
    assert body == {"error": "bad_request", "detail": "Missing field"}
    assert resp.status == 400


def test_error_response_default_status():
    """error_response defaults to 500 when status is omitted."""
    from manatuabon.bridge.manatuabon_bridge import error_response
    resp = error_response("internal_error", "Something broke")
    assert resp.status == 500
    body = json.loads(resp.body)
    assert body["error"] == "internal_error"


def test_error_response_content_type():
    """error_response returns application/json."""
    from manatuabon.bridge.manatuabon_bridge import error_response
    resp = error_response("not_found", "Nope", 404)
    assert resp.content_type == "application/json"


# ---------------------------------------------------------------------------
# Parametrized: every known error code appears in at least one handler
# ---------------------------------------------------------------------------

EXPECTED_CODES = [
    "bad_request",
    "internal_error",
    "bad_gateway",
]


@pytest.mark.parametrize("code", EXPECTED_CODES)
def test_known_error_codes_exist_in_source(code):
    """Each standard error code is used at least once in the bridge."""
    import manatuabon.bridge.manatuabon_bridge as _bridge_mod
    import inspect
    source = inspect.getsource(_bridge_mod)
    assert f'"{code}"' in source, f"Error code '{code}' not found in bridge source"


# ---------------------------------------------------------------------------
# Verify no old-style error responses remain
# ---------------------------------------------------------------------------

def test_no_legacy_error_shapes():
    """No handler returns the old {"error": "<free text>"} without 'detail'."""
    import manatuabon.bridge.manatuabon_bridge as _bridge_mod
    import inspect
    source = inspect.getsource(_bridge_mod)
    # The only json_response({"error":...}) should be inside error_response itself
    import re
    matches = re.findall(r'json_response\(\{"error":', source)
    # Exactly 1 match: the error_response helper body
    assert len(matches) == 1, (
        f"Found {len(matches)} raw json_response({{\"error\":...}}) calls; "
        "expected exactly 1 (inside error_response helper)"
    )


# ---------------------------------------------------------------------------
# Verify 204-with-body anti-pattern is gone
# ---------------------------------------------------------------------------

def test_no_204_with_body():
    """No handler returns status=204 with a JSON body (HTTP violation)."""
    import manatuabon.bridge.manatuabon_bridge as _bridge_mod
    import inspect
    source = inspect.getsource(_bridge_mod)
    import re
    # Match json_response(..., status=204) — should not exist
    matches = re.findall(r'json_response\([^)]+status=204\)', source)
    assert len(matches) == 0, (
        f"Found {len(matches)} json_response(..., status=204) calls; "
        "204 No Content must not carry a JSON body"
    )

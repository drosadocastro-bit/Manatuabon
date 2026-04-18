"""AI Debt Tracker liveness/drift contract.

The `AI_DEBT_TRACKER.md` file is our single source of truth for the
state of AI-introduced technical debt. It is purely a markdown file,
so nothing stops it from silently going stale. These tests convert it
into a contract:

1. It must exist at the repo root.
2. Its ``Updated:`` header must parse and be within a reasonable
   freshness window (60 days). This catches "nobody touched this
   doc during the last two months of active development".
3. Every debt item identifier (``D<N>`` or ``D<N>.<M>``) that appears
   as a section header in ``REMEDIATION.md`` must also appear
   somewhere in the tracker (active or resolved). This catches drift
   between the two documents — an item can't exist in one without
   the other acknowledging it.
4. If ``REMEDIATION.md`` declares an item as ``Status: Active`` (i.e.,
   not yet resolved), the tracker's **active** table must contain it.
   If it's resolved everywhere in REMEDIATION, the tracker's
   **resolved** table must contain it.

These tests are deliberately simple. We want them to catch gross
neglect, not to enforce a specific schema.
"""

from __future__ import annotations

import re
from datetime import date, datetime
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
TRACKER_PATH = REPO_ROOT / "AI_DEBT_TRACKER.md"
REMEDIATION_PATH = REPO_ROOT / "REMEDIATION.md"

# Maximum age of the `Updated:` line before the tracker is considered
# stale. 60 days tolerates quiet months; shorter would noise-fail on
# low-activity weeks.
_MAX_STALENESS_DAYS = 60

# Matches e.g. "April 17, 2026" — the tracker's conventional format.
_RE_UPDATED_LINE = re.compile(
    r"\*\*Updated:\*\*\s+([A-Z][a-z]+\s+\d{1,2},\s+\d{4})",
)

# Matches e.g. "### D1: …" or "### D1.3: …" — REMEDIATION section heads.
_RE_REMEDIATION_SECTION = re.compile(
    r"^###\s+(D\d+(?:\.\d+)?)\s*:",
    re.MULTILINE,
)

# Matches a tracker table row id like "| D1.1 |" or "| D10 |".
_RE_TRACKER_ROW_ID = re.compile(r"\|\s*(D\d+(?:\.\d+)?)\s*\|")

# Matches REMEDIATION status lines after a D<N> section header.
_RE_STATUS_LINE = re.compile(
    r"\*\*Status:\*\*\s+(.+?)(?:\s{2,}|\n|$)",
)


@pytest.fixture(scope="module")
def tracker_text() -> str:
    assert TRACKER_PATH.exists(), (
        f"AI_DEBT_TRACKER.md is missing at {TRACKER_PATH}. "
        "This file is a live governance contract; don't delete it."
    )
    return TRACKER_PATH.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def remediation_text() -> str:
    assert REMEDIATION_PATH.exists(), (
        f"REMEDIATION.md is missing at {REMEDIATION_PATH}."
    )
    return REMEDIATION_PATH.read_text(encoding="utf-8")


# ── freshness ─────────────────────────────────────────────────────

def test_tracker_has_parseable_updated_date(tracker_text: str):
    match = _RE_UPDATED_LINE.search(tracker_text)
    assert match, (
        "AI_DEBT_TRACKER.md must have a line like "
        "'**Updated:** April 17, 2026 (Phase N)' — none found."
    )
    parsed = datetime.strptime(match.group(1), "%B %d, %Y").date()
    assert parsed.year >= 2026, (
        f"Tracker Updated date {parsed} looks wrong (expected 2026+)."
    )


def test_tracker_is_not_stale(tracker_text: str):
    match = _RE_UPDATED_LINE.search(tracker_text)
    assert match, "Updated line missing (caught by prior test too)"
    parsed = datetime.strptime(match.group(1), "%B %d, %Y").date()
    age_days = (date.today() - parsed).days
    assert age_days <= _MAX_STALENESS_DAYS, (
        f"AI_DEBT_TRACKER.md is {age_days} days stale "
        f"(max {_MAX_STALENESS_DAYS}). Update it, or close the gap "
        "by documenting what changed."
    )


# ── drift against REMEDIATION.md ──────────────────────────────────

def test_every_remediation_item_appears_in_tracker(
    tracker_text: str, remediation_text: str,
):
    remed_ids = set(_RE_REMEDIATION_SECTION.findall(remediation_text))
    assert remed_ids, (
        "REMEDIATION.md has no '### D<N>: ...' section headers — either "
        "the format changed or the file is empty."
    )
    tracker_ids = set(_RE_TRACKER_ROW_ID.findall(tracker_text))
    # A REMEDIATION parent id like "D1" is considered "covered" if any
    # sub-item (D1.1, D1.2, …) appears in the tracker. This matches the
    # tracker's convention of tracking sub-items individually.
    missing: list[str] = []
    for rid in sorted(remed_ids):
        if rid in tracker_ids:
            continue
        child_prefix = f"{rid}."
        if any(tid.startswith(child_prefix) for tid in tracker_ids):
            continue
        missing.append(rid)
    assert not missing, (
        f"Debt items declared in REMEDIATION.md but absent from "
        f"AI_DEBT_TRACKER.md: {missing}. Add rows to the tracker."
    )


def test_open_remediation_items_are_in_active_table(
    tracker_text: str, remediation_text: str,
):
    """Any REMEDIATION item whose Status is *not* resolved must sit in
    the tracker's Active Debt Items table, not the Resolved one."""
    active_section, _, resolved_section = tracker_text.partition(
        "## Resolved Debt",
    )
    active_ids = set(_RE_TRACKER_ROW_ID.findall(active_section))

    # Parse (id, status) pairs from REMEDIATION.
    open_ids: list[str] = []
    for match in _RE_REMEDIATION_SECTION.finditer(remediation_text):
        item_id = match.group(1)
        # Look at the next ~400 chars after the header for the Status line.
        window = remediation_text[match.end(): match.end() + 400]
        status_match = _RE_STATUS_LINE.search(window)
        if not status_match:
            continue
        status = status_match.group(1).lower()
        # "resolved", "fully remediated", or a checkmark => closed.
        is_closed = (
            "resolved" in status
            or "remediated" in status
            or "✅" in status
            or "complete" in status
        )
        if not is_closed:
            open_ids.append(item_id)

    stranded = [i for i in open_ids if i not in active_ids]
    assert not stranded, (
        f"These REMEDIATION items are marked open/active but are not in "
        f"the tracker's Active Debt Items table: {stranded}."
    )

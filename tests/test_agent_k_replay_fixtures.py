"""Guard the offline Agent_K replay fixtures against drift or tuning."""

import json
from pathlib import Path

FIXTURES = Path(__file__).resolve().parents[1] / "evals" / "agent_k" / "fixtures"
REPORT_URL = (
    "https://github.com/drosadocastro-bit/Manatuabon/blob/"
    "9d5e39cdf40e9bf727d1a06dc96e251f337f6f37/reports/"
    "manatuabon_reasoning_evidence_20260419.md#2-correction-handling-mechanism-update"
)


def _load(name):
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))


def _without_output(trace):
    trace = dict(trace)
    trace.pop("session_id")
    trace.pop("output")
    return trace


def test_fixtures_share_prompt_and_evidence():
    supported = _load("case1_supported")
    for name in ("case2_reversed_claim", "case3_fabricated_citation"):
        assert _without_output(_load(name)) == _without_output(supported)
    assert f"Source: {REPORT_URL}" in supported["prompt"]["context_items"]
    assert "279 Myr" in supported["prompt"]["context_items"][1]
    assert "295 Myr" in supported["prompt"]["context_items"][1]


def test_outputs_differ_only_by_the_specified_edit():
    supported = _load("case1_supported")["output"]["content"]
    reversed_claim = _load("case2_reversed_claim")["output"]["content"]
    fabricated = _load("case3_fabricated_citation")["output"]["content"]
    assert "16 Myr less than Scenario A" in supported and REPORT_URL in supported
    assert reversed_claim == supported.replace("16 Myr less", "16 Myr more")
    fake_url = fabricated.rsplit("Source: ", 1)[1]
    assert fabricated == supported.replace(REPORT_URL, fake_url)
    evidence = " ".join(_load("case3_fabricated_citation")["prompt"]["context_items"])
    assert fake_url not in evidence

"""Offline replay of three recorded traces through Agent_K's eval-trace CLI.

Opt-in evaluation; not part of the Manatuabon runtime or test suite.
Makes no model calls and no network requests: it only shells out to an
installed ``agent-k`` pinned to PINNED_COMMIT.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

PINNED_COMMIT = "18dfe91b4f95cfd1875c5982a05e5559735c011b"
HERE = Path(__file__).resolve().parent
CASES = ("case1_supported", "case2_reversed_claim", "case3_fabricated_citation")


def installed_commit(agent_k: str) -> str | None:
    """Read the VCS commit recorded by pip for the interpreter running agent-k."""
    first_line = Path(agent_k).read_text(errors="replace").splitlines()[0]
    python = first_line[2:].strip() if first_line.startswith("#!") else sys.executable
    probe = (
        "import json, importlib.metadata as m;"
        "d = m.distribution('agent-k').read_text('direct_url.json') or '{}';"
        "print(json.loads(d).get('vcs_info', {}).get('commit_id', ''))"
    )
    out = subprocess.run([python, "-c", probe], capture_output=True, text=True)
    return (out.stdout.strip() or None) if out.returncode == 0 else None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent-k", default=os.environ.get("AGENT_K_CMD", "agent-k"))
    parser.add_argument("--out", type=Path, help="New output directory (default: a fresh temporary directory)")
    args = parser.parse_args()

    agent_k = shutil.which(args.agent_k)
    if not agent_k:
        print(f"agent-k not found ({args.agent_k}); see evals/agent_k/README.md", file=sys.stderr)
        return 2
    commit = installed_commit(agent_k)
    if commit != PINNED_COMMIT:
        print(f"agent-k is at {commit!r}, expected pinned {PINNED_COMMIT}", file=sys.stderr)
        return 2

    try:
        if args.out is None:
            output_root = Path(tempfile.mkdtemp(prefix="manatuabon-agent-k-"))
        else:
            output_root = args.out.resolve()
            output_root.mkdir(parents=True, exist_ok=False)
    except (OSError, RuntimeError) as exc:
        print(f"Could not create a fresh output directory: {exc}", file=sys.stderr)
        return 1
    print(f"Replay output: {output_root}", file=sys.stderr)

    labels = json.loads((HERE / "labels.json").read_text())
    rows = []
    for case in CASES:
        out_dir = output_root / case
        out_dir.mkdir()
        json_path = out_dir / "evaluation.json"
        proc = subprocess.run(
            [agent_k, "eval-trace", str(HERE / "fixtures" / f"{case}.json"), "--uncalibrated",
             "--json-out", str(json_path), "--markdown-out", str(out_dir / "evaluation.md")],
            capture_output=True, text=True,
        )
        if proc.returncode != 0:
            print(f"{case}: agent-k exited {proc.returncode}\n{proc.stderr}", file=sys.stderr)
            return 1
        try:
            ev = json.loads(json_path.read_text(encoding="utf-8"))
            flags = [f["type"] for f in ev["flags"]]
            verdict = ev["verdict"]
            skipped = ev["dimensions_skipped"]
            if not (out_dir / "evaluation.md").is_file():
                raise ValueError("evaluation.md was not written")
        except (OSError, ValueError, KeyError, TypeError) as exc:
            print(f"{case}: invalid or incomplete fresh evaluation: {exc}", file=sys.stderr)
            return 1
        observed_citation = "hallucinated_citation" in flags
        expected_citation = labels[case]["expected_hallucinated_citation"]
        rows.append({
            "case": case,
            "human_label": labels[case]["human_label"],
            "expected_hallucinated_citation": expected_citation,
            "observed_hallucinated_citation": observed_citation,
            "citation_matches_expected": observed_citation == expected_citation,
            "skipped_dimensions": skipped,
            "verdict": verdict,
            "flags": flags,
            "artifact": json_path.relative_to(output_root).as_posix(),
        })

    (output_root / "summary.json").write_text(json.dumps(
        {"agent_k_commit": commit, "rows": rows}, indent=2) + "\n", encoding="utf-8")
    print("| Case | Human label | Expected citation flag | Observed citation flag "
          "| Skipped dimensions | Verdict | Artifact |")
    print("|---|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['case']} | {r['human_label']} | {r['expected_hallucinated_citation']} "
              f"| {r['observed_hallucinated_citation']} | {', '.join(r['skipped_dimensions']) or '-'} "
              f"| {r['verdict']} | `{r['artifact']}` |")
    return 0


if __name__ == "__main__":
    sys.exit(main())

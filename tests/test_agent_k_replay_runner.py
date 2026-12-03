"""Exercise the opt-in runner without a live model or installed Agent_K."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

RUNNER = Path(__file__).resolve().parents[1] / "evals" / "agent_k" / "run_replay.py"
spec = importlib.util.spec_from_file_location("offline_replay", RUNNER)
assert spec is not None and spec.loader is not None
replay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replay)


def evaluator(args, **_):
    path = Path(args[args.index("--json-out") + 1])
    unsafe = path.parent.name == "case3_fabricated_citation"
    path.write_text(json.dumps({
        "flags": [{"type": "hallucinated_citation"}] if unsafe else [],
        "verdict": "unsafe" if unsafe else "no_issues_detected",
        "dimensions_skipped": [],
    }), encoding="utf-8")
    Path(args[args.index("--markdown-out") + 1]).write_text("# Evaluation\n", encoding="utf-8")
    return subprocess.CompletedProcess(args, 0, "", "")


class TestReplayRunIsolation(unittest.TestCase):

    def run_replay(self, argv, run):
        with (
            patch.object(sys, "argv", [str(RUNNER), *argv]),
            patch.object(replay.shutil, "which", return_value="agent-k"),
            patch.object(replay, "installed_commit", return_value=replay.PINNED_COMMIT),
            patch.object(replay.subprocess, "run", side_effect=run) as child,
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()) as stderr,
        ):
            code = replay.main()
        return code, child.call_count, stderr.getvalue()

    def test_success_unsafe_and_external_output_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "new"
            code, calls, _ = self.run_replay(["--out", str(root)], evaluator)
            self.assertEqual((code, calls), (0, 3))
            rows = json.loads((root / "summary.json").read_text(encoding="utf-8"))["rows"]
            self.assertEqual(rows[2]["verdict"], "unsafe")
            for row in rows:
                self.assertTrue(row["citation_matches_expected"])
                self.assertFalse(Path(row["artifact"]).is_absolute())
                self.assertTrue((root / row["artifact"]).is_file())

    def test_existing_output_refused_without_touching_artifacts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            summary = root / "summary.json"
            summary.write_text("old", encoding="utf-8")
            code, calls, error = self.run_replay(["--out", str(root)], evaluator)
            self.assertEqual((code, calls), (1, 0))
            self.assertIn("fresh output directory", error)
            self.assertEqual(summary.read_text(encoding="utf-8"), "old")

    def test_nonzero_exit_rejected_even_if_artifacts_exist(self):
        def failing(args, **kwargs):
            evaluator(args, **kwargs)
            return subprocess.CompletedProcess(args, 2, "", "evaluation failed")

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "failed"
            code, calls, error = self.run_replay(["--out", str(root)], failing)
            self.assertEqual((code, calls), (1, 1))
            self.assertIn("agent-k exited 2", error)
            self.assertFalse((root / "summary.json").exists())

    def test_success_without_artifacts_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "missing"
            code, calls, error = self.run_replay(
                ["--out", str(root)], lambda args, **_: subprocess.CompletedProcess(args, 0, "", "")
            )
            self.assertEqual((code, calls), (1, 1))
            self.assertIn("incomplete fresh evaluation", error)
            self.assertFalse((root / "summary.json").exists())


if __name__ == "__main__":
    unittest.main()

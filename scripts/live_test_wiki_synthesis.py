"""Live test harness for WikiSynthesisWorker.

Usage (from repo root, with venv active):

    # Stage 1: safest — dry-run, no disk writes.
    python scripts/live_test_wiki_synthesis.py

    # Stage 1b: force a specific domain.
    python scripts/live_test_wiki_synthesis.py --domain sgra

    # Stage 2: actually write the bundle to proposals/pending/.
    python scripts/live_test_wiki_synthesis.py --write

    # See what the LLM actually said (raw text), even on rejection.
    python scripts/live_test_wiki_synthesis.py --show-raw

This script NEVER applies a bundle. The applier is a separate step and
requires you to move the file into proposals/approved/ yourself. That
manual move is the designed safety gate — don't automate it here.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from manatuabon.core.nemotron_client import NemotronClient  # noqa: E402
from manatuabon.workers.wiki_synthesis_worker import (  # noqa: E402
    WikiSynthesisWorker,
)


class _TracingLLM:
    """Wraps NemotronClient to capture the raw request/response for inspection."""

    def __init__(self, inner: NemotronClient):
        self.inner = inner
        self.last_raw = ""
        self.last_system = ""
        self.last_user = ""
        # expose for worker's _model_label()
        self.base_url = inner.base_url
        self.model = "nemotron-lmstudio"

    def chat(self, *, system_prompt, user_prompt, temperature, max_tokens):
        self.last_system = system_prompt
        self.last_user = user_prompt
        self.last_raw = self.inner.chat(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            temperature=temperature,
            max_tokens=max_tokens,
        )
        return self.last_raw


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    parser.add_argument(
        "--domain",
        help="Restrict synthesis to a single domain (sgra, pulsars, gravitational_waves).",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="Actually write the bundle to wiki/proposals/pending/ (default: dry run).",
    )
    parser.add_argument(
        "--show-raw",
        action="store_true",
        help="Print the raw LLM response text before the summary.",
    )
    parser.add_argument(
        "--show-prompt",
        action="store_true",
        help="Print the user prompt sent to the LLM.",
    )
    parser.add_argument(
        "--base-url",
        default="http://127.0.0.1:1234",
        help="Override LM Studio base URL.",
    )
    parser.add_argument(
        "--since",
        help=(
            "Override the 'new memories since' cutoff (ISO timestamp). "
            "Pass an empty string to disable the filter (include ALL memories). "
            "Useful when the domain page was just regenerated and there are "
            "no memories newer than its mtime."
        ),
    )
    args = parser.parse_args()

    print(f"[live-test] endpoint={args.base_url} write={args.write} "
          f"domain={args.domain or 'auto'}")

    llm = _TracingLLM(NemotronClient(base_url=args.base_url))

    kwargs: dict = {
        "dry_run": not args.write,
        "llm_client": llm,
    }
    if args.domain:
        kwargs["domains"] = (args.domain,)
    if args.since is not None:
        kwargs["since_override"] = args.since

    worker = WikiSynthesisWorker(**kwargs)
    summary = worker.run_once()

    if args.show_prompt and llm.last_user:
        print("\n───────── USER PROMPT ─────────")
        print(llm.last_user)
        print("───────── END PROMPT ─────────\n")

    if args.show_raw and llm.last_raw:
        print("\n───────── RAW LLM RESPONSE ─────────")
        print(llm.last_raw)
        print("───────── END RESPONSE ─────────\n")

    print("\n───────── SUMMARY ─────────")
    print(json.dumps(summary, indent=2))
    print("───────── END SUMMARY ─────────\n")

    status = summary.get("status")
    if status == "proposed" and args.write:
        pid = summary["proposal_id"]
        pending = REPO_ROOT / "wiki" / "proposals" / "pending" / f"{pid}.json"
        if pending.exists():
            print(f"[live-test] bundle written: {pending}")
            print("Next steps (manual, human-reviewed):")
            print(f"  1. Read the file and verify citations + voice.")
            print(f"  2. If good:  Move-Item {pending} "
                  f"{pending.parent.parent}\\approved\\")
            print(f"     If bad:   Remove-Item {pending}")

    # Exit code mirrors severity so this is usable in shell pipelines.
    if status in ("proposed", "idle"):
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

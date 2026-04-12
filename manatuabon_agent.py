"""
MANATUABON AGENT — The Always-On Astrophysics Brain
====================================================
Run:  python manatuabon_agent.py
Args: --watch DIR   (default: D:\\Manatuabon\\renders)
      --inbox DIR   (default: D:\\Manatuabon\\inbox)
      --port  INT   (default: 7777)
      --consolidate-every INT  (minutes, default: 30)
      --lm-url STR  (default: http://127.0.0.1:1234)

Danny from Bayamón, PR 🇵🇷 + Claude — March 2026

NOTE: Classes have been extracted to manatuabon/core/ (Phase 23 M2).
This file re-exports them for backward compatibility and contains main().
"""

import argparse
import logging
import threading
import time
from pathlib import Path

from dotenv import load_dotenv
load_dotenv(Path(__file__).resolve().parent / ".env")

from watchdog.observers import Observer

# ─── Re-exports (backward compat for 35+ consumers) ─────────────────
# DEPRECATED: import from manatuabon.core instead
from manatuabon.core.nemotron_client import NemotronClient          # noqa: F401
from manatuabon.core.memory_manager import MemoryManager            # noqa: F401
from manatuabon.core.agent_log import AgentLog                      # noqa: F401
from manatuabon.core.ingest_agent import IngestAgent                # noqa: F401
from manatuabon.core.ingest_agent import WatcherHandler             # noqa: F401
from manatuabon.core.ingest_agent import parse_filename_metadata    # noqa: F401
from manatuabon.core.ingest_agent import INGEST_SYSTEM_PROMPT       # noqa: F401
from manatuabon.core.ingest_agent import CONSOLIDATE_SYSTEM_PROMPT  # noqa: F401
from manatuabon.core.ingest_agent import SUPPORTED_EXTENSIONS       # noqa: F401
from manatuabon.core.ingest_agent import DEBOUNCE_SECONDS           # noqa: F401
from manatuabon.core.ingest_agent import MEMORY_DOMAIN_KEYWORDS     # noqa: F401
from manatuabon.core.consolidate_agent import ConsolidateAgent      # noqa: F401

# ─── CONFIG ──────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).resolve().parent
DB_FILE = BASE_DIR / "manatuabon.db"
AGENT_LOG_FILE = BASE_DIR / "agent_log.json"
MAX_LOG_ENTRIES = 200

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("manatuabon")


# ─── MAIN ────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Manatuabon Always-On Agent")
    parser.add_argument("--watch", default=str(BASE_DIR / "renders"), help="Directory to watch")
    parser.add_argument("--inbox", default=str(BASE_DIR / "inbox"), help="Inbox drop zone")
    parser.add_argument("--port", type=int, default=7777, help="HTTP bridge port")
    parser.add_argument("--consolidate-every", type=int, default=30, help="Consolidation interval (minutes)")
    parser.add_argument("--lm-url", default="http://127.0.0.1:1234", help="LM Studio URL")
    args = parser.parse_args()

    watch_dir = Path(args.watch)
    inbox_dir = Path(args.inbox)
    watch_dir.mkdir(parents=True, exist_ok=True)
    inbox_dir.mkdir(parents=True, exist_ok=True)

    print(r"""
    ╔══════════════════════════════════════════════════════════╗
    ║          MANATUABON — Always-On Agent 🧠🌌              ║
    ║          From Bayamón to the edge of everything         ║
    ╚══════════════════════════════════════════════════════════╝
    """)
    log.info("Nemotron endpoint: %s", args.lm_url)
    log.info("Watching: %s", watch_dir)
    log.info("Inbox:    %s", inbox_dir)
    log.info("Bridge:   http://127.0.0.1:%d", args.port)

    # Initialize components
    nemotron = NemotronClient(args.lm_url)
    memory = MemoryManager(DB_FILE)
    agent_log = AgentLog(AGENT_LOG_FILE)
    ingest_agent = IngestAgent(nemotron, memory, agent_log)
    consolidate_agent = ConsolidateAgent(nemotron, memory, agent_log)

    # Initialize Hypothesis Review Council (Phase 18)
    try:
        from hypothesis_council import HypothesisCouncil
        council = HypothesisCouncil(nemotron, memory, agent_log)
        ingest_agent.set_council(council)
        consolidate_agent.council = council
        log.info("Hypothesis Review Council active ✓")
    except Exception as e:
        log.warning("Council init failed (%s) — running without review gate", e)

    agent_log.add("agent_started", f"Watching {watch_dir} and {inbox_dir}")

    # Setup file watchers
    handler = WatcherHandler(ingest_agent)
    observer = Observer()
    observer.schedule(handler, str(watch_dir), recursive=False)
    observer.schedule(handler, str(inbox_dir), recursive=False)
    observer.start()
    log.info("File watchers active ✓")

    # Start HTTP bridge in a thread
    from manatuabon_bridge import create_bridge_app, run_bridge

    bridge_thread = threading.Thread(
        target=run_bridge,
        args=(args.port, ingest_agent, memory, agent_log, nemotron, consolidate_agent),
        daemon=True,
    )
    bridge_thread.start()
    log.info("HTTP bridge running on port %d ✓", args.port)

    # Start consolidation loop
    def consolidation_loop():
        while True:
            time.sleep(args.consolidate_every * 60)
            try:
                consolidate_agent.run()
            except Exception as e:
                log.error(f"Consolidation error: {e}")

    cons_thread = threading.Thread(target=consolidation_loop, daemon=True)
    cons_thread.start()
    log.info("Consolidation loop active ✓ (every %d mins)", args.consolidate_every)

    # Main loop
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Shutting down Manatuabon agent...")
        agent_log.add("agent_stopped", "Graceful shutdown")
        observer.stop()
    observer.join()
    log.info("Agent stopped. 🌌")


if __name__ == "__main__":
    main()

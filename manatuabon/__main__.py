"""
MANATUABON AGENT — The Always-On Astrophysics Brain
====================================================
Run:  python -m manatuabon
Args: --watch DIR   (default: D:\\Manatuabon\\renders)
      --inbox DIR   (default: D:\\Manatuabon\\inbox)
      --port  INT   (default: 7777)
      --lm-url STR  (default: http://127.0.0.1:1234)

Danny from Bayamón, PR 🇵🇷 + Claude — March 2026

"""

import argparse
import logging
import threading
import time
from pathlib import Path

from dotenv import load_dotenv
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

from watchdog.observers import Observer

from manatuabon import PROJECT_ROOT
from manatuabon.bridge.manatuabon_bridge import run_bridge
from manatuabon.core.agent_log import AgentLog
from manatuabon.core.ingest_agent import IngestAgent, WatcherHandler
from manatuabon.core.memory_manager import MemoryManager
from manatuabon.core.nemotron_client import NemotronClient

# ─── CONFIG ──────────────────────────────────────────────────────────
BASE_DIR = PROJECT_ROOT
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
    ingest_agent = IngestAgent(memory, agent_log)


    agent_log.add("agent_started", f"Watching {watch_dir} and {inbox_dir}")

    # Setup file watchers
    handler = WatcherHandler(ingest_agent)
    observer = Observer()
    observer.schedule(handler, str(watch_dir), recursive=False)
    observer.schedule(handler, str(inbox_dir), recursive=False)
    observer.start()
    log.info("File watchers active ✓")

    # Start HTTP bridge in a thread
    bridge_thread = threading.Thread(
        target=run_bridge,
        args=(args.port, ingest_agent, memory, agent_log, nemotron),
        daemon=True,
    )
    bridge_thread.start()
    log.info("HTTP bridge running on port %d ✓", args.port)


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

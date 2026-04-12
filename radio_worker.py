# DEPRECATED — import from manatuabon.workers.radio_worker instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M4).
import argparse
from pathlib import Path

from manatuabon.workers.radio_worker import *  # noqa: F401, F403

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=str(Path(__file__).resolve().parent / "manatuabon.db"))
    parser.add_argument("--inbox", default=str(Path(__file__).resolve().parent / "inbox"))
    parser.add_argument("--poll-interval", type=int, default=15)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    worker = RadioWorker(db_path=args.db, inbox_path=args.inbox)

    if args.once:
        worker.run_once()
    else:
        worker.loop(interval_sec=args.poll_interval)

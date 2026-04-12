# DEPRECATED — import from manatuabon.workers.simulation_worker instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M4).
import argparse
from pathlib import Path

from manatuabon.workers.simulation_worker import *  # noqa: F401, F403

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Manatuabon Simulation Worker")
    parser.add_argument("--once", action="store_true",
                        help="Run one pass then exit")
    parser.add_argument("--run", metavar="SIM_TYPE",
                        help="Run a named engine immediately")
    parser.add_argument("--hypothesis", metavar="HYP_ID", default=None,
                        help="Hypothesis ID to link the simulation to (e.g. H3)")
    parser.add_argument("--interval", type=int, default=60,
                        help="Polling interval in seconds (default: 60)")
    parser.add_argument("--db", default=str(Path(__file__).resolve().parent / "manatuabon.db"),
                        help="Path to manatuabon.db")
    parser.add_argument("--inbox", default=str(Path(__file__).resolve().parent / "inbox"),
                        help="Path to inbox/")
    args = parser.parse_args()

    worker = SimulationWorker(db_path=args.db, inbox_path=args.inbox)

    if args.run:
        worker.run_named(args.run, args.hypothesis)
    elif args.once:
        worker.run_once()
    else:
        worker.loop(interval_sec=args.interval)

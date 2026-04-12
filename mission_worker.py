# DEPRECATED — import from manatuabon.workers.mission_worker instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M4).
import argparse

from manatuabon.workers.mission_worker import *  # noqa: F401, F403

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    worker = MissionWorker()
    if args.once:
        worker.run_once()
    else:
        worker.loop()

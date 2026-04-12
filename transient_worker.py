# DEPRECATED — import from manatuabon.workers.transient_worker instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M4).
import sys

from manatuabon.workers.transient_worker import *  # noqa: F401, F403

if __name__ == "__main__":
    worker = TransientWorker()
    if "--once" in sys.argv:
        worker.run_once()
    else:
        worker.loop()

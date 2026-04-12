# DEPRECATED — import from manatuabon.workers.mast_worker instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M4).
from manatuabon.workers.mast_worker import *  # noqa: F401, F403

if __name__ == "__main__":
    worker_loop()

# DEPRECATED - import from manatuabon.workers.agent_worker instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M6).
from manatuabon.workers.agent_worker import *  # noqa: F401,F403

if __name__ == "__main__":
    from manatuabon.workers.agent_worker import run_worker  # noqa: F811
    run_worker()

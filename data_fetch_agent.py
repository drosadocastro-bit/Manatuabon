# DEPRECATED - import from manatuabon.fetchers.data_fetch_agent instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M5).
from manatuabon.fetchers.data_fetch_agent import *  # noqa: F401,F403

if __name__ == "__main__":
    import runpy
    runpy.run_module("manatuabon.fetchers.data_fetch_agent", run_name="__main__")

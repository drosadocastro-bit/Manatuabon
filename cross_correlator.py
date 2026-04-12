# DEPRECATED - import from manatuabon.fetchers.cross_correlator instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M5).
from manatuabon.fetchers.cross_correlator import *  # noqa: F401,F403

if __name__ == "__main__":
    import runpy
    runpy.run_module("manatuabon.fetchers.cross_correlator", run_name="__main__")

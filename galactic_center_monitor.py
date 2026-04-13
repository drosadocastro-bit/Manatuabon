# DEPRECATED - import from manatuabon.monitors.galactic_center_monitor instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M3).
from manatuabon.monitors.galactic_center_monitor import *  # noqa: F401,F403
from manatuabon.monitors.galactic_center_monitor import (  # noqa: F401
    GalacticCenterMonitor,
    main,
)

if __name__ == "__main__":
    main()

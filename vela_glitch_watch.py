# DEPRECATED - import from manatuabon.monitors.vela_glitch_watch instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M3).
from manatuabon.monitors.vela_glitch_watch import *  # noqa: F401,F403
from manatuabon.monitors.vela_glitch_watch import (  # noqa: F401
    VelaGlitchWatch,
    main,
)

if __name__ == "__main__":
    main()

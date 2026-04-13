# DEPRECATED - import from manatuabon.bridge.manatuabon_bridge instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M6).
from manatuabon.bridge.manatuabon_bridge import *  # noqa: F401,F403
from manatuabon.bridge.manatuabon_bridge import (  # noqa: F401
    create_bridge_app,
    run_bridge,
    error_response,
    json_response,
)

# DEPRECATED - import from manatuabon.mcp.mcp_server instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M6).
from manatuabon.mcp.mcp_server import *  # noqa: F401,F403

if __name__ == "__main__":
    from manatuabon.mcp.mcp_server import main  # noqa: F811
    main()

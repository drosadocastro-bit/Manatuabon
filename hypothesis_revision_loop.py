# DEPRECATED - import from manatuabon.governance.hypothesis_revision_loop instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M3).
from manatuabon.governance.hypothesis_revision_loop import *  # noqa: F401,F403
from manatuabon.governance.hypothesis_revision_loop import (  # noqa: F401
    HypothesisRevisionLoop,
    main,
)

if __name__ == "__main__":
    main()

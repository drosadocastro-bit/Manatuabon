# DEPRECATED - import from manatuabon.db.db_init instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M6).
from manatuabon.db.db_init import *  # noqa: F401,F403
from manatuabon.db.db_init import ensure_runtime_db, init_db  # noqa: F401

if __name__ == "__main__":
    from manatuabon.db.db_init import ensure_runtime_db
    ensure_runtime_db()

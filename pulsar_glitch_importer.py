# DEPRECATED - import from manatuabon.importers.pulsar_glitch_importer instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M5).
from manatuabon.importers.pulsar_glitch_importer import *  # noqa: F401,F403
from manatuabon.importers.pulsar_glitch_importer import DEFAULT_INBOX_DIR, DEFAULT_DB_PATH, write_bundle  # noqa: F401

if __name__ == "__main__":
    from manatuabon.importers.pulsar_glitch_importer import main  # noqa: F811
    main()

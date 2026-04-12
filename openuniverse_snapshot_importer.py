# DEPRECATED - import from manatuabon.importers.openuniverse_snapshot_importer instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M5).
from manatuabon.importers.openuniverse_snapshot_importer import *  # noqa: F401,F403

if __name__ == "__main__":
    from manatuabon.importers.openuniverse_snapshot_importer import main  # noqa: F811
    main()

# DEPRECATED - import from manatuabon.importers.openuniverse_catalog_pipeline instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M5).
from manatuabon.importers.openuniverse_catalog_pipeline import *  # noqa: F401,F403

if __name__ == "__main__":
    from manatuabon.importers.openuniverse_catalog_pipeline import main  # noqa: F811
    main()

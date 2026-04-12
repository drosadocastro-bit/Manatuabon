# DEPRECATED - import from manatuabon.importers.pulsar_recovery_paper_importer instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M5).
from manatuabon.importers.pulsar_recovery_paper_importer import *  # noqa: F401,F403

if __name__ == "__main__":
    from manatuabon.importers.pulsar_recovery_paper_importer import main  # noqa: F811
    main()

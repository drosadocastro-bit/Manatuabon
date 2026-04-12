# DEPRECATED - import from manatuabon.importers.anomaly.gaia_panstarrs_anomaly_worker instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M5).
from manatuabon.importers.anomaly.gaia_panstarrs_anomaly_worker import *  # noqa: F401,F403

if __name__ == "__main__":
    from manatuabon.importers.anomaly.gaia_panstarrs_anomaly_worker import main  # noqa: F811
    main()

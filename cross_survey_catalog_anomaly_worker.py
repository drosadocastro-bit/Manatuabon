# DEPRECATED - import from manatuabon.importers.anomaly.cross_survey_catalog_anomaly_worker instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M5).
from manatuabon.importers.anomaly.cross_survey_catalog_anomaly_worker import *  # noqa: F401,F403
from manatuabon.importers.anomaly.cross_survey_catalog_anomaly_worker import load_catalog_rows, normalize_catalog_rows  # noqa: F401

if __name__ == "__main__":
    from manatuabon.importers.anomaly.cross_survey_catalog_anomaly_worker import main  # noqa: F811
    main()

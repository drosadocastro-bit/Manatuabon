# DEPRECATED - import from manatuabon.importers.anomaly.anomaly_benchmark_worker instead.
# This re-export wrapper exists for backward compatibility (ADR-001 / M5).
from manatuabon.importers.anomaly.anomaly_benchmark_worker import *  # noqa: F401,F403

if __name__ == "__main__":
    from manatuabon.importers.anomaly.anomaly_benchmark_worker import main  # noqa: F811
    main()

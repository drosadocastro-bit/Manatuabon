"""Shared utilities and base helpers for Manatuabon anomaly detectors.

Consolidates boilerplate duplicated across the 5 anomaly workers (D8).
Re-exports everything from base_snapshot_importer and adds anomaly-specific
statistical and cross-match utilities.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

from manatuabon.core.ingestion_guard import safe_json_load, validate_path

# Re-export all snapshot base utilities so anomaly workers import from one place
from manatuabon.importers.base_snapshot_importer import (  # noqa: F401
    StructuredBundleOnlyNemotron,
    iso_timestamp,
    sanitize_filename,
    _coerce_float,
    write_snapshot_files,
    ingest_bundle,
    add_common_snapshot_args,
    run_ingest_cli,
    DEFAULT_DB_PATH,
    DEFAULT_INBOX_DIR,
    AGENT_LOG_FILE,
    write_bundle,
)


# ---------------------------------------------------------------------------
# Statistical helpers
# ---------------------------------------------------------------------------

def _median(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return round(ordered[mid], 6)
    return round((ordered[mid - 1] + ordered[mid]) / 2.0, 6)


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(max(int(math.ceil(len(ordered) * fraction)) - 1, 0), len(ordered) - 1)
    return round(ordered[index], 6)


# ---------------------------------------------------------------------------
# Bundle I/O
# ---------------------------------------------------------------------------

def load_structured_bundle(path: Path, *, allowed_dir: Path | None = None) -> dict:
    # Zero-trust: canonicalize path and enforce directory boundary
    if allowed_dir is not None:
        validate_path(path, allowed_dir)
    bundle = safe_json_load(Path(path))
    if not isinstance(bundle, dict) or bundle.get("manatuabon_schema") != "structured_ingest_v1":
        raise ValueError(f"Unsupported bundle schema in {path}")
    return bundle


# ---------------------------------------------------------------------------
# Gaia cross-match math (shared by gaia_ztf, gaia_sdss, gaia_panstarrs)
# ---------------------------------------------------------------------------

def angular_separation_arcsec(ra1: float, dec1: float, ra2: float, dec2: float) -> float:
    ra1_rad, dec1_rad, ra2_rad, dec2_rad = map(math.radians, [ra1, dec1, ra2, dec2])
    cos_sep = (
        math.sin(dec1_rad) * math.sin(dec2_rad)
        + math.cos(dec1_rad) * math.cos(dec2_rad) * math.cos(ra1_rad - ra2_rad)
    )
    cos_sep = max(-1.0, min(1.0, cos_sep))
    return math.degrees(math.acos(cos_sep)) * 3600.0


def _proper_motion_total(row: dict) -> float | None:
    components = [
        item for item in (_coerce_float(row.get("pmra")), _coerce_float(row.get("pmdec")))
        if item is not None
    ]
    if not components:
        return None
    if len(components) == 1:
        return abs(components[0])
    return math.sqrt(components[0] ** 2 + components[1] ** 2)


def _proper_motion_total_error(row: dict) -> float | None:
    """Propagate pmra_error and pmdec_error through pm_total = sqrt(pmra^2 + pmdec^2)."""
    pmra = _coerce_float(row.get("pmra"))
    pmdec = _coerce_float(row.get("pmdec"))
    pmra_err = _coerce_float(row.get("pmra_error"))
    pmdec_err = _coerce_float(row.get("pmdec_error"))
    if pmra is None or pmdec is None or pmra_err is None or pmdec_err is None:
        return None
    pm_total = math.sqrt(pmra ** 2 + pmdec ** 2)
    if pm_total < 1e-12:
        return None
    return math.sqrt((pmra * pmra_err) ** 2 + (pmdec * pmdec_err) ** 2) / pm_total


def _parallax_snr(row: dict) -> float | None:
    parallax = _coerce_float(row.get("parallax"))
    error = _coerce_float(row.get("parallax_error"))
    if parallax is None or error in (None, 0.0):
        return None
    return abs(parallax) / error


def _extract_gaia_rows(bundle: dict) -> tuple[list[dict], dict]:
    if bundle.get("payload_type") != "gaia_snapshot_bundle":
        raise ValueError("Expected a gaia_snapshot_bundle input.")
    evidence = bundle.get("structured_evidence", {}) if isinstance(bundle.get("structured_evidence"), dict) else {}
    query = evidence.get("query", {}) if isinstance(evidence.get("query"), dict) else {}
    stars = evidence.get("stars", []) if isinstance(evidence.get("stars"), list) else []
    rows = []
    for row in stars:
        ra = _coerce_float(row.get("ra"))
        dec = _coerce_float(row.get("dec"))
        if ra is None or dec is None:
            continue
        rows.append({
            "source_id": str(row.get("source_id") or "unknown"),
            "ra": ra,
            "dec": dec,
            "parallax": _coerce_float(row.get("parallax")),
            "parallax_error": _coerce_float(row.get("parallax_error")),
            "pmra": _coerce_float(row.get("pmra")),
            "pmdec": _coerce_float(row.get("pmdec")),
            "pmra_error": _coerce_float(row.get("pmra_error")),
            "pmdec_error": _coerce_float(row.get("pmdec_error")),
            "phot_g_mean_mag": _coerce_float(row.get("phot_g_mean_mag")),
            "ruwe": _coerce_float(row.get("ruwe")),
        })
    return rows, query

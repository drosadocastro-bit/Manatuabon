"""Schema contract constants for Manatuabon queue and workflow tables.

All queue tables MUST conform to ADR-002.  Workers, bridge handlers,
and tests import from here — never hardcode status strings inline.
"""

# ── Queue status values (ADR-002) ─────────────────────────────────────
# Applies to: mast_queue, radio_queue, simulations

PENDING = "pending"
RUNNING = "running"
DONE = "done"
FAILED = "failed"

QUEUE_STATUSES = frozenset({PENDING, RUNNING, DONE, FAILED})

# ── Required queue columns (ADR-002) ──────────────────────────────────

QUEUE_REQUIRED_COLUMNS = {
    "status": "TEXT",
    "attempts": "INTEGER",
    "last_run": "TEXT",
    "queued_at": "TEXT",
}

QUEUE_TABLES = frozenset({"mast_queue", "radio_queue", "simulations"})

# ── Hypothesis status values (GOVERNANCE.md §6) ──────────────────────
# Governance-controlled — changes require GOVERNANCE.md amendment.

HYP_PROPOSED = "proposed"
HYP_ACTIVE = "active"
HYP_ACCEPTED = "accepted"
HYP_NEEDS_REVISION = "needs_revision"
HYP_HELD = "held"
HYP_REJECTED = "rejected"
HYP_REJECTED_AUTO = "rejected_auto"
HYP_REJECTED_INSUFFICIENT = "rejected_insufficient_evidence"
HYP_MERGED = "merged"
HYP_PROMOTED = "promoted"
HYP_FLAGGED = "flagged"
HYP_ARCHIVED = "archived"

HYPOTHESIS_STATUSES = frozenset({
    HYP_PROPOSED, HYP_ACTIVE, HYP_ACCEPTED, HYP_NEEDS_REVISION,
    HYP_HELD, HYP_REJECTED, HYP_REJECTED_AUTO, HYP_REJECTED_INSUFFICIENT,
    HYP_MERGED, HYP_PROMOTED, HYP_FLAGGED, HYP_ARCHIVED,
})

# Terminal statuses — confidence decay and re-review skip these.
HYPOTHESIS_TERMINAL_STATUSES = frozenset({
    HYP_REJECTED, HYP_REJECTED_AUTO, HYP_REJECTED_INSUFFICIENT,
    HYP_MERGED, HYP_ARCHIVED,
})

# ── Evidence request statuses ─────────────────────────────────────────

EVR_PENDING = "pending"
EVR_COMPLETED = "completed"
EVR_DISMISSED = "dismissed"

EVIDENCE_REQUEST_STATUSES = frozenset({EVR_PENDING, EVR_COMPLETED, EVR_DISMISSED})

# ── Memory link proposal statuses ────────────────────────────────────

MLP_PENDING = "pending"
MLP_SUPERSEDED = "superseded"
MLP_APPROVED = "approved"
MLP_REJECTED = "rejected"

MEMORY_LINK_PROPOSAL_STATUSES = frozenset({
    MLP_PENDING, MLP_SUPERSEDED, MLP_APPROVED, MLP_REJECTED,
})

# ── Chat session lifecycle ───────────────────────────────────────────

CHAT_SESSION_ACTIVE = "active"
CHAT_SESSION_ARCHIVED = "archived"

CHAT_SESSION_STATUSES = frozenset({CHAT_SESSION_ACTIVE, CHAT_SESSION_ARCHIVED})

CHAT_ACTIVE_MESSAGE_LIMIT = 80
CHAT_RECENT_MESSAGE_LIMIT = 40
CHAT_SUMMARY_CONTEXT_LIMIT = 3

# ── Memory domain keywords (used by MemoryManager + IngestAgent) ─────

MEMORY_DOMAIN_KEYWORDS = {
    "sgra": {"sgr a*", "sgr a", "sgra", "galactic center", "riaf", "bondi", "s-stars"},
    "pulsars": {"pulsar", "magnetar", "crab", "vela", "spin-down", "wind nebula"},
    "cosmology": {"cosmology", "inflation", "cmb", "dark flow", "laniakea", "great attractor", "bulk flows"},
    "black_holes": {"black hole", "event horizon", "hawking", "information paradox", "wormhole"},
    "consciousness": {"consciousness", "observer", "wheeler", "anthropic", "participatory"},
    "seti": {"seti", "fermi paradox", "wow signal", "civilization", "silence"},
    "exoplanets": {"exoplanet", "biosignature", "atmosphere", "transmission spectra", "habitability", "disequilibrium"},
    "quasars": {"quasar", "reverberation mapping", "broad-line region", "time-domain", "active galactic nucleus", "variability"},
    "cosmic_web": {"cosmic web", "filaments", "weak lensing", "large scale structure", "galaxy evolution"},
}

# ── Source trust tiers (ADR-008) ─────────────────────────────────────
# Default trust scores by data provenance.  Higher = more trustworthy.
# Workers and importers match on payload_type or source_catalog strings.

TRUST_TIER_A = 0.90   # Peer-reviewed catalog (Gaia DR3, NANOGrav, SDSS DR17, GraceDB)
TRUST_TIER_B = 0.75   # Institutional archive (MAST/JWST, Fermi LAT, MAXI)
TRUST_TIER_C = 0.60   # Pre-print / unreviewed (arXiv)
TRUST_TIER_D = 0.50   # Simulation output (Manatuabon simulation_worker)
TRUST_TIER_E = 0.45   # Cross-match / derived (anomaly detectors, cross-correlator)
TRUST_TIER_F = 0.30   # User-submitted / unknown provenance

# Map of known source identifiers → trust tier.
# Keys are matched case-insensitively against bundle source_catalogs and payload_type.
SOURCE_TRUST_REGISTRY: dict[str, float] = {
    # Tier A — peer-reviewed catalogs
    "gaia": TRUST_TIER_A,
    "gaia_dr3": TRUST_TIER_A,
    "nanoGrav": TRUST_TIER_A,
    "sdss": TRUST_TIER_A,
    "sdss_dr17": TRUST_TIER_A,
    "gracedb": TRUST_TIER_A,
    "gwosc": TRUST_TIER_A,
    "panstarrs": TRUST_TIER_A,
    "ztf": TRUST_TIER_A,
    # Tier B — institutional archives
    "mast": TRUST_TIER_B,
    "jwst": TRUST_TIER_B,
    "fermi": TRUST_TIER_B,
    "fermi_lat": TRUST_TIER_B,
    "maxi": TRUST_TIER_B,
    "swift": TRUST_TIER_B,
    "ligo": TRUST_TIER_B,
    "openuniverse": TRUST_TIER_B,
    # Tier C — pre-print / unreviewed
    "arxiv": TRUST_TIER_C,
    # Tier D — simulation
    "simulation": TRUST_TIER_D,
    "simulation_worker": TRUST_TIER_D,
    "accretion_physics": TRUST_TIER_D,
    "pulsar_timing": TRUST_TIER_D,
    "crustal_memory": TRUST_TIER_D,
    # Tier E — derived / cross-match
    "anomaly": TRUST_TIER_E,
    "cross_correlator": TRUST_TIER_E,
    "cross_survey": TRUST_TIER_E,
    "gaia_panstarrs_anomaly": TRUST_TIER_E,
    "gaia_sdss_anomaly": TRUST_TIER_E,
    "gaia_ztf_anomaly": TRUST_TIER_E,
}

# Default when no source metadata is available
SOURCE_TRUST_DEFAULT = TRUST_TIER_F

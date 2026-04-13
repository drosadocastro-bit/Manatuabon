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

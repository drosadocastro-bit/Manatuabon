# Sgr A\* — Galactic Center Supermassive Black Hole

**Domain tag:** `sgra`
**Scope:** Observational and theoretical work on Sagittarius A\*, the
4.1 × 10⁶ M☉ supermassive black hole at the dynamical center of the Milky Way.

> This page is **human-authored**. Agents MUST NOT rewrite it. Add new
> evidence via `mem:` refs from ingested snapshots; add new questions via
> `hyp:` refs. See [../AGENTS.md](../AGENTS.md) §3.

---

## 1. Why this domain matters

Sgr A\* is the closest SMBH to Earth (~8.12 kpc) and the only one whose
event-horizon-scale structure has been directly imaged (EHT 2022). It is the
**reference laboratory** for:

- Strong-field general relativity and accretion-flow physics
- Low-luminosity AGN behavior (~10⁻⁹ L\_Edd quiescent)
- Flaring, quasi-periodic variability at IR / X-ray / submm wavelengths
- Orbital dynamics of the S-star cluster and G-objects

Any hypothesis in the observatory that cites `sgra` should be interpreted
against this low-accretion-rate, radiatively-inefficient regime — not a
luminous AGN template.

---

## 2. Instruments and data streams

| Band      | Facility / dataset        | Notes                              |
|-----------|---------------------------|------------------------------------|
| X-ray     | Chandra, NuSTAR, MAXI     | ingested via `maxi_sgra_*.json`    |
| Submm     | EHT, ALMA                 | horizon-scale imaging, polarimetry |
| IR        | GRAVITY (VLTI), Keck/OSIRIS | S-star astrometry, flare tracking  |
| γ-ray     | Fermi-LAT                 | ingested via `fermi_lat_*.json`    |

Inbox bundles that land in any of the above streams and pass the router
should tag `domain="sgra"` so they show up in the index cross-reference.

---

## 3. Open questions tracked here

New council hypotheses tagged `sgra` are auto-indexed in
[../index.md](../index.md) under the "By Hypothesis" section. This page
collects the **long-running scientific questions** that the observatory
treats as durable framing — not specific, testable hypotheses.

- What sets the duty cycle and energy spectrum of Sgr A\* flares?
- Is the quiescent emission thermal (ADAF) or synchrotron-dominated?
- Do G-objects (e.g. G2) survive pericenter passage, and what does that
  imply about tidal stripping vs. self-gravity?
- Can the S-star orbits constrain extensions to Kerr beyond the already
  measured Schwarzschild precession?

See also: [pulsars](pulsars.md) — a pulsar in orbit around Sgr A\* remains
the cleanest proposed probe of the central potential.

---

## 4. Cross-references

- Event ingest pipeline: `manatuabon/importers/maxi_snapshot_importer.py`
  and `manatuabon/importers/fermi_snapshot_importer.py`
- Council review domain weight: see `hypothesis_council.py` config
- Confidence history for `sgra`-tagged hypotheses feeds the wiki lint
  `stale_confidence` check (default 30-day threshold)

---

*Last human edit: 2026-04-17. Update via PR.*

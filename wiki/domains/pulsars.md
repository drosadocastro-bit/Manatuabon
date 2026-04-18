# Pulsars — Rotation-Powered Neutron Stars

**Domain tag:** `pulsars`
**Scope:** Timing, emission mechanisms, and population properties of
rotation-powered neutron stars (radio, X-ray, γ-ray). Magnetars and
accretion-powered pulsars are **separate domains** (`magnetars`, `xrb`)
even though they share the compact-object substrate.

> This page is **human-authored**. Agents MUST NOT rewrite it. See
> [../AGENTS.md](../AGENTS.md) §3.

---

## 1. Why this domain matters

Pulsars provide the most precise clocks in astrophysics. They anchor:

- Tests of general relativity in the strong-field regime (double pulsars,
  binary-pulsar orbital decay)
- Nanohertz gravitational-wave detection via pulsar timing arrays
  (NANOGrav, EPTA, PPTA, MeerKAT)
- Dense-matter equation-of-state constraints (NICER mass-radius, Shapiro
  delay mass measurements)
- Galactic electron-density tomography (DM / RM maps)

Because timing residuals at the nanosecond level reveal almost any
systematic, pulsar data is a **high signal-to-noise** evidence stream
for this observatory — but correspondingly unforgiving of model error.

---

## 2. Instruments and data streams

| Band     | Facility / dataset              | Notes                              |
|----------|----------------------------------|------------------------------------|
| Radio    | Parkes, GBT, Arecibo (legacy), MeerKAT, FAST, CHIME | timing + single-pulse |
| X-ray    | NICER, XMM, Chandra              | NICER mass-radius is decisive      |
| γ-ray    | Fermi-LAT                        | millisecond-pulsar discoveries     |
| GW       | PTA collaborations               | stochastic background + CW searches |

Ingest paths in `manatuabon/importers/` that feed this domain:
`fermi_snapshot_importer.py` (γ-ray MSPs), `nanograv_snapshot_importer.py`
(timing residuals / DM variations).

---

## 3. Open questions tracked here

- Nature of the nanohertz stochastic GW background evidence: SMBH-binary
  dominated, cosmic-string, or early-universe?
- Crustal failure / glitch microphysics — does magnetar-like restructuring
  bleed into ordinary pulsar glitches? See the
  `crustal_memory_multipulsar_sim_params.json` evidence bundle.
- MSP formation channels in globular clusters vs. Galactic field
- Can a pulsar–Sgr A\* binary be found and timed? (links
  [sgra](sgra.md))

---

## 4. Cross-references

- Timing-residual ingest: `nanograv_snapshot_importer.py`
- Multi-pulsar crustal simulation inputs:
  `inbox/crustal_memory_multipulsar_sim_params.json`
- See [gravitational_waves](gravitational_waves.md) for the PTA half of
  the nanohertz GW evidence chain.

---

*Last human edit: 2026-04-17. Update via PR.*

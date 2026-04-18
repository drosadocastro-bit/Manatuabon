# Gravitational Waves

**Domain tag:** `gravitational_waves`
**Scope:** Direct detection and astrophysical interpretation of
gravitational-wave signals across all bands: ground-based interferometers
(LIGO / Virgo / KAGRA), pulsar timing arrays, and future space-based
missions (LISA). Includes electromagnetic counterparts where the trigger
is a GW event.

> This page is **human-authored**. Agents MUST NOT rewrite it. See
> [../AGENTS.md](../AGENTS.md) §3.

---

## 1. Why this domain matters

Gravitational waves provide the only direct observational access to:

- Coalescing compact binaries (BBH, BNS, NSBH) in the audio band
- Nanohertz stochastic backgrounds from SMBH binary populations (see
  [pulsars](pulsars.md))
- Continuous-wave signals from non-axisymmetric spinning neutron stars
- Potential stochastic signals of primordial or exotic origin

Multi-messenger triggers (GW170817-class events) remain the highest-value
evidence bundles the observatory can receive: a single coincident detection
across GW + γ-ray + optical + radio channels collapses orders of magnitude
of prior uncertainty on progenitor models.

---

## 2. Instruments and data streams

| Band              | Facility                  | Notes                          |
|-------------------|---------------------------|--------------------------------|
| Audio (10 Hz–10 kHz) | LIGO-H1, LIGO-L1, Virgo, KAGRA | GWTC catalog ingest       |
| Nanohertz         | NANOGrav, EPTA, PPTA, IPTA | via pulsar timing residuals    |
| Millihertz (future)| LISA (launch TBD)        | placeholder, no ingest yet     |

Primary ingest path: `manatuabon/importers/ligo_snapshot_importer.py`,
fed by `inbox/ligo_events_*.json` bundles. Nanohertz evidence arrives
through `nanograv_snapshot_importer.py` and is cross-referenced under
[pulsars](pulsars.md).

---

## 3. Open questions tracked here

- Population properties of the BBH mass function — is the pair-instability
  mass gap real, and at what mass?
- Rate and host-galaxy demographics of BNS / NSBH mergers
- Source(s) of the NANOGrav 15-year stochastic signal: SMBH binaries
  (baseline), cosmic strings, or early-universe phase transitions
- Searches for continuous waves from known pulsars — null results
  already constrain ellipticity at the 10⁻⁸ level

---

## 4. Cross-references

- Electromagnetic counterpart ingest happens through the relevant band's
  importer (e.g. [sgra](sgra.md) when a γ-ray event is spatially / temporally
  coincident)
- Council hypotheses tagged `gravitational_waves` are auto-linked from
  [../index.md](../index.md)
- Crustal-failure ↔ GW continuous-wave connection: see
  [pulsars](pulsars.md) §3

---

*Last human edit: 2026-04-17. Update via PR.*

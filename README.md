# Manatuabon

[![Regressions](https://github.com/drosadocastro-bit/Manatuabon/actions/workflows/regressions.yml/badge.svg)](https://github.com/drosadocastro-bit/Manatuabon/actions/workflows/regressions.yml)

Manatuabon is a local-first workspace for pulling public astronomy archive data (JWST/HST via MAST, Gaia, SDSS, Pan-STARRS, ZTF, arXiv, GraceDB, GWOSC), freezing it with provenance, and triaging it with deterministic cross-match workers. A local LLM (or optional Claude) can answer questions over the stored data, but no model decides what the data means.

> **Personal research project.** This is a hobby workspace, not a production system or a replacement for peer-reviewed tooling.

## How it works

```mermaid
flowchart LR
	A[MAST / Gaia / SDSS / Pan-STARRS / ZTF / arXiv / GraceDB / GWOSC] --> B[Snapshot importers]
	B --> C[Raw snapshot files]
	B --> D[structured_ingest_v1 bundles]
	D --> E[IngestAgent: stored as-is, no LLM]
	D --> W[Deterministic cross-match workers]
	W --> D
	E --> F[(SQLite memories)]
	F --> G[Bridge, UI and MCP: query / chat]
```

1. **Fetch and freeze.** Each importer saves the raw archive response, then a normalized `structured_ingest_v1` bundle.
2. **Store without rewriting.** `IngestAgent` stores the importer's own summary, entities, anomalies and structured evidence. Files that aren't bundles are stored as labelled raw excerpts. No LLM runs at ingest.
3. **Triage deterministically.** Cross-match workers (Gaia × SDSS, Gaia × Pan-STARRS, Gaia × ZTF) score candidates for human follow-up. Scores are review cues, not detections.
4. **Ask questions.** `/query`, `/cloud/query` and chat answer from stored memories. These are the only paths where an LLM produces text.

## Quick start

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m manatuabon.db.db_init
.\start_manatuabon.ps1
```

UI: `http://localhost:8765/manatuabon_v5.html`. Bridge: `http://localhost:7777/status`. Setup details are in [SETUP.md](SETUP.md); a longer guide is in [WALKTHROUGH.md](WALKTHROUGH.md).

LM Studio (Nemotron) is only needed for `/query` and chat. Importers, workers and ingest run without any model.

## Importing archive data

Every importer takes `--inbox`, `--db`, `--agent-log` and `--ingest`. Without `--ingest` it only writes the raw snapshot and the bundle.

```powershell
# JWST / HST observation metadata from MAST
python -m manatuabon.importers.mast_snapshot_importer --target M87 --collections JWST,HST --radius-deg 0.05 --inbox data --db manatuabon.db --agent-log agent_log.json --ingest

# Gaia DR3 cone around Sgr A*
python -m manatuabon.importers.gaia_snapshot_importer --ra-center 266.4168 --dec-center -29.0078 --radius-deg 0.5 --max-results 100 --inbox data --db manatuabon.db --agent-log agent_log.json --ingest
```

| Module (`manatuabon.importers.*`) | Archive |
|---|---|
| `mast_snapshot_importer` | MAST: JWST, HST |
| `gaia_snapshot_importer` | Gaia DR3 |
| `sdss_snapshot_importer` | SDSS (falls back from typed SQL to relaxed and radial queries on sparse fields) |
| `panstarrs_snapshot_importer` | Pan-STARRS DR2 via MAST |
| `ztf_snapshot_importer` | ZTF via IRSA |
| `arxiv_snapshot_importer` | arXiv metadata |
| `gracedb_snapshot_importer`, `gwosc_snapshot_importer` | Gravitational-wave events |
| `pulsar_glitch_importer`, `pulsar_recovery_paper_importer` | Pulsar glitch evidence |
| `openuniverse_snapshot_importer` | Synthetic OpenUniverse manifests, kept separate from observations |

SDSS and Pan-STARRS rows are enriched with Galactic extinction E(B-V). With `dustmaps` installed this uses SFD98; otherwise an analytical csc|b| fallback that is fine for flagging but not publication-grade.

## Cross-match and replay

```powershell
python -m manatuabon.importers.anomaly.gaia_panstarrs_anomaly_worker --gaia-bundle data/gaia_snapshot_bundle_<label>.json --panstarrs-bundle data/panstarrs_snapshot_bundle_<label>.json --max-sep-arcsec 30
python replay_manifest.py --help
python analysis_export.py --help
```

- `manatuabon.importers.anomaly.*`: Gaia × SDSS, Gaia × Pan-STARRS and Gaia × ZTF triage, plus synthetic benchmark workers. Outputs carry Gaia-propagated proper-motion and parallax errors.
- `replay_manifest.py`: re-runs saved bundles through the same workers, for reproducible output.
- `analysis_export.py`: exports candidates as CSV and Markdown tables.

A high Gaia × SDSS score usually means a foreground star projected near a galaxy, not a physical association.

## Agent K audit of answers

`/query` and `/cloud/query` answers are checked with [Agent K](https://github.com/drosadocastro-bit/Agent_K), if it is installed:

```powershell
python -m pip install git+https://github.com/drosadocastro-bit/Agent_K
```

- Each answer is saved as a trace with its evaluation under `~/.manatuabon/agent_k/<session>/` (set `MANATUABON_AGENT_K_REPORTS` to change it).
- Traces contain prompts, answers and memory excerpts, so they are kept outside the repo root that the UI server serves. The start scripts also bind the UI servers to `127.0.0.1` so the repo root is not served to other machines.
- The response gets an `audit` field (`status`, `verdict`, `flags`, `report_dir`), and the UI shows the verdict under the answer.
- The audit is report-only: it never blocks or changes an answer. Without Agent K, `audit.status` is `unavailable`. Set `MANATUABON_AGENT_K=0` to turn it off.
- Agent K uses keyword rules. `no_issues_detected` does not mean the answer is correct; it does not check numbers stated in plain prose.

## Reproducibility

- Live archive pulls are only reproducible if you keep the raw snapshot and bundle files; upstream catalogs change.
- Run workers against saved bundles, not fresh queries, when you need the same answer twice.
- Synthetic benchmark bundles stay separate from observational data.
- Manatuabon does not do instrument-level reduction, formal uncertainty propagation or significance testing.

## Testing

```bash
python -m pytest tests/ -q --ignore=tests/test_anthropic.py --ignore=tests/test_sql_agent.py
```

CI runs the same suite on every push. The pre-commit hook in `.pre-commit-config.yaml` runs it before each commit.

## History

Earlier versions had an LLM "hypothesis engine": ingest asked a model which hypothesis each item supported, and an LLM council scored the hypotheses. Nothing checked those links, and unrelated data (for example Artemis II telemetry) ended up counted as support. It was removed. Existing `manatuabon.db` files keep their old tables; the code no longer reads or writes them. ADR-004, ADR-005 and ADR-009 are kept as superseded records.

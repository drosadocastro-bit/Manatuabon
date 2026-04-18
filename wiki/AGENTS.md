# Manatuabon Wiki — Agent Contract (AGENTS.md)

**Status:** DRAFT v0.1 · **Scope:** `wiki/` directory only.

This document disciplines every LLM agent (Copilot, Claude, opencode, local
llama.cpp, etc.) that reads from or writes to the `wiki/` tree. It is the
authoritative schema file referenced by Karpathy's LLM-Wiki pattern, adapted
to Manatuabon's safety-critical, offline-first, human-on-the-loop contract.

Inspired by <https://gist.github.com/karpathy/442a6bf555914893e9891c11519de94f>,
but **explicitly rejects the "LLM owns everything" framing**. The wiki is a
*projection* of the observatory's structured state, not its source of truth.

---

## 1. Architectural invariants (non-negotiable)

1. **The database is the source of truth.** The wiki is a human-readable
   projection of `memories`, `hypotheses`, `hypothesis_decisions`, and
   `evidence_requests`. If the DB and the wiki disagree, **the DB wins**.
2. **Links are by canonical ID, not by name.**
   - Memories: `mem:<id>` (e.g. `mem:48291`)
   - Hypotheses: `hyp:<hypothesis_id>`
   - Evidence requests: `evr:<id>`
   - Council decisions: `dec:<hypothesis_id>:<iso-date>`
   - Entities: `entity:<type>/<slug>` (e.g. `entity:pulsar/J0740+6620`)
   Markdown `[[wikilinks]]` are allowed for *readability only* and must sit
   alongside the canonical ID.
3. **Every claim cites evidence.** A synthesis sentence without at least one
   `mem:*` or `hyp:*` citation is a lint violation.
4. **Refuse > Guess.** If no evidence exists for a claim, the LLM must refuse
   to write it. Hand-wavy "best practices" paragraphs are lint violations.
5. **FORCE_OFFLINE.** The wiki must be fully readable and maintainable without
   network access. No external image hotlinks, no external script tags, no
   implicit web retrieval.
6. **Append-only log.** `wiki/log.md` is never rewritten, only appended to.
7. **Human gate on governance changes.** Any edit that would effectively
   change a hypothesis's status, a council verdict, or a confidence score
   MUST be rejected by the LLM. Those flow through the council / human, not
   the wiki.

## 2. Directory layout

```
wiki/
├── AGENTS.md               # this file
├── index.md                # deterministic catalog (regenerated, never hand-edited)
├── log.md                  # append-only timeline
├── domains/                # living synthesis pages, one per domain
│   ├── sgra.md
│   ├── pulsars.md
│   ├── gravitational_waves.md
│   ├── exoplanets.md
│   ├── cosmology.md
│   └── ...                 # mirrors MEMORY_DOMAIN_KEYWORDS in schema_constants.py
├── entities/
│   ├── pulsar/             # one file per canonical entity, slug-cased
│   ├── event/              # GW events, transients
│   ├── mission/            # instruments / facilities
│   └── source/             # named astrophysical sources (Sgr A*, Crab, …)
├── hypotheses/
│   └── <hypothesis_id>.md  # LLM-rendered mirror of the DB row
└── lint/
    └── reports/            # WikiLintWorker output (one JSON per run)
```

## 3. Page types & layouts

### 3.1 Domain synthesis (`wiki/domains/<domain>.md`)

YAML frontmatter (required):

```yaml
---
kind: domain
domain: sgra
generated_by: wiki_synthesis_worker
generated_at: 2026-04-17T12:00:00Z
top_hypotheses: [hyp_sgra_001, hyp_sgra_007]
memory_count: 412
confidence_floor: 0.35
---
```

Body sections, in order: `Current synthesis`, `Active hypotheses`,
`Open questions`, `Recent evidence (last 30 days)`, `Contradictions flagged`.
Each bullet cites at least one `mem:*` or `hyp:*`.

### 3.2 Entity (`wiki/entities/<type>/<slug>.md`)

YAML frontmatter:

```yaml
---
kind: entity
entity_type: pulsar
slug: J0740+6620
aliases: ["PSR J0740+6620"]
domains: [pulsars]
first_seen: 2025-11-03
memory_refs: [mem:12, mem:483, mem:9912]
---
```

Body: `Summary`, `Key observations`, `Related hypotheses`, `Open questions`.

### 3.3 Hypothesis mirror (`wiki/hypotheses/<hypothesis_id>.md`)

**Regenerated deterministically from the DB.** Hand edits are ignored on the
next regeneration. Frontmatter mirrors the `hypotheses` row + latest
`hypothesis_decisions` verdict. LLMs MUST NOT modify these files — only the
generator does.

### 3.4 `index.md` and `log.md`

- `index.md` — regenerated from DB + directory scan. Never hand-edited.
- `log.md` — append-only. Every entry starts with:
  `## [YYYY-MM-DD] <event_type> | <title>`
  so `grep "^## \[" wiki/log.md | tail -20` yields a clean timeline.
  Event types: `ingest`, `lint`, `synthesis`, `hypothesis_update`,
  `council_decision`, `evidence_request`.

## 4. Operations

### 4.1 Ingest (wiki-side)

1. A new bundle lands in `inbox/` and is processed by the normal importer
   pipeline. The DB is the write target.
2. `WikiSynthesisWorker` (future) reads the newly-persisted memories and
   emits a `structured_wiki_edit_v1` bundle: a list of page paths + diffs +
   citations. No file is touched directly.
3. The bundle is applied by a dedicated writer only if all citations resolve
   to real `memory_id`s / `hypothesis_id`s. Unresolved citations → reject.
4. An entry is appended to `log.md`.

### 4.2 Query (wiki-side)

An LLM answering a user question should:

1. Read `wiki/index.md` first.
2. Drill into relevant domain page(s).
3. Drill into entity and hypothesis pages referenced by those.
4. If the answer is new and valuable, **propose** a new entity / concept
   page — do not create one silently. Proposal is a lint-report entry.

### 4.3 Lint

`WikiLintWorker` runs periodically and emits a JSON report to
`wiki/lint/reports/<timestamp>.json` plus an append to `log.md`. Checks
(implemented incrementally):

- **Orphan active hypotheses** — `status IN (active, proposed)` with zero
  supporting memories. Emits `evidence_request` bundles.
- **Stale confidence** — hypothesis not touched by `confidence_history` in
  N days.
- **Uncited claims** — sentences in domain/entity pages with no `mem:*` /
  `hyp:*` citation.
- **Broken ID links** — `mem:*` or `hyp:*` not present in DB.
- **Orphan pages** — pages in `wiki/` not referenced by `index.md`.
- **Stale mirrors** — `wiki/hypotheses/<id>.md` whose frontmatter disagrees
  with the `hypotheses` row.

Lint is **read-only** against the wiki on disk. It never auto-fixes.

## 5. LLM refusal rules

An agent editing the wiki MUST refuse and emit a refusal line when:

- Asked to write a claim with no retrievable evidence.
- Asked to modify `wiki/hypotheses/*` directly.
- Asked to modify `wiki/index.md` or `wiki/log.md` directly (they are
  generated / append-only by workers).
- Asked to silently delete pages or citations.
- Asked to cross a domain boundary without the router's approval.
- Asked to fabricate a `memory_id` or `hypothesis_id`.

Refusal format in chat:

> REFUSE: <rule number> — <one-sentence reason>. Suggested alternative: <…>.

## 6. Versioning

The wiki is a plain git subtree. Every worker-emitted edit is a single
commit with subject:

```
wiki: <op> <scope> (<bundle_id>)
```

e.g. `wiki: synthesis domains/sgra.md (bundle=20260417T120000Z)`.

## 7. Open questions (v0.1)

- Cross-domain entities (e.g. Sgr A* touches `sgra` + `black_holes`). Today:
  primary-domain file + symlinks. Revisit once we have >500 entities.
- Image handling under FORCE_OFFLINE: download locally to
  `wiki/assets/<sha256>.<ext>`; wiki refs are relative paths only.
- Multi-language notes: out of scope for v0.1. English only.

---

*This file is itself governed by the rules above. Edits require a PR, not
an LLM rewrite.*

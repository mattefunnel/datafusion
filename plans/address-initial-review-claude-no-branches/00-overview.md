# Plan: Address Initial Review Findings

## Context

This plan addresses all 15 findings from the deep architecture review at
`~/Documents/notes/iceberg-compaction/architecture-overview-iceberg-rust-maintenance-deep.md`.

The initial implementation ported four Iceberg maintenance primitives
(`RewriteDataFiles`, `ExpireSnapshots`, `RemoveOrphanFiles`, `RewriteManifests`)
from Java to Rust across `iceberg-rust` and `datafusion`. The review found the
layering directionally correct but identified correctness, safety, and
semantic-parity gaps.

## Scope

**In scope:** All findings except those requiring branch/tag support.

**Out of scope:** Iceberg branches and tags. Findings 4 and 9 are primarily
about branch/tag-aware retention and ref validation. These will be documented
rather than fixed. See `07-out-of-scope-branches-tags.md`.

## Finding-to-Phase Mapping

| Finding | Severity | Description | Phase | Action |
|---------|----------|-------------|-------|--------|
| 1 | Critical | Compaction abstraction too low-level | 4 | Fix |
| 2 | Critical | ExpireSnapshots cleanup ordering bug | 2 | Fix |
| 3 | Critical | RemoveOrphanFiles missing safety | 2 | Fix |
| 4 | Critical | ExpireSnapshots ref safety | - | Document (branch/tag) |
| 5 | Critical | RewriteManifests not spec-safe | 3 | Fix |
| 6 | High | RewriteFilesAction lacks concurrent-delete safety | 1 | Fix |
| 7 | High | SnapshotProducer::summary inherits totals incorrectly | 1 | Fix |
| 8 | High | Output files not cleaned on commit failure | 4 | Fix |
| 9 | High | ExpireSnapshots retention weaker than Java | - | Document (branch/tag) |
| 10 | High | DataFusion integration not idiomatic | 5 | Fix |
| 11 | High | Dead or misleading knobs | 1 | Fix |
| 12 | Medium | RewriteDataFiles plans from manifests | 4 | Fix |
| 13 | Medium | Candidate selection too broad | 4 | Fix |
| 14 | Medium | RewriteManifests output shaping too simple | 3 | Fix |
| 15 | Medium | Transaction retry model | 6 | Review |

## Phase Ordering and Rationale

The phases are ordered so that each builds on the prior:

1. **Core Primitives** — Fix foundational transaction and snapshot machinery.
   Everything else depends on correct commit semantics.

2. **Safe Cleanup** — Make destructive operations (`ExpireSnapshots`,
   `RemoveOrphanFiles`) safe. These are the highest-ROI operations for
   production use and the most dangerous if incorrect.

3. **RewriteManifests** — Rework manifest rewriting to use shared snapshot
   machinery (fixed in phase 1) and handle data/delete manifests correctly.

4. **RewriteDataFiles** — The largest redesign. Depends on correct core
   primitives (phase 1) and benefits from the shared snapshot path being
   solid (phases 1, 3). Includes commit-failure cleanup.

5. **DataFusion Integration** — Decide crate boundaries. Depends on the
   rewrite abstraction being settled (phase 4).

6. **Transaction Retry** — Review and document. Lower priority; mostly a
   parity concern rather than a correctness blocker for the current use case.

## Repo Locations

- `iceberg-rust` core: `~/code/iceberg-rust/crates/iceberg/src/`
- `iceberg-rust` actions: `~/code/iceberg-rust/crates/actions/src/`
- `iceberg-rust` datafusion integration: `~/code/iceberg-rust/crates/integrations/datafusion/src/actions/`
- `datafusion` integration test: `~/code/datafusion/datafusion/core/tests/iceberg_maintenance.rs`
- Java reference (read-only): `~/code/iceberg/`
- Spark reference (read-only): `~/code/spark/programs/src/MaintenanceSingle.scala`

## Plan Documents

- `00-overview.md` — this file
- `01-core-primitives.md` — phase 1: RewriteFilesAction, SnapshotProducer, dead knobs
- `02-safe-cleanup.md` — phase 2: ExpireSnapshots ordering, RemoveOrphanFiles safety
- `03-rewrite-manifests.md` — phase 3: data/delete separation, spec_id, output shaping
- `04-rewrite-data-files.md` — phase 4: FileScanTask redesign, scan planning, cleanup
- `05-datafusion-integration.md` — phase 5: crate boundary decision
- `06-transaction-retry.md` — phase 6: retry/refresh parity review
- `07-out-of-scope-branches-tags.md` — documented exclusions

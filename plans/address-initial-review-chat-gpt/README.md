# Address Initial Review Plan

This directory supersedes the prototype-oriented plan in `docs/plans/2026-03-27-*`
for the purpose of getting the current Iceberg maintenance work from
"happy-path prototype" to "reviewable and upstreamable implementation."

The source review is
`~/Documents/notes/iceberg-compaction/architecture-overview-iceberg-rust-maintenance-deep.md`.
The original implementation scope is captured in `TASK.md`, the prototype code
in `~/code/iceberg-rust` and `~/code/datafusion`, and the surrounding notes in
`~/Documents/notes/iceberg-compaction`.

## Goal

Address every material finding from the deep review by:

- fixing correctness and semantic-parity gaps in `iceberg-rust`
- shrinking or removing misleading public API surface
- narrowing the upstream scope to review-friendly slices
- treating `datafusion` as a local validation harness, not the primary merge path

## Recommended End State

- `iceberg-rust` owns the merge-target maintenance implementation and the shared
  scan / transaction / snapshot machinery it depends on.
- `RewriteDataFiles` plans from `TableScan::plan_files()` and rewrites
  `FileScanTask`-aware groups instead of raw `DataFile` lists.
- data-file rewrite reads rows through Iceberg's delete-aware Arrow path rather
  than direct Parquet loops that ignore delete files.
- `ExpireSnapshots` and `RemoveOrphanFiles` are conservative in the same places
  Java Iceberg is conservative: refs, retention, cleanup ordering, URI
  normalization, and mtime guards.
- `RewriteManifests` goes through shared snapshot-production logic instead of
  hand-building snapshots and manifest lists.
- `iceberg-datafusion` is either a real DataFusion execution adapter or no
  longer the home of generic Parquet rewrite code.
- the `datafusion` repo keeps only clearly local-only validation artifacts.

## Guiding Principles

- Correctness beats breadth. Do not preserve prototype APIs if they encode the
  wrong abstraction boundary.
- Reuse existing Iceberg machinery where it already exists:
  `TableScan::plan_files()`, `FileScanTask`, `ArrowReaderBuilder`,
  `SnapshotProducer`, transaction actions, and table-property retention rules.
- Separate logical decisions from physical deletion:
  deciding what is no longer referenced is not the same as deciding what is
  safe to delete from storage.
- Every public knob must either affect real behavior or be removed, hidden, or
  clearly marked non-upstream.
- Expand tests around the cases reviewers care about most:
  deletes, partition specs, spec evolution, refs, conflicts, abort cleanup, and
  storage-side race protection.

## Workstreams

1. Scope reset and API audit
2. Core transaction and snapshot parity in `iceberg-rust`
3. Safe destructive cleanup (`ExpireSnapshots`, `RemoveOrphanFiles`)
4. `RewriteManifests` parity and shared-commit-path reuse
5. `RewriteDataFiles` redesign around scan-task-aware rewrites
6. `iceberg-datafusion` boundary cleanup and upstreaming story

## Documents In This Folder

- `01-findings-matrix.md`
  Maps each review finding to a concrete remediation, repo target, and exit
  criteria.
- `02-phased-remediation-plan.md`
  Turns the fixes into an ordered implementation and PR plan.
- `03-test-and-validation-plan.md`
  Lists the missing coverage called out by the review and where those tests
  should live.
- `04-open-decisions.md`
  Captures the design forks that should be resolved before implementation starts
  in earnest.

## What Changes Compared To The Prototype Plan

- The prototype treated the current `iceberg-actions` APIs as mostly-good and
  focused on finishing the missing surface area.
- The deep review shows that the main blockers are not missing features but
  wrong abstraction boundaries and weak safety semantics.
- The new plan therefore prioritizes redesigning the compaction seam,
  hardening cleanup behavior, and reducing reviewer surprise before adding
  breadth.

## Recommended Merge Order

1. Core safety fixes and API cleanup in `iceberg-rust`
2. `ExpireSnapshots` parity and cleanup-order fixes
3. `RemoveOrphanFiles` safety semantics
4. `RewriteManifests` on the shared snapshot path
5. `RewriteDataFiles` redesign and delete-aware execution
6. `iceberg-datafusion` ownership decision and `datafusion` harness cleanup
7. Documentation and end-to-end validation refresh

## Scope Boundaries

### In Scope

- `iceberg-rust` core and action changes needed to make the current prototype
  semantically credible
- test expansion in `iceberg-rust`
- reshaping the local `datafusion` work so it supports validation without being
  mistaken for the upstream implementation path

### Out Of Scope For The Immediate Remediation

- fleet-scale service orchestration, scheduling, and observability
- sort / z-order rewrite strategies beyond what is needed to fix correctness
- broadening the public API beyond what is required for Java-like parity

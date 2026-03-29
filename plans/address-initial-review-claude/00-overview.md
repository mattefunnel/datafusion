# Plan: Address Initial Review Findings

## Context

The deep review at `~/Documents/notes/iceberg-compaction/architecture-overview-iceberg-rust-maintenance-deep.md`
identified 15 findings across the iceberg-rust maintenance implementation
(crates `iceberg`, `iceberg-actions`, `iceberg-datafusion`) and the local
DataFusion integration test. This plan addresses every finding.

## Finding-to-Phase Mapping

| # | Finding | Severity | Phase | File |
|---|---------|----------|-------|------|
| 1 | Compaction abstraction too low-level (DataFile instead of FileScanTask) | Critical | 4 | [04-redesign-rewrite-data-files.md](04-redesign-rewrite-data-files.md) |
| 2 | ExpireSnapshots cleanup ordering bug (deletes manifest list before reading) | Critical | 2 | [02-safe-destructive-cleanup.md](02-safe-destructive-cleanup.md) |
| 3 | RemoveOrphanFiles missing mtime guard and URI normalization | Critical | 2 | [02-safe-destructive-cleanup.md](02-safe-destructive-cleanup.md) |
| 4 | ExpireSnapshots does not validate explicit IDs against live refs | Critical | 2 | [02-safe-destructive-cleanup.md](02-safe-destructive-cleanup.md) |
| 5 | RewriteManifests not spec-safe (no delete manifest / spec-id handling) | Critical | 3 | [03-rework-rewrite-manifests.md](03-rework-rewrite-manifests.md) |
| 6 | RewriteFilesAction lacks concurrent-delete safety semantics | High | 1 | [01-fix-core-primitives.md](01-fix-core-primitives.md) |
| 7 | SnapshotProducer::summary inherits totals from wrong snapshot | High | 1 | [01-fix-core-primitives.md](01-fix-core-primitives.md) |
| 8 | Rewritten output files not cleaned up on commit failure | High | 4 | [04-redesign-rewrite-data-files.md](04-redesign-rewrite-data-files.md) |
| 9 | ExpireSnapshots retention weaker than Java (no branch-aware traversal) | High | 2 | [02-safe-destructive-cleanup.md](02-safe-destructive-cleanup.md) |
| 10 | DataFusion integration unclear (doesn't use DataFusion execution) | High | 5 | [05-datafusion-integration.md](05-datafusion-integration.md) |
| 11 | Dead or misleading API knobs | High | 1 | [01-fix-core-primitives.md](01-fix-core-primitives.md) |
| 12 | RewriteDataFiles plans from manifests instead of scan planning | Medium | 4 | [04-redesign-rewrite-data-files.md](04-redesign-rewrite-data-files.md) |
| 13 | Candidate selection broader than Java's size-focused bin-pack | Medium | 4 | [04-redesign-rewrite-data-files.md](04-redesign-rewrite-data-files.md) |
| 14 | RewriteManifests output shaping too simplistic | Medium | 3 | [03-rework-rewrite-manifests.md](03-rework-rewrite-manifests.md) |
| 15 | Transaction retry model needs parity pass | Medium | 1 | [01-fix-core-primitives.md](01-fix-core-primitives.md) |

## Phase Dependency Graph

```
Phase 1: Fix core primitives
   ├──> Phase 2: Safe destructive cleanup
   ├──> Phase 3: Rework RewriteManifests
   └──> Phase 4: Redesign RewriteDataFiles
              └──> Phase 5: DataFusion integration
                       └──> Phase 6: Upstreaming cleanup
```

Phases 2, 3, and 4 can proceed in parallel after phase 1 is complete. Phase
5 depends on phase 4 (the FileRewriter trait changes). Phase 6 depends on
all prior phases.

## Repo Boundaries

- **Phases 1-4**: All changes in `~/code/iceberg-rust`
- **Phase 5**: Changes in both `~/code/iceberg-rust` (crate boundary) and `~/code/datafusion` (integration test)
- **Phase 6**: Changes in both repos

## Success Criteria

Each phase defines its own acceptance criteria. The overall plan is complete
when:

1. All 15 findings are addressed with code changes and tests
2. `cargo test -p iceberg` passes (core primitives)
3. `cargo test -p iceberg-actions` passes (all four actions)
4. `cargo test -p iceberg-datafusion` passes (integration crate)
5. The DataFusion end-to-end test at `datafusion/core/tests/iceberg_maintenance.rs` passes
6. `cargo clippy` and `cargo fmt` pass across all changed crates

## Phase Summaries

### Phase 1: Fix Core Primitives ([detail](01-fix-core-primitives.md))

Fix the transaction-level machinery that all actions depend on: wire
`validate_from_snapshot` and `data_sequence_number` in `RewriteFilesAction`,
fix the `SnapshotProducer::summary` parent-snapshot lookup bug, remove or
hide inert API knobs, and review transaction retry parity.

### Phase 2: Safe Destructive Cleanup ([detail](02-safe-destructive-cleanup.md))

Make `ExpireSnapshots` and `RemoveOrphanFiles` production-safe: fix the
cleanup ordering bug, validate explicit snapshot expiration against live
refs, bring retention closer to Java's branch-aware model, implement mtime
filtering for orphan cleanup, and add URI normalization.

### Phase 3: Rework RewriteManifests ([detail](03-rework-rewrite-manifests.md))

Make `RewriteManifests` spec-safe: separate data manifests from delete
manifests, respect source manifest spec_id, produce multiple output
manifests based on target sizing, and move onto the shared
`SnapshotProducer` commit path.

### Phase 4: Redesign RewriteDataFiles ([detail](04-redesign-rewrite-data-files.md))

The largest and most important phase. Change the `FileRewriter` trait and
`RewriteDataFiles` planner to work on `FileScanTask`-like units instead of
raw `DataFile`s, use scan planning instead of manual manifest walking,
tighten candidate selection, and add commit-failure cleanup.

### Phase 5: DataFusion Integration ([detail](05-datafusion-integration.md))

Resolve the `DataFusionFileRewriter` identity crisis: either make it a real
DataFusion execution adapter, or move the engine-neutral rewriter out of the
DataFusion-specific crate. Update the DataFusion integration test.

### Phase 6: Upstreaming Cleanup ([detail](06-upstreaming-cleanup.md))

Remove local path dependency assumptions, resolve Arrow/Parquet version
skew, move validation into `iceberg-rust` where possible, and document the
upstreaming strategy.

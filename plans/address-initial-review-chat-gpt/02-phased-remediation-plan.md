# Phased Remediation Plan

This plan turns the review findings into an execution order that minimizes
reviewer surprise and avoids rebuilding later phases on top of prototype-only
contracts.

## Dependency Summary

| Phase | Depends on | Why |
| --- | --- | --- |
| 0. Scope reset and API audit | none | Prevents more work from landing on top of the wrong boundary. |
| 1. Core transaction and snapshot parity | 0 | Rewrite, summary, and retry semantics are foundational for all snapshot-producing actions. |
| 2. Safe snapshot expiry | 0, 1 | Needs shared retention semantics and conservative cleanup ordering. |
| 3. Safe orphan cleanup | 0, 2 | Needs listing metadata, URI rules, and cleanup-policy primitives. |
| 4. Rewrite manifests parity | 0, 1 | Must use shared snapshot-production machinery. |
| 5. Rewrite data files redesign | 0, 1, 4 | Needs correct rewrite commit semantics and a stable ownership decision. |
| 6. DataFusion boundary and upstreaming cleanup | 0, 5 | Finalizes crate ownership after the rewrite seam is fixed. |

## Phase 0: Scope Reset And API Audit

### Objective

Stop extending the prototype in directions the review says are wrong.

### Tasks

- Freeze the prototype surface area and decide what is still considered
  merge-target code.
- Treat `datafusion` as a local validation harness only; stop using it as the
  implied upstreaming path.
- Audit all public knobs on the maintenance actions and transaction primitives.
- Split or rename misleading flags, especially the current
  `clean_expired_metadata` behavior.
- Decide the desired long-term home for generic rewrite code:
  true `iceberg-datafusion` adapter vs generic delete-aware rewriter elsewhere.

### Deliverables

- short design note capturing the adapter decision
- issue / PR breakdown aligned with the phases below
- a reduced public API surface that no longer advertises semantics that do not
  exist

### Suggested PR Slices

1. Documentation-only scope reset:
   mark `datafusion` as local validation only and point reviewers to
   `iceberg-rust` as the main implementation target.
2. API-audit PR:
   remove, hide, or deprecate misleading builder knobs and rename mismatched
   cleanup flags.

### Exit Gate

- no additional feature work is landing against the old raw-`DataFile`
  compaction seam
- no misleading flag names remain unexplained

## Phase 1: Core Transaction And Snapshot Parity

### Objective

Make the low-level rewrite and snapshot machinery semantically credible before
higher-level actions depend on it.

### Tasks

- Implement `RewriteFilesAction::validate_from_snapshot` semantics.
- Implement `RewriteFilesAction::data_sequence_number` semantics.
- Validate rewrite commits against concurrent delete activity since the starting
  snapshot, not just against "file still present in current snapshot".
- Preserve correct file / data sequence semantics for rewritten outputs.
- Fix `SnapshotProducer::summary` so replace operations inherit totals from the
  correct parent snapshot.
- Review transaction refresh / retry semantics for destructive actions and make
  them explicit.

### Code Focus

- `iceberg-rust/crates/iceberg/src/transaction/rewrite_files.rs`
- `iceberg-rust/crates/iceberg/src/transaction/snapshot.rs`

### Deliverables

- a rewrite primitive that can be defended for v2/v3 tables
- summary bookkeeping that matches expected parent-snapshot inheritance
- documented retry / conflict semantics for rewrite-style commits

### Suggested PR Slices

1. `RewriteFilesAction` conflict validation and sequence semantics
2. snapshot summary bug fix plus focused metadata tests
3. retry / refresh parity pass for destructive transaction actions

### Exit Gate

- concurrent rewrite-vs-delete tests are passing
- replace-snapshot `total-*` summaries are correct
- the rewrite primitive is ready to be reused by manifest and data-file actions

## Phase 2: Safe Snapshot Expiry

### Objective

Bring `ExpireSnapshots` close to Java's safety model for refs, retention, and
cleanup ordering.

### Tasks

- Rework retained / expired snapshot computation around refs, branch ancestry,
  and table-property defaults:
  `history.expire.min-snapshots-to-keep`,
  `history.expire.max-snapshot-age-ms`,
  `history.expire.max-ref-age-ms`.
- Validate explicit snapshot-ID expiry against live refs before commit.
- Separate "remove snapshot references from metadata" from "physically delete
  files".
- Build the cleanup plan before deleting any manifest lists or manifests.
- Make the public API reflect the two cleanup concepts clearly:
  metadata-object pruning vs physical file deletion.

### Code Focus

- `iceberg-rust/crates/actions/src/expire_snapshots.rs`
- `iceberg-rust/crates/iceberg/src/spec/snapshot.rs`
- `iceberg-rust/crates/iceberg/src/spec/table_metadata.rs`

### Deliverables

- branch/tag-aware snapshot expiry
- cleanup ordering that cannot strand manifests or data files
- clearly named flags for logical vs physical cleanup behavior

### Suggested PR Slices

1. retention-model parity and explicit-ref validation
2. cleanup-plan-before-delete refactor
3. API rename / split for cleanup semantics

### Exit Gate

- referenced snapshots cannot be explicitly expired
- manifest-list cleanup ordering is regression-tested
- retention behavior on branched tables matches the intended Java-like model

## Phase 3: Safe Orphan Cleanup

### Objective

Make `RemoveOrphanFiles` conservative enough for real use and acceptable in
upstream review.

### Tasks

- Extend storage listing so orphan cleanup can see modification time without
  issuing an extra HEAD/stat per object when possible.
- Recommended shape:
  add `list_with_metadata()` or equivalent, returning a path plus
  `FileMetadata { size, last_modified }`, while keeping `list()` as a
  convenience wrapper.
- Enforce `older_than` using listing metadata.
- Implement URI normalization and mismatch controls:
  `equal_schemes`, `equal_authorities`, and clear prefix-mismatch behavior.
- Keep deletion conservative when paths cannot be normalized safely.

### Code Focus

- `iceberg-rust/crates/iceberg/src/io/file_io.rs`
- `iceberg-rust/crates/iceberg/src/io/storage/mod.rs`
- `iceberg-rust/crates/actions/src/remove_orphan_files.rs`

### Deliverables

- orphan cleanup that respects age guards
- path comparison behavior that works in mixed URI environments
- explicit mismatch policy instead of raw string comparison

### Suggested PR Slices

1. storage listing metadata support
2. `older_than` enforcement and conservative deletion rules
3. URI normalization controls and mismatch tests

### Exit Gate

- recent unreferenced files are not deleted
- mixed-scheme / mixed-authority cases behave predictably
- active-table deletion risk is materially reduced

## Phase 4: Rewrite Manifests Parity

### Objective

Move `RewriteManifests` from a prototype metadata rewrite to a Java-like
manifest maintenance action.

### Tasks

- Stop hand-building snapshots in the action layer.
- Add or reuse a shared snapshot-producing path for manifest-only rewrites.
- Rewrite manifests by content type so data manifests and delete manifests are
  not merged incorrectly.
- Respect each source manifest's actual `spec_id`.
- Pack output manifests toward the target size instead of always writing one
  replacement manifest.

### Code Focus

- `iceberg-rust/crates/actions/src/rewrite_manifests.rs`
- shared snapshot / transaction code in `iceberg-rust/crates/iceberg/src/transaction/`

### Deliverables

- manifest rewrite that behaves like an Iceberg action rather than a custom
  catalog update
- much less drift from shared sequence-number and summary behavior

### Suggested PR Slices

1. shared snapshot-path support for manifest-only rewrites
2. content-type and `spec_id` correctness
3. output shaping and mixed-spec tests

### Exit Gate

- delete manifests are preserved correctly
- mixed-spec tables rewrite safely
- manifest rewrite no longer bypasses shared commit machinery

## Phase 5: Rewrite Data Files Redesign

### Objective

Replace the current happy-path compaction prototype with a scan-task-aware
rewrite action that can be defended upstream.

### Tasks

- Replace the current `FileRewriter` contract with a richer rewrite-group
  object built from `TableScan::plan_files()`.
- Carry through:
  scan tasks, partition/spec context, target size, starting snapshot, and
  sequence-number strategy.
- Read rows through `ArrowReaderBuilder` or an equivalent Iceberg read path that
  applies equality and position deletes.
- Refine candidate selection to be size-focused and closer to Java's planner.
- Add an explicit abort / cleanup path for newly written outputs on any
  rewriter, apply, or commit failure.
- Revisit partial-progress behavior so cleanup and result accounting stay
  correct.
- Remove or finish the remaining knobs only after their semantics are wired
  through.

### Code Focus

- `iceberg-rust/crates/actions/src/rewrite_data_files.rs`
- `iceberg-rust/crates/iceberg/src/scan/mod.rs`
- `iceberg-rust/crates/iceberg/src/scan/task.rs`
- `iceberg-rust/crates/iceberg/src/arrow/reader.rs`

### Deliverables

- delete-aware compaction
- correct partition/spec handling for rewritten outputs
- commit-failure cleanup instead of leaked rewrite outputs

### Suggested PR Slices

1. planner refactor from manifest walking to scan-task planning
2. new rewrite-group and abortable rewrite-output interfaces
3. delete-aware execution path
4. Java-like candidate selection and partial-progress cleanup

### Exit Gate

- partitioned-table compaction works
- compaction with equality and position deletes works
- commit failures do not leak new data files

## Phase 6: DataFusion Boundary And Upstreaming Cleanup

### Objective

Make the ownership boundary easy to explain and stop the local `datafusion`
branch from carrying the upstream narrative.

### Tasks

- Resolve the adapter decision from Phase 0:
  either implement a real DataFusion-backed rewrite adapter that uses
  DataFusion planning/execution APIs, or move the generic rewrite path out of
  `iceberg-datafusion`.
- Keep `datafusion/datafusion/core/tests/iceberg_maintenance.rs` as a local
  harness only if it still adds value after `iceberg-rust` test coverage is
  expanded.
- If version skew between the external `datafusion` repo and `iceberg-datafusion`
  remains unavoidable, do not pretend they are a shared upstream story.
- Move any merge-target docs and acceptance criteria back to `iceberg-rust`.

### Deliverables

- a crate boundary that reviewers can understand quickly
- a local validation harness that is clearly optional and non-authoritative

### Suggested PR Slices

1. adapter-boundary change in `iceberg-rust`
2. `datafusion` harness cleanup and documentation update

### Exit Gate

- no reviewer has to guess why generic Parquet rewrite code lives in a
  DataFusion-specific crate
- the `datafusion` repo is no longer part of the primary upstreaming story

## Final Readiness Gate

The remediation should be treated as complete only when:

- the findings matrix is fully closed
- `iceberg-rust` carries the authoritative implementation and tests
- the `datafusion` repo is clearly a proving ground rather than a merge vehicle
- the remaining public API can be explained without caveats like
  "present but not really wired yet"

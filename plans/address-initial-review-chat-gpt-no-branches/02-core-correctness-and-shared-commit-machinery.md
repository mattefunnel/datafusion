# Core Correctness And Shared Commit Machinery

## Findings Addressed

- Finding 6: `RewriteFilesAction` lacks concurrent-delete safety semantics
- Finding 7: `SnapshotProducer::summary` inherits totals incorrectly
- Finding 15: transaction retry model needs a parity pass
- Supporting API cleanup for finding 11

## Goal

Make the shared `iceberg-rust` snapshot/transaction layer credible for
main-branch maintenance on v2/v3 tables before layering more action behavior on
top of it.

The key rule for this workstream is: **no action should need to hand-roll core
snapshot semantics because the shared machinery is too weak**.

## Target End State

After this workstream:

- `RewriteFilesAction` can validate rewrites against concurrent delete activity,
- `validate_from_snapshot` and `data_sequence_number` are either truly wired or
  removed/deprecated,
- snapshot summary totals inherit from the correct parent snapshot,
- retry behavior for maintenance actions is explicit and reviewable,
- later work on `RewriteManifests` and `RewriteDataFiles` can reuse the shared
  path instead of bypassing it.

## Primary Files

- `iceberg-rust/crates/iceberg/src/transaction/rewrite_files.rs`
- `iceberg-rust/crates/iceberg/src/transaction/snapshot.rs`
- `iceberg-rust/crates/iceberg/src/spec/snapshot_summary.rs`
- transaction retry code under `iceberg-rust/crates/iceberg/src/transaction/`

## Planned Changes

### 1. Make rewrite validation a real semantic check

`RewriteFilesAction` currently verifies only that the files-to-delete still
exist in the current snapshot. That catches double-compaction but not the more
important race: new row-level delete activity added after the rewrite's
starting point.

Planned work:

- Treat `validate_from_snapshot` as a required conflict horizon for rewrite
  operations created by `RewriteDataFiles`.
- Walk snapshots from the current head back to the supplied starting snapshot.
- Inspect delete manifests and delete files added since that point.
- Fail the rewrite if any newly added delete file can apply to a data file that
  the rewrite intends to replace.
- Keep the existing "all files-to-delete must still be present" validation as a
  second, simpler guard.

Implementation note:

- This should reuse Iceberg concepts already present in `scan` and delete-file
  handling instead of inventing rewrite-specific matching logic from scratch.
- The eventual design in `05-rewrite-data-files.md` depends on this action
  being able to reason about scan-task-era semantics, not just raw file paths.

### 2. Wire `data_sequence_number` and `use_starting_sequence_number`

The current code stores `data_sequence_number` and
`use_starting_sequence_number`, but the values do not materially shape commit
semantics yet.

Planned work:

- Add an explicit sequence-number strategy for rewrite commits.
- When `use_starting_sequence_number=true`, assign new data files the starting
  snapshot's data sequence number, matching Java's conflict-avoidance behavior.
- When `false`, use the normal commit-time sequence behavior.
- Thread the chosen sequence behavior through `RewriteFilesAction` and the
  manifest-entry creation path so the resulting snapshot metadata actually
  reflects the option.

If the full behavior cannot be landed in the same series, the API should be
degraded honestly:

- deprecate the knob,
- hide it from public builders,
- or hardcode the only supported behavior and document it.

### 3. Fix snapshot summary inheritance at the shared producer level

`SnapshotProducer::summary` currently looks up the wrong "previous snapshot"
when inheriting total counters. That bug will leak into every snapshot-producing
maintenance action if it is not fixed first.

Planned work:

- In `snapshot.rs`, inherit totals from the table's current/parent snapshot
  rather than trying to resolve through the new snapshot ID being created.
- Add replace-operation tests that verify `total-*` fields across rewrites.
- Re-run the same summary assertions for append/overwrite paths to ensure the
  shared fix does not regress other operations.

### 4. Audit transaction refresh/retry semantics for maintenance actions

The review suggests the current retry path may be too weak in contentious
update scenarios. The plan here is not to add retries everywhere; it is to make
the retry boundary correct.

Planned work:

- Inspect whether transaction retries reuse stale action results after metadata
  refresh.
- For destructive actions, avoid blind retry with stale precomputed manifests,
  stale delete validation, or stale file groups.
- If the shared transaction layer cannot safely retry a maintenance action,
  make the action fail fast and require a full replan from fresh metadata.
- Document which actions are retry-safe and which are replan-required.

The desired behavior is:

- metadata-only actions may be refresh-and-retry if their inputs remain valid,
- rewrite actions should revalidate or replan, not silently replay stale work.

### 5. Clean up misleading shared knobs

This workstream should also remove "stored but unused" shared fields once the
real semantics are known.

Candidates:

- `validate_from_snapshot`
- `data_sequence_number`
- any retry-related options that are not enforceable in the current core API

## Tests To Add

- concurrent delete-file addition versus rewrite conflict test
- rewrite with explicit `validate_from_snapshot` against a stale head
- sequence-number inheritance test for `use_starting_sequence_number=true`
- sequence-number default behavior test for `false`
- replace-operation summary totals test
- transaction refresh/retry test that proves stale rewrite state is not replayed

## Exit Criteria

This workstream is done when:

- rewrite commits reject concurrent delete races, not just missing files,
- sequence-number knobs either work or are removed/deprecated,
- snapshot summary totals are inherited from the correct parent snapshot,
- retry behavior is explicit enough that later action work does not need to
  bypass shared transaction code.

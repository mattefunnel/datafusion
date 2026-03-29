# Phase 1: Fix Core Primitives

Addresses findings 6, 7, and 11.

## Finding 6: RewriteFilesAction Lacks Concurrent-Delete Safety

### Problem

Java's `RewriteFiles` validates that no new delete files have been added to
the affected data files since a known starting snapshot. The Rust
`RewriteFilesAction` stores `validate_from_snapshot` and
`data_sequence_number` but they are marked `#[allow(dead_code)]` and unused.

The current validation only checks that files-to-delete still exist in the
current snapshot. That is necessary but not sufficient: a concurrent
`RowDelta` could add a position delete or equality delete file targeting one
of the data files being rewritten. If the rewrite commits without applying
that delete, the logically deleted rows reappear.

### File

`iceberg-rust/crates/iceberg/src/transaction/rewrite_files.rs`

### Changes

1. **Remove `#[allow(dead_code)]` from `starting_snapshot_id` and
   `data_sequence_number`.**

2. **Add a `validate_from_snapshot(snapshot_id: i64)` builder method** that
   sets the starting snapshot ID. The caller (typically `RewriteDataFiles`)
   records the snapshot it planned against and passes it here.

3. **Add a `data_sequence_number(seq: i64)` builder method** that sets the
   sequence number of the starting snapshot.

4. **Wire validation into `delete_entries()`:**

   After confirming all files-to-delete exist, add a second pass that checks
   for new delete files added since `data_sequence_number`. Concretely:

   - Walk all manifests in the current snapshot.
   - For each DELETE manifest entry whose `sequence_number >
     data_sequence_number`:
     - Check whether any of its referenced data files overlap with the
       files being rewritten.
     - If so, fail the commit with a conflict error indicating that delete
       files were added concurrently.

   This mirrors Java's `validateNoNewDeletesForDataFiles()` in
   `MergingSnapshotProducer`.

5. **Propagate starting snapshot from `RewriteDataFiles` action:**

   In `rewrite_data_files.rs`, when creating the transaction, pass the
   snapshot ID and sequence number that the planner used. This is the
   snapshot that was current when manifest walking began.

### Tests to Add

- `test_rewrite_files_detects_concurrent_delete`: Set up a table, plan a
  rewrite against snapshot S1, add a position delete file (creating S2),
  then attempt the rewrite commit. Expect a conflict error.

- `test_rewrite_files_succeeds_without_concurrent_delete`: Same setup but
  no intervening delete. Expect success.

- `test_rewrite_files_ignores_deletes_on_unrelated_files`: Add a delete
  file targeting a data file NOT in the rewrite set. Expect success.

---

## Finding 7: SnapshotProducer::summary Inherits Totals Incorrectly

### Problem

The summary logic in `SnapshotProducer` looks up the "previous snapshot"
using the new snapshot ID being created rather than the parent snapshot it
should inherit from. This produces wrong `total-*` summary fields for
replace operations.

### File

`iceberg-rust/crates/iceberg/src/transaction/snapshot.rs`

### Changes

1. **Fix the parent snapshot lookup in `summary()`.**

   The current code at approximately line 401-404 resolves the previous
   snapshot by `snapshot_id`. It should resolve by the parent snapshot ID
   instead (the current snapshot of the table before the new one is added).

   Concretely: use `table.metadata().current_snapshot()` or the explicit
   parent snapshot ID to find the snapshot whose summary totals should be
   inherited.

2. **Verify that `update_snapshot_summaries()` receives the correct
   previous summary** for the `Overwrite` / `Replace` operation path.

### Tests to Add

- `test_snapshot_summary_totals_after_replace`: Create a table with known
  file counts, perform a rewrite (replace operation), and verify that the
  resulting snapshot summary `total-data-files`, `total-records`, and
  `total-files-size` reflect the correct delta from the parent snapshot.

- `test_snapshot_summary_totals_after_append`: Verify that append
  operations still produce correct inherited totals (regression test).

---

## Finding 11: Dead or Misleading Knobs

### Problem

Several API surface fields look implemented but are functionally inert:

- `target_file_size_bytes` in `RewriteDataFiles` does not drive actual
  output file sizing in the current rewriter
- `use_starting_sequence_number` in `RewriteDataFiles` is stored but unused
- `validate_from_snapshot` and `data_sequence_number` in
  `RewriteFilesAction` are unused (addressed above in finding 6)

### Files

- `iceberg-rust/crates/actions/src/rewrite_data_files.rs`
- `iceberg-rust/crates/iceberg/src/transaction/rewrite_files.rs`

### Changes

For each inert knob, choose one of:

1. **Implement it** — if the semantics are clear and the work is bounded.
2. **Remove it** — if it cannot be meaningfully implemented yet.

Concrete decisions:

- **`target_file_size_bytes`**: Keep and wire through. Pass it to the
  `FileRewriter` via a config struct (see phase 4 for the redesigned
  rewriter interface). Until phase 4, add a `// TODO: wire to rewriter`
  comment and remove `#[allow(dead_code)]`.

- **`use_starting_sequence_number`**: Remove from the public API. The
  correct behavior (use starting sequence number for bin-pack, use new
  sequence number for sort) should be determined by the rewrite strategy,
  not a user-facing boolean. Re-introduce when sort/z-order strategies are
  added. For now, bin-pack always uses starting sequence number semantics,
  which is the safe default.

- **`validate_from_snapshot` and `data_sequence_number`**: Implement (see
  finding 6 above).

### Tests

No separate tests needed beyond the finding 6 tests and the phase 4
`FileRewriter` config tests.

---

## Suggested Commit Order

1. Fix `SnapshotProducer::summary` parent lookup (finding 7).
2. Wire `validate_from_snapshot` and `data_sequence_number` in
   `RewriteFilesAction` (finding 6).
3. Clean up dead knobs (finding 11).

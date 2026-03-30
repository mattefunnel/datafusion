# Phase 1: Fix Core Primitives

Addresses findings: **#6** (RewriteFilesAction concurrent-delete safety),
**#7** (SnapshotProducer summary bug), **#11** (dead/misleading knobs),
**#15** (transaction retry parity).

All changes in this phase are in `~/code/iceberg-rust/crates/iceberg/`.

## Prerequisites

None. This is the first phase.

## Task 1.1: Wire `validate_from_snapshot` in RewriteFilesAction

**Finding #6.** The `starting_snapshot_id` and `data_sequence_number` fields
exist but are marked `#[allow(dead_code)]` and unused.

**File:** `src/transaction/rewrite_files.rs`

**What to change:**

The current `delete_entries()` method validates that files-to-delete exist in
the *current* snapshot. That is necessary but insufficient. Java's
`RewriteFiles` additionally validates that no new delete files have been
added to the affected data files since `validate_from_snapshot`. Without
this, a concurrent `RowDelta` can add position/equality deletes to files
being compacted, and the rewrite will silently drop those deletes.

1. Remove `#[allow(dead_code)]` from `starting_snapshot_id` and
   `data_sequence_number`.

2. In `delete_entries()`, after confirming all files-to-delete are present,
   add a second validation pass:
   - If `starting_snapshot_id` is `Some(start_id)`, walk the snapshot log
     from the current snapshot back to `start_id`.
   - For each intermediate snapshot, check its manifests for delete files
     (position or equality) that reference any of the data files being
     rewritten.
   - If any such delete files exist with a sequence number greater than
     `data_sequence_number` (or the starting snapshot's sequence number if
     `data_sequence_number` is not set), the commit must fail with a
     conflict error.

3. In `RewriteDataFiles` (in `iceberg-actions`), set `validate_from_snapshot`
   to the current snapshot ID and `data_sequence_number` to the current
   snapshot's sequence number before calling `rewrite_files()`. This ensures
   that the safety window covers exactly the time between planning and
   committing.

**Java reference:** `org.apache.iceberg.RewriteFiles` —
`validateFromSnapshot()`, `validateNoConflictingDeletes()`, and the
interaction with `SnapshotProducer.validate()`.

**Tests to add:**

- `test_rewrite_files_fails_on_concurrent_delete`: Append files, start a
  rewrite, add a position delete to one of the files via a separate
  `RowDelta`, then try to commit the rewrite. Should fail with a conflict
  error.
- `test_rewrite_files_succeeds_when_no_concurrent_delete`: Same setup but
  without the intervening delete. Should succeed.

## Task 1.2: Fix SnapshotProducer::summary Parent Snapshot Lookup

**Finding #7.** At `src/transaction/snapshot.rs:401-404`, the summary method
looks up the previous snapshot using `self.snapshot_id` — the new snapshot
being created. This ID does not exist in metadata yet, so
`snapshot_by_id()` returns `None`, and `previous_snapshot` is always `None`.

**File:** `src/transaction/snapshot.rs`

**What to change:**

Replace the lookup logic. Instead of:

```rust
let previous_snapshot = table_metadata
    .snapshot_by_id(self.snapshot_id)       // new ID — not in metadata
    .and_then(|snapshot| snapshot.parent_snapshot_id())
    .and_then(|parent_id| table_metadata.snapshot_by_id(parent_id));
```

Use:

```rust
let previous_snapshot = table_metadata
    .current_snapshot_id()
    .and_then(|current_id| table_metadata.snapshot_by_id(current_id));
```

The "previous snapshot" for summary inheritance is the current snapshot at
the time of the commit — the one that will become the parent of the new
snapshot. That is `current_snapshot_id()`.

**Tests to add:**

- `test_replace_snapshot_inherits_summary_totals`: Append 100 rows across
  two commits. Then do a `rewrite_files()` that replaces one file with an
  identical file. Verify that the resulting snapshot's summary contains
  correct `total-records`, `total-data-files`, and `total-files-size` fields
  inherited from the parent.

## Task 1.3: Remove or Hide Inert API Knobs

**Finding #11.** Several knobs look implemented but are functionally inert.

**Files:**
- `iceberg-rust/crates/actions/src/rewrite_data_files.rs`
- `iceberg-rust/crates/iceberg/src/transaction/rewrite_files.rs`

**What to change:**

For each inert knob, choose one of: (a) implement it, (b) remove it from
the public API, or (c) mark it `#[doc(hidden)]` with a comment explaining it
is reserved for future use.

| Knob | Location | Disposition |
|------|----------|-------------|
| `target_file_size_bytes` | `RewriteDataFiles` | **Implement**: pass this value through to the `FileRewriter` via a new `RewriteContext` or by adding it to the `FileRewriter::rewrite_files` signature. Currently the rewriter reads the table property independently. |
| `use_starting_sequence_number` | `RewriteDataFiles` | **Remove** until Phase 4 (the redesign) can wire it properly. The current field is dead code. |
| `validate_from_snapshot` | `RewriteFilesAction` | **Implement** in Task 1.1 above. |
| `data_sequence_number` | `RewriteFilesAction` | **Implement** in Task 1.1 above. |

After this task, there should be zero `#[allow(dead_code)]` annotations on
public-facing fields in these files.

## Task 1.4: Transaction Retry Parity Review

**Finding #15.** The transaction retry model may be weaker than Java's in
some concurrent-update scenarios.

**File:** `src/transaction/mod.rs` (the `Transaction::commit` method and its
retry loop)

**What to review and potentially change:**

1. **Retry scope**: Java retries the entire action chain (refresh metadata,
   re-validate, re-plan manifests, re-commit). Verify that the Rust retry
   loop does the same — specifically that it re-calls
   `action.commit(table)` with the refreshed table, not a stale one.

2. **Conflict detection**: Java uses `CommitFailedException` to distinguish
   retryable conflicts from fatal errors. Verify that the Rust code
   correctly maps catalog `update_table` errors to retryable vs fatal.

3. **Backoff parameters**: The current implementation uses exponential
   backoff. Verify the defaults are reasonable (Java uses
   `base=250ms, max=5min, max_retries=4`). Document the chosen defaults in
   a doc comment on the retry configuration.

4. **Action re-evaluation**: After a retry, the table metadata has changed.
   Verify that actions that depend on snapshot state (like
   `RewriteFilesAction`) re-evaluate their validation against the refreshed
   metadata, not the original metadata.

This task is primarily a code review and documentation pass. If issues are
found, fix them. If the behavior is correct, add doc comments explaining the
retry semantics.

**Tests to add (if issues found):**

- `test_transaction_retries_on_concurrent_commit`: Two concurrent
  transactions on the same table; one should succeed and one should retry
  and succeed on the second attempt.

## Acceptance Criteria

- [ ] `validate_from_snapshot` and `data_sequence_number` are functional in `RewriteFilesAction`
- [ ] `SnapshotProducer::summary` correctly inherits from the parent snapshot
- [ ] No `#[allow(dead_code)]` on public API fields in the affected files
- [ ] Transaction retry behavior is documented and correct
- [ ] `cargo test -p iceberg` passes with all new tests
- [ ] `cargo clippy -p iceberg` passes with no warnings

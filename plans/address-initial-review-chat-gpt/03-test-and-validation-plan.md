# Test And Validation Plan

The review's central complaint is that the current tests mostly prove the happy
path on simple tables. This plan closes that gap by shifting coverage toward the
failure modes and semantics that upstream reviewers will care about.

## Testing Principles

- Do not use the end-to-end `datafusion` harness as the main proof of
  correctness.
- Put merge-blocking semantics tests next to the authoritative implementation in
  `iceberg-rust`.
- For destructive actions, require three kinds of coverage:
  happy path, safety / conflict path, and cleanup / abort path.
- Every public knob that survives the API audit must have at least one focused
  test showing it changes behavior.

## Test Scaffolding To Add

- A delete-heavy table fixture that can produce both equality-delete and
  position-delete scenarios against the same data files.
- A partition / spec-evolution fixture that creates non-default and mixed
  `spec_id` histories.
- A rewrite test double that writes output files and then fails, so abort-cleanup
  behavior can be verified directly.
- Conflict-injection helpers for rewrite-vs-delete and retry / refresh tests.
- File-listing fixtures with controllable mtimes and mixed URI forms for orphan
  cleanup tests.

## Coverage Matrix For Review Gaps

| Review gap | Suites to add or expand | Primary repo | Notes |
| --- | --- | --- | --- |
| Partitioned table compaction | `crates/actions/tests/rewrite_data_files_test.rs` | `iceberg-rust` | Must verify rewritten outputs preserve correct partition metadata. |
| Compaction with position deletes | `crates/actions/tests/rewrite_data_files_test.rs` | `iceberg-rust` | Must prove logically deleted rows are not reintroduced. |
| Compaction with equality deletes | `crates/actions/tests/rewrite_data_files_test.rs` | `iceberg-rust` | Must use the delete-aware reader path, not direct Parquet reads. |
| Rewrite behavior across spec evolution | `crates/actions/tests/rewrite_data_files_test.rs`, `rewrite_manifests_test.rs` | `iceberg-rust` | Covers mixed `spec_id` histories and non-default specs. |
| Rewrite behavior with non-default partition specs | `crates/actions/tests/rewrite_data_files_test.rs`, `rewrite_manifests_test.rs` | `iceberg-rust` | Needed for both data-file and manifest rewrites. |
| Branch/tag-aware snapshot expiry | `crates/actions/tests/expire_snapshots_test.rs` | `iceberg-rust` | Must cover explicit snapshot-ID expiry against live refs. |
| Orphan cleanup mtime guards | `crates/actions/tests/remove_orphan_files_test.rs` | `iceberg-rust` | Requires listing metadata support or an equivalent fixture. |
| URI normalization and prefix mismatch behavior | `crates/actions/tests/remove_orphan_files_test.rs` | `iceberg-rust` | Must cover `equal_schemes`, `equal_authorities`, and conservative mismatch handling. |
| Concurrent commit conflicts | `crates/iceberg/src/transaction/*` tests plus `rewrite_data_files_test.rs` | `iceberg-rust` | Rewrite-vs-delete and retry / refresh parity are both needed. |
| Abort cleanup after failed rewrite commit | `crates/actions/tests/rewrite_data_files_test.rs` | `iceberg-rust` | Must prove no new outputs leak on apply or commit failure. |

## Additional Coverage Needed Beyond The Explicit Review Gap List

| Area | Suites to add or expand | Why it matters |
| --- | --- | --- |
| Manifest-list cleanup ordering | `crates/actions/tests/expire_snapshots_test.rs` | Prevents the exact leak described in finding 2. |
| Snapshot summary inheritance | `crates/iceberg/src/transaction/snapshot.rs` tests | Catches finding 7 directly. |
| Dead-knob behavior | focused tests in each action suite | Prevents regressing back to inert public options. |
| Delete-manifest rewrite behavior | `crates/actions/tests/rewrite_manifests_test.rs` | Catches finding 5 directly. |
| DataFusion adapter semantics | `crates/integrations/datafusion` tests | Needed only if the crate remains a real DataFusion adapter. |
| `iceberg-datafusion` doctest/runtime mismatch | doctests or build checks in `iceberg-datafusion` | The review observed a doctest/runtime feature mismatch; fix it if the crate remains part of the validation story. |

## Phase Gates

### Phase 1 Gate: Core parity

- concurrent rewrite-vs-delete conflict tests
- starting-sequence-number tests
- snapshot summary inheritance tests
- retry / refresh conflict tests where destructive actions are involved

### Phase 2 Gate: Snapshot expiry

- branch/tag retention tests
- explicit snapshot-ID rejection when refs still point to the snapshot
- manifest-list cleanup-order regression test
- statistics and partition-statistics cleanup tests

### Phase 3 Gate: Orphan cleanup

- mtime guard tests
- `equal_schemes` and `equal_authorities` tests
- prefix-mismatch safety tests
- dry-run vs delete behavior tests

### Phase 4 Gate: Manifest rewrite

- data-manifest rewrite tests
- delete-manifest rewrite tests
- mixed-spec rewrite tests
- target-size output-shaping tests

### Phase 5 Gate: Data-file rewrite

- partitioned compaction tests
- position-delete compaction tests
- equality-delete compaction tests
- commit-failure cleanup tests
- Java-like candidate-selection tests

### Phase 6 Gate: DataFusion boundary

- if `iceberg-datafusion` remains real:
  adapter-specific tests should prove DataFusion planning/execution is actually
  in the loop
- if generic rewrite code moves elsewhere:
  `iceberg-datafusion` tests should narrow to true adapter behavior only
- `datafusion/datafusion/core/tests/iceberg_maintenance.rs` should remain
  optional validation, not the only end-to-end proof

## Validation Commands

These commands should be considered the minimum readiness checks after the
relevant phases land:

```bash
cd /Users/mattias.johansson/code/iceberg-rust
cargo test -p iceberg --lib
cargo test -p iceberg-actions
cargo test -p iceberg-datafusion
```

If `iceberg-datafusion` remains part of the supported validation path, add:

```bash
cd /Users/mattias.johansson/code/iceberg-rust
cargo test -p iceberg-datafusion --doc
```

For the local proving harness:

```bash
cd /Users/mattias.johansson/code/datafusion
cargo test -p datafusion --test iceberg_maintenance
```

## Readiness Bar

The implementation should not be considered review-ready until:

- the happy path and the failure path are both covered for each destructive
  action
- delete-aware compaction is proven on real scan tasks, not inferred from raw
  metadata
- cleanup operations are tested against recent files and mixed URI forms
- the local `datafusion` test passes only after the authoritative `iceberg-rust`
  suites already pass

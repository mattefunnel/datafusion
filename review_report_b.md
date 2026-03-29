# Review Report B

## Findings

### 1. Hard-coded sibling checkout dependencies make the DataFusion part non-mergeable

The plan in `docs/plans/2026-03-27-iceberg-maintenance-primitives.md` assumes that changes in this repo can depend on unpublished crates from a sibling checkout at `~/code/iceberg-rust`, for example by adding path dependencies from `datafusion` to `../../../iceberg-rust/crates/...` and by telling the implementer to verify the local directory layout.

That can work for local experimentation, but it is not a coherent upstream plan for `datafusion` itself. If the intended outcome is a mergeable change in this repo, the dependency story is missing. If the intended outcome is only a local two-repo prototype, the plan should say so explicitly and treat the `datafusion` changes as local-only.

### 2. `RemoveOrphanFiles` is planned in a way that can misidentify live files as orphaned

The design doc says `RemoveOrphanFiles` should preserve everything referenced from table metadata, including metadata history, and should honor the `older_than` safety window. The implementation plan in `docs/plans/2026-03-27-iceberg-maintenance-primitives.md` does not actually do that:

- It explicitly drops mtime filtering because `FileIO::list()` would only return paths.
- It only sketches collection of snapshot/manifests/data files plus the current metadata file.
- It does not include metadata history from `metadata_log()`.
- It does not include statistics files exposed by `statistics_iter()` and `partition_statistics_iter()`.

That is more than an implementation detail. It changes the safety properties of the operation and can cause still-referenced metadata or stats files to be treated as orphaned. Given the task text says unsupported pieces should be documented if they cannot be done, the plan should either:

- add the missing core support and keep the operation safe, or
- narrow the scope and document `RemoveOrphanFiles` as intentionally partial.

### 3. The implementation plan does not match the current `iceberg-rust` API surface

Several steps in `docs/plans/2026-03-27-iceberg-maintenance-primitives.md` will not compile against the current checkout of `iceberg-rust`. Examples:

- `MemoryCatalogBuilder::default().build().await` is used, but the current builder uses `load(...)`.
- `catalog.create_table(&ident, schema)` is used, but the current API takes `&NamespaceIdent` plus `TableCreation`.
- `self.table.new_transaction()` is used, but the current pattern is `Transaction::new(&table)`.
- `table.metadata().refs()` is used, but there is no public `refs()` accessor on current `TableMetadata`.
- `iceberg::spec::Manifest::try_from_avro_bytes(...)` is called from `iceberg-actions`, but that helper is crate-private today.

This is a hard blocker for execution. The plan needs a re-baseline pass against the actual checked-out APIs before it can be considered implementation-ready.

### 4. `ExpireSnapshots` is only partially aligned with the stated behavior

`TASK.md` asks for behavior equivalent to the Spark maintenance flow, and the design doc claims Java-compatible retention semantics. The implementation plan for `ExpireSnapshots` falls short of that in two ways:

- It models retention around ref heads, current ancestry, and `older_than`, but does not fully account for branch/tag retention defaults described in the design doc.
- It exposes `deleted_statistics_files_count` in the result but the planned algorithm never actually collects or deletes statistics files.

This creates a mismatch between claimed behavior and actual planned behavior. Either the implementation scope needs to be reduced in the docs, or the missing retention/statistics handling needs to be added.

### 5. `RewriteDataFiles` no longer matches the design and likely skips valid rewrite groups

The design doc says rewrite groups are selected when files are too small, too large, or there are enough input files to justify a rewrite. The implementation plan instead filters each partition down to only out-of-range files first and only then checks `min_input_files`.

That changes the selection semantics and can skip groups that should be compacted under the design. The same section also drops parts of the design surface:

- `remove_dangling_deletes` exists in the design but not the implementation plan.
- `removed_delete_files_count` exists in the design result type but not the implementation plan result type.

This section needs to be reconciled before implementation starts, otherwise the review target is unclear.

### 6. The two plan documents disagree on where the main validation lives

The design doc at `docs/plans/2026-03-27-iceberg-maintenance-primitives-design.md` says the ported Java-style tests live under `datafusion/datafusion/core/tests/iceberg_maintenance/`. The implementation plan instead places the action-level tests in `iceberg-rust/crates/actions/tests/` and adds only one end-to-end test in `datafusion`.

Those are materially different test strategies. One may be better than the other, but they should not both be presented as the plan. The acceptance criteria should be unified into one approach.

## Task Coherence

`TASK.md` is mostly coherent. The goal is clear:

- port the needed maintenance primitives into `iceberg-rust`
- add typed Rust entry points rather than SQL entry points
- add a DataFusion-side integration test that mirrors `MaintenanceSingle.scala`
- document anything that cannot reasonably be implemented

Two areas remain underspecified:

1. The Spark reference uses real time-based cutoffs for snapshot expiry and orphan cleanup. A fresh test table will not naturally exercise those code paths unless the test controls snapshot timestamps and file ages, or intentionally changes the parameters.
2. The task does not say whether the result is meant to be an upstreamable change in `datafusion`, a local two-repo prototype, or both. That matters because the current plan assumes local sibling path dependencies.

## Overall Assessment

The task itself is directionally coherent, but the current plans are not yet execution-ready.

The biggest issues are:

- the `datafusion` dependency story is local-only and not stated as such
- the `RemoveOrphanFiles` plan weakens safety in important ways
- multiple implementation snippets are written against APIs that do not exist in the current `iceberg-rust` checkout
- the two plan documents disagree on scope and test placement

Before implementation starts, the plans should be revised against the current codebases and reduced to one consistent set of acceptance criteria.

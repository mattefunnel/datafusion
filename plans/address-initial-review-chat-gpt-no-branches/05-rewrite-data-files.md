# RewriteDataFiles

## Findings Addressed

- Finding 1: the compaction abstraction is too low-level
- Finding 8: rewritten output files are not cleaned up on commit failure
- Finding 12: planning is done from manifests instead of scan planning
- Finding 13: candidate selection is broader than Java's planner
- Supporting fixes for findings 10 and 11
- Reviewer-surprise items:
  - compaction works on `DataFile` instead of `FileScanTask`
  - `DataFusionFileRewriter` does not really use DataFusion

## Goal

Redesign compaction so that it rewrites the logical rows represented by scan
tasks, not just the bytes of raw Parquet files.

For this plan, "correct enough to upstream" means:

- delete files are applied correctly,
- partition/spec context is preserved,
- file grouping looks like Iceberg compaction rather than an ad hoc manifest
  walk,
- failed commits clean up newly written files,
- the public API no longer promises behavior that is not implemented.

## Primary Files

- `iceberg-rust/crates/actions/src/rewrite_data_files.rs`
- `iceberg-rust/crates/integrations/datafusion/src/actions/datafusion_file_rewriter.rs`
- `iceberg-rust/crates/iceberg/src/scan/mod.rs`
- `iceberg-rust/crates/iceberg/src/scan/task.rs`
- `iceberg-rust/crates/iceberg/src/arrow/reader.rs`
- `iceberg-rust/crates/iceberg/src/transaction/rewrite_files.rs`
- local validation test in `datafusion/datafusion/core/tests/iceberg_maintenance.rs`

## Planned Changes

### 1. Replace the rewrite boundary with a scan-task-aware API

The current trait is too lossy:

```rust
async fn rewrite_files(&self, table: &Table, group: Vec<DataFile>) -> Result<Vec<DataFile>>;
```

That must be replaced with an abstraction that carries the information a
rewriter actually needs.

Planned direction:

```rust
pub struct RewriteFileGroup {
    pub starting_snapshot_id: i64,
    pub tasks: Vec<FileScanTask>,
    pub target_file_size_bytes: u64,
    pub use_starting_sequence_number: bool,
    pub partition: Option<Struct>,
    pub partition_spec: Option<Arc<PartitionSpec>>,
}

pub struct RewriteOutput {
    pub new_data_files: Vec<DataFile>,
    pub created_paths: Vec<String>,
}
```

The exact shape can change, but the new boundary must carry:

- scan tasks,
- delete-file context,
- partition/spec context,
- target file size,
- starting snapshot / sequence strategy.

### 2. Plan from `TableScan::plan_files()`

Compaction planning should stop walking manifests directly as its primary input.

Planned work:

- start from `TableScan::plan_files()` or a small specialized planner built on
  the same machinery,
- group planned `FileScanTask`s by partition/spec context,
- derive rewrite groups from tasks, not manifest entries,
- keep raw-manifest traversal only where it is unavoidable for narrow metadata
  checks.

This aligns compaction with the existing Iceberg scan model and gives the
rewriter delete-aware inputs for free.

### 3. Use Iceberg's delete-aware read path

For bin-pack compaction, the simplest correct read path is Iceberg's own Arrow
reader over scan tasks.

Planned work:

- use `ArrowReaderBuilder` plus `FileScanTask` streams for the default
  bin-pack implementation,
- ensure both position deletes and equality deletes are applied,
- avoid direct raw-Parquet reads that bypass Iceberg delete handling.

Implication:

- the current direct Parquet loop should either move into a generic
  engine-neutral rewriter outside the DataFusion crate, or be replaced with a
  true DataFusion-backed path that still starts from scan-task semantics.

### 4. Preserve partition and spec context in output files

The current `partition_key = None` path is not acceptable for partitioned
tables.

Planned work:

- carry the group's partition/spec context into the writer construction path,
- ensure output `DataFile` metadata matches the rewritten partition,
- add explicit tests for partitioned tables and spec-evolved tables.

### 5. Make target file size and group sizing real

The plan must eliminate knobs that look implemented but do not drive real
behavior.

Planned work:

- pass `target_file_size_bytes` into the actual writer/file-rolling path,
- keep `max_file_group_size_bytes` as a planner constraint,
- ensure the reported output behavior matches the configured target size,
- either implement or remove any size-related setting that still does nothing.

### 6. Narrow candidate selection to Java-like heuristics

The current rule "rewrite all files in a partition once the count threshold is
hit" is broader than Java's planner and will create review churn.

Planned work:

- mirror Java's size-first candidate selection more closely,
- keep already-good files out of rewrites unless they are needed to form a
  legitimate rewrite group,
- leave delete-count-based selection as a documented future extension if it is
  not ready in the first safe version.

This should reduce unnecessary churn and make the planner's choices easier to
explain.

### 7. Add explicit abort cleanup

Compaction writes new files before the metadata commit. Those files must be
cleaned up if the commit fails.

Planned work:

- have the rewrite path return enough information to delete staged output on
  failure,
- run abort cleanup on:
  - metadata commit failure,
  - partial-progress group failure after files were already written,
  - validation failure after file creation but before commit
- add best-effort cleanup logging/metrics so failures are visible even if
  cleanup itself partially fails.

For example, the trait may need an explicit abort hook:

```rust
#[async_trait]
pub trait FileRewriter {
    async fn rewrite_group(&self, table: &Table, group: &RewriteFileGroup) -> Result<RewriteOutput>;
    async fn abort(&self, table: &Table, output: &RewriteOutput) -> Result<()>;
}
```

The exact API is less important than making abort semantics first-class.

### 8. Clean up misleading public knobs

This workstream should leave no compaction knob in a "stored but inert" state.

Candidates:

- `target_file_size_bytes`
- `use_starting_sequence_number`
- `partial_progress` if abort/revalidation semantics are not robust enough
- result fields such as `removed_delete_files_count` if the implementation does
  not yet perform delete-file cleanup

Each one must end in one of four states:

- fully implemented,
- renamed to match actual behavior,
- deprecated,
- hidden from the public builder.

## Tests To Add

- partitioned-table compaction test
- position-delete compaction test
- equality-delete compaction test
- spec-evolution / non-default-spec compaction test
- candidate-selection regression test that proves already-good files are left
  alone
- target-file-size wiring test
- commit-failure abort-cleanup test
- partial-progress cleanup test if that mode remains public

## Dependencies

This workstream depends on:

- `02-core-correctness-and-shared-commit-machinery.md` for conflict validation
  and sequence semantics
- `06-datafusion-boundary-and-upstreaming.md` for the final placement of the
  default bin-pack rewriter

## Exit Criteria

This workstream is done when:

- rewrites are driven by `FileScanTask`-aware inputs,
- delete files are applied during read,
- partition/spec metadata is preserved,
- planner heuristics no longer rewrite healthy files too eagerly,
- commit failures do not leak output files,
- the resulting API no longer advertises behavior that the implementation does
  not provide.

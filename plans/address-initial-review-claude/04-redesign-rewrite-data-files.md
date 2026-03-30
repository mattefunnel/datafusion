# Phase 4: Redesign RewriteDataFiles

Addresses findings: **#1** (compaction abstraction too low-level), **#8**
(no commit-failure cleanup), **#12** (plans from manifests instead of scan),
**#13** (candidate selection broader than Java).

This is the largest and most important phase. Changes span
`~/code/iceberg-rust/crates/actions/`, `~/code/iceberg-rust/crates/iceberg/`,
and `~/code/iceberg-rust/crates/integrations/datafusion/`.

## Prerequisites

- Phase 1 (core primitives): `RewriteFilesAction` with concurrent-delete
  safety and correct summary inheritance.
- Phase 1, Task 1.3: `target_file_size_bytes` passed through to the
  rewriter.

## Current State

The `FileRewriter` trait signature is:

```rust
async fn rewrite_files(&self, table: &Table, group: Vec<DataFile>) -> Result<Vec<DataFile>>;
```

This operates on raw `DataFile`s, losing:
- Delete files (position and equality) that apply to these data files
- Partition context (the rewriter writes with `partition_key = None`)
- Sequence number context needed for correct delete application
- Target file size from the action's configuration

The planner walks manifests directly (`rewrite_data_files.rs:167-211`)
instead of using `TableScan::plan_files()`.

## Task 4.1: Design the Rewrite File Group Abstraction

**Finding #1.** The rewrite unit must be richer than `Vec<DataFile>`.

**New type in `crates/actions/src/rewrite_data_files.rs`:**

```rust
/// A group of files to be rewritten together. Carries all the context
/// the FileRewriter needs to produce correct output.
pub struct RewriteFileGroup {
    /// The data files to compact.
    pub data_files: Vec<DataFile>,

    /// Delete files (position + equality) that apply to the data files
    /// in this group. The rewriter MUST apply these deletes during
    /// rewrite so that logically deleted rows are not reintroduced.
    pub delete_files: Vec<FileScanTaskDeleteFile>,

    /// The partition value shared by all files in this group.
    pub partition: Struct,

    /// The partition spec under which these files were written.
    pub spec_id: i32,

    /// The target output file size in bytes.
    pub target_file_size_bytes: u64,

    /// The data sequence number of the starting snapshot, used for
    /// correct delete application ordering.
    pub starting_sequence_number: i64,
}
```

`FileScanTaskDeleteFile` already exists in `crates/iceberg/src/scan/task.rs`
and contains the delete file path, content type, and record count.

## Task 4.2: Redesign the FileRewriter Trait

**Finding #1.** Change the trait to accept `RewriteFileGroup` instead of
`Vec<DataFile>`.

**File:** `crates/actions/src/rewrite_data_files.rs`

**New signature:**

```rust
#[async_trait]
pub trait FileRewriter: Send + Sync {
    /// Rewrite a group of data files, applying any associated delete
    /// files to produce correct, compacted output.
    async fn rewrite_files(
        &self,
        table: &Table,
        group: RewriteFileGroup,
    ) -> Result<Vec<DataFile>>;
}
```

This is a breaking change to the trait. All implementations must be updated.

## Task 4.3: Use Scan Planning Instead of Manual Manifest Walking

**Finding #12.** Replace the manual manifest-walking code
(`rewrite_data_files.rs:167-211`) with `TableScan::plan_files()`.

**File:** `crates/actions/src/rewrite_data_files.rs`

**What to change:**

Replace the `execute()` method's file collection logic:

```rust
// OLD: manually walk manifests
let manifest_list = current_snapshot.load_manifest_list(...).await?;
for manifest_file in manifest_list.entries() { ... }

// NEW: use scan planning
let scan = self.table.scan()
    .snapshot_id(current_snapshot.snapshot_id())
    .build()?;
let mut task_stream = scan.plan_files().await?;

let mut partition_tasks: HashMap<Struct, Vec<FileScanTask>> = HashMap::new();
while let Some(task_result) = task_stream.next().await {
    let task = task_result?;
    let partition = task.partition.clone();
    partition_tasks.entry(partition).or_default().push(task);
}
```

Benefits:
- `FileScanTask` already carries delete files, partition context, schema,
  and spec information.
- The scan machinery handles manifest-entry deduplication, status filtering,
  and delete-file association.
- Less code to maintain.

**Important:** `TableScan::plan_files()` returns `FileScanTask` which
represents a scan range, not necessarily a whole file. For compaction, we
want whole files. Verify that without row-range filters, each `FileScanTask`
corresponds to a complete data file. If not, group tasks by `data_file_path`
before building `RewriteFileGroup`s.

## Task 4.4: Tighten Candidate Selection

**Finding #13.** The current selection at `select_candidates()` (line
245-258) rewrites ALL files in a partition when the partition has
`>= min_input_files` files, even if most files are already well-sized.

**File:** `crates/actions/src/rewrite_data_files.rs`

**What to change:**

Align with Java's bin-pack strategy:

1. **Size-based selection first**: Select files that are undersized
   (< `min_file_size_bytes`) or oversized (> `max_file_size_bytes`).

2. **File-count threshold check**: Only if the number of *undersized* files
   in the partition meets `min_input_files`, include them.

3. **Do not include well-sized files** unless they would improve the overall
   partition layout (e.g., combining two half-sized files into one
   full-sized file).

4. **Cost-benefit filter**: Only rewrite a group if the expected output is
   meaningfully different from the input. For example, skip if the group
   would produce the same number of files.

**Java reference:**
`org.apache.iceberg.actions.BinPackStrategy.selectFilesToRewrite()` — it
computes a "split size" and only selects files that would benefit from
merging based on size distribution.

## Task 4.5: Update DataFusionFileRewriter

**Finding #1 (implementation).** The `DataFusionFileRewriter` currently
reads parquet directly and writes with `partition_key = None`.

**File:**
`crates/integrations/datafusion/src/actions/datafusion_file_rewriter.rs`

**What to change:**

1. Update to accept `RewriteFileGroup` instead of `Vec<DataFile>`.

2. **Apply delete files**: Use iceberg-rust's `ArrowReaderBuilder` (from
   `crates/iceberg/src/arrow/reader.rs`) instead of raw
   `ParquetRecordBatchReaderBuilder`. The `ArrowReaderBuilder` already
   handles delete-file application when provided with `FileScanTask`.

   The flow becomes:
   - For each data file in the group, construct a `FileScanTask` (or use
     the one from the group) that includes the associated delete files.
   - Use `ArrowReaderBuilder` to produce a record batch stream with
     deletes applied.
   - Feed the stream to the iceberg writer stack.

3. **Preserve partition context**: Pass `group.partition` as the
   `partition_key` to the `DataFileWriterBuilder`.

4. **Respect target file size**: Use `group.target_file_size_bytes` to
   configure the `RollingFileWriterBuilder` instead of reading from table
   properties independently.

**Alternative for this phase:** If wiring through `ArrowReaderBuilder` with
delete application is complex, a staged approach is acceptable:
- Phase 4a: Change the trait signature and pass delete files through.
- Phase 4b: Actually implement delete application in the rewriter.

But the trait change and partition-context fix should happen together.

## Task 4.6: Add Commit-Failure Cleanup

**Finding #8.** The rewrite path writes new output files before the metadata
commit, but does not clean them up if the commit fails.

**File:** `crates/actions/src/rewrite_data_files.rs`

**What to change:**

1. After rewriting files but before committing, collect the paths of all
   newly written output files.

2. Wrap the commit in error handling:

   ```rust
   match tx.commit(self.catalog).await {
       Ok(table) => Ok(result),
       Err(e) => {
           // Best-effort cleanup of output files
           for new_file in &all_files_to_add {
               let _ = self.table.file_io().delete(new_file.file_path()).await;
           }
           Err(e)
       }
   }
   ```

3. For partial-progress mode, cleanup is per-group: if a group's commit
   fails, delete that group's output files.

**Important:** The cleanup is best-effort (note the `let _ =` on delete).
If cleanup itself fails, the files become orphans that `RemoveOrphanFiles`
will eventually clean up. This matches Java's behavior.

**Tests to add:**

- `test_rewrite_cleanup_on_commit_failure`: Mock or force a commit failure
  (e.g., by modifying the table between rewrite and commit to trigger a
  conflict that exhausts retries). Verify that the newly written output
  files are deleted.

## Task 4.7: Update Integration Test

**File:** `~/code/datafusion/datafusion/core/tests/iceberg_maintenance.rs`

The integration test defines an inline `ParquetFileRewriter`. After the
`FileRewriter` trait changes, this inline implementation must be updated to
accept `RewriteFileGroup` and use the partition and delete context.

For the integration test's purposes (simple unpartitioned tables without
deletes), the implementation can ignore delete files and pass partition
through, but the signature must match.

## All Tests to Add

- `test_compaction_with_position_deletes`: Write data files, add position
  deletes, compact. Verify deleted rows do not appear in output.
- `test_compaction_with_equality_deletes`: Same with equality deletes.
- `test_compaction_preserves_partition`: Compact a partitioned table. Verify
  output files have correct partition values in their metadata.
- `test_compaction_via_scan_planning`: Verify the planner uses scan-based
  planning (can be validated indirectly by checking that delete files are
  included in the rewrite groups).
- `test_candidate_selection_skips_well_sized`: Create a partition with one
  512MB file and three 1KB files. With `min_input_files=5`, verify only
  the undersized files are candidates.
- `test_rewrite_cleanup_on_commit_failure`: As described in Task 4.6.
- `test_compaction_across_spec_evolution`: Evolve partition spec, add data
  under both specs, compact. Verify each spec's files are handled correctly.

## Acceptance Criteria

- [ ] `FileRewriter` trait accepts `RewriteFileGroup` with delete files, partition, and sizing context
- [ ] `RewriteDataFiles` uses `TableScan::plan_files()` for file discovery
- [ ] `DataFusionFileRewriter` uses `ArrowReaderBuilder` (or equivalent) for delete-aware reads
- [ ] `DataFusionFileRewriter` passes partition context to the writer
- [ ] Candidate selection does not rewrite already-well-sized files unnecessarily
- [ ] Newly written files are cleaned up on commit failure
- [ ] The DataFusion integration test compiles and passes with the new trait
- [ ] `cargo test -p iceberg-actions` passes with all new tests
- [ ] `cargo test -p iceberg-datafusion` passes
- [ ] `cargo clippy` passes with no warnings

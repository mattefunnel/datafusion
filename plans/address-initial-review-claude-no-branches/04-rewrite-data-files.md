# Phase 4: Redesign RewriteDataFiles

Addresses findings 1, 8, 12, and 13. This is the largest and most
architecturally significant phase.

## Finding 1: Compaction Abstraction Too Low-Level

### Problem

`RewriteDataFiles` plans work as raw `DataFile`s and the `FileRewriter`
trait takes `Vec<DataFile>`. This loses:

- Position delete files associated with each data file.
- Equality delete files with sequence-number context.
- Partition and spec context for the rewrite.
- Any information needed for correct delete application.

The `DataFusionFileRewriter` makes this concrete: it reads Parquet directly
(not through Iceberg's `ArrowReaderBuilder`), bypasses delete-file
application, and writes with `partition_key = None`.

Consequences: compaction can reintroduce logically deleted rows and produce
incorrect partition metadata.

### Changes

#### 4.1 Define a richer rewrite unit

Replace the `FileRewriter` trait's input from `Vec<DataFile>` to a type
closer to `FileScanTask` that carries delete context.

**New types** (in `iceberg-rust/crates/actions/src/rewrite_data_files.rs`
or a shared module):

```rust
/// A group of files to be rewritten together.
pub struct RewriteFileGroup {
    /// The scan tasks for the files in this group.
    /// Each task carries the data file, its associated delete files,
    /// and partition/spec context.
    pub tasks: Vec<FileScanTask>,
    /// Target output file size in bytes.
    pub target_file_size_bytes: u64,
    /// The partition spec for this group's files.
    pub partition_spec: Arc<PartitionSpec>,
    /// The partition value shared by all files in this group.
    pub partition_value: Option<Struct>,
}
```

**Updated FileRewriter trait:**

```rust
#[async_trait]
pub trait FileRewriter: Send + Sync {
    /// Rewrite a group of files, applying deletes and producing
    /// compacted output files.
    async fn rewrite(
        &self,
        table: &Table,
        group: RewriteFileGroup,
    ) -> Result<Vec<DataFile>>;
}
```

This gives the rewriter everything it needs:
- `FileScanTask::deletes` for delete-file application.
- `partition_spec` and `partition_value` for correct output metadata.
- `target_file_size_bytes` for output sizing.

#### 4.2 Use scan planning instead of manifest walking (Finding 12)

Replace the current manual manifest walk with `TableScan::plan_files()` or
equivalent.

**Current flow:**
1. Load manifest list.
2. Walk each DATA manifest.
3. Collect ALIVE `DataFile` entries.
4. Group by partition.

**New flow:**
1. Create a `TableScan` against the current snapshot.
2. Call `plan_files()` to get `FileScanTask` objects.
3. Each `FileScanTask` already carries:
   - The data file.
   - Associated delete files (position and equality).
   - Schema, partition, predicate context.
4. Group tasks by partition value.

This is less code, more correct, and aligned with how Iceberg expects
engines to interact with tables.

**Note:** Verify that `plan_files()` returns tasks for ALL files in the
table (not just files matching a predicate) when no filter is set. If a
full-table scan is needed, ensure no predicate is applied to the scan
builder.

#### 4.3 Fix candidate selection (Finding 13)

**Current behavior:** Once a partition has `>= min_input_files` files, ALL
files in that partition become candidates, even appropriately-sized ones.

**Correct behavior:** Only files that are actually undersized (or oversized)
should be candidates. Appropriately-sized files should be left alone even
in partitions with many small files.

**Change the selection logic:**

```
For each partition:
  small_files = files where size < min_file_size_bytes
  large_files = files where size > max_file_size_bytes
  candidates = small_files + large_files

  if candidates.len() < min_input_files:
    skip this partition (not worth rewriting)
```

This matches Java's bin-pack planner, which selects files based on size
deviation from target, not partition membership.

#### 4.4 Bin-pack grouping with target file size

Update the bin-pack grouping to use `target_file_size_bytes` as the
output target:

- Each group should aim to produce files close to `target_file_size_bytes`.
- Group total input size should not exceed `max_file_group_size_bytes`.
- Within each group, the rewriter decides how many output files to produce
  based on `target_file_size_bytes`.

Wire `target_file_size_bytes` through `RewriteFileGroup` so the rewriter
can use it. This addresses the part of finding 11 about
`target_file_size_bytes` being inert.

#### 4.5 Update DataFusionFileRewriter (and inline ParquetFileRewriter)

Both the `DataFusionFileRewriter` in `iceberg-rust/crates/integrations/
datafusion/` and the inline `ParquetFileRewriter` in the datafusion
integration test need to be updated for the new trait.

**Key changes for both:**

1. **Read through Iceberg's `ArrowReaderBuilder`** instead of raw Parquet
   reader. `ArrowReaderBuilder` applies delete files automatically (both
   position and equality deletes).

   ```rust
   let reader = ArrowReaderBuilder::new(file_io, task).build().await?;
   // reader yields only live rows, with deletes applied
   ```

2. **Set the correct partition key** on the writer based on
   `group.partition_value` instead of `None`.

3. **Respect `target_file_size_bytes`** from the group when configuring the
   `RollingFileWriter`.

**Decision on DataFusionFileRewriter location** is deferred to phase 5.
For now, update it in place.

#### 4.6 Propagate planning snapshot for conflict validation

When `RewriteDataFiles` starts planning (creating the scan), record the
current snapshot ID and its sequence number. Pass these to
`RewriteFilesAction` via `validate_from_snapshot()` and
`data_sequence_number()` (implemented in phase 1).

This closes the loop: the rewrite commits only if no concurrent deletes
have been added since the snapshot it planned against.

---

## Finding 8: Output Files Not Cleaned on Commit Failure

### Problem

The rewrite path writes new output files before the metadata commit. If the
commit fails (e.g., due to a conflict detected by the validation from phase
1), those output files are orphaned. The current code does not clean them up.

Java's implementation has explicit abort/cleanup behavior.

### Changes

1. **Track output file paths during rewrite.**

   Before committing, accumulate the paths of all newly written files in a
   `Vec<String>`.

2. **On commit failure, attempt cleanup.**

   If the transaction commit fails (any error), iterate over the tracked
   output files and delete them via `FileIO::delete()`. Log but do not fail
   on individual delete errors (best-effort cleanup).

   ```rust
   match transaction.commit().await {
       Ok(table) => Ok(table),
       Err(e) => {
           for path in &output_file_paths {
               if let Err(del_err) = file_io.delete(path).await {
                   log::warn!("Failed to clean up {}: {}", path, del_err);
               }
           }
           Err(e)
       }
   }
   ```

3. **For partial-progress mode:** Each group commit independently tracks
   its own output files and cleans up on per-group failure.

### Tests to Add

- `test_rewrite_cleans_output_on_commit_failure`: Write output files, then
  force a commit failure (e.g., by modifying the table concurrently).
  Verify that output files are deleted.

- `test_rewrite_cleanup_is_best_effort`: Force a commit failure where one
  cleanup delete also fails. Verify the operation returns the commit error,
  not the cleanup error.

---

## Integration Test Updates

The end-to-end test in `datafusion/datafusion/core/tests/
iceberg_maintenance.rs` needs to be updated:

1. **Update the inline `ParquetFileRewriter`** to implement the new
   `FileRewriter` trait signature.

2. **Use `ArrowReaderBuilder`** for reading instead of raw Parquet.

3. **Add a test case with delete files:** Create a table, append data, add
   a position delete file, then compact. Verify that:
   - The deleted row does not appear in the compacted output.
   - The delete file is no longer needed after compaction.

4. **Add a test case with partitioned data:** Create a partitioned table,
   write data to multiple partitions, compact, and verify partition metadata
   is correct.

---

## Suggested Commit Order

1. Define `RewriteFileGroup` and update `FileRewriter` trait (4.1).
2. Replace manifest walking with scan planning (4.2).
3. Fix candidate selection logic (4.3).
4. Wire `target_file_size_bytes` through grouping (4.4).
5. Update `DataFusionFileRewriter` and `ParquetFileRewriter` for new trait,
   including `ArrowReaderBuilder` and partition keys (4.5).
6. Propagate planning snapshot for conflict validation (4.6).
7. Add commit-failure cleanup (finding 8).
8. Update integration test (new trait, delete test, partition test).

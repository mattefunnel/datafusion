# Phase 3: Rework RewriteManifests

Addresses findings 5 and 14.

## Finding 5: RewriteManifests Not Spec-Safe for General Tables

### Problem

The current implementation treats all selected manifests as mergeable into a
single new data manifest using the default partition spec. This breaks on:

- Tables with DELETE manifests (they get merged with data manifests or
  ignored incorrectly).
- Tables with non-default partition specs (the merged manifest gets the
  wrong spec ID).
- The commit path, which hand-builds a snapshot instead of using shared
  snapshot-production logic.

### File

`iceberg-rust/crates/actions/src/rewrite_manifests.rs`

### Changes

#### 3.1 Separate data manifests from delete manifests

1. **Partition the manifest list by content type.**

   When loading the current snapshot's manifest list, split manifests into
   two groups:
   - `data_manifests: Vec<ManifestFile>` (content = Data)
   - `delete_manifests: Vec<ManifestFile>` (content = Deletes)

2. **Process each group independently.**

   Data manifests are candidates for merging with other data manifests.
   Delete manifests are candidates for merging with other delete manifests.
   Never merge across content types.

   The existing "small manifest" selection logic applies within each group
   separately.

3. **Write merged manifests with the correct content type.**

   When writing a merged manifest, preserve the content type of the source
   manifests. The current `ManifestWriter` already accepts a content type
   parameter; this is about making sure the merge logic passes it correctly.

#### 3.2 Respect the source manifest's partition spec

4. **Group candidates by `spec_id` before merging.**

   Manifests with different `spec_id` values cannot be merged. After
   splitting by content type, further group by `spec_id`. Each group is
   merged independently.

   ```
   manifest list
     -> split by content type (data vs delete)
       -> split by spec_id
         -> select "small" manifests within each (content, spec) group
           -> merge within group
   ```

5. **Write merged manifests with the correct `spec_id`.**

   The merged manifest must carry the `spec_id` of its source manifests.
   The current code uses the table's default spec; change it to use the
   group's spec.

#### 3.3 Output shaping (Finding 14)

6. **Produce multiple output manifests when the merged result would exceed
   target size.**

   The current code always produces a single merged manifest per group.
   Java uses target manifest sizing to determine the output count:

   ```
   target_count = ceil(total_entries_size / target_manifest_size_bytes)
   ```

   If `target_count > 1`, split the entries across multiple output
   manifests. A simple round-robin or sequential split by entry count is
   sufficient — no need for sophisticated bin-packing at the manifest level.

   The `target_size_bytes` configuration already exists on the struct.

#### 3.4 Use shared snapshot-production logic

7. **Replace hand-built snapshot construction with the shared commit path.**

   The current code manually constructs a `Snapshot`, builds a manifest
   list, and commits via `Catalog::update_table`. This should instead:

   - Use `Transaction::new()` on the table.
   - Express the manifest rewrite as a transaction action that produces a
     snapshot through `SnapshotProducer` or equivalent shared machinery.

   This is the most architecturally significant change in this phase. The
   goal is that `RewriteManifests` does not duplicate sequence numbering,
   summary bookkeeping, or retry logic that lives in the shared path.

   **Approach:** Create a new `RewriteManifestsAction` that implements
   `TransactionAction`, similar to how `RewriteFilesAction` works. The
   action's `SnapshotProduceOperation` implementation would:

   - Return `Operation::Replace` from `operation()`.
   - Return an empty `delete_entries()` (no data files are being changed).
   - Return the new manifest list from `existing_manifest()`, with old
     manifests replaced by merged ones.

   If this does not fit cleanly into the existing `SnapshotProducer`
   abstraction (since manifest rewriting does not add or delete data
   files), an alternative is to use `ManifestProcess` to inject the
   merged manifests. Evaluate both approaches; prefer whichever avoids
   duplicating commit logic.

### Tests to Add

- `test_rewrite_manifests_separates_data_and_delete`: Create a table with
  both data and delete manifests. Rewrite manifests. Verify that data and
  delete manifests are merged within their own type only.

- `test_rewrite_manifests_respects_spec_id`: Create a table that has been
  through partition spec evolution (manifests with different spec IDs).
  Rewrite manifests. Verify merged manifests carry the correct spec ID and
  that manifests with different specs are not merged together.

- `test_rewrite_manifests_output_shaping`: Create a table with many small
  manifests. Set a small `target_size_bytes`. Verify that multiple output
  manifests are produced rather than one giant merged manifest.

- `test_rewrite_manifests_shared_commit_path`: Verify that the rewritten
  snapshot has correct summary fields (inherited from shared snapshot
  logic, not hand-computed).

- `test_rewrite_manifests_noop_when_already_optimal`: Verify that if all
  manifests are already at or above target size, no rewrite occurs.

---

## Suggested Commit Order

1. Separate data and delete manifests in selection (3.1).
2. Group by spec_id (3.2).
3. Add output shaping with target manifest count (3.3, finding 14).
4. Move to shared snapshot-production commit path (3.4).

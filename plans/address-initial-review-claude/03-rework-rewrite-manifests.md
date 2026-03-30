# Phase 3: Rework RewriteManifests

Addresses findings: **#5** (RewriteManifests not spec-safe for general
tables), **#14** (output shaping too simplistic).

All changes in this phase are in `~/code/iceberg-rust/`.

## Prerequisites

Phase 1 (core primitives), specifically the `SnapshotProducer::summary` fix,
because `RewriteManifests` produces a new snapshot.

## Current State

`crates/actions/src/rewrite_manifests.rs` (291 lines) has these problems:

1. It treats all manifests as data manifests — delete manifests are ignored
   during selection and would be incorrectly merged with data manifests.
2. It only selects manifests matching `target_spec_id` (default partition
   spec), ignoring manifests with non-default spec IDs.
3. It always merges all selected manifests into a single output manifest,
   regardless of size.
4. It manually constructs a `Snapshot` and commits via raw `TableUpdate`s
   instead of using the shared `SnapshotProducer` path.

## Task 3.1: Separate Data Manifests from Delete Manifests

**Finding #5 (part 1).** Iceberg spec requires that data manifests and
delete manifests are never mixed in the same manifest file. The current
selection logic at line 106-114 does not check `ManifestContentType`.

**File:** `crates/actions/src/rewrite_manifests.rs`

**What to change:**

1. When partitioning manifests into small vs kept, also check
   `manifest_file.content`:
   - `ManifestContentType::Data` manifests go into `small_data_manifests`
   - `ManifestContentType::Deletes` manifests go into `small_delete_manifests`
   - Large manifests of either type go into `kept_manifests`

2. Process data manifests and delete manifests in separate merge passes.
   Each pass produces its own set of output manifests.

3. The merged output manifest list is:
   `kept_manifests + merged_data_manifests + merged_delete_manifests`

## Task 3.2: Respect Source Manifest Spec ID

**Finding #5 (part 2).** The current code uses `metadata.default_partition_spec()`
for the merged output manifest. If the source manifests were written under a
different partition spec (after spec evolution), the merged manifest would
have the wrong spec, corrupting partition metadata.

**File:** `crates/actions/src/rewrite_manifests.rs`

**What to change:**

1. Group small manifests by `(content_type, partition_spec_id)` instead of
   selecting only `target_spec_id`:

   ```rust
   let mut groups: HashMap<(ManifestContentType, i32), Vec<&ManifestFile>> = HashMap::new();
   for manifest_file in manifest_list.entries() {
       if (manifest_file.manifest_length as u64) < self.target_size_bytes {
           groups
               .entry((manifest_file.content, manifest_file.partition_spec_id))
               .or_default()
               .push(manifest_file);
       } else {
           kept_manifests.push(manifest_file.clone());
       }
   }
   ```

2. For each group with 2+ manifests, merge using the partition spec
   matching that group's `partition_spec_id`:

   ```rust
   let spec = metadata.partition_spec_by_id(spec_id)
       .ok_or_else(|| Error::new(...))?;
   ```

3. The `spec_id` builder method becomes a *filter* — when set, only
   manifests with that spec ID are candidates for merging. When unset, all
   spec IDs are eligible (grouped separately).

## Task 3.3: Produce Multiple Output Manifests (Target Sizing)

**Finding #14.** Always collapsing all selected manifests into one output
manifest can produce an oversized manifest that is itself a query planning
problem.

**File:** `crates/actions/src/rewrite_manifests.rs`

**What to change:**

Instead of writing all entries into a single manifest, bin-pack entries into
multiple output manifests, each targeting `self.target_size_bytes`:

1. Estimate manifest entry size. A reasonable heuristic: use the ratio of
   `manifest_length / added_rows_count` from the source manifests to
   estimate bytes-per-entry for the given partition spec.

2. For each merge group, calculate the target number of entries per output
   manifest based on the estimated entry size and `target_size_bytes`.

3. When writing entries, start a new manifest writer when the running
   estimate exceeds the target.

**Simpler alternative:** Use a fixed entry-count threshold (e.g., entries
from source manifests / ceil(total_source_bytes / target_size_bytes)). This
is less precise but simpler and still an improvement over single-manifest
output.

**Java reference:** `org.apache.iceberg.actions.RewriteManifestsSparkAction`
uses `RewriteManifests.Result` with per-manifest sizing targets.

## Task 3.4: Move onto Shared SnapshotProducer Commit Path

**Finding #5 (part 3).** The current code manually constructs a `Snapshot`
(lines 226-234), writes a manifest list (lines 179-214), and commits via
raw `TableUpdate` messages (lines 237-262). This bypasses the shared
`SnapshotProducer` which handles:

- Correct sequence number assignment
- Summary computation with inherited totals
- Format-version-aware manifest list writing
- Consistent snapshot ID generation
- Retry-safe commit semantics

**Files:**
- `crates/actions/src/rewrite_manifests.rs`
- `crates/iceberg/src/transaction/snapshot.rs` (may need a new
  `SnapshotProduceOperation` variant)

**What to change:**

1. Create a new `RewriteManifestsAction` that implements `TransactionAction`
   in `crates/iceberg/src/transaction/`, similar to `RewriteFilesAction`.

2. This action's `SnapshotProduceOperation` implementation:
   - `operation()` returns `Operation::Replace`
   - `delete_entries()` returns empty (no data files change)
   - `existing_manifest()` returns the new manifest list (kept + merged
     manifests) instead of the current snapshot's manifests

3. The `RewriteManifests` action in `crates/actions/` then:
   - Computes the merge plan (which manifests to merge, grouping, sizing)
   - Writes the merged manifests to storage
   - Delegates the commit to `Transaction::rewrite_manifests()` (new
     method on `Transaction`) which uses `SnapshotProducer`

4. Remove the manual snapshot construction, manifest list writing, and
   `generate_unique_snapshot_id()` function from `rewrite_manifests.rs`.

**Alternative (simpler):** If creating a full `TransactionAction` is too
much machinery for this phase, at minimum use `SnapshotProducer` directly
(it's `pub(crate)` in `iceberg`) by adding a thin wrapper. The key
requirement is that the commit path goes through `SnapshotProducer`, not
that it follows the exact same pattern as `RewriteFilesAction`.

**Important consideration:** The `SnapshotProducer` currently expects
`added_data_files` to be non-empty (see the check at snapshot.rs:343).
The workaround using `snapshot_properties` (noted in the TODO at line 340)
is already in place. Verify this works for the manifest-rewrite case where
no data files change.

## Tests to Add

- `test_rewrite_manifests_separates_data_and_delete`: Create a table with
  both data manifests and delete manifests (by appending data files and then
  adding position deletes). Run `RewriteManifests`. Verify that data
  manifests are merged separately from delete manifests and that the content
  types are preserved.

- `test_rewrite_manifests_respects_spec_id`: Create a table, evolve its
  partition spec, add data under both specs. Run `RewriteManifests`. Verify
  that manifests from different spec IDs are NOT merged together, and each
  output manifest uses the correct partition spec.

- `test_rewrite_manifests_produces_multiple_outputs`: Create a table with
  many small manifests. Set `target_size_bytes` to a small value. Verify
  that the output contains multiple merged manifests, not just one.

- `test_rewrite_manifests_uses_shared_commit`: After `RewriteManifests`,
  verify the new snapshot has correct summary totals inherited from the
  parent (proving it went through `SnapshotProducer`).

## Acceptance Criteria

- [ ] Data manifests and delete manifests are never mixed in output
- [ ] Manifests with different spec IDs are merged separately
- [ ] Output manifests approximate the target size instead of collapsing to one
- [ ] The commit path uses shared snapshot-production machinery
- [ ] Manual `Snapshot` construction is removed from the action
- [ ] `cargo test -p iceberg-actions` passes with all new tests
- [ ] `cargo clippy` passes with no warnings

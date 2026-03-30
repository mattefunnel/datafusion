# Phase 2: Make Destructive Cleanup Operations Safe

Addresses findings 2 and 3. Documents findings 4 and 9 (branch/tag, out of
scope).

## Finding 2: ExpireSnapshots Cleanup Ordering Bug

### Problem

The current cleanup code in `ExpireSnapshots` deletes a manifest list and
then tries to read that same manifest list to discover which manifests and
data files should also be cleaned up. If the manifest list delete succeeds,
the subsequent read fails and cleanup for that snapshot stops, leaking
manifests and data files.

Java's implementation reads all reachability information first, then deletes
in an order that preserves referential integrity if the process crashes
mid-operation.

### File

`iceberg-rust/crates/actions/src/expire_snapshots.rs`

### Changes

1. **Restructure cleanup into two passes: discover, then delete.**

   **Pass 1 — Discovery (before any deletes):**

   For each expired snapshot:
   - Load its manifest list.
   - For each manifest in the list:
     - Load the manifest.
     - Collect all data file and delete file paths from entries.
   - Collect the manifest path.
   - Collect the manifest list path.

   Build three sets:
   - `candidate_data_files: HashSet<String>`
   - `candidate_manifests: HashSet<String>`
   - `candidate_manifest_lists: HashSet<String>`

   **Between passes — Subtract live files:**

   Remove any path that appears in the live file sets (already computed for
   retained snapshots). This is the existing logic.

   **Pass 2 — Deletion (all discovery complete):**

   Delete in this order:
   1. Data files and delete files (leaf nodes — nothing references them).
   2. Manifests (reference data files, but data files are already deleted).
   3. Manifest lists (reference manifests, but manifests are already
      deleted).
   4. Statistics and partition statistics files.

   This order means a crash at any point leaves only already-unreferenced
   files behind, not dangling references to deleted files.

2. **Include DELETE manifest entries in the live file set.**

   The current live-file-set builder (lines ~232-247) only collects entries
   from DATA manifests. Delete manifests must also be loaded so that
   referenced delete files (position delete files, equality delete files)
   are included in the live set.

   Without this, delete files from retained snapshots could be incorrectly
   identified as candidates for deletion.

3. **Include DELETE manifest entries in the candidate set.**

   When walking expired snapshots' manifests, also read DELETE manifests to
   find delete files that should be cleaned up.

### Tests to Add

- `test_expire_cleanup_ordering_does_not_leak`: Create a table with
  multiple snapshots, expire old ones with cleanup enabled. Verify that no
  manifests or data files from expired snapshots remain on storage.

- `test_expire_cleanup_preserves_live_files`: Expire some snapshots but
  verify that files still referenced by retained snapshots are not deleted.

- `test_expire_cleanup_handles_delete_files`: Create a table with position
  delete files, expire old snapshots, and verify that unreferenced delete
  files are cleaned up while referenced ones are preserved.

---

## Finding 3: RemoveOrphanFiles Missing Production Safety

### Problem

Two safety mechanisms are missing:

1. **`older_than` is accepted but not enforced.** The parameter is stored
   but never used for mtime-based filtering. This removes the most
   important guard against deleting files that are mid-write or mid-commit.

2. **URI normalization is missing.** File paths are compared as raw strings.
   In environments with mixed URI schemes (e.g., `s3://` vs `s3a://`) or
   different authorities, the same physical file can appear as both
   "referenced" and "orphan."

### File

`iceberg-rust/crates/actions/src/remove_orphan_files.rs`

### Changes

#### Mtime Filtering

1. **Extend `FileIO::list()` to return file metadata.**

   The current `FileIO::list()` in `iceberg-rust/crates/iceberg` returns
   only file paths. It needs to also return modification time (and ideally
   file size) so that `RemoveOrphanFiles` can filter by age.

   Option A (preferred): Change the return type to yield a struct:

   ```rust
   pub struct FileEntry {
       pub path: String,
       pub last_modified: Option<SystemTime>,
       pub size: Option<u64>,
   }
   ```

   This requires updating the `Storage` trait and all storage
   implementations (`LocalFs`, `S3`, etc.) to populate modification time
   from the object listing response. Most object stores return mtime in
   their list responses (S3 `ListObjectsV2` returns `LastModified`), so
   this is not an extra API call.

   Option B (simpler, less robust): Add a separate `FileIO::stat()` method
   and call it per file. This is simpler to implement but O(N) API calls
   instead of batched, making it impractical for large tables.

   **Recommendation: Option A.** The `list()` change is the right long-term
   API shape and avoids per-file round trips.

2. **Filter candidates by `older_than` using mtime.**

   After listing all files and before computing the orphan set, filter out
   any file whose `last_modified` is newer than `older_than`. Files without
   mtime information should be conservatively retained (not treated as
   orphans).

3. **Remove `#[allow(dead_code)]` from `older_than`.**

#### URI Normalization

4. **Add a URI normalization step before path comparison.**

   Introduce a `normalize_uri(path: &str) -> String` function that:
   - Lowercases the scheme.
   - Strips trailing slashes.
   - Applies user-configurable scheme equivalences (e.g., `s3a` = `s3`).

   Apply normalization to both the referenced-file set and the listed-file
   set before computing the difference.

5. **Add `equal_schemes` and `equal_authorities` configuration.**

   Mirror Java's `equalSchemes(Map<String, String>)` and
   `equalAuthorities(Map<String, String>)` builder methods. These allow the
   caller to declare that certain schemes or authorities should be treated
   as equivalent.

6. **Add a `prefix_mismatch_mode` configuration.**

   Java supports three modes when a file's scheme/authority does not match
   any known equivalence:
   - `ERROR` (default): Fail with an error.
   - `IGNORE`: Skip the file.
   - `DELETE`: Treat as orphan (dangerous, not recommended).

   Implement at least `ERROR` and `IGNORE`. `DELETE` can be added later if
   needed.

### Tests to Add

- `test_orphan_cleanup_respects_mtime`: Create two orphan files, one with
  recent mtime and one old. Set `older_than` between them. Verify only the
  old file is deleted.

- `test_orphan_cleanup_retains_files_without_mtime`: If a file's mtime is
  unknown (`None`), verify it is retained.

- `test_orphan_cleanup_normalizes_uris`: Create a referenced set with
  `s3://bucket/path` and a file listing that reports `s3a://bucket/path`.
  Configure `equal_schemes`. Verify the file is not treated as orphan.

- `test_orphan_cleanup_prefix_mismatch_error`: With default mode, provide
  a file with an unrecognized scheme. Expect an error.

---

## Findings 4 and 9: Branch/Tag Retention (Out of Scope)

See `07-out-of-scope-branches-tags.md` for documentation of what is not
being fixed and why.

**Summary:** Finding 4 (ref safety for explicit snapshot expiration) and
finding 9 (per-branch retention, branch history traversal, max ref age) both
require branch/tag support. The current implementation retains ref heads in
the default flow but does not enforce per-branch policies.

**Action:** Add a code comment in `expire_snapshots.rs` near the retention
logic documenting that branch/tag-aware retention is not yet implemented and
linking to this plan document.

---

## Suggested Commit Order

1. Restructure `ExpireSnapshots` cleanup into discover-then-delete with
   correct ordering (finding 2).
2. Include DELETE manifests in both live and candidate file sets (finding 2).
3. Extend `FileIO::list()` to return `FileEntry` with mtime (finding 3,
   prerequisite).
4. Wire `older_than` mtime filtering in `RemoveOrphanFiles` (finding 3).
5. Add URI normalization and prefix mismatch mode (finding 3).
6. Add branch/tag documentation comment (findings 4, 9).

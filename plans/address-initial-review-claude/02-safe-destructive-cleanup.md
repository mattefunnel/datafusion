# Phase 2: Safe Destructive Cleanup

Addresses findings: **#2** (ExpireSnapshots cleanup ordering bug), **#3**
(RemoveOrphanFiles missing mtime and URI safety), **#4** (ExpireSnapshots
ref validation gap), **#9** (ExpireSnapshots retention weaker than Java).

All changes in this phase are in `~/code/iceberg-rust/`.

## Prerequisites

Phase 1 (core primitives) should be complete, specifically the
`SnapshotProducer::summary` fix, because `ExpireSnapshots` produces
summary metadata.

## Task 2.1: Fix ExpireSnapshots Cleanup Ordering

**Finding #2.** The current code at `expire_snapshots.rs:260-275` deletes a
manifest list file and then tries to re-read it to discover manifests and
data files for cleanup. If the delete succeeds, the read fails and cleanup
for that snapshot silently stops, leaking manifests and data files.

**File:** `crates/actions/src/expire_snapshots.rs`

**What to change:**

Restructure the cleanup into a two-pass approach that matches Java's
`RemoveSnapshots`:

**Pass 1 — Collect reachability (before deleting anything):**

1. Build the live-file sets from retained snapshots (lines 222-247 — this
   part is already correct).
2. For each expired snapshot, load its manifest list and walk all manifests
   to collect the set of files that are *exclusively* referenced by expired
   snapshots (not in the live sets). Store these in memory:
   - `orphaned_data_files: HashSet<String>`
   - `orphaned_manifests: HashSet<String>`
   - `orphaned_manifest_lists: HashSet<String>`

**Pass 2 — Delete (after all reachability is computed):**

3. Delete orphaned data files first (they are the leaf nodes).
4. Delete orphaned manifests second.
5. Delete orphaned manifest lists last.
6. Delete statistics files for expired snapshots.

This ordering ensures that if the process crashes mid-cleanup, the surviving
manifest lists and manifests still point to the data files, and a subsequent
cleanup run can rediscover them.

**Additional correctness fix:** The current code at line 269 reads the
manifest list using `file_io.new_input(snapshot.manifest_list())` — but the
manifest list may have already been deleted on line 264. Move ALL reads
before ALL deletes.

**Tests to add:**

- `test_expire_snapshots_cleanup_ordering`: Create a table with 3 snapshots.
  Expire the oldest. Verify that the manifest list, manifests, and data
  files exclusively owned by the expired snapshot are deleted, and that
  files shared with retained snapshots survive.
- `test_expire_snapshots_does_not_leak_on_shared_manifests`: Create a
  scenario where two snapshots share a manifest. Expire one. Verify the
  shared manifest survives.

## Task 2.2: Validate Explicit Snapshot Expiration Against Live Refs

**Finding #4.** When `expire_snapshot_id()` is called, the current code at
line 164 simply removes that ID from the retained set, regardless of whether
it's the head of a branch or tag.

**File:** `crates/actions/src/expire_snapshots.rs`

**What to change:**

After computing `expired_ids` (line 169), add a validation step:

```rust
// Validate: never expire a snapshot that is the head of a live ref.
let ref_heads: HashSet<i64> = metadata.refs()
    .values()
    .map(|r| r.snapshot_id)
    .collect();

for &expired_id in &expired_ids {
    if ref_heads.contains(&expired_id) {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Cannot expire snapshot {} because it is referenced by a branch or tag",
                expired_id
            ),
        ));
    }
}
```

This matches Java's behavior where `RemoveSnapshots` refuses to expire
snapshots that are directly referenced by a `SnapshotRef`.

**Tests to add:**

- `test_expire_snapshot_id_fails_if_ref_head`: Create a table, tag a
  snapshot, then try to expire that snapshot by ID. Should fail.
- `test_expire_snapshot_id_succeeds_for_unreferenced`: Expire a snapshot
  that is not any ref head. Should succeed.

## Task 2.3: Bring Retention Closer to Java's Branch-Aware Model

**Finding #9.** The current retention logic only walks the main branch
ancestor chain. Java's `RemoveSnapshots` is more thorough:

- Walks each branch's ancestor chain separately
- Respects per-branch retention settings (`min-snapshots-to-keep`,
  `max-snapshot-age-ms`, `max-ref-age-ms`)
- Handles tag max-age

**File:** `crates/actions/src/expire_snapshots.rs`

**What to change:**

Replace the retention computation (lines 128-161) with branch-aware logic:

1. For each ref in `metadata.refs()`:
   - If it's a branch: walk its ancestor chain, retaining snapshots
     according to the branch's `min_snapshots_to_keep` (defaulting to
     `self.retain_last`), `max_snapshot_age_ms` (defaulting to
     `self.older_than`), and `max_ref_age_ms`.
   - If it's a tag: retain the tagged snapshot if the tag has not exceeded
     its `max_ref_age_ms`. If no `max_ref_age_ms` is set, retain it
     unconditionally.

2. The `retain_last` builder method becomes the default
   `min_snapshots_to_keep` for branches that don't specify their own.

3. The `older_than` builder method becomes the default `max_snapshot_age_ms`
   for branches that don't specify their own.

**Java reference:** `org.apache.iceberg.RemoveSnapshots.computeRetainedSnapshots()`

**Important:** The `SnapshotRetention` enum in iceberg-rust already models
`Branch { min_snapshots_to_keep, max_snapshot_age_ms, max_ref_age_ms }` and
`Tag { max_ref_age_ms }`. The data is available; it just needs to be used.

**Tests to add:**

- `test_branch_specific_retention`: Create a table with a non-main branch
  that has `min_snapshots_to_keep=3`. Add 5 snapshots to main and 5 to the
  branch. Expire with `retain_last(1)`. Verify main retains 1 and the
  branch retains 3.
- `test_tag_retention`: Tag a snapshot. Expire old snapshots. Verify the
  tagged snapshot survives.
- `test_tag_max_ref_age`: Tag a snapshot with `max_ref_age_ms` set to a
  very short duration. Wait (or fake the time), then expire. Verify the
  tagged snapshot is expired.

## Task 2.4: Implement Mtime Filtering for RemoveOrphanFiles

**Finding #3 (part 1).** The `older_than` parameter is accepted but not
enforced because `FileIO::list()` returns only paths, not metadata.

**Files:**
- `crates/iceberg/src/io/file_io.rs` — `FileIO::list()`
- `crates/iceberg/src/io/storage.rs` — underlying storage trait
- `crates/actions/src/remove_orphan_files.rs`

**What to change:**

**Option A (preferred): Add `FileIO::list_with_metadata()`**

Add a new method that returns a stream of `(path, FileMetadata)` where
`FileMetadata` includes at least `last_modified: SystemTime` and `size: u64`.
This mirrors object-store listing behavior (S3 `ListObjects`, GCS, etc.)
which always returns mtime.

```rust
pub struct FileMetadata {
    pub path: String,
    pub last_modified: SystemTime,
    pub size: u64,
}

pub async fn list_with_metadata(
    &self,
    prefix: impl AsRef<str>,
) -> Result<BoxStream<'static, Result<FileMetadata>>>
```

The underlying `opendal` operator already supports listing with metadata.
Wire through the `last_modified` and `content_length` fields from
`opendal::Entry::metadata()`.

**Then in `RemoveOrphanFiles::execute()`:**

Replace `file_io.list()` with `file_io.list_with_metadata()`, and filter:

```rust
while let Some(file_result) = file_stream.next().await {
    let file_meta = file_result?;
    if file_meta.last_modified >= self.older_than {
        continue; // too recent, skip
    }
    if !referenced_files.contains(&file_meta.path) {
        orphan_locations.push(file_meta.path);
    }
}
```

Remove the `#[allow(dead_code)]` on `older_than` and the TODO comment.

**Option B (fallback): Per-file HEAD request**

If adding a new list method is too invasive, use per-file `stat()` calls
on candidate orphans to check mtime. This is slower but requires no API
changes to `FileIO`.

**Tests to add:**

- `test_orphan_cleanup_respects_mtime`: Create a table, write some files,
  create an orphan file. Set `older_than` to a time *after* the orphan was
  created. Verify the orphan is NOT deleted (it's too recent).
- `test_orphan_cleanup_deletes_old_files`: Same setup but with
  `older_than` set to a time *before* the orphan was created. Verify it IS
  deleted.

## Task 2.5: Add URI Normalization for RemoveOrphanFiles

**Finding #3 (part 2).** The current orphan detection compares paths as raw
strings. In practice, the same file can be referenced via different URI
forms (e.g., `s3://bucket/path` vs `s3a://bucket/path`, or with/without
trailing slashes, or with different authority encodings).

**File:** `crates/actions/src/remove_orphan_files.rs`

**What to change:**

Add a normalization function that canonicalizes URIs before comparison:

```rust
fn normalize_path(path: &str) -> String {
    // 1. Normalize scheme: s3a:// -> s3://, gs:// stays gs://, etc.
    // 2. Remove trailing slashes
    // 3. Normalize percent-encoding
    // 4. Lowercase scheme and authority
    // ...
}
```

Apply this function to both the `referenced_files` set and the listed file
paths before comparison.

Add a builder method to configure scheme equivalences:

```rust
pub fn equal_schemes(mut self, scheme_a: &str, scheme_b: &str) -> Self
```

**Java reference:** `org.apache.iceberg.actions.RemoveOrphanFilesSparkAction`
— `equalSchemes()` and `equalAuthorities()` configuration.

**Tests to add:**

- `test_orphan_detection_with_scheme_mismatch`: Reference files with
  `s3://` scheme, list files with `s3a://` scheme. Configure
  `equal_schemes("s3", "s3a")`. Verify no false orphan detection.
- `test_orphan_detection_with_trailing_slash`: Verify normalization handles
  trailing slash differences.

## Acceptance Criteria

- [ ] ExpireSnapshots reads all reachability info before deleting anything
- [ ] Explicit snapshot expiration is blocked if the snapshot is a ref head
- [ ] Retention walks all branches and respects per-branch settings
- [ ] RemoveOrphanFiles enforces `older_than` via mtime filtering
- [ ] RemoveOrphanFiles normalizes URIs before comparison
- [ ] `clean_expired_metadata` is renamed to `clean_expired_files` (or
      similar) to avoid the Java naming confusion noted in the review
- [ ] `cargo test -p iceberg-actions` passes with all new tests
- [ ] `cargo test -p iceberg` passes (for FileIO changes)
- [ ] `cargo clippy` passes with no warnings

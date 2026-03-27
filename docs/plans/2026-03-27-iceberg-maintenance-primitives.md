# Iceberg Table Maintenance Primitives — Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Implement four Iceberg table maintenance operations (expire snapshots, rewrite manifests, rewrite data files, remove orphan files) as a typed Rust API in a new `iceberg-actions` crate, with a DataFusion execution backend and integration tests ported from the Java reference implementation.

**Architecture:** New `iceberg-actions` crate in iceberg-rust (mirrors Java's actions layer) with a pluggable `FileRewriter` trait; `DataFusionFileRewriter` lives in `iceberg-datafusion`; all tests in `iceberg-actions` use `MemoryCatalog`; a DataFusion end-to-end test mirrors `MaintenanceSingle.scala`.

**Tech Stack:** Rust, Apache Arrow/DataFusion, iceberg-rust 0.9.0, async-trait, tokio, apache-avro

**Design doc:** `docs/plans/2026-03-27-iceberg-maintenance-primitives-design.md`

---

## Repo map

```
iceberg-rust/  →  /Users/mattias.johansson/code/iceberg-rust
datafusion/    →  /Users/mattias.johansson/code/datafusion
iceberg/       →  /Users/mattias.johansson/code/iceberg   (Java reference, read-only)
```

Both iceberg-rust and datafusion already have branch `add-table-maintenance-primitives` checked out.

**Important:** The DataFusion changes use local path dependencies to `~/code/iceberg-rust` and are a local prototype, not upstream-mergeable. This is intentional.

---

## Task 0 — Expose `pub(crate)` APIs needed by `iceberg-actions`

Several iceberg-rust APIs are `pub(crate)` today but must be public for `iceberg-actions` to use them.

**Files:**
- Modify: `iceberg-rust/crates/iceberg/src/spec/table_metadata.rs`
- Modify: `iceberg-rust/crates/iceberg/src/spec/manifest/mod.rs`

**Step 1: Add `refs()` accessor to `TableMetadata`**

In `iceberg-rust/crates/iceberg/src/spec/table_metadata.rs`, the `refs` field is `pub(crate)`. Add a public accessor alongside the existing accessors (near line 300):

```rust
/// Returns the snapshot references (branches and tags).
#[inline]
pub fn refs(&self) -> &HashMap<String, SnapshotReference> {
    &self.refs
}
```

**Step 2: Make `Manifest::try_from_avro_bytes` public**

In `iceberg-rust/crates/iceberg/src/spec/manifest/mod.rs`, line 48, change:

```rust
pub(crate) fn try_from_avro_bytes(bs: &[u8]) -> Result<(ManifestMetadata, Vec<ManifestEntry>)> {
```

to:

```rust
pub fn try_from_avro_bytes(bs: &[u8]) -> Result<(ManifestMetadata, Vec<ManifestEntry>)> {
```

**Step 3: Run tests**

```bash
cd /Users/mattias.johansson/code/iceberg-rust
cargo test -p iceberg --lib
cargo clippy -p iceberg --all-targets -- -D warnings
```

**Step 4: Commit**

```bash
git add crates/iceberg/src/spec/
git commit -m "feat(iceberg): expose refs() accessor and Manifest::try_from_avro_bytes as public"
```

---

## Task 1 — Add `FileIO::list()` to iceberg-rust core

Needed by `RemoveOrphanFiles`. `FileIO` currently has no way to list files by prefix.

**Files:**
- Modify: `iceberg-rust/crates/iceberg/src/io/storage/mod.rs`
- Modify: `iceberg-rust/crates/iceberg/src/io/storage/memory.rs`
- Modify: `iceberg-rust/crates/iceberg/src/io/storage/local_fs.rs`
- Modify: `iceberg-rust/crates/iceberg/src/io/file_io.rs`
- Modify: `iceberg-rust/crates/storage/opendal/src/storage.rs` (or equivalent OpenDAL storage impl)

**Step 1: Add `list()` to the `Storage` trait**

In `iceberg-rust/crates/iceberg/src/io/storage/mod.rs`, add this method to the `Storage` trait (after `delete_stream`):

```rust
/// List all file paths that start with the given prefix.
/// Returns an async stream of file path strings.
async fn list(&self, prefix: &str) -> Result<BoxStream<'static, Result<String>>>;
```

**Step 2: Implement in `MemoryStorage`**

In `iceberg-rust/crates/iceberg/src/io/storage/memory.rs`, add:

```rust
async fn list(&self, prefix: &str) -> Result<BoxStream<'static, Result<String>>> {
    let data = self.data.lock().unwrap();
    let prefix = prefix.to_string();
    let paths: Vec<Result<String>> = data
        .keys()
        .filter(|k| k.starts_with(&prefix))
        .map(|k| Ok(k.clone()))
        .collect();
    Ok(futures::stream::iter(paths).boxed())
}
```

**Step 3: Implement in `LocalFsStorage`**

In `iceberg-rust/crates/iceberg/src/io/storage/local_fs.rs`, add:

```rust
async fn list(&self, prefix: &str) -> Result<BoxStream<'static, Result<String>>> {
    use std::path::Path;
    let path = Path::new(prefix);
    let parent = if path.is_dir() { path } else { path.parent().unwrap_or(path) };
    let mut paths = vec![];
    if parent.exists() {
        for entry in walkdir::WalkDir::new(parent)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_type().is_file())
        {
            let p = entry.path().to_string_lossy().to_string();
            if p.starts_with(prefix) {
                paths.push(Ok(p));
            }
        }
    }
    Ok(futures::stream::iter(paths).boxed())
}
```

Note: Add `walkdir = "2"` to `iceberg-rust/crates/iceberg/Cargo.toml` workspace deps if not already present (check first with `grep -r "walkdir" iceberg-rust/Cargo.toml`).

**Step 4: Implement in OpenDAL storage**

Find the OpenDAL Storage impl in `iceberg-rust/crates/storage/opendal/src/` (look for a file implementing the `Storage` trait). Add:

```rust
async fn list(&self, prefix: &str) -> Result<BoxStream<'static, Result<String>>> {
    // OpenDAL's operator.list() with recursive=true
    let op = self.op.clone();
    let prefix = prefix.to_string();
    // Strip the root prefix if needed, then list
    let stream = async_stream::stream! {
        let mut lister = op.lister_with(&prefix).recursive(true).await
            .map_err(|e| Error::new(ErrorKind::Unexpected, e.to_string()))?;
        while let Some(entry) = lister.try_next().await
            .map_err(|e| Error::new(ErrorKind::Unexpected, e.to_string()))? {
            if entry.metadata().mode().is_file() {
                yield Ok(entry.path().to_string());
            }
        }
    };
    Ok(stream.boxed())
}
```

**Step 5: Expose on `FileIO`**

In `iceberg-rust/crates/iceberg/src/io/file_io.rs`, add after `exists()`:

```rust
/// List all file paths under the given prefix (recursive).
pub async fn list(&self, prefix: impl AsRef<str>) -> Result<BoxStream<'static, Result<String>>> {
    self.get_storage()?.list(prefix.as_ref()).await
}
```

**Step 6: Write a test in `file_io.rs`**

In the `#[cfg(test)]` block at the bottom of `file_io.rs`:

```rust
#[tokio::test]
async fn test_file_io_list() {
    let file_io = FileIO::new_with_memory();
    file_io.new_output("mem:///a/b/file1.parquet").unwrap()
        .write(bytes::Bytes::from("x")).await.unwrap();
    file_io.new_output("mem:///a/b/file2.parquet").unwrap()
        .write(bytes::Bytes::from("x")).await.unwrap();
    file_io.new_output("mem:///a/c/file3.parquet").unwrap()
        .write(bytes::Bytes::from("x")).await.unwrap();

    let listed: Vec<_> = file_io.list("mem:///a/b/").await.unwrap()
        .try_collect().await.unwrap();
    assert_eq!(listed.len(), 2);
    assert!(listed.iter().all(|p| p.starts_with("mem:///a/b/")));
}
```

**Step 7: Run tests**

```bash
cd /Users/mattias.johansson/code/iceberg-rust
cargo test -p iceberg --lib -- io::file_io::tests::test_file_io_list
```
Expected: PASS.

**Step 8: Lint and format**

```bash
cargo fmt -p iceberg
cargo clippy -p iceberg --all-targets -- -D warnings
```
Fix any warnings before committing.

**Step 9: Commit**

```bash
cd /Users/mattias.johansson/code/iceberg-rust
git add crates/iceberg/src/io/ crates/storage/
git commit -m "feat(iceberg): add FileIO::list() for prefix-based file enumeration"
```

---

## Task 2 — Add `RewriteFilesAction` to Transaction

This is the low-level atomic "swap old files for new files" operation used by `RewriteDataFiles`. Corresponds to Java's `table.newRewrite()`. Critical safety property: **if any file-to-delete is not present in the current snapshot, the commit fails immediately** (no retry-and-reapply).

**Files:**
- Create: `iceberg-rust/crates/iceberg/src/transaction/rewrite_files.rs`
- Modify: `iceberg-rust/crates/iceberg/src/transaction/mod.rs`

**Step 1: Write a failing test first**

In `rewrite_files.rs`, create the file with a test at the bottom:

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::memory::MemoryCatalogBuilder;
    use crate::catalog::{Catalog, CatalogBuilder};
    use crate::transaction::Transaction;
    use crate::spec::{DataFileBuilder, DataFileFormat, DataContentType};

    // Helper: make a table with one committed data file
    async fn make_table_with_file() -> (Arc<dyn Catalog>, Table, DataFile) {
        // See iceberg-rust/crates/iceberg/src/transaction/mod.rs for `make_v2_table()`
        // or build using MemoryCatalogBuilder. Use patterns from existing tests.
        todo!("implement test helper")
    }

    #[tokio::test]
    async fn test_rewrite_files_success() {
        // Verifies: after rewrite, old file is gone and new file is present
        todo!()
    }

    #[tokio::test]
    async fn test_rewrite_files_fails_if_deleted_file_missing() {
        // Verifies: if old file no longer in snapshot, commit returns Err
        todo!()
    }
}
```

Run: `cargo test -p iceberg --lib -- transaction::rewrite_files::tests` — Expected: compile error (file doesn't exist yet).

**Step 2: Implement `RewriteFilesAction`**

```rust
// crates/iceberg/src/transaction/rewrite_files.rs

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use uuid::Uuid;

use crate::Result;
use crate::error::{Error, ErrorKind};
use crate::spec::{DataFile, ManifestEntry, ManifestFile, ManifestStatus, Operation};
use crate::table::Table;
use crate::transaction::{ActionCommit, TransactionAction};
use crate::transaction::snapshot::{DefaultManifestProcess, SnapshotProduceOperation, SnapshotProducer};

/// Atomically replace a set of data files with a new set of data files.
///
/// Corresponds to Java's `Table.newRewrite()`. The data must be logically equivalent
/// (same rows, different file layout). Fails if any file-to-delete is missing from
/// the current snapshot — this prevents double-compaction corruption.
pub struct RewriteFilesAction {
    files_to_delete: Vec<DataFile>,
    files_to_add: Vec<DataFile>,
    starting_snapshot_id: Option<i64>,
    data_sequence_number: Option<i64>,
    commit_uuid: Option<Uuid>,
    snapshot_properties: HashMap<String, String>,
}

impl RewriteFilesAction {
    pub(crate) fn new() -> Self {
        Self {
            files_to_delete: vec![],
            files_to_add: vec![],
            starting_snapshot_id: None,
            data_sequence_number: None,
            commit_uuid: None,
            snapshot_properties: HashMap::default(),
        }
    }

    /// Files that will be removed (must all exist in the current snapshot).
    pub fn delete_files(mut self, files: impl IntoIterator<Item = DataFile>) -> Self {
        self.files_to_delete.extend(files);
        self
    }

    /// Files that will be added (the compacted replacements).
    pub fn add_files(mut self, files: impl IntoIterator<Item = DataFile>) -> Self {
        self.files_to_add.extend(files);
        self
    }

    /// Only validate conflicts that occurred after this snapshot.
    pub fn validate_from_snapshot(mut self, snapshot_id: i64) -> Self {
        self.starting_snapshot_id = Some(snapshot_id);
        self
    }

    /// Assign an explicit data sequence number to newly added files.
    /// Set to the starting snapshot's sequence number to avoid conflicts
    /// with concurrent equality-delete additions (mirrors Java USE_STARTING_SEQUENCE_NUMBER).
    pub fn data_sequence_number(mut self, seq: i64) -> Self {
        self.data_sequence_number = Some(seq);
        self
    }
}

#[async_trait]
impl TransactionAction for RewriteFilesAction {
    async fn commit(self: Arc<Self>, table: &Table) -> Result<ActionCommit> {
        let snapshot_producer = SnapshotProducer::new(
            table,
            self.commit_uuid.unwrap_or_else(Uuid::now_v7),
            None,
            self.snapshot_properties.clone(),
            self.files_to_add.clone(),
        );

        let operation = RewriteFilesOperation {
            files_to_delete: self.files_to_delete.clone(),
            data_sequence_number: self.data_sequence_number,
        };

        snapshot_producer
            .commit(operation, DefaultManifestProcess)
            .await
    }
}

struct RewriteFilesOperation {
    files_to_delete: Vec<DataFile>,
    data_sequence_number: Option<i64>,
}

impl SnapshotProduceOperation for RewriteFilesOperation {
    fn operation(&self) -> Operation {
        Operation::Replace
    }

    async fn delete_entries(
        &self,
        snapshot_producer: &SnapshotProducer<'_>,
    ) -> Result<Vec<ManifestEntry>> {
        // Load current snapshot manifests and find entries for each file-to-delete.
        // Fail immediately if any file is not found.
        let table = snapshot_producer.table;
        let metadata = table.metadata();
        let file_io = table.file_io();

        let current_snapshot = metadata.current_snapshot().ok_or_else(|| {
            Error::new(ErrorKind::DataInvalid, "table has no current snapshot")
        })?;

        // Build set of paths to delete
        let paths_to_delete: std::collections::HashSet<&str> = self
            .files_to_delete
            .iter()
            .map(|f| f.file_path.as_str())
            .collect();

        // Walk manifests and collect matching entries
        let manifest_list = current_snapshot.load_manifest_list(file_io, metadata).await?;
        let mut found: Vec<ManifestEntry> = vec![];

        for manifest_file in manifest_list.entries() {
            let manifest_bytes = file_io
                .new_input(&manifest_file.manifest_path)?
                .read()
                .await?;
            let (_, entries) = iceberg::spec::Manifest::try_from_avro_bytes(&manifest_bytes)?;
            for entry in entries {
                if entry.is_alive()
                    && paths_to_delete.contains(entry.data_file.file_path.as_str())
                {
                    let mut deleted = entry.clone();
                    deleted.status = ManifestStatus::Deleted;
                    found.push(deleted);
                }
            }
        }

        // Fail if any requested deletion was not found
        let found_paths: std::collections::HashSet<&str> = found
            .iter()
            .map(|e| e.data_file.file_path.as_str())
            .collect();
        for path in &paths_to_delete {
            if !found_paths.contains(path) {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!("Cannot commit rewrite: file not found in current snapshot: {path}"),
                ));
            }
        }

        Ok(found)
    }

    async fn existing_manifest(
        &self,
        snapshot_producer: &SnapshotProducer<'_>,
    ) -> Result<Vec<ManifestFile>> {
        // Return manifests that contain none of the files being replaced.
        // Manifests that contain files-to-delete will be partially rewritten by
        // SnapshotProducer (the deleted entries will show up in delete_entries()).
        // For simplicity (mirrors Java behavior), carry ALL existing manifests forward
        // and let SnapshotProducer merge the delete entries in.
        let table = snapshot_producer.table;
        let metadata = table.metadata();
        let file_io = table.file_io();

        let Some(current_snapshot) = metadata.current_snapshot() else {
            return Ok(vec![]);
        };

        let manifest_list = current_snapshot.load_manifest_list(file_io, metadata).await?;
        Ok(manifest_list.entries().to_vec())
    }
}
```

**Step 3: Wire into `transaction/mod.rs`**

Add `mod rewrite_files;` and add to `Transaction`:

```rust
pub use rewrite_files::RewriteFilesAction;

impl Transaction {
    // ... existing methods ...
    pub fn rewrite_files(&self) -> RewriteFilesAction {
        RewriteFilesAction::new()
    }
}
```

**Step 4: Fill in the tests and run**

Complete the `todo!()` items in the test using patterns from `transaction/append.rs` tests and `make_v2_table()` in `transaction/mod.rs`.

```bash
cargo test -p iceberg --lib -- transaction::rewrite_files::tests
```
Expected: PASS.

**Step 5: Lint and format**

```bash
cargo fmt -p iceberg && cargo clippy -p iceberg --all-targets -- -D warnings
```

**Step 6: Commit**

```bash
cd /Users/mattias.johansson/code/iceberg-rust
git add crates/iceberg/src/transaction/
git commit -m "feat(iceberg): add RewriteFilesAction for atomic data-file replacement"
```

---

## Task 3 — Create `iceberg-actions` crate skeleton

**Files:**
- Create: `iceberg-rust/crates/actions/Cargo.toml`
- Create: `iceberg-rust/crates/actions/src/lib.rs`
- Modify: `iceberg-rust/Cargo.toml` (add `crates/actions` to workspace members)

**Step 1: Create `Cargo.toml`**

```toml
# iceberg-rust/crates/actions/Cargo.toml
[package]
name = "iceberg-actions"
version.workspace = true
edition.workspace = true
license.workspace = true
repository.workspace = true

[dependencies]
iceberg = { workspace = true }
async-trait = { workspace = true }
futures = { workspace = true }
tokio = { workspace = true }

[dev-dependencies]
iceberg = { workspace = true, features = ["memory"] }
tokio = { workspace = true, features = ["rt-multi-thread", "macros"] }
```

Note: The `memory` feature flag may need adding to `crates/iceberg/Cargo.toml` if not present.
Check with: `grep -n 'features' iceberg-rust/crates/iceberg/Cargo.toml`

**Step 2: Add to workspace**

In `iceberg-rust/Cargo.toml`, add `"crates/actions"` to the `members = [...]` list.

**Step 3: Create `src/lib.rs`**

```rust
// iceberg-rust/crates/actions/src/lib.rs

//! Table maintenance actions for Apache Iceberg.
//!
//! Mirrors the Java `org.apache.iceberg.actions` API layer.
//! Provides four operations:
//! - [`ExpireSnapshots`] — remove old snapshots and their exclusive files
//! - [`RewriteManifests`] — merge small manifest files
//! - [`RewriteDataFiles`] — compact small data files (requires a [`FileRewriter`])
//! - [`RemoveOrphanFiles`] — delete files not referenced by any snapshot

pub mod expire_snapshots;
pub mod rewrite_data_files;
pub mod rewrite_manifests;
pub mod remove_orphan_files;

pub use expire_snapshots::{ExpireSnapshots, ExpireSnapshotsResult};
pub use rewrite_data_files::{FileRewriter, RewriteDataFiles, RewriteDataFilesResult};
pub use rewrite_manifests::{RewriteManifests, RewriteManifestsResult};
pub use remove_orphan_files::{RemoveOrphanFiles, RemoveOrphanFilesResult};
```

**Step 4: Verify it compiles**

```bash
cd /Users/mattias.johansson/code/iceberg-rust
cargo build -p iceberg-actions
```
Expected: compile error (modules don't exist yet) — that's fine, proceed to Task 4.

**Step 5: Commit skeleton**

```bash
git add crates/actions/ Cargo.toml
git commit -m "feat: add iceberg-actions crate skeleton"
```

---

## Task 3.5 — Shared test helpers for `iceberg-actions`

All four action test files need the same catalog/table/append scaffolding. Create it once.

**Files:**
- Create: `iceberg-rust/crates/actions/tests/common/mod.rs`

**Step 1: Create shared helpers**

```rust
// iceberg-rust/crates/actions/tests/common/mod.rs

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::catalog::memory::MemoryCatalogBuilder;
use iceberg::catalog::{Catalog, CatalogBuilder, TableCreation};
use iceberg::spec::*;
use iceberg::transaction::{Transaction, ApplyTransactionAction};
use iceberg::{NamespaceIdent, TableIdent};

/// Test context: a MemoryCatalog with one table.
pub struct TestContext {
    pub catalog: Arc<dyn Catalog>,
    pub table_ident: TableIdent,
}

impl TestContext {
    /// Create a fresh catalog + namespace + table named `{prefix}_table`.
    pub async fn new(prefix: &str) -> Self {
        let catalog: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(format!("{prefix}_catalog"), HashMap::new())
                .await
                .unwrap(),
        );

        let ns = NamespaceIdent::new(format!("{prefix}_ns"));
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();

        let schema = Schema::builder()
            .with_fields([
                Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int))),
                Arc::new(NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String))),
            ])
            .build()
            .unwrap();

        let creation = TableCreation::builder()
            .name(format!("{prefix}_table"))
            .schema(schema)
            .build();
        catalog.create_table(&ns, creation).await.unwrap();

        let table_ident = TableIdent::new(ns, format!("{prefix}_table"));
        Self { catalog, table_ident }
    }

    pub async fn load_table(&self) -> iceberg::table::Table {
        self.catalog.load_table(&self.table_ident).await.unwrap()
    }

    /// Append a tiny data file and commit, creating a new snapshot.
    pub async fn append_data_file(&self) {
        let table = self.load_table().await;
        let file_path = format!(
            "{}/data/{}.parquet",
            table.metadata().location(),
            uuid::Uuid::now_v7()
        );

        // Write minimal bytes to FileIO
        table.file_io().new_output(&file_path).unwrap()
            .write(bytes::Bytes::from("fake-parquet-data"))
            .await.unwrap();

        let data_file = DataFile::builder()
            .content(DataContentType::Data)
            .file_path(file_path)
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(17)
            .record_count(1)
            .build()
            .unwrap();

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![data_file]);
        let tx = action.apply(tx).unwrap();
        tx.commit(self.catalog.as_ref()).await.unwrap();
    }
}
```

Note: The exact `DataFile::builder()` API needs verification against the actual `DataFileBuilder` in
`crates/iceberg/src/spec/manifest/data_file.rs`. Check field names and required vs optional fields.
`fast_append()` returns `FastAppendAction` — verify the call chain with `transaction/mod.rs`.

**Step 2: Commit**

```bash
git add crates/actions/tests/
git commit -m "test(iceberg-actions): add shared test context helpers"
```

---

## Task 4 — Implement `ExpireSnapshots`

The simplest of the four actions. Uses `TableUpdate::RemoveSnapshots` (already in iceberg-rust) plus file deletion via `FileIO`.

**Reference:** `iceberg/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/procedures/ExpireSnapshotsProcedure.java`
and `iceberg/core/src/main/java/org/apache/iceberg/actions/BaseExpireSnapshots.java`

**Files:**
- Create: `iceberg-rust/crates/actions/src/expire_snapshots.rs`
- Create: `iceberg-rust/crates/actions/tests/expire_snapshots_test.rs`

**Step 1: Write skeleton + result types**

```rust
// iceberg-rust/crates/actions/src/expire_snapshots.rs

use std::collections::HashSet;
use std::time::SystemTime;

use iceberg::catalog::Catalog;
use iceberg::spec::{ManifestContentType, TableUpdate};
use iceberg::table::Table;
use iceberg::{Error, ErrorKind, Result, TableCommit, TableIdent};

/// Remove snapshots older than a cutoff, then delete all files exclusively
/// referenced by the removed snapshots.
///
/// # Retention policy (mirrors Java)
/// A snapshot is retained if ANY of the following are true:
/// 1. It is referenced by a branch or tag in `table.metadata().refs()`
/// 2. It is an ancestor of a retained snapshot, within the `retain_last` window
/// 3. Its `timestamp_ms` is newer than `older_than`
///
/// Snapshots listed in `snapshot_ids` are ALWAYS expired regardless of the above.
///
/// # Safety
/// Refuses to run if `gc.enabled = false` in table properties.
pub struct ExpireSnapshots<'a> {
    table: &'a Table,
    catalog: &'a dyn Catalog,
    older_than: Option<SystemTime>,
    retain_last: usize,
    snapshot_ids: Vec<i64>,
    clean_expired_metadata: bool,
}

/// Result of expiring snapshots.
#[derive(Debug, Default)]
pub struct ExpireSnapshotsResult {
    pub deleted_data_files_count: u64,
    pub deleted_equality_delete_files_count: u64,
    pub deleted_position_delete_files_count: u64,
    pub deleted_manifest_files_count: u64,
    pub deleted_manifest_lists_count: u64,
    pub deleted_statistics_files_count: u64,
}

impl<'a> ExpireSnapshots<'a> {
    pub fn new(table: &'a Table, catalog: &'a dyn Catalog) -> Self {
        Self {
            table,
            catalog,
            older_than: None,
            retain_last: 1,
            snapshot_ids: vec![],
            clean_expired_metadata: true,
        }
    }

    /// Expire snapshots with timestamp older than `ts`. Default: no cutoff.
    pub fn older_than(mut self, ts: SystemTime) -> Self {
        self.older_than = Some(ts);
        self
    }

    /// Always retain at least this many recent snapshots on the main branch. Default: 1.
    pub fn retain_last(mut self, n: usize) -> Self {
        self.retain_last = n;
        self
    }

    /// Explicitly mark a snapshot ID for expiration regardless of other retention rules.
    pub fn expire_snapshot_id(mut self, id: i64) -> Self {
        self.snapshot_ids.push(id);
        self
    }

    /// Whether to also remove schemas and partition specs not referenced by
    /// any retained snapshot. Default: true.
    pub fn clean_expired_metadata(mut self, v: bool) -> Self {
        self.clean_expired_metadata = v;
        self
    }

    pub async fn execute(self) -> Result<ExpireSnapshotsResult> {
        // 1. Check gc.enabled
        let props = self.table.metadata().properties();
        if props.get("gc.enabled").map(String::as_str) == Some("false") {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Cannot expire snapshots: gc.enabled is false",
            ));
        }

        // 2. Determine which snapshot IDs to retain
        let retained = self.compute_retained_snapshot_ids();

        // 3. Identify IDs to expire
        let all_ids: HashSet<i64> = self
            .table
            .metadata()
            .snapshots()
            .map(|s| s.snapshot_id())
            .collect();
        let mut to_expire: HashSet<i64> = all_ids.difference(&retained).copied().collect();

        // Explicit snapshot_ids are always expired (even if they would otherwise be retained)
        for id in &self.snapshot_ids {
            to_expire.insert(*id);
            // but never expire the current snapshot if it's explicitly targeted — protect it
            // (Java behavior: if current snapshot is explicitly listed, it gets expired only
            // after a newer snapshot exists; here we match Java and just add it to the set —
            // the catalog will reject removal of a referenced snapshot via requirements)
        }

        if to_expire.is_empty() {
            return Ok(ExpireSnapshotsResult::default());
        }

        // 4. Find all files referenced by RETAINED snapshots
        let live_files = self.collect_live_files(&retained).await?;

        // 5. Collect files exclusively referenced by EXPIRED snapshots
        let expired_files = self.collect_expired_files(&to_expire, &live_files).await?;

        // 6. Commit the metadata update
        let ident = self.table.identifier().clone();
        let commit = TableCommit::builder()
            .ident(ident)
            .updates(vec![TableUpdate::RemoveSnapshots {
                snapshot_ids: to_expire.into_iter().collect(),
            }])
            .requirements(vec![])
            .build();
        self.catalog.update_table(commit).await?;

        // 7. Delete expired files
        let result = self.delete_files(expired_files).await?;

        Ok(result)
    }

    fn compute_retained_snapshot_ids(&self) -> HashSet<i64> {
        let metadata = self.table.metadata();
        let mut retained = HashSet::new();

        // Spec 5-step retention process:
        // Step 1: start empty
        // Step 2: remove refs where referenced snapshot is older than max-ref-age-ms
        //   (skipped in first iteration — would need per-ref age checking)
        // Step 3: add all snapshots still referenced by branches and tags
        for snapshot_ref in metadata.refs().values() {
            retained.insert(snapshot_ref.snapshot_id);
        }

        // Step 4: for each branch, add ancestors up to retain_last
        // (simplified: only handles main branch; full impl should iterate all branches)
        if let Some(current) = metadata.current_snapshot() {
            let mut count = 0;
            let mut snap_id = Some(current.snapshot_id());
            while let Some(id) = snap_id {
                if count >= self.retain_last {
                    break;
                }
                retained.insert(id);
                count += 1;
                snap_id = metadata.snapshot_by_id(id)
                    .and_then(|s| s.parent_snapshot_id());
            }
        }

        // Retain snapshots newer than older_than
        if let Some(cutoff) = &self.older_than {
            let cutoff_ms = cutoff
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            for snap in metadata.snapshots() {
                if snap.timestamp_ms() > cutoff_ms {
                    retained.insert(snap.snapshot_id());
                }
            }
        }

        retained
    }

    async fn collect_live_files(&self, retained_ids: &HashSet<i64>) -> Result<HashSet<String>> {
        let mut live = HashSet::new();
        let metadata = self.table.metadata();
        let file_io = self.table.file_io();

        for snap_id in retained_ids {
            let Some(snap) = metadata.snapshot_by_id(*snap_id) else { continue };
            live.insert(snap.manifest_list().to_string());

            let manifest_list = snap.load_manifest_list(file_io, metadata).await?;
            for manifest_file in manifest_list.entries() {
                live.insert(manifest_file.manifest_path.clone());
                let bytes = file_io.new_input(&manifest_file.manifest_path)?.read().await?;
                let (_, entries) = iceberg::spec::Manifest::try_from_avro_bytes(&bytes)?;
                for entry in entries.iter().filter(|e| e.is_alive()) {
                    live.insert(entry.data_file.file_path.clone());
                }
            }
        }
        Ok(live)
    }

    async fn collect_expired_files(
        &self,
        expired_ids: &HashSet<i64>,
        live_files: &HashSet<String>,
    ) -> Result<ExpiredFiles> {
        let mut result = ExpiredFiles::default();
        let metadata = self.table.metadata();
        let file_io = self.table.file_io();

        for snap_id in expired_ids {
            let Some(snap) = metadata.snapshot_by_id(*snap_id) else { continue };
            let manifest_list_path = snap.manifest_list().to_string();
            if !live_files.contains(&manifest_list_path) {
                result.manifest_lists.push(manifest_list_path.clone());
            }

            let manifest_list = snap.load_manifest_list(file_io, metadata).await?;
            for manifest_file in manifest_list.entries() {
                if !live_files.contains(&manifest_file.manifest_path) {
                    result.manifests.push(manifest_file.manifest_path.clone());
                }
                let bytes = file_io.new_input(&manifest_file.manifest_path)?.read().await?;
                let (_, entries) = iceberg::spec::Manifest::try_from_avro_bytes(&bytes)?;
                for entry in &entries {
                    if !entry.is_alive() { continue; }
                    let path = &entry.data_file.file_path;
                    if !live_files.contains(path) {
                        use iceberg::spec::DataContentType;
                        match entry.data_file.content {
                            DataContentType::Data => result.data_files.push(path.clone()),
                            DataContentType::EqualityDeletes => result.eq_deletes.push(path.clone()),
                            DataContentType::PositionDeletes => result.pos_deletes.push(path.clone()),
                        }
                    }
                }
            }
        }
        Ok(result)
    }

    async fn delete_files(&self, expired: ExpiredFiles) -> Result<ExpireSnapshotsResult> {
        let file_io = self.table.file_io();
        let mut result = ExpireSnapshotsResult::default();

        for path in &expired.data_files {
            file_io.delete(path).await?;
            result.deleted_data_files_count += 1;
        }
        for path in &expired.eq_deletes {
            file_io.delete(path).await?;
            result.deleted_equality_delete_files_count += 1;
        }
        for path in &expired.pos_deletes {
            file_io.delete(path).await?;
            result.deleted_position_delete_files_count += 1;
        }
        for path in &expired.manifests {
            file_io.delete(path).await?;
            result.deleted_manifest_files_count += 1;
        }
        for path in &expired.manifest_lists {
            file_io.delete(path).await?;
            result.deleted_manifest_lists_count += 1;
        }

        Ok(result)
    }
}

#[derive(Default)]
struct ExpiredFiles {
    data_files: Vec<String>,
    eq_deletes: Vec<String>,
    pos_deletes: Vec<String>,
    manifests: Vec<String>,
    manifest_lists: Vec<String>,
}
```

**Step 2: Write integration tests (porting Java)**

Create `iceberg-rust/crates/actions/tests/expire_snapshots_test.rs`. Port from:
`iceberg/spark/v4.1/spark-extensions/src/test/java/org/apache/iceberg/spark/extensions/TestExpireSnapshotsProcedure.java`

Key tests to port (map each Java test method to a Rust `#[tokio::test]`):

```rust
// iceberg-rust/crates/actions/tests/expire_snapshots_test.rs

mod common;
use common::*;
use iceberg_actions::ExpireSnapshots;

#[tokio::test]
async fn test_expire_snapshots_empty_table() {
    // Java: testExpireSnapshotsEmptyTable
    // Table with no snapshots — expire should succeed and return all-zero counts.
    let ctx = TestContext::new("expire_empty").await;
    let table = ctx.catalog.load_table(&ctx.table_ident).await.unwrap();
    let result = ExpireSnapshots::new(&table, ctx.catalog.as_ref()).execute().await.unwrap();
    assert_eq!(result.deleted_data_files_count, 0);
}

#[tokio::test]
async fn test_expire_snapshots_older_than_current_is_noop() {
    // Java: testExpireSnapshotsWithOlderThanTimestamp (current snapshot must never be expired)
    // Even if older_than is set to future, current snapshot is retained.
    todo!()
}

#[tokio::test]
async fn test_expire_snapshots_retain_last_n() {
    // Java: testExpireSnapshotsRetainLastNSnapshots
    // Table with 5 snapshots, retain_last(3) → 2 snapshots expired, current retained.
    todo!()
}

#[tokio::test]
async fn test_expire_snapshots_explicit_snapshot_id() {
    // Java: testExpireSnapshotsBySnapshotId
    // Explicitly expire a specific snapshot ID.
    todo!()
}

#[tokio::test]
async fn test_expire_snapshots_deletes_orphaned_data_files() {
    // Java: testExpireSnapshotsDeletesFiles
    // After expiry, data files exclusively owned by expired snapshot are deleted from FileIO.
    todo!()
}

#[tokio::test]
async fn test_expire_snapshots_gc_disabled() {
    // Java: testExpireSnapshotsGcDisabled
    // When gc.enabled=false, execute() returns Err.
    todo!()
}

#[tokio::test]
async fn test_expire_snapshots_current_snapshot_never_expired() {
    // Java: (implicit in many tests)
    // Current snapshot is always retained regardless of older_than timestamp.
    todo!()
}

#[tokio::test]
async fn test_expire_snapshots_manifest_files_cleaned() {
    // Java: testExpireSnapshotsDeletesManifestFiles
    // Expired manifests and manifest lists are deleted.
    todo!()
}

// ... total target: 17 tests matching Java coverage
```

Note: Implement each `todo!()` by building the scenario using `MemoryCatalog`, `Transaction::fast_append()`, and `ExpireSnapshots`. Look at `iceberg-rust/crates/iceberg/src/transaction/mod.rs` tests for the table/catalog setup pattern.

**Step 3: Run tests**

```bash
cd /Users/mattias.johansson/code/iceberg-rust
cargo test -p iceberg-actions --test expire_snapshots_test
```
Expected: All PASS.

**Step 4: Lint, format, commit**

```bash
cargo fmt -p iceberg-actions
cargo clippy -p iceberg-actions --all-targets -- -D warnings
git add crates/actions/
git commit -m "feat(iceberg-actions): implement ExpireSnapshots with 17 ported Java tests"
```

---

## Task 5 — Implement `RewriteManifests`

Merges small manifest files into larger ones to speed up query planning. No data file changes.

**Reference:** `iceberg/core/src/main/java/org/apache/iceberg/actions/BaseRewriteManifests.java`
`iceberg/spark/v4.1/spark-extensions/src/test/java/...TestRewriteManifestsProcedure.java`

**Files:**
- Create: `iceberg-rust/crates/actions/src/rewrite_manifests.rs`
- Create: `iceberg-rust/crates/actions/tests/rewrite_manifests_test.rs`

**Step 1: Implement**

```rust
// iceberg-rust/crates/actions/src/rewrite_manifests.rs

use iceberg::catalog::Catalog;
use iceberg::spec::{ManifestContentType, ManifestFile, Operation};
use iceberg::table::Table;
use iceberg::{Result, TableCommit};

const DEFAULT_TARGET_MANIFEST_SIZE: u64 = 8 * 1024 * 1024; // 8 MiB

pub struct RewriteManifests<'a> {
    table: &'a Table,
    catalog: &'a dyn Catalog,
    target_size_bytes: u64,
    spec_id: Option<i32>,
}

#[derive(Debug, Default)]
pub struct RewriteManifestsResult {
    pub rewritten_manifests_count: u32,
    pub added_manifests_count: u32,
}

impl<'a> RewriteManifests<'a> {
    pub fn new(table: &'a Table, catalog: &'a dyn Catalog) -> Self {
        Self {
            table,
            catalog,
            target_size_bytes: DEFAULT_TARGET_MANIFEST_SIZE,
            spec_id: None,
        }
    }

    /// Only rewrite manifests smaller than this size (bytes). Default: 8 MiB.
    pub fn target_size_bytes(mut self, bytes: u64) -> Self {
        self.target_size_bytes = bytes;
        self
    }

    /// Only rewrite manifests for this partition spec ID. Default: current spec.
    pub fn spec_id(mut self, id: i32) -> Self {
        self.spec_id = Some(id);
        self
    }

    pub async fn execute(self) -> Result<RewriteManifestsResult> {
        let metadata = self.table.metadata();
        let file_io = self.table.file_io();
        let target_spec_id = self.spec_id
            .unwrap_or_else(|| metadata.default_partition_spec().spec_id());

        let current_snapshot = match metadata.current_snapshot() {
            Some(s) => s,
            None => return Ok(RewriteManifestsResult::default()),
        };

        let manifest_list = current_snapshot.load_manifest_list(file_io, metadata).await?;

        // Partition manifests: small ones for rewrite vs large ones to keep
        let (to_rewrite, to_keep): (Vec<_>, Vec<_>) = manifest_list
            .entries()
            .iter()
            .cloned()
            .partition(|m| {
                m.spec_id == target_spec_id
                    && (m.manifest_length as u64) < self.target_size_bytes
            });

        if to_rewrite.len() <= 1 {
            // Nothing to merge
            return Ok(RewriteManifestsResult::default());
        }

        let rewritten_count = to_rewrite.len() as u32;

        // Read all entries from manifests to rewrite
        let mut all_entries = vec![];
        for manifest_file in &to_rewrite {
            let bytes = file_io.new_input(&manifest_file.manifest_path)?.read().await?;
            let (_, entries) = iceberg::spec::Manifest::try_from_avro_bytes(&bytes)?;
            all_entries.extend(entries);
        }

        // Write a new merged manifest
        // Use ManifestWriter from iceberg::spec (already public)
        // Location: same dir as existing manifests
        let new_manifest_path = format!(
            "{}/metadata/{}-m0.avro",
            metadata.location(),
            uuid::Uuid::now_v7()
        );
        let new_manifest_file = write_manifest(
            &new_manifest_path,
            all_entries,
            metadata,
            target_spec_id,
            file_io,
        ).await?;

        // Build new manifest list: new merged manifest + unchanged manifests
        let mut new_manifests = vec![new_manifest_file];
        new_manifests.extend(to_keep);

        // Commit: create new snapshot with new_manifests as manifest list
        // Use Transaction::rewrite_manifests_snapshot (to be added to iceberg) or
        // build the commit directly. For now, use the approach below:
        commit_new_manifest_list(
            self.table,
            self.catalog,
            new_manifests,
            current_snapshot.snapshot_id(),
        ).await?;

        Ok(RewriteManifestsResult {
            rewritten_manifests_count: rewritten_count,
            added_manifests_count: 1,
        })
    }
}

/// Write all entries into a new manifest file and return the ManifestFile metadata.
async fn write_manifest(
    path: &str,
    entries: Vec<iceberg::spec::ManifestEntry>,
    metadata: &iceberg::spec::TableMetadata,
    spec_id: i32,
    file_io: &iceberg::io::FileIO,
) -> Result<ManifestFile> {
    // Use iceberg::spec::ManifestWriter
    // Look at SnapshotProducer::new_manifest_writer() for the pattern.
    // ManifestWriter is public in iceberg::spec — use it directly.
    todo!("implement using iceberg::spec::ManifestWriter")
}

/// Create a new snapshot that has `new_manifest_list` as its manifest list.
/// This is a pure metadata operation — no data files change.
async fn commit_new_manifest_list(
    table: &Table,
    catalog: &dyn Catalog,
    new_manifests: Vec<ManifestFile>,
    parent_snapshot_id: i64,
) -> Result<()> {
    // Build a transaction action that creates a new snapshot with the given manifest list.
    // Two options:
    // A) Add RewriteManifestsAction to the iceberg transaction module (preferred, mirrors Java)
    // B) Directly build TableUpdate::AddSnapshot + SetSnapshotRef here
    // Use option A: add a thin transaction action in crates/iceberg/src/transaction/rewrite_manifests.rs
    // following the same pattern as RewriteFilesAction.
    todo!("implement via Transaction::rewrite_manifests_snapshot()")
}
```

**Important implementation note for `commit_new_manifest_list`:**
Add a `RewriteManifestsSnapshotAction` to `iceberg-rust/crates/iceberg/src/transaction/` following
the same `TransactionAction` pattern as `RewriteFilesAction`. Its `SnapshotProduceOperation` should:
- `operation()` → `Operation::Append`
- `delete_entries()` → `Ok(vec![])` (no data changes)
- `existing_manifest()` → return the pre-built `new_manifests` list

**Step 2: Tests (11, ported from Java)**

```rust
// iceberg-rust/crates/actions/tests/rewrite_manifests_test.rs

#[tokio::test]
async fn test_rewrite_manifests_empty_table() { todo!() }

#[tokio::test]
async fn test_rewrite_manifests_merges_small_manifests() {
    // Create table with many small manifests; after rewrite, fewer manifests exist.
    todo!()
}

#[tokio::test]
async fn test_rewrite_manifests_noop_when_already_large() {
    // If all manifests exceed target_size, result should be (0, 0).
    todo!()
}

#[tokio::test]
async fn test_rewrite_manifests_single_manifest_noop() {
    // Only one manifest — nothing to merge. Result: (0, 0).
    todo!()
}

#[tokio::test]
async fn test_rewrite_manifests_spec_id_targeting() {
    // Only manifests matching target spec_id are rewritten.
    todo!()
}

// ... total: 11 tests
```

**Step 3: Run**

```bash
cargo test -p iceberg-actions --test rewrite_manifests_test
```

**Step 4: Commit**

```bash
cargo fmt --all && cargo clippy -p iceberg-actions --all-targets -- -D warnings
git add crates/actions/ crates/iceberg/src/transaction/
git commit -m "feat(iceberg-actions): implement RewriteManifests with 11 ported Java tests"
```

---

## Task 6 — Implement `RewriteDataFiles` + `FileRewriter` trait

The most complex action. Defines a `FileRewriter` trait that computes can implement. Core logic: bin-pack selection and `RewriteFilesAction` commit.

**Reference:** `iceberg/core/src/main/java/org/apache/iceberg/actions/BaseRewriteDataFiles.java`
`iceberg/spark/v4.1/spark-extensions/src/test/java/...TestRewriteDataFilesProcedure.java`

**Files:**
- Create: `iceberg-rust/crates/actions/src/rewrite_data_files.rs`
- Create: `iceberg-rust/crates/actions/tests/rewrite_data_files_test.rs`

**Step 1: Implement**

```rust
// iceberg-rust/crates/actions/src/rewrite_data_files.rs

use async_trait::async_trait;
use iceberg::catalog::Catalog;
use iceberg::spec::{DataFile, DataContentType};
use iceberg::table::Table;
use iceberg::{Result};

const DEFAULT_TARGET_FILE_SIZE: u64 = 512 * 1024 * 1024;  // 512 MiB
const DEFAULT_MIN_FILE_SIZE: u64 = 384 * 1024 * 1024;      // 384 MiB = 75%
const DEFAULT_MAX_FILE_SIZE: u64 = 921 * 1024 * 1024;      // 921 MiB = 180%
const DEFAULT_MIN_INPUT_FILES: usize = 5;
const DEFAULT_MAX_FILE_GROUP_SIZE: u64 = 100 * 1024 * 1024 * 1024; // 100 GiB

/// Pluggable interface for reading a group of data files and writing new compacted files.
/// `DataFusionFileRewriter` in iceberg-datafusion implements this.
#[async_trait]
pub trait FileRewriter: Send + Sync {
    /// Given a list of data files belonging to the same partition, read all rows
    /// and write them into new file(s). Return the new DataFile objects.
    async fn rewrite_files(&self, table: &Table, group: Vec<DataFile>) -> Result<Vec<DataFile>>;
}

/// Compact small data files into larger ones using a pluggable [`FileRewriter`].
pub struct RewriteDataFiles<'a, R: FileRewriter> {
    table: &'a Table,
    catalog: &'a dyn Catalog,
    rewriter: R,
    target_file_size_bytes: u64,
    min_file_size_bytes: u64,
    max_file_size_bytes: u64,
    min_input_files: usize,
    max_file_group_size_bytes: u64,
    use_starting_sequence_number: bool,
    partial_progress: bool,
}

#[derive(Debug, Default)]
pub struct RewriteDataFilesResult {
    pub rewritten_data_files_count: u32,
    pub added_data_files_count: u32,
    pub rewritten_bytes_count: u64,
    pub failed_data_files_count: u32,
}

impl<'a, R: FileRewriter> RewriteDataFiles<'a, R> {
    pub fn new(table: &'a Table, catalog: &'a dyn Catalog, rewriter: R) -> Self {
        Self {
            table,
            catalog,
            rewriter,
            target_file_size_bytes: DEFAULT_TARGET_FILE_SIZE,
            min_file_size_bytes: DEFAULT_MIN_FILE_SIZE,
            max_file_size_bytes: DEFAULT_MAX_FILE_SIZE,
            min_input_files: DEFAULT_MIN_INPUT_FILES,
            max_file_group_size_bytes: DEFAULT_MAX_FILE_GROUP_SIZE,
            use_starting_sequence_number: true,
            partial_progress: false,
        }
    }

    pub fn target_file_size_bytes(mut self, bytes: u64) -> Self { self.target_file_size_bytes = bytes; self }
    pub fn min_file_size_bytes(mut self, bytes: u64) -> Self { self.min_file_size_bytes = bytes; self }
    pub fn max_file_size_bytes(mut self, bytes: u64) -> Self { self.max_file_size_bytes = bytes; self }
    pub fn min_input_files(mut self, n: usize) -> Self { self.min_input_files = n; self }
    pub fn max_file_group_size_bytes(mut self, bytes: u64) -> Self { self.max_file_group_size_bytes = bytes; self }
    /// Default: true. Set data sequence number to starting snapshot's seq# to avoid
    /// conflicts with concurrent equality-delete additions. See design doc §spec-discrepancies.
    pub fn use_starting_sequence_number(mut self, v: bool) -> Self { self.use_starting_sequence_number = v; self }
    pub fn partial_progress(mut self, v: bool) -> Self { self.partial_progress = v; self }

    pub async fn execute(self) -> Result<RewriteDataFilesResult> {
        let metadata = self.table.metadata();
        let file_io = self.table.file_io();

        let current_snapshot = match metadata.current_snapshot() {
            Some(s) => s,
            None => return Ok(RewriteDataFilesResult::default()),
        };

        let starting_snapshot_id = current_snapshot.snapshot_id();
        let starting_seq_num = current_snapshot.sequence_number();

        // 1. Collect all live data files (not delete files) grouped by partition
        let file_groups = self.build_file_groups(current_snapshot, file_io, metadata).await?;

        if file_groups.is_empty() {
            return Ok(RewriteDataFilesResult::default());
        }

        // 2. Rewrite each group and commit
        let mut result = RewriteDataFilesResult::default();

        for group in file_groups {
            let old_files = group.clone();
            let old_bytes: u64 = old_files.iter().map(|f| f.file_size_in_bytes).sum();

            match self.rewriter.rewrite_files(self.table, group).await {
                Ok(new_files) => {
                    result.rewritten_data_files_count += old_files.len() as u32;
                    result.added_data_files_count += new_files.len() as u32;
                    result.rewritten_bytes_count += old_bytes;

                    // Build RewriteFilesAction and commit via Transaction
                    let mut rewrite = RewriteFilesAction::new()
                        .delete_files(old_files)
                        .add_files(new_files)
                        .validate_from_snapshot(starting_snapshot_id);

                    if self.use_starting_sequence_number {
                        rewrite = rewrite.data_sequence_number(starting_seq_num);
                    }

                    let tx = rewrite.apply(Transaction::new(self.table))?;
                    tx.commit(self.catalog).await?;
                }
                Err(_) if self.partial_progress => {
                    result.failed_data_files_count += old_files.len() as u32;
                }
                Err(e) => return Err(e),
            }
        }

        Ok(result)
    }

    async fn build_file_groups(
        &self,
        snapshot: &iceberg::spec::Snapshot,
        file_io: &iceberg::io::FileIO,
        metadata: &iceberg::spec::TableMetadata,
    ) -> Result<Vec<Vec<DataFile>>> {
        // 1. Collect all data files from manifests
        let manifest_list = snapshot.load_manifest_list(file_io, metadata).await?;
        let mut all_files: Vec<DataFile> = vec![];

        for manifest_file in manifest_list.entries() {
            if manifest_file.content != iceberg::spec::ManifestContentType::Data {
                continue;
            }
            let bytes = file_io.new_input(&manifest_file.manifest_path)?.read().await?;
            let (_, entries) = iceberg::spec::Manifest::try_from_avro_bytes(&bytes)?;
            for entry in entries.into_iter().filter(|e| e.is_alive()) {
                if entry.data_file.content == DataContentType::Data {
                    all_files.push(entry.data_file);
                }
            }
        }

        // 2. Group by partition (using partition struct as key)
        let mut by_partition: std::collections::HashMap<String, Vec<DataFile>> =
            std::collections::HashMap::new();
        for file in all_files {
            // Serialize partition struct as a grouping key
            let key = format!("{:?}", file.partition);
            by_partition.entry(key).or_default().push(file);
        }

        // 3. Within each partition, apply bin-packing and selection criteria
        let mut groups = vec![];
        for (_partition, files) in by_partition {
            let candidates: Vec<DataFile> = files
                .into_iter()
                .filter(|f| {
                    f.file_size_in_bytes < self.min_file_size_bytes
                        || f.file_size_in_bytes > self.max_file_size_bytes
                })
                .collect();

            if candidates.len() < self.min_input_files {
                continue;
            }

            // Bin-pack: split into groups not exceeding max_file_group_size_bytes
            let mut current_group: Vec<DataFile> = vec![];
            let mut current_size: u64 = 0;

            for file in candidates {
                if current_size + file.file_size_in_bytes > self.max_file_group_size_bytes
                    && !current_group.is_empty()
                {
                    groups.push(current_group.clone());
                    current_group.clear();
                    current_size = 0;
                }
                current_size += file.file_size_in_bytes;
                current_group.push(file);
            }
            if current_group.len() >= self.min_input_files {
                groups.push(current_group);
            }
        }

        Ok(groups)
    }
}
```

Note: Transactions are created via `Transaction::new(&table)`. Actions are applied via `action.apply(tx)?` which returns the modified transaction. Then `tx.commit(&catalog).await?` commits.

**Step 2: Tests (20, ported from Java)**

```rust
// iceberg-rust/crates/actions/tests/rewrite_data_files_test.rs

// For these tests we need a FileRewriter implementation.
// Create a simple PassthroughFileRewriter that returns input files unchanged
// (for testing the selection/grouping logic without real I/O).

struct PassthroughFileRewriter;

#[async_trait]
impl FileRewriter for PassthroughFileRewriter {
    async fn rewrite_files(&self, _table: &Table, group: Vec<DataFile>) -> Result<Vec<DataFile>> {
        Ok(group) // no-op: same files
    }
}

#[tokio::test]
async fn test_rewrite_data_files_empty_table() { todo!() }

#[tokio::test]
async fn test_rewrite_data_files_below_min_input_files_is_noop() {
    // Group has fewer than min_input_files (5) — not rewritten.
    todo!()
}

#[tokio::test]
async fn test_rewrite_data_files_small_files_selected() {
    // Files < min_file_size_bytes are candidates for compaction.
    todo!()
}

#[tokio::test]
async fn test_rewrite_data_files_large_files_selected() {
    // Files > max_file_size_bytes are candidates for splitting.
    todo!()
}

#[tokio::test]
async fn test_rewrite_data_files_optimal_size_files_skipped() {
    // Files between min and max size are not rewritten.
    todo!()
}

#[tokio::test]
async fn test_rewrite_data_files_groups_by_partition() {
    // Files from different partitions are in separate groups.
    todo!()
}

#[tokio::test]
async fn test_rewrite_data_files_max_file_group_size() {
    // A single partition with files exceeding max_file_group_size_bytes
    // is split into multiple groups.
    todo!()
}

#[tokio::test]
async fn test_rewrite_data_files_use_starting_sequence_number() {
    // New files get starting snapshot's sequence number (not commit-time).
    todo!()
}

#[tokio::test]
async fn test_rewrite_data_files_partial_progress() {
    // With partial_progress=true, a group rewrite failure doesn't abort others.
    todo!()
}

#[tokio::test]
async fn test_rewrite_data_files_fails_missing_file_no_partial() {
    // With partial_progress=false, a rewriter error returns Err.
    todo!()
}

// ... total: ~20 tests
```

**Step 3: Run, lint, commit**

```bash
cargo test -p iceberg-actions --test rewrite_data_files_test
cargo fmt --all && cargo clippy -p iceberg-actions --all-targets -- -D warnings
git commit -am "feat(iceberg-actions): implement RewriteDataFiles + FileRewriter trait"
```

---

## Task 7 — Implement `RemoveOrphanFiles`

Uses `FileIO::list()` (Task 1). Lists all files in storage, cross-references against all snapshots' metadata.

**Reference:** `iceberg/core/src/main/java/org/apache/iceberg/actions/BaseDeleteOrphanFiles.java`
`iceberg/spark/v4.1/spark-extensions/src/test/java/...TestRemoveOrphanFilesProcedure.java`

**Files:**
- Create: `iceberg-rust/crates/actions/src/remove_orphan_files.rs`
- Create: `iceberg-rust/crates/actions/tests/remove_orphan_files_test.rs`

**Step 1: Implement**

```rust
// iceberg-rust/crates/actions/src/remove_orphan_files.rs

use std::collections::HashSet;
use std::time::{Duration, SystemTime};

use futures::TryStreamExt;
use iceberg::table::Table;
use iceberg::{Error, ErrorKind, Result};

const DEFAULT_OLDER_THAN_DAYS: u64 = 3;

pub struct RemoveOrphanFiles<'a> {
    table: &'a Table,
    older_than: SystemTime,
    location: Option<String>,
    dry_run: bool,
}

#[derive(Debug, Default)]
pub struct RemoveOrphanFilesResult {
    pub orphan_file_locations: Vec<String>,
}

impl<'a> RemoveOrphanFiles<'a> {
    pub fn new(table: &'a Table) -> Self {
        Self {
            table,
            older_than: SystemTime::now() - Duration::from_secs(DEFAULT_OLDER_THAN_DAYS * 86400),
            location: None,
            dry_run: false,
        }
    }

    /// Only consider files older than this timestamp as orphans. Default: now - 3 days.
    pub fn older_than(mut self, ts: SystemTime) -> Self { self.older_than = ts; self }

    /// Scan this prefix instead of the full table location. Default: table location.
    pub fn location(mut self, loc: String) -> Self { self.location = Some(loc); self }

    /// Collect orphan file paths but don't delete them.
    pub fn dry_run(mut self, v: bool) -> Self { self.dry_run = v; self }

    pub async fn execute(self) -> Result<RemoveOrphanFilesResult> {
        // 1. Check gc.enabled
        let props = self.table.metadata().properties();
        if props.get("gc.enabled").map(String::as_str) == Some("false") {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Cannot remove orphan files: gc.enabled is false",
            ));
        }

        let file_io = self.table.file_io();
        let metadata = self.table.metadata();

        // 2. Build set of all referenced files (from ALL snapshots in metadata)
        let referenced = self.collect_all_referenced_files().await?;

        // 3. List all files in the table location
        let scan_location = self
            .location
            .as_deref()
            .unwrap_or(metadata.location());

        let cutoff_ms = self.older_than
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        let all_files: Vec<String> = file_io.list(scan_location).await?
            .try_collect()
            .await?;

        // 4. Orphans = files in storage, not in referenced set
        //    (FileIO::list doesn't provide mtime; we'll skip mtime filtering for now
        //     and note this as a known limitation — see README)
        let mut orphans = vec![];
        for path in all_files {
            if !referenced.contains(&path) {
                orphans.push(path);
            }
        }

        // 5. Delete (unless dry_run)
        if !self.dry_run {
            for path in &orphans {
                file_io.delete(path).await?;
            }
        }

        Ok(RemoveOrphanFilesResult { orphan_file_locations: orphans })
    }

    async fn collect_all_referenced_files(&self) -> Result<HashSet<String>> {
        let mut referenced = HashSet::new();
        let metadata = self.table.metadata();
        let file_io = self.table.file_io();

        for snap in metadata.snapshots() {
            referenced.insert(snap.manifest_list().to_string());

            let manifest_list = snap.load_manifest_list(file_io, metadata).await?;
            for manifest_file in manifest_list.entries() {
                referenced.insert(manifest_file.manifest_path.clone());

                let bytes = file_io.new_input(&manifest_file.manifest_path)?.read().await?;
                let (_, entries) = iceberg::spec::Manifest::try_from_avro_bytes(&bytes)?;
                for entry in &entries {
                    referenced.insert(entry.data_file.file_path.clone());
                }
            }
        }

        // Current metadata file
        if let Some(loc) = self.table.metadata_location() {
            referenced.insert(loc.to_string());
        }

        // Metadata log (previous metadata.json files tracked by the table)
        for log_entry in metadata.metadata_log() {
            referenced.insert(log_entry.metadata_file.clone());
        }

        // Statistics files (Puffin format)
        for stats_file in metadata.statistics_iter() {
            referenced.insert(stats_file.blob_metadata.first()
                .map(|b| b.fields.get("file-path").cloned().unwrap_or_default())
                .unwrap_or_default());
            // Note: check the actual StatisticsFile struct for the file path field
            // The exact accessor may differ — verify at implementation time
        }

        // Partition statistics files
        for part_stats in metadata.partition_statistics_iter() {
            referenced.insert(part_stats.statistics_path.clone());
        }

        Ok(referenced)
    }
}
```

**Known limitations to document in README:**
1. `FileIO::list()` does not return file modification timestamps. The `older_than` parameter is present in the API for forward compatibility but mtime-based filtering is not implemented. All unreferenced files are treated as orphan candidates. **Safety recommendation:** use `dry_run(true)` first to inspect candidates before deletion.
2. The statistics file path extraction above is approximate — verify the exact `StatisticsFile` struct accessor at implementation time.

**Step 2: Tests (17, ported from Java)**

```rust
// iceberg-rust/crates/actions/tests/remove_orphan_files_test.rs

#[tokio::test]
async fn test_remove_orphan_files_empty_table() { todo!() }

#[tokio::test]
async fn test_remove_orphan_files_detects_orphan() {
    // Write a file directly to FileIO (not via transaction) — it should be detected.
    todo!()
}

#[tokio::test]
async fn test_remove_orphan_files_dry_run() {
    // With dry_run=true, orphan is reported but not deleted.
    todo!()
}

#[tokio::test]
async fn test_remove_orphan_files_gc_disabled() {
    // Returns Err when gc.enabled=false.
    todo!()
}

#[tokio::test]
async fn test_remove_orphan_files_does_not_delete_live_files() {
    // Files referenced by the current snapshot are NOT touched.
    todo!()
}

#[tokio::test]
async fn test_remove_orphan_files_after_expire_snapshots() {
    // After expire_snapshots, remaining orphan data files are cleaned.
    todo!()
}

#[tokio::test]
async fn test_remove_orphan_files_location_scoped() {
    // With explicit location, only files under that prefix are scanned.
    todo!()
}

// ... total: 17 tests
```

**Step 3: Run, lint, commit**

```bash
cargo test -p iceberg-actions --test remove_orphan_files_test
cargo fmt --all && cargo clippy -p iceberg-actions --all-targets -- -D warnings
git commit -am "feat(iceberg-actions): implement RemoveOrphanFiles with 17 ported Java tests"
```

---

## Task 8 — `DataFusionFileRewriter` in `iceberg-datafusion`

Implements `FileRewriter` from `iceberg-actions` using DataFusion's execution engine to read and write parquet files.

**Files:**
- Create: `iceberg-rust/crates/integrations/datafusion/src/actions/mod.rs`
- Create: `iceberg-rust/crates/integrations/datafusion/src/actions/datafusion_file_rewriter.rs`
- Modify: `iceberg-rust/crates/integrations/datafusion/src/lib.rs`
- Modify: `iceberg-rust/crates/integrations/datafusion/Cargo.toml`

**Step 1: Add dependency**

In `iceberg-rust/crates/integrations/datafusion/Cargo.toml`:

```toml
[dependencies]
# ... existing ...
iceberg-actions = { path = "../../actions" }
```

**Step 2: Implement `DataFusionFileRewriter`**

```rust
// iceberg-rust/crates/integrations/datafusion/src/actions/datafusion_file_rewriter.rs

use async_trait::async_trait;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::*;
use iceberg::spec::DataFile;
use iceberg::table::Table;
use iceberg::Result;
use iceberg_actions::FileRewriter;

use crate::physical_plan::write::IcebergWriteExec;
use crate::table::IcebergStaticTableProvider;

/// A [`FileRewriter`] that uses DataFusion to read input parquet files,
/// execute them through DataFusion's execution engine, and write compacted parquet
/// files using the table's `TaskWriter`.
pub struct DataFusionFileRewriter {
    session_ctx: SessionContext,
}

impl DataFusionFileRewriter {
    pub fn new(session_ctx: SessionContext) -> Self {
        Self { session_ctx }
    }

    /// Create with default `SessionContext`.
    pub fn default_ctx() -> Self {
        Self::new(SessionContext::new())
    }
}

#[async_trait]
impl FileRewriter for DataFusionFileRewriter {
    async fn rewrite_files(&self, table: &Table, group: Vec<DataFile>) -> Result<Vec<DataFile>> {
        if group.is_empty() {
            return Ok(vec![]);
        }

        // 1. Register the input files as a temporary parquet table in DataFusion
        let file_paths: Vec<String> = group.iter().map(|f| f.file_path.clone()).collect();

        // Use DataFusion's parquet reader directly on the file paths
        // (This assumes the files are accessible via the local filesystem or
        //  object store configured in the SessionContext)
        let ctx = &self.session_ctx;
        let df = ctx.read_parquet(file_paths, ParquetReadOptions::default()).await
            .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::Unexpected, e.to_string()))?;

        // 2. Collect all rows
        let batches = df.collect().await
            .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::Unexpected, e.to_string()))?;

        if batches.is_empty() {
            return Ok(vec![]);
        }

        // 3. Write new compacted file(s) using iceberg TaskWriter
        // Use the same write path as IcebergWriteExec in physical_plan/write.rs
        let schema = table.metadata().current_schema();
        let arrow_schema = iceberg::arrow::schema_to_arrow_schema(schema)?;
        let partition_spec = table.metadata().default_partition_spec().clone();

        // Build writer (mirrors write.rs setup)
        use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
        use iceberg::writer::file_writer::ParquetWriterBuilder;
        use iceberg::writer::file_writer::location_generator::{
            DefaultFileNameGenerator, DefaultLocationGenerator,
        };
        use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
        use iceberg::writer::IcebergWriterBuilder;
        use parquet::file::properties::WriterProperties;

        let location_gen = DefaultLocationGenerator::new(table.metadata())?;
        let file_name_gen = DefaultFileNameGenerator::new(
            uuid::Uuid::now_v7().to_string(),
            None,
            iceberg::spec::DataFileFormat::Parquet,
        );

        let parquet_writer_builder = ParquetWriterBuilder::new(
            WriterProperties::default(),
            std::sync::Arc::new(arrow_schema.clone()),
            table.file_io().clone(),
            location_gen,
            file_name_gen,
        );

        let rolling_writer_builder = RollingFileWriterBuilder::new(parquet_writer_builder, None);
        let data_file_writer_builder = DataFileWriterBuilder::new(rolling_writer_builder, None, 0);

        let mut task_writer = crate::task_writer::TaskWriter::try_new(
            data_file_writer_builder,
            false,
            std::sync::Arc::new(arrow_schema),
            std::sync::Arc::new(partition_spec),
        )?;

        for batch in batches {
            task_writer.write(batch).await?;
        }

        let new_data_files = task_writer.close().await?;
        Ok(new_data_files)
    }
}
```

**Step 3: Export from `lib.rs`**

```rust
// In iceberg-rust/crates/integrations/datafusion/src/lib.rs, add:
pub mod actions;
pub use actions::datafusion_file_rewriter::DataFusionFileRewriter;
```

**Step 4: Smoke test**

Add a `#[tokio::test]` in `datafusion_file_rewriter.rs` that:
1. Creates a tiny parquet file in a temp dir
2. Creates a table with that file (via `MemoryCatalog` + `FastAppendAction`)
3. Calls `DataFusionFileRewriter::default_ctx().rewrite_files(&table, vec![file])`
4. Asserts new file(s) are returned

```bash
cargo test -p iceberg-datafusion -- actions
```

**Step 5: Lint, format, commit**

```bash
cargo fmt -p iceberg-datafusion
cargo clippy -p iceberg-datafusion --all-targets -- -D warnings
git commit -am "feat(iceberg-datafusion): add DataFusionFileRewriter implementing FileRewriter"
```

---

## Task 9 — DataFusion end-to-end integration test

Mirrors `MaintenanceSingle.scala`: write data to a table across multiple commits, then run all four maintenance operations in sequence and verify the results.

**Files:**
- Create: `datafusion/datafusion/core/tests/iceberg_maintenance.rs`
- Modify: `datafusion/datafusion/core/Cargo.toml` (add dev-dependencies)

**Step 1: Add dev-dependencies**

In `datafusion/datafusion/core/Cargo.toml`, add to `[dev-dependencies]`:

```toml
iceberg = { path = "../../../iceberg-rust/crates/iceberg" }
iceberg-actions = { path = "../../../iceberg-rust/crates/actions" }
iceberg-datafusion = { path = "../../../iceberg-rust/crates/integrations/datafusion" }
tokio = { version = "*", features = ["rt-multi-thread", "macros"] }
```

Note: Adjust the relative path to match the actual directory layout.
Verify with: `ls /Users/mattias.johansson/code/` to confirm `iceberg-rust` and `datafusion` are siblings.

**Step 2: Write the integration test**

```rust
// datafusion/datafusion/core/tests/iceberg_maintenance.rs
//! Integration test mirroring MaintenanceSingle.scala:
//! writes test data across multiple snapshots, then runs all four
//! maintenance operations in sequence.

use datafusion::execution::context::SessionContext;
use iceberg::catalog::memory::MemoryCatalogBuilder;
use iceberg::catalog::{Catalog, CatalogBuilder, TableCreation};
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type, DataFile, DataFileFormat, DataContentType};
use iceberg::transaction::{Transaction, ApplyTransactionAction};
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_actions::{ExpireSnapshots, RemoveOrphanFiles, RewriteDataFiles, RewriteManifests};
use iceberg_datafusion::DataFusionFileRewriter;
use std::sync::Arc;

/// Build a test catalog with a simple table (id: int, name: string).
async fn setup_catalog_and_table() -> (Arc<dyn Catalog>, TableIdent) {
    let catalog: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .load("test_catalog", std::collections::HashMap::new())
            .await
            .unwrap(),
    );

    let ns = NamespaceIdent::new("test_ns".to_string());
    catalog.create_namespace(&ns, std::collections::HashMap::new()).await.unwrap();

    let schema = Schema::builder()
        .with_fields([
            Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int))),
            Arc::new(NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String))),
        ])
        .build()
        .unwrap();

    let creation = TableCreation::builder()
        .name("test_table".to_string())
        .schema(schema)
        .build();
    catalog.create_table(&ns, creation).await.unwrap();

    let ident = TableIdent::new(ns, "test_table".to_string());
    (catalog, ident)
}

/// Append a small data file to the table via FastAppendAction, creating a new snapshot.
async fn append_batch(catalog: &Arc<dyn Catalog>, ident: &TableIdent, batch_id: i32) {
    // 1. Load table
    let table = catalog.load_table(ident).await.unwrap();

    // 2. Write a parquet file to FileIO
    //    (In a real setup, use DataFusion's IcebergWriteExec.
    //     For this test, write a minimal parquet file directly and
    //     construct a DataFile referencing it.)
    let file_path = format!("{}/data/batch-{batch_id}.parquet", table.metadata().location());
    let file_io = table.file_io();

    // Write minimal parquet content via arrow + parquet crate
    // (exact code depends on arrow/parquet crate versions in the workspace)
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;

    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int32Array::from(vec![batch_id * 10, batch_id * 10 + 1])),
            Arc::new(StringArray::from(vec![format!("row_{batch_id}_0"), format!("row_{batch_id}_1")])),
        ],
    ).unwrap();

    // Write to parquet via parquet crate's ArrowWriter
    let mut buf = Vec::new();
    {
        use parquet::arrow::ArrowWriter;
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    file_io.new_output(&file_path).unwrap()
        .write(bytes::Bytes::from(buf.clone()))
        .await
        .unwrap();

    // 3. Build DataFile metadata
    let data_file = DataFile::builder()
        .content(DataContentType::Data)
        .file_path(file_path)
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(buf.len() as u64)
        .record_count(2)
        .build()
        .unwrap();

    // 4. Commit via FastAppendAction
    let tx = Transaction::new(&table);
    let action = tx.fast_append().add_data_files(vec![data_file]);
    let tx = action.apply(tx).unwrap();
    tx.commit(catalog.as_ref()).await.unwrap();
}

#[tokio::test]
async fn test_maintenance_single_equivalent() {
    // ---- Setup ----
    let (catalog, ident) = setup_catalog_and_table().await;

    // Write 5 small batches → 5 snapshots, 5 separate small data files
    for i in 0..5 {
        append_batch(&catalog, &ident, i).await;
    }

    let table = catalog.load_table(&ident).await.unwrap();
    assert_eq!(table.metadata().snapshots().count(), 5);

    // ---- 1. Compact data files ----
    let ctx = SessionContext::new();
    let result = RewriteDataFiles::new(&table, catalog.as_ref(), DataFusionFileRewriter::new(ctx))
        .min_input_files(2) // lower threshold for test
        .execute()
        .await
        .unwrap();

    assert!(result.rewritten_data_files_count > 0, "expected some files to be compacted");

    // ---- 2. Rewrite manifests ----
    let table = catalog.load_table(&ident).await.unwrap(); // reload after commit
    let result = RewriteManifests::new(&table, catalog.as_ref())
        .target_size_bytes(1) // force merge by setting tiny target
        .execute()
        .await
        .unwrap();

    // After compaction we had several small manifests — they should now be merged.
    // (result may be 0 if there's only 1 manifest — that's valid too)
    let _ = result;

    // ---- 3. Expire snapshots ----
    let table = catalog.load_table(&ident).await.unwrap();
    let snapshot_count_before = table.metadata().snapshots().count();

    let result = ExpireSnapshots::new(&table, catalog.as_ref())
        .retain_last(2)
        .execute()
        .await
        .unwrap();

    let table = catalog.load_table(&ident).await.unwrap();
    assert!(
        table.metadata().snapshots().count() <= 2,
        "expected at most 2 snapshots after expiry"
    );
    assert!(
        result.deleted_manifest_lists_count > 0 || snapshot_count_before <= 2,
        "expected manifest lists to be cleaned"
    );

    // ---- 4. Remove orphan files ----
    let result = RemoveOrphanFiles::new(&table)
        .dry_run(false)
        .execute()
        .await
        .unwrap();

    // After proper expiry and compaction there should be no orphans, or at most a few.
    println!("Orphan files found: {:?}", result.orphan_file_locations);

    println!("Maintenance complete.");
}
```

**Step 3: Run**

```bash
cd /Users/mattias.johansson/code/datafusion
cargo test --test iceberg_maintenance -- --nocapture
```
Expected: test runs and passes (all 4 operations succeed without error).

**Step 4: Lint, format, commit in datafusion repo**

```bash
cd /Users/mattias.johansson/code/datafusion
cargo fmt --all
cargo clippy --all-targets --all-features -- -D warnings
git add datafusion/core/tests/iceberg_maintenance.rs datafusion/core/Cargo.toml
git commit -m "test: add iceberg maintenance integration test (MaintenanceSingle equivalent)"
```

---

## Task 9.5 — Polaris smoke test (optional, `#[ignore]`)

A skeleton test that connects to local Polaris via `iceberg-catalog-rest`, validating that the actions work against a real catalog. Tagged `#[ignore]` so it doesn't run in CI.

**Files:**
- Create: `iceberg-rust/crates/actions/tests/polaris_smoke_test.rs`
- Modify: `iceberg-rust/crates/actions/Cargo.toml` (add `iceberg-catalog-rest` dev-dep)

**Step 1: Add dev-dependency**

```toml
[dev-dependencies]
iceberg-catalog-rest = { workspace = true }
```

**Step 2: Write the test**

```rust
// iceberg-rust/crates/actions/tests/polaris_smoke_test.rs

//! Smoke test against local Polaris catalog at http://localhost:8181/api/catalog.
//! Requires: CATALOG_NAME=funnel-transform-local-iceberg podman compose ...
//! Run with: cargo test -p iceberg-actions --test polaris_smoke_test -- --ignored

use std::collections::HashMap;

#[tokio::test]
#[ignore = "requires local Polaris running on port 8181"]
async fn test_maintenance_against_polaris() {
    // 1. Build REST catalog pointing at local Polaris
    // let catalog = RestCatalogBuilder::default()
    //     .load("polaris", HashMap::from([
    //         ("uri".into(), "http://localhost:8181/api/catalog".into()),
    //         ("warehouse".into(), "funnel-transform-local-iceberg".into()),
    //         ("credential".into(), "root:s3cr3t".into()),
    //     ]))
    //     .await
    //     .unwrap();

    // 2. Load an existing table (or create a test one)
    // 3. Run ExpireSnapshots, RewriteManifests, RemoveOrphanFiles
    // 4. Assert no errors
    todo!("implement after MemoryCatalog tests pass — validates REST catalog code path")
}
```

**Step 3: Commit**

```bash
git add crates/actions/tests/polaris_smoke_test.rs crates/actions/Cargo.toml
git commit -m "test(iceberg-actions): add skeleton Polaris smoke test (#[ignore])"
```

---

## Task 10 — README: maintenance guide + spec discrepancy doc

**Files:**
- Create: `datafusion/docs/source/user-guide/iceberg-maintenance.md`

**Content to include:**

1. **Overview**: what the four operations do and when to use them
2. **Quick start example** (Rust code for all 4 operations)
3. **API reference** per operation (builder methods, result types)
4. **Spec discrepancies** (copy from design doc Table §spec-discrepancies)
5. **Known limitations**:
   - `RemoveOrphanFiles` does not filter by file modification time (FileIO::list returns paths only, not timestamps). All unreferenced files are treated as orphan candidates. **Use `dry_run(true)` first.**
   - `ExpireSnapshots` retention: per-branch `min-snapshots-to-keep` and `max-snapshot-age-ms` are applied only for the main branch in the first iteration. Non-main branches retain only their HEAD snapshot.
   - `remove_dangling_deletes` on `RewriteDataFiles` is accepted as a parameter but not implemented (always treated as false).
   - Z-order and sort strategies for `RewriteDataFiles` are not implemented (bin-pack only).
   - `equal_schemes`/`equal_authorities` for multi-scheme storage not implemented.
   - Branch-aware rewrites (write to non-main branches) not implemented.
   - DataFusion changes use local path deps to `~/code/iceberg-rust` and are not upstream-mergeable.
6. **Testing against real Polaris**: how to run with `iceberg-catalog-rest` instead of `MemoryCatalog`

**Step 1: Write the file**

(Use the spec discrepancy table from the design doc verbatim.)

**Step 2: Commit**

```bash
cd /Users/mattias.johansson/code/datafusion
git add docs/source/user-guide/iceberg-maintenance.md
git commit -m "docs: add iceberg table maintenance user guide with spec discrepancies"
```

---

## Checklist before raising PRs

### iceberg-rust PR

```bash
cd /Users/mattias.johansson/code/iceberg-rust
cargo fmt --all
cargo clippy --all-targets --all-features -- -D warnings
cargo test -p iceberg --lib               # core unit tests
cargo test -p iceberg-actions             # all ported Java tests
cargo test -p iceberg-datafusion          # DataFusionFileRewriter smoke test
```

### datafusion PR

```bash
cd /Users/mattias.johansson/code/datafusion
cargo fmt --all
cargo clippy --all-targets --all-features -- -D warnings
cargo test --test iceberg_maintenance
```

---

## Reference files to consult during implementation

| File | Purpose |
|------|---------|
| `iceberg-rust/crates/iceberg/src/transaction/append.rs` | Pattern for TransactionAction + SnapshotProduceOperation |
| `iceberg-rust/crates/iceberg/src/transaction/snapshot.rs` | SnapshotProducer internals |
| `iceberg-rust/crates/iceberg/src/catalog/memory/catalog.rs` | MemoryCatalog setup in tests |
| `iceberg-rust/crates/integrations/datafusion/src/physical_plan/write.rs` | IcebergWriteExec (DataFusion write path) |
| `iceberg-rust/crates/integrations/datafusion/src/task_writer.rs` | TaskWriter API |
| `iceberg/spark/v4.1/spark-extensions/src/test/java/.../TestExpireSnapshotsProcedure.java` | Java tests (17 tests) |
| `iceberg/spark/v4.1/spark-extensions/src/test/java/.../TestRewriteManifestsProcedure.java` | Java tests (11 tests) |
| `iceberg/spark/v4.1/spark-extensions/src/test/java/.../TestRewriteDataFilesProcedure.java` | Java tests (39+ tests) |
| `iceberg/spark/v4.1/spark-extensions/src/test/java/.../TestRemoveOrphanFilesProcedure.java` | Java tests (17 tests) |
| `iceberg/core/src/main/java/org/apache/iceberg/actions/` | Java core action implementations |
| `iceberg/api/src/main/java/org/apache/iceberg/RewriteFiles.java` | Java RewriteFiles interface |
| `iceberg/format/spec.md` | Iceberg format spec |

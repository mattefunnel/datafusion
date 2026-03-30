# Iceberg Table Maintenance Primitives — Design

**Date:** 2026-03-27
**Status:** Approved (revised 2026-03-27 after review)
**Scope:** iceberg-rust (new `iceberg-actions` crate + core additions) + DataFusion (local-only e2e test + docs)
**Note:** The DataFusion changes use local path dependencies to `~/code/iceberg-rust` and are not intended for upstream merge. They are a local prototype validating the iceberg-rust APIs.
**Reference:** `MaintenanceSingle.scala` in the companion Spark repo; Java iceberg maintenance procedures

---

## Motivation

The Spark job `MaintenanceSingle.scala` runs four maintenance operations on an Iceberg table:

1. `rewrite_data_files` — compact small data files into larger ones
2. `rewrite_manifests` — merge small manifest files to speed up planning
3. `expire_snapshots` — remove old snapshots and their exclusively-referenced data files
4. `remove_orphan_files` — delete files in storage not referenced by any snapshot

The goal is to replicate this in Rust with typed APIs (not SQL), a new `iceberg-actions` crate in iceberg-rust that mirrors the Java actions layer, and integration tests in DataFusion's test suite.

---

## Architecture

```
iceberg-rust/
├── crates/iceberg/src/
│   ├── io.rs                         CHANGE: add FileIO::list()
│   ├── transaction/
│   │   ├── rewrite_files.rs          NEW: RewriteFilesAction (atomic file swap for compaction)
│   │   └── rewrite_manifests.rs      NEW: RewriteManifestsAction (replace manifests in snapshot)
│   ├── spec/manifest/mod.rs          CHANGE: make Manifest::try_from_avro_bytes pub
│   ├── spec/table_metadata.rs        CHANGE: add pub fn refs() accessor
│   └── spec/manifest/writer.rs       EXISTING: ManifestWriter (already public)
│
├── crates/actions/                   NEW CRATE: iceberg-actions
│   └── src/
│       ├── lib.rs
│       ├── expire_snapshots.rs
│       ├── rewrite_manifests.rs
│       ├── rewrite_data_files.rs     + FileRewriter trait
│       └── remove_orphan_files.rs
│
└── crates/integrations/datafusion/src/
    └── actions/
        └── datafusion_file_rewriter.rs  NEW: DataFusionFileRewriter impl FileRewriter

iceberg-rust/crates/actions/tests/              Ported Java tests (unit/integration)
│   ├── common/mod.rs                             Shared test helpers (catalog, table, append)
│   ├── expire_snapshots_test.rs                  ~17 tests ported from Java
│   ├── rewrite_manifests_test.rs                 ~11 tests ported from Java
│   ├── rewrite_data_files_test.rs                ~20 key tests ported from Java
│   └── remove_orphan_files_test.rs               ~17 tests ported from Java

datafusion/                                       Local-only (path deps to iceberg-rust)
├── datafusion/core/tests/iceberg_maintenance.rs  End-to-end test (MaintenanceSingle equivalent)
└── docs/source/user-guide/iceberg-maintenance.md
```

**Data flow:**

```
Integration test
  → iceberg-actions builder (e.g. ExpireSnapshots::new(&table, &catalog))
    → loads table metadata
    → executes operation
      (RewriteDataFiles: calls DataFusionFileRewriter to produce new files)
    → commits via Catalog::update_table(TableCommit)
    → deletes unreferenced files via FileIO
```

---

## iceberg-actions Crate API

All operations follow a builder pattern, returning typed result structs.

### Action trait

```rust
// Operations expose async execute(), not a shared trait, to keep the API simple.
// A trait can be added later if needed for dynamic dispatch.
```

### ExpireSnapshots

```rust
pub struct ExpireSnapshots<'a> {
    table: &'a Table,
    catalog: &'a dyn Catalog,
    older_than: Option<SystemTime>,
    retain_last: usize,               // default: 1
    snapshot_ids: Vec<i64>,           // explicitly expire these IDs
    clean_expired_metadata: bool,     // remove unused schemas/specs; default: true
}

impl<'a> ExpireSnapshots<'a> {
    pub fn new(table: &'a Table, catalog: &'a dyn Catalog) -> Self;
    pub fn older_than(self, ts: SystemTime) -> Self;
    pub fn retain_last(self, n: usize) -> Self;
    pub fn expire_snapshot_id(self, id: i64) -> Self;
    pub fn clean_expired_metadata(self, v: bool) -> Self;
    pub async fn execute(self) -> Result<ExpireSnapshotsResult>;
}

pub struct ExpireSnapshotsResult {
    pub deleted_data_files_count: u64,
    pub deleted_equality_delete_files_count: u64,
    pub deleted_position_delete_files_count: u64,
    pub deleted_manifest_files_count: u64,
    pub deleted_manifest_lists_count: u64,
    pub deleted_statistics_files_count: u64,
}
```

**Algorithm:**
1. Compute retained snapshot IDs following the spec's 5-step retention process:
   a. Start with empty retained set
   b. Remove refs (other than main) where referenced snapshot is older than `max-ref-age-ms`
   c. Add all snapshots still referenced by branches and tags
   d. For each branch, add ancestors up to `retain_last` (respecting per-branch `min-snapshots-to-keep` and `max-snapshot-age-ms` from table properties)
   e. Any snapshot newer than `older_than` is also retained
   f. Explicit `snapshot_ids` are always expired regardless
2. Commit `TableUpdate::RemoveSnapshots` via catalog.
3. Walk expired snapshot manifest lists → manifests → data/delete files. Build "live files" set from retained snapshots. Delete everything exclusively referenced by expired snapshots.
4. Delete statistics files and partition statistics files associated only with expired snapshots (via `metadata.statistics_iter()` and `metadata.partition_statistics_iter()`).
5. If `clean_expired_metadata`: remove schemas and partition specs not referenced by any retained snapshot.

**Refuse to run if `gc.enabled=false`** (same as Java).

---

### RewriteManifests

```rust
pub struct RewriteManifests<'a> {
    table: &'a Table,
    catalog: &'a dyn Catalog,
    target_size_bytes: u64,   // default: 8 MiB
    spec_id: Option<i32>,     // default: current spec
}

impl<'a> RewriteManifests<'a> {
    pub fn new(table: &'a Table, catalog: &'a dyn Catalog) -> Self;
    pub fn target_size_bytes(self, bytes: u64) -> Self;
    pub fn spec_id(self, id: i32) -> Self;
    pub async fn execute(self) -> Result<RewriteManifestsResult>;
}

pub struct RewriteManifestsResult {
    pub rewritten_manifests_count: u32,
    pub added_manifests_count: u32,
}
```

**Algorithm:**
1. Load manifest list from current snapshot.
2. Select manifests below `target_size_bytes` for the target `spec_id`.
3. Read all entries from selected manifests; write new merged manifests via `ManifestWriter`.
4. Commit via `RewriteManifestsAction` on a transaction: new snapshot whose manifest list replaces old manifests with new ones.

---

### RewriteDataFiles

```rust
/// Pluggable: any compute engine implements this.
#[async_trait]
pub trait FileRewriter: Send + Sync {
    async fn rewrite_files(
        &self,
        table: &Table,
        group: Vec<DataFile>,
    ) -> Result<Vec<DataFile>>;
}

pub struct RewriteDataFiles<'a, R: FileRewriter> {
    table: &'a Table,
    catalog: &'a dyn Catalog,
    rewriter: R,
    target_file_size_bytes: u64,       // default: 512 MiB
    min_file_size_bytes: u64,          // default: 384 MiB (75% of target)
    max_file_size_bytes: u64,          // default: 921 MiB (180% of target)
    min_input_files: usize,            // default: 5
    max_file_group_size_bytes: u64,    // default: 100 GiB
    use_starting_sequence_number: bool,// default: true
    partial_progress: bool,            // default: false
    remove_dangling_deletes: bool,     // default: false
}

impl<'a, R: FileRewriter> RewriteDataFiles<'a, R> {
    pub fn new(table: &'a Table, catalog: &'a dyn Catalog, rewriter: R) -> Self;
    pub fn target_file_size_bytes(self, bytes: u64) -> Self;
    pub fn min_file_size_bytes(self, bytes: u64) -> Self;
    pub fn max_file_size_bytes(self, bytes: u64) -> Self;
    pub fn min_input_files(self, n: usize) -> Self;
    pub fn max_file_group_size_bytes(self, bytes: u64) -> Self;
    pub fn use_starting_sequence_number(self, v: bool) -> Self;
    pub fn partial_progress(self, v: bool) -> Self;
    pub async fn execute(self) -> Result<RewriteDataFilesResult>;
}

pub struct RewriteDataFilesResult {
    pub rewritten_data_files_count: u32,
    pub added_data_files_count: u32,
    pub rewritten_bytes_count: u64,
    pub failed_data_files_count: u32,
    pub removed_delete_files_count: u32,
}
```

**Algorithm:**
1. Scan data files from current snapshot via manifest walk.
2. Group by partition; within each partition, bin-pack into file groups where total size ≤ `max_file_group_size_bytes`.
3. Select groups: files where `size < min_file_size_bytes` OR `size > max_file_size_bytes`, or groups with `count >= min_input_files`.
4. For each group: call `FileRewriter::rewrite_files()` to produce new `DataFile`s.
5. Commit each group (or all groups together if `partial_progress=false`) via `RewriteFilesAction`: atomically delete old files, add new ones, validate old files still present.
6. If `use_starting_sequence_number=true`: set the data sequence number on new files to match the starting snapshot's sequence number (prevents conflicts with concurrent equality-delete additions).

### DataFusionFileRewriter

Lives in `iceberg-datafusion`, depends on `iceberg-actions`:

```rust
pub struct DataFusionFileRewriter {
    session_ctx: SessionContext,
}

#[async_trait]
impl FileRewriter for DataFusionFileRewriter {
    async fn rewrite_files(&self, table: &Table, group: Vec<DataFile>) -> Result<Vec<DataFile>> {
        // 1. Build a DataFusion scan over group's file paths (parquet)
        // 2. Execute → RecordBatch stream
        // 3. Write via TaskWriter → new DataFile objects
        // 4. Return new DataFiles
    }
}
```

---

### RemoveOrphanFiles

```rust
pub struct RemoveOrphanFiles<'a> {
    table: &'a Table,
    older_than: SystemTime,       // default: now - 3 days
    location: Option<String>,     // default: table.metadata().location()
    dry_run: bool,                // default: false
}

impl<'a> RemoveOrphanFiles<'a> {
    pub fn new(table: &'a Table) -> Self;
    pub fn older_than(self, ts: SystemTime) -> Self;
    pub fn location(self, loc: String) -> Self;
    pub fn dry_run(self, v: bool) -> Self;
    pub async fn execute(self) -> Result<RemoveOrphanFilesResult>;
}

pub struct RemoveOrphanFilesResult {
    pub orphan_file_locations: Vec<String>,
}
```

**Algorithm:**
1. Build the "referenced files" set from all metadata. This MUST include:
   - All snapshot manifest list paths
   - All manifest file paths from every snapshot's manifest list
   - All data/delete file paths from every manifest entry
   - Current metadata file path (`table.metadata_location()`)
   - All metadata log entries (`metadata.metadata_log()`)
   - All statistics files (`metadata.statistics_iter()`)
   - All partition statistics files (`metadata.partition_statistics_iter()`)
2. List all files under `location` via `FileIO::list()`.
3. Delete (or collect for dry_run) files in storage but not in referenced set, older than `older_than`.

**Known limitation (first iteration):** `FileIO::list()` returns only file paths, not modification times. The `older_than` parameter is documented in the API but mtime-based filtering is not implemented. All unreferenced files are treated as candidates. Users should set `older_than` conservatively or use `dry_run(true)` first.

**Refuse to run if `gc.enabled=false`**.

---

## Required Additions to `iceberg` Core (0.9.0)

### 1. `FileIO::list(prefix: &str) -> Result<impl Stream<Item=String>>`

OpenDAL already supports listing; this just exposes it through `FileIO`. Required for `RemoveOrphanFiles`.

### 2. `pub fn refs()` on `TableMetadata`

`refs` is currently `pub(crate)`. Add a public accessor. Required for `ExpireSnapshots` retention logic.

### 3. Make `Manifest::try_from_avro_bytes` public

Currently `pub(crate)`. Required by `iceberg-actions` to read manifest entries for expiry, compaction, and orphan detection.

### 4. `RewriteFilesAction` on `Transaction`

Corresponds to Java's `table.newRewrite()`. Atomically:
- Validates that all files-to-delete are still present in the current snapshot (fails otherwise — no retry-and-reapply).
- Deletes old data/delete files.
- Adds new data files (with optional explicit data sequence number).
- Commits as a `replace` operation.

### 5. `RewriteManifestsAction` on `Transaction`

Creates a new snapshot whose manifest list replaces a set of old manifests with new merged ones. No data files change.

Note: `ManifestWriter` (`ManifestWriterBuilder`) already exists as a public API in `iceberg::spec::manifest::writer`. No new writer needed.

---

## Spec Discrepancies

These are differences between the Iceberg format spec and the Java reference implementation. We follow the Java behavior in all cases and document the discrepancy.

| # | Operation | Spec says | Java does | Note |
|---|-----------|-----------|-----------|------|
| 1 | ExpireSnapshots | Retain per per-branch `min-snapshots-to-keep` and `max-snapshot-age-ms` | Also reads global table properties as defaults for branches that don't specify their own | Java behavior is additive |
| 2 | RewriteDataFiles | Spec defines `replace` op; sequence number requirement not specified | Defaults `use_starting_sequence_number=true` — new files get the starting snapshot's seq#, not commit-time seq# | Prevents conflicts with concurrent equality-delete adds |
| 3 | RemoveOrphanFiles | Not in the format spec at all | Implemented with a 3-day default safety window | Operational convention only |
| 4 | ExpireSnapshots | Expire anything not in retained set | Also removes unused schemas/partition-specs via `clean_expired_metadata` flag | Not in format spec; purely operational |
| 5 | ExpireSnapshots | Must not delete files still live | Java refuses to run if `gc.enabled=false` table property is set | Defensive check not in spec |

---

## Test Strategy

**Action-level tests** live in `iceberg-rust/crates/actions/tests/` (ported from Java). They use:
- **In-memory catalog** (`MemoryCatalog` from `iceberg::catalog::memory`) — runs without external infra
- **Shared test helpers** in `tests/common/mod.rs` for catalog/table/append setup
- `#[tokio::test]` throughout

**End-to-end test** lives in `datafusion/datafusion/core/tests/iceberg_maintenance.rs` (mirrors `MaintenanceSingle.scala`). Uses `DataFusionFileRewriter` for compaction.

**Polaris smoke test** (optional, `#[ignore]`-tagged): `iceberg-rust/crates/actions/tests/polaris_smoke_test.rs` using `iceberg-catalog-rest` against local Polaris at `http://localhost:8181/api/catalog`.

### Test counts (ported from Java)

| Operation | Java tests | Ported (target) | Key edge cases |
|-----------|-----------|-----------------|----------------|
| ExpireSnapshots | 17 | 17 | retain current, retain_last, older_than, explicit IDs, GC disabled, delete-file cleanup, stats cleanup |
| RewriteManifests | 11 | 11 | empty table, large→split, no-op, spec_id targeting |
| RewriteDataFiles | 39+ | ~20 | empty table, partitioned, bin-pack thresholds, min_input_files, use_starting_sequence_number, partial_progress, dangling deletes |
| RemoveOrphanFiles | 17 | 17 | empty table, dry_run, WAP staged snapshots, GC disabled, stats/delete file preservation |

---

## Out of Scope (first iteration)

- Z-order and sort strategies for `RewriteDataFiles` (bin-pack only)
- `equal_schemes` / `equal_authorities` for `RemoveOrphanFiles` (document as not implemented)
- Branch-aware rewrites (write to non-main branches)
- `remove_dangling_deletes` logic for `RewriteDataFiles` (field present in API for forward compat, always treated as false)
- mtime-based filtering in `RemoveOrphanFiles` (FileIO::list returns paths only, not timestamps — documented as known limitation)
- Python bindings

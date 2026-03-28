# Iceberg Table Maintenance

This guide covers the four table maintenance operations available in the
`iceberg-actions` crate. These operations keep Iceberg tables healthy by
compacting small files, merging manifests, expiring old snapshots, and
removing orphan files.

The operations mirror the Java `org.apache.iceberg.actions` API and are
designed to be used from Rust with any catalog implementation.

## Operations overview

| Operation | Purpose | Commits new snapshot? |
|---|---|---|
| **RewriteDataFiles** | Compact many small data files into fewer, larger ones (bin-pack) | Yes |
| **RewriteManifests** | Merge small manifest files to speed up scan planning | Yes |
| **ExpireSnapshots** | Remove old snapshots and delete exclusively-referenced files | Yes (metadata update) |
| **RemoveOrphanFiles** | Detect or delete files on disk not referenced by any snapshot | No |

A typical maintenance cycle runs them in the order listed above.

## Quick start

The following example shows all four operations run in sequence against
a table loaded from an Iceberg catalog. It assumes you have a `Table`
and a `Catalog` reference already.

```rust
use std::time::{Duration, SystemTime};
use iceberg::table::Table;
use iceberg::Catalog;
use iceberg_actions::{
    RewriteDataFiles, RewriteManifests, ExpireSnapshots, RemoveOrphanFiles,
};

async fn run_maintenance(
    table: &Table,
    catalog: &dyn Catalog,
    rewriter: impl iceberg_actions::FileRewriter,
) -> iceberg::Result<()> {
    // 1. Compact small data files
    let compact_result = RewriteDataFiles::new(table, catalog, rewriter)
        .target_file_size_bytes(512 * 1024 * 1024) // 512 MiB
        .min_input_files(5)
        .execute()
        .await?;
    println!(
        "Compaction: rewrote {} files into {}",
        compact_result.rewritten_data_files_count,
        compact_result.added_data_files_count,
    );

    // Reload the table after each mutating operation
    // (catalog.load_table(&table_ident).await?)

    // 2. Merge small manifests
    let manifest_result = RewriteManifests::new(table, catalog)
        .target_size_bytes(8 * 1024 * 1024) // 8 MiB
        .execute()
        .await?;
    println!(
        "Manifest merge: rewrote {} into {}",
        manifest_result.rewritten_manifests_count,
        manifest_result.added_manifests_count,
    );

    // 3. Expire old snapshots, keeping the 2 most recent
    let one_day_ago = SystemTime::now() - Duration::from_secs(86400);
    let expire_result = ExpireSnapshots::new(table, catalog)
        .older_than(one_day_ago)
        .retain_last(2)
        .execute()
        .await?;
    println!(
        "Expired: {} data files, {} manifests, {} manifest lists deleted",
        expire_result.deleted_data_files_count,
        expire_result.deleted_manifest_files_count,
        expire_result.deleted_manifest_lists_count,
    );

    // 4. Detect orphan files (dry run first)
    let orphan_result = RemoveOrphanFiles::new(table)
        .dry_run(true)
        .execute()
        .await?;
    println!(
        "Orphan scan: {} unreferenced files found",
        orphan_result.orphan_file_locations.len(),
    );

    Ok(())
}
```

**Important:** After each operation that commits a new snapshot
(`RewriteDataFiles`, `RewriteManifests`, `ExpireSnapshots`), you should
reload the table from the catalog before running the next operation.
The example above omits this for brevity.

## The `FileRewriter` trait

`RewriteDataFiles` requires a `FileRewriter` implementation that performs
the actual read-rewrite of parquet files. Two options are available:

- **`DataFusionFileRewriter`** from the `iceberg-datafusion` crate --
  uses a DataFusion `SessionContext` to read and rewrite files. This is
  the standard choice when your project already depends on DataFusion.
- **Inline `ParquetFileRewriter`** -- a minimal implementation that reads
  parquet files through `FileIO` and rewrites them through the iceberg
  writer stack. See the integration test at
  `datafusion/core/tests/iceberg_maintenance.rs` for a complete example.
  This approach avoids the DataFusion version coupling described in the
  known limitations.

## API reference

### `RewriteDataFiles`

Compacts small data files into fewer, larger ones using a pluggable
`FileRewriter`.

**Constructor:**

```rust
RewriteDataFiles::new(table: &Table, catalog: &dyn Catalog, rewriter: R) -> Self
```

**Builder methods:**

| Method | Default | Description |
|---|---|---|
| `.target_file_size_bytes(u64)` | 512 MiB | Target size of compacted output files |
| `.min_file_size_bytes(u64)` | 384 MiB (75% of target) | Files smaller than this are compaction candidates |
| `.max_file_size_bytes(u64)` | ~922 MiB (180% of target) | Files larger than this are compaction candidates |
| `.min_input_files(usize)` | 5 | Minimum file count in a partition to trigger compaction even when files are within the size range |
| `.max_file_group_size_bytes(u64)` | 100 GiB | Maximum total size of a single file group passed to the rewriter |
| `.use_starting_sequence_number(bool)` | true | Whether to use the starting sequence number for new files |
| `.partial_progress(bool)` | false | When true, each file group is committed independently so a failure in one group does not abort the entire operation |

**Result fields:** `rewritten_data_files_count`, `added_data_files_count`,
`rewritten_bytes_count`, `failed_data_files_count`, `removed_delete_files_count`.

### `RewriteManifests`

Merges small manifest files into larger ones to speed up scan planning.
No data files are modified.

**Constructor:**

```rust
RewriteManifests::new(table: &Table, catalog: &dyn Catalog) -> Self
```

**Builder methods:**

| Method | Default | Description |
|---|---|---|
| `.target_size_bytes(u64)` | 8 MiB | Manifests smaller than this are candidates for merging |
| `.spec_id(i32)` | Current default | Only merge manifests matching this partition spec ID |

**Result fields:** `rewritten_manifests_count`, `added_manifests_count`.

### `ExpireSnapshots`

Removes old snapshots from table metadata and deletes data files,
manifests, and manifest lists exclusively referenced by expired snapshots.

**Constructor:**

```rust
ExpireSnapshots::new(table: &Table, catalog: &dyn Catalog) -> Self
```

**Builder methods:**

| Method | Default | Description |
|---|---|---|
| `.older_than(SystemTime)` | None | Expire snapshots older than this timestamp |
| `.retain_last(usize)` | 1 | Minimum number of snapshots to keep on the main branch |
| `.expire_snapshot_id(i64)` | -- | Explicitly expire a specific snapshot ID (can be called multiple times) |
| `.clean_expired_metadata(bool)` | true | Whether to delete orphaned files after removing snapshots from metadata |

**Result fields:** `deleted_data_files_count`,
`deleted_equality_delete_files_count`,
`deleted_position_delete_files_count`, `deleted_manifest_files_count`,
`deleted_manifest_lists_count`, `deleted_statistics_files_count`.

### `RemoveOrphanFiles`

Lists all files under the table location and deletes (or reports) those
not referenced by any snapshot. Does not require a catalog reference
since it does not commit metadata changes.

**Constructor:**

```rust
RemoveOrphanFiles::new(table: &Table) -> Self
```

**Builder methods:**

| Method | Default | Description |
|---|---|---|
| `.older_than(SystemTime)` | now - 3 days | Timestamp threshold (accepted for forward compatibility but **not currently enforced** -- see known limitations) |
| `.location(impl Into<String>)` | Table metadata location | Override the storage location to scan |
| `.dry_run(bool)` | false | When true, report orphan files without deleting them |

**Result fields:** `orphan_file_locations` (a `Vec<String>` of file paths).

## Known limitations

See [iceberg-maintenance-known-limitations.md](../../iceberg-maintenance-known-limitations.md)
for a full list of known limitations relative to the Java reference
implementation, including:

- `RemoveOrphanFiles` does not filter by file modification time
- `ExpireSnapshots` uses simplified branch retention (main branch only)
- `RewriteDataFiles` supports bin-pack only (no sort or z-order)
- `RewriteDataFiles` does not clean up dangling delete files
- `iceberg-datafusion` targets DataFusion 52.x, causing a version mismatch
  with DataFusion 53.x consumers

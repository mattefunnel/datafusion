# Iceberg Table Maintenance

The `iceberg-actions` crate provides four table maintenance operations for
Apache Iceberg tables, mirroring the Java reference implementation's actions
layer.

## Operations

### ExpireSnapshots

Removes old snapshots and deletes files exclusively referenced by them.

```rust
use iceberg_actions::ExpireSnapshots;

let result = ExpireSnapshots::new(&table, catalog.as_ref())
    .older_than(seven_days_ago)
    .retain_last(3)
    .execute()
    .await?;

println!("Deleted {} data files, {} manifests",
    result.deleted_data_files_count,
    result.deleted_manifest_files_count);
```

Builder methods: `older_than(SystemTime)`, `retain_last(usize)`,
`expire_snapshot_id(i64)`, `clean_expired_metadata(bool)`.

### RewriteManifests

Merges small manifest files into larger ones to speed up query planning.

```rust
use iceberg_actions::RewriteManifests;

let result = RewriteManifests::new(&table, catalog.as_ref())
    .target_size_bytes(8 * 1024 * 1024)
    .execute()
    .await?;

println!("Merged {} manifests into {}",
    result.rewritten_manifests_count,
    result.added_manifests_count);
```

Builder methods: `target_size_bytes(u64)`, `spec_id(i32)`.

### RewriteDataFiles (compaction)

Compacts small data files into larger ones using a pluggable `FileRewriter`.

```rust
use iceberg_actions::{RewriteDataFiles, FileRewriter};

let result = RewriteDataFiles::new(&table, catalog.as_ref(), my_rewriter)
    .min_input_files(5)
    .target_file_size_bytes(512 * 1024 * 1024)
    .execute()
    .await?;

println!("Compacted {} files into {}",
    result.rewritten_data_files_count,
    result.added_data_files_count);
```

Builder methods: `target_file_size_bytes(u64)`, `min_file_size_bytes(u64)`,
`max_file_size_bytes(u64)`, `min_input_files(usize)`,
`max_file_group_size_bytes(u64)`, `use_starting_sequence_number(bool)`,
`partial_progress(bool)`.

The `FileRewriter` trait is pluggable — `iceberg-datafusion` provides
`DataFusionFileRewriter` which uses DataFusion's parquet reader/writer.

### RemoveOrphanFiles

Deletes files in storage not referenced by any snapshot.

```rust
use iceberg_actions::RemoveOrphanFiles;

let result = RemoveOrphanFiles::new(&table)
    .dry_run(true)  // inspect first
    .execute()
    .await?;

println!("Found {} orphan files", result.orphan_file_locations.len());
```

Builder methods: `older_than(SystemTime)`, `location(String)`, `dry_run(bool)`.

## Recommended execution order

Following the Spark `MaintenanceSingle` pattern:

1. **RewriteDataFiles** — compact small files
2. **RewriteManifests** — merge resulting small manifests
3. **ExpireSnapshots** — remove old snapshots and their exclusive files
4. **RemoveOrphanFiles** — clean up any remaining unreferenced files

## Known limitations

See [iceberg-maintenance-known-limitations.md](../../iceberg-maintenance-known-limitations.md)
for details on current limitations vs the Java reference implementation.

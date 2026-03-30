# Open Decisions

These decisions should be made before implementation moves far beyond the
prototype, because each one changes the shape of multiple phases.

## 1. What Is The Rewrite Contract?

### Current state

`RewriteDataFiles` and `FileRewriter` currently exchange `Vec<DataFile>`, which
is the root cause of the delete-handling and partition-context problems called
out in the review.

### Recommendation

Replace the current contract with something like:

```rust
struct RewriteFileGroup {
    scan_tasks: Vec<FileScanTask>,
    partition_context: Option<Struct>,
    partition_spec: Arc<PartitionSpec>,
    target_file_size_bytes: u64,
    starting_snapshot_id: i64,
    starting_sequence_number: Option<i64>,
}

struct RewriteGroupOutput {
    new_files: Vec<DataFile>,
    cleanup_targets: Vec<String>,
}
```

### Why

- preserves delete-file context
- preserves partition/spec context
- supports abort cleanup
- makes sequence-number strategy explicit

### Consequence

This is a breaking API change, but it should happen before any upstream surface
area is stabilized.

## 2. Where Should Generic Bin-Pack Rewrite Logic Live?

### Current state

The current `DataFusionFileRewriter` lives in `iceberg-datafusion`, but it is
really a generic direct Arrow/Parquet rewrite loop.

### Recommendation

Choose one of these and commit to it:

1. Move the generic delete-aware bin-pack rewriter out of
   `iceberg-datafusion`, then keep `iceberg-datafusion` only for true
   DataFusion-specific behavior.
2. Keep the crate boundary as-is, but make `DataFusionFileRewriter` a real
   DataFusion execution adapter that uses DataFusion planning / execution APIs
   rather than a direct Parquet loop.

For the first upstreamable pass, option 1 is the safer recommendation.

### Why

- it avoids a misleading crate boundary
- it avoids DataFusion version-skew problems dominating the core Iceberg work
- it lets the first correctness pass focus on Iceberg semantics rather than
  engine integration polish

## 3. How Should File Listing Expose Mtime?

### Current state

`FileIO::list()` returns only strings. `FileMetadata` already exists, but it
currently contains only `size` and is not returned by listing.

### Recommendation

Add a metadata-aware listing API rather than teaching orphan cleanup to issue a
stat per listed object. A conservative option is:

- keep `FileIO::list()` as a convenience wrapper returning paths
- add `FileIO::list_with_metadata()` returning
  `ListedFile { path, metadata: FileMetadata }`
- extend `FileMetadata` with `last_modified`

### Why

- enables `older_than` without excessive storage round-trips
- keeps current callers of `list()` simple
- uses the existing `FileMetadata` type as the natural extension point

## 4. How Should Snapshot-Expiry Cleanup Be Named?

### Current state

The prototype uses `clean_expired_metadata` to mean "delete physical files after
snapshot expiry", which does not match Java's meaning of the similarly named
flag.

### Recommendation

Split the concepts:

- one option controlling metadata-object pruning
- one option controlling physical file deletion

Do not upstream a Java-looking name with different behavior.

### Why

- avoids reviewer confusion
- makes the metadata-vs-physical-cleanup separation obvious in the API

## 5. What Is The Policy For Incomplete Knobs?

### Current state

Several knobs exist today but are not semantically wired through:

- `target_file_size_bytes` does not drive all actual output sizing behavior
- `use_starting_sequence_number` is not fully honored
- `validate_from_snapshot` is stored but not used correctly
- `data_sequence_number` is stored but not used correctly

### Recommendation

Adopt a strict rule:

- if a knob changes behavior and is tested, keep it public
- if a knob is part of a planned design but not implemented, make it internal or
  remove it from the public builder

### Why

- reduces reviewer friction
- prevents the API surface from getting ahead of semantics

## 6. Where Should The Main End-To-End Validation Live?

### Current state

`datafusion/datafusion/core/tests/iceberg_maintenance.rs` is a useful proving
ground, but it depends on local path wiring and version skew workarounds.

### Recommendation

Keep the `datafusion` test only as a local harness. Ensure that authoritative
semantic validation lives in `iceberg-rust`, where the implementation and test
fixtures evolve together.

### Why

- merge blockers should live next to merge-target code
- it prevents the external `datafusion` repo from becoming the de facto owner of
  Iceberg maintenance semantics

## Decision Order

These should be resolved in this order:

1. rewrite contract
2. generic rewriter vs true DataFusion adapter
3. file-listing metadata API
4. snapshot-expiry naming split
5. incomplete-knob policy
6. final location of end-to-end validation

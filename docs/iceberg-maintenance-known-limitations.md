# Iceberg Maintenance Primitives — Known Limitations

This documents limitations of the Rust iceberg-actions implementation relative to
the Java reference implementation in Apache Iceberg.

## RemoveOrphanFiles: no mtime filtering

`FileIO::list()` returns file paths only, not modification timestamps. The Java
implementation uses mtime to honor the `older_than` safety window (default: 3 days),
which protects in-progress writes from being misidentified as orphans.

The Rust implementation accepts `older_than` in the API but treats **all**
unreferenced files as orphan candidates regardless of age.

**Mitigation:** Always call `.dry_run(true)` first and inspect the result before
deleting. In production, pair with a conservative retention window on the
caller side.

## ExpireSnapshots: simplified branch retention

The Iceberg spec defines a 5-step retention process with per-branch
`min-snapshots-to-keep` and `max-snapshot-age-ms` properties. The Rust
implementation retains:

- All snapshots referenced by any branch or tag
- The `retain_last` most recent ancestors of the **main** branch
- Any snapshot newer than `older_than`

It does **not** yet walk non-main branch ancestry with per-branch retention
defaults. Tables using multiple branches will retain each branch HEAD but may
expire older branch ancestors more aggressively than Java would.

## RewriteDataFiles: no dangling delete cleanup

After compaction replaces a set of data files, any delete files (equality or
position deletes) that referenced only the replaced data files become "dangling" —
they no longer apply to any live data but still exist in manifests, wasting storage
and slowing scan planning.

The Java implementation has `REMOVE_DANGLING_DELETES` (default: false) which does
a second-pass commit to remove these. The Rust implementation accepts the
`remove_dangling_deletes` parameter but always treats it as false.

Dangling deletes are harmless for correctness — they are simply dead weight. They
will be cleaned up if the table is later compacted again or if manifests are
rewritten.

## RewriteDataFiles: bin-pack only

Only the bin-pack compaction strategy is implemented. The Java implementation also
supports sort and z-order strategies. The Rust API does not expose a strategy
selector.

## RemoveOrphanFiles: no scheme/authority mapping

The Java implementation supports `equal_schemes` and `equal_authorities` parameters
for environments where the same file can be addressed by different URI schemes
(e.g., `s3://` vs `s3a://`). The Rust implementation compares paths as literal
strings.

## DataFusion integration: local path dependencies

The DataFusion end-to-end test depends on `iceberg-actions` and `iceberg-datafusion`
via local path references to `~/code/iceberg-rust`. This is a local prototype, not
an upstream-mergeable change to DataFusion.

## DataFusion integration: version mismatch with iceberg-datafusion

The `iceberg-datafusion` crate (which provides `DataFusionFileRewriter`) depends on
DataFusion 52.x, while the DataFusion main branch is at 53.x. This means
`DataFusionFileRewriter` cannot be imported directly from `iceberg-datafusion` into
tests or code that lives in the DataFusion 53.x tree — the two major versions of
`datafusion` are treated as distinct crates by Cargo, causing type mismatches on
shared traits like `SessionContext`.

The end-to-end integration test works around this by defining an inline
`ParquetFileRewriter` that implements the `FileRewriter` trait using only
`iceberg` and `parquet` crates (no DataFusion dependency). This inline rewriter
is functionally equivalent to `DataFusionFileRewriter` for the purpose of
bin-pack compaction.

**Impact:** Until `iceberg-datafusion` is updated to target DataFusion 53.x (or
the version gap is otherwise resolved), consumers in the DataFusion repo must
either use the inline rewriter pattern or implement `FileRewriter` themselves.

# Plan 1 Fixes — Assumptions and Design Decisions

**Date:** 2026-03-29
**Plan:** `plans/address-initial-review-claude-no-branches/`

This document records assumptions and design decisions made while implementing
the plan fixes. Where the plan was ambiguous or where practical constraints
required deviation, the rationale is documented here.

## Phase 1: Core Primitives

### Finding 7 — SnapshotProducer::summary parent lookup

**Decision:** Changed `table_metadata.snapshot_by_id(self.snapshot_id)` to
`table_metadata.current_snapshot()`.

**Rationale:** The original code looked up the new snapshot ID (which doesn't
exist in metadata yet since it's being created) then tried to find its parent.
The correct behavior is to inherit summary totals from the current snapshot,
which IS the parent of the new snapshot being created.

### Finding 6 — Concurrent-delete validation

**Decision:** Implemented partition-based overlap checking rather than
file-level delete-file indexing.

**Rationale:** The Java implementation uses a full `DeleteFileIndex` for
precise file-level matching. At the manifest level in Rust, we check if any
DELETE manifest entry (with sequence_number > data_sequence_number) shares a
partition with any file being rewritten. This is conservatively correct — it
may reject some valid commits where a delete targets a different data file in
the same partition, but it will never miss a true conflict. Building a full
`DeleteFileIndex` equivalent is Phase 0 substrate work that can refine this
later.

### Finding 11 — Dead knobs

**Decision:** Removed `use_starting_sequence_number` entirely rather than
marking it as `#[deprecated]`.

**Rationale:** The plan says to "Remove from the public API" since the correct
behavior should be determined by the rewrite strategy. Bin-pack always uses
starting sequence number semantics. No callers in the codebase used this knob.

## Phase 2: Safe Cleanup

### Finding 2 — ExpireSnapshots cleanup ordering

**Decision:** Restructured cleanup into discover-then-delete with strict
leaf-to-root deletion order. All files from both DATA and DELETE manifests are
now included in both live and candidate file sets.

**Assumption:** The Manifest::try_from_avro_bytes API will not fail for
manifests that were readable before the restructuring. If a manifest is
corrupted or unreadable, the entire expire operation fails (vs the old
behavior where individual manifest read failures were silently skipped).

### Finding 3 — RemoveOrphanFiles mtime filtering

**Decision:** Added `FileIO::list_with_metadata()` that currently returns
`None` for mtime fields. When mtime is unavailable, files are treated as
orphan candidates (preserving existing behavior). When mtime IS available,
files newer than `older_than` are protected.

**Rationale:** The plan recommended "conservatively retain files without mtime"
but this would make orphan detection a complete no-op since no storage backend
currently provides mtime from list operations. The chosen approach preserves
backward compatibility while enabling mtime safety as backends are upgraded.

**Assumption:** Storage backends will be updated to populate `FileEntry::last_modified`
from object store list responses (S3 ListObjectsV2 returns LastModified, etc.)
in a future change. The current implementation is intentionally forward-compatible.

### Finding 3 — URI normalization

**Decision:** Implemented scheme lowercasing and trailing-slash stripping in
`normalize_uri()`, plus configurable scheme and authority equivalences via
`equal_schemes()` / `equal_authorities()` builder methods.

**Assumption:** `PrefixMismatchMode` only implements `Error` and `Ignore` modes.
The Java `DELETE` mode (treat mismatched files as orphans) is intentionally
omitted as it is documented as dangerous.

## Phase 3: RewriteManifests

### Shared commit path (3.4)

**Decision:** Kept the direct catalog commit approach instead of migrating to
`RewriteManifestsAction` / `SnapshotProducer`.

**Rationale:** The `SnapshotProducer` assigns a snapshot_id internally, but
manifest files need to reference that snapshot_id when they're written. Since
manifests are written before the SnapshotProducer commits, there's a
chicken-and-egg problem. The `RewriteManifestsAction` was created in the
transaction module but the high-level action uses direct catalog commit.
A TODO comment marks this for migration once SnapshotProducer supports
pre-written manifests or deferred snapshot_id assignment.

**What was implemented:** Data/delete manifest separation, spec_id grouping,
and output shaping — the three structural correctness improvements. The commit
path improvement is deferred.

## Phase 4: RewriteDataFiles

### Finding 12 — Scan planning migration

**Decision:** Kept manifest walking for data file collection. Did NOT migrate
to `TableScan::plan_files()`.

**Rationale:** `plan_files()` returns `FileScanTask` objects which carry
delete-file associations but do NOT carry the original `DataFile` objects
needed for `RewriteFilesAction::delete_files()`. Migrating would require
either:
- Reconstructing `DataFile` from `FileScanTask` (lossy, error-prone)
- Modifying `RewriteFilesAction` to accept file paths instead of `DataFile`
- Running both manifest walk AND plan_files() (wasteful)

The manifest walk is correct and sufficient. The scan-planning migration
should be revisited when `ArrowReaderBuilder`-based reading is added to the
rewriter (which is when delete-file associations become necessary).

### Finding 1 — FileRewriter trait

**Decision:** Changed `FileRewriter::rewrite_files(table, Vec<DataFile>)` to
`FileRewriter::rewrite(table, RewriteFileGroup)`. The `RewriteFileGroup`
carries `Vec<DataFile>` (not `Vec<FileScanTask>`) plus target_file_size_bytes,
partition_spec, and partition_value.

**Rationale:** Until the scan-planning migration (above), using `DataFile`
instead of `FileScanTask` in the group is more practical. The rewriter now
receives partition context and target size. Adding `FileScanTask` support is
a future step when delete-file-aware reading is needed.

### Finding 13 — Candidate selection

**Decision:** Changed to select ONLY undersized and oversized files as
candidates, never all files in a partition based on count threshold.

**Rationale:** The plan explicitly calls this out. The `min_input_files`
threshold is now applied after candidate selection (need at least N candidates
in a partition to trigger compaction) rather than before (having >= N files
in a partition makes all files candidates).

### Finding 8 — Commit-failure cleanup

**Decision:** Best-effort cleanup of output files on commit failure. Individual
delete errors are silently ignored.

**Assumption:** Orphan files from failed cleanup will eventually be caught by
`RemoveOrphanFiles`. The cleanup is best-effort to avoid masking the original
commit error with cleanup errors.

## Phase 5: DataFusion Integration

**Status:** Deferred. The plan recommends moving the rewriter to
`iceberg-actions` (Option A). This requires adding Arrow/Parquet dependencies
to `iceberg-actions` and careful version management. The existing split
(DataFusionFileRewriter in iceberg-datafusion, inline ParquetFileRewriter in
the integration test) continues to work with the new trait.

## Phase 6: Transaction Retry

**Status:** Analysis document written (see `06a-transaction-retry-analysis.md`).
No code changes.

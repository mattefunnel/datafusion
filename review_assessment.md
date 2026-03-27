# Review Assessment

Assessment of findings from `review_report_a.md` and `review_report_b.md`, verified against the actual iceberg-rust checkout at `~/code/iceberg-rust` (branch `add-table-maintenance-primitives`).

---

## Report A Findings

### A§3.1 — `DataContentType` enum mismatch
**Verdict: INVALID.**

Report A claims the enum is `Data = 0, Deletes = 1, PositionDeletes = 2`. The actual code in `crates/iceberg/src/spec/manifest/data_file.rs` lines 348-357 is:

```rust
pub enum DataContentType {
    Data = 0,
    PositionDeletes = 1,
    EqualityDeletes = 2,
}
```

The plan's use of `DataContentType::EqualityDeletes` is correct. No change needed.

### A§3.2 — `TableMetadata::refs()` not publicly accessible
**Verdict: VALID.**

`refs` is declared `pub(crate)` at line 129 of `table_metadata.rs`. No public accessor exists. The plan must add one.

**Plan update:** Add a new step (Task 1.5) to add `pub fn refs(&self) -> &HashMap<String, SnapshotReference>` to `TableMetadata`.

### A§3.3 — Transaction creation pattern wrong
**Verdict: VALID.**

Only `Transaction::new(&table)` exists. No `Table::new_transaction()`. The plan's usage in `RewriteDataFiles::execute()` won't compile.

**Plan update:** Replace all `self.table.new_transaction()` with `Transaction::new(self.table)`.

### A§3.4 — `file_size_in_bytes` type mismatch
**Verdict: INVALID.**

Report claims the type is `i64`. The actual code at line 63 of `data_file.rs` is:

```rust
pub(crate) file_size_in_bytes: u64,
```

The accessor at line 209 returns `u64`. The plan's `u64` constants are correct. No change needed.

### A§4.1 — Three critical `todo!()` sections under-specified
**Verdict: VALID.**

`write_manifest()`, `commit_new_manifest_list()`, and `append_batch()` are indeed left as `todo!()`. These are critical functions, especially `write_manifest()` and `commit_new_manifest_list()` which are the core of RewriteManifests.

**Plan update:** Flesh out all three with concrete code using the verified APIs (`ManifestWriterBuilder`, `SnapshotProducer`, `FastAppendAction`).

### A§4.2 — Polaris integration test omitted
**Verdict: VALID.**

The task says "you can use the local polaris (docker compose) catalog". A skeleton `#[ignore]`-tagged test should exist.

**Plan update:** Add Task 9.5 — a Polaris smoke test using `iceberg-catalog-rest`.

### A§4.3 — Test helper scaffolding underestimated
**Verdict: VALID.**

Four separate test files will duplicate catalog/table/append setup.

**Plan update:** Add `tests/common/mod.rs` with shared helpers.

### A§5.1 — Local path dependencies in datafusion
**Verdict: VALID.**

This is expected for a two-repo prototype. Should be stated explicitly.

**Plan update:** Add a note at the top of the implementation plan.

### A§5.2 — Test placement vs design doc
**Verdict: VALID.**

The implementation plan's placement (tests in `iceberg-rust`, e2e in `datafusion`) is the right call, but the design doc says the opposite.

**Plan update:** Update the design doc to match the implementation plan.

### A§5.3 — `remove_dangling_deletes` declared but not used
**Verdict: VALID.**

The field is in the design but the plan drops it and also drops `removed_delete_files_count` from the result type.

**Plan update:** Restore `removed_delete_files_count` to the result type. Move `remove_dangling_deletes` to out-of-scope (it's a Spark-specific optimization and not needed for the first iteration, but the result field should still be present for API compatibility).

---

## Report B Findings

### B§1 — Hard-coded sibling checkout dependencies make DataFusion part non-mergeable
**Verdict: VALID.** Same as A§5.1.

This is a local two-repo prototype. The datafusion changes are local-only and not intended for upstream merge.

**Plan update:** Add explicit note at top of plan.

### B§2 — `RemoveOrphanFiles` can misidentify live files as orphaned
**Verdict: VALID.** This is the most important finding in either report.

The plan's `collect_all_referenced_files()` is missing:
1. Metadata history from `metadata.metadata_log()` (all three accessors confirmed public)
2. Statistics files from `metadata.statistics_iter()`
3. Partition statistics files from `metadata.partition_statistics_iter()`
4. mtime filtering (FileIO::list returns only paths, not timestamps)

Items 1-3 are straightforward to add. Item 4 (mtime) requires either extending `FileIO::list()` to return metadata or accepting the limitation and documenting it.

**Plan update:**
- Add `metadata_log()`, `statistics_iter()`, `partition_statistics_iter()` paths to the referenced set in `RemoveOrphanFiles`
- For mtime: document as a known limitation with a safety note ("set older_than conservatively or use dry_run first")
- Add stats files to `ExpireSnapshots` deletion as well

### B§3 — Implementation plan does not match current iceberg-rust API surface
**Verdict: VALID.** Individual sub-findings:

- `MemoryCatalogBuilder::default().build().await` → wrong. Actual: `MemoryCatalogBuilder::default().load(name, props).await`. **VALID.**
- `catalog.create_table(&ident, schema)` → wrong. Actual: `catalog.create_table(&namespace, TableCreation { ... })`. **VALID.**
- `self.table.new_transaction()` → wrong. Same as A§3.3. **VALID.**
- `table.metadata().refs()` → wrong. Same as A§3.2. **VALID.**
- `Manifest::try_from_avro_bytes(...)` is `pub(crate)` → **VALID.** Confirmed at line 48 of `spec/manifest/mod.rs`. The plan calls this from `iceberg-actions` which is a separate crate.

**Plan update:**
- Fix all catalog/table creation patterns to use actual APIs
- Add step to make `Manifest::try_from_avro_bytes` public (or add a public `Manifest::parse(bytes)` wrapper)

### B§4 — `ExpireSnapshots` partially aligned with stated behavior
**Verdict: VALID.**

Two gaps:
1. Branch/tag retention: the plan's `compute_retained_snapshot_ids()` only handles the main branch ancestry + older_than. It doesn't handle per-branch `min-snapshots-to-keep` and `max-snapshot-age-ms` from table properties.
2. Statistics files: `deleted_statistics_files_count` is in the result but never populated.

**Plan update:**
- Add branch/tag retention logic following the spec's 5-step process (or document as partial and reduce the result type)
- Add statistics file deletion to the expiry algorithm

### B§5 — `RewriteDataFiles` selection semantics differ from design
**Verdict: VALID.**

The plan filters to only out-of-range files first, then counts. The correct logic (matching Java): ALL files in a partition form the pool, groups are selected when the GROUP as a whole would benefit from compaction (e.g., many small files even if each individual file passes the size filter). The current approach misses groups of files that are each individually within range but collectively suboptimal.

Also confirmed missing: `remove_dangling_deletes` and `removed_delete_files_count`.

**Plan update:** Fix the selection algorithm. Restore `removed_delete_files_count` to the result type. Move `remove_dangling_deletes` to documented-but-not-implemented.

### B§6 — Two plan documents disagree on test placement
**Verdict: VALID.** Same as A§5.2.

**Plan update:** Unify: tests in `iceberg-rust/crates/actions/tests/`, e2e in `datafusion`. Update design doc.

---

## Summary

| Finding | Verdict | Severity |
|---------|---------|----------|
| A§3.1 DataContentType enum | **INVALID** — report was wrong about the enum values | — |
| A§3.2 refs() not public | VALID | Compile error |
| A§3.3 Transaction pattern | VALID | Compile error |
| A§3.4 file_size type | **INVALID** — report was wrong, it IS u64 | — |
| A§4.1 todo!() sections | VALID | Major gap |
| A§4.2 Polaris test | VALID | Alignment |
| A§4.3 Test helpers | VALID | Quality |
| A§5.1 Path deps | VALID | Clarity |
| A§5.2 Test placement | VALID | Consistency |
| A§5.3 remove_dangling | VALID | Consistency |
| B§1 Non-mergeable deps | VALID (same as A§5.1) | Clarity |
| B§2 RemoveOrphanFiles safety | **VALID — CRITICAL** | Safety |
| B§3 API surface mismatch | VALID (5 sub-items) | Compile error |
| B§4 ExpireSnapshots partial | VALID | Correctness |
| B§5 RewriteDataFiles selection | VALID | Correctness |
| B§6 Test placement | VALID (same as A§5.2) | Consistency |

**2 findings are invalid** (the reviewers got the iceberg-rust enum and type wrong).
**14 findings are valid** and the plans need updating.

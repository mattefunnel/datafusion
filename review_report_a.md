# Review Report: Iceberg Table Maintenance Primitives

**Date:** 2026-03-27
**Reviewer:** Claude
**Files reviewed:**
- `TASK.md`
- `docs/plans/2026-03-27-iceberg-maintenance-primitives-design.md`
- `docs/plans/2026-03-27-iceberg-maintenance-primitives.md`
- `~/code/spark/programs/src/MaintenanceSingle.scala` (reference)
- `~/code/iceberg-rust/` (API verification)

---

## 1. TASK.md — Coherence

The task is coherent and well-scoped. It asks to replicate `MaintenanceSingle.scala` — which runs four Iceberg maintenance operations via Spark SQL — as typed Rust APIs, porting necessary primitives to iceberg-rust and adding an integration test to the datafusion repo.

The Spark reference program is straightforward: four sequential calls to `rewrite_data_files`, `rewrite_manifests`, `expire_snapshots` (older than 7 days, retain last 3), and `remove_orphan_files` (older than 3 days). The task correctly identifies that:

- There is no datafusion-iceberg adapter layer (unlike Spark's `iceberg-spark` module)
- Rust ecosystem support for these operations is rudimentary
- The entry points should be typed Rust APIs, not SQL

One ambiguity: the task says "use the local polaris (docker compose) catalog for testing and development" but the plan uses `MemoryCatalog` throughout. This is addressed in section 4 below.

---

## 2. Design Doc — Assessment

The design doc (`2026-03-27-iceberg-maintenance-primitives-design.md`) is architecturally sound.

**Strengths:**
- Correct identification of all four maintenance operations and their algorithms
- Builder-pattern API design mirrors Java's approach and feels idiomatic in Rust
- The `FileRewriter` trait as a pluggable abstraction for compute engines is the right design
- The spec discrepancy table (section "Spec Discrepancies") is valuable — it documents five cases where Java diverges from the format spec and states that the Rust implementation will follow Java behavior
- "Out of Scope" section is realistic (no Z-order, no branch-aware rewrites, no Python bindings)
- Test strategy is well-structured with concrete counts ported from Java

**Minor issues:**
- The `DataFusionFileRewriter` is described as living in `iceberg-datafusion`, which is correct, but the design doc doesn't discuss how `iceberg-actions` will be consumed from the datafusion repo (local path deps vs published crate)
- The test counts are ambitious (65+ tests) — implementation effort may be dominated by test scaffolding rather than the actions themselves

---

## 3. Implementation Plan — API Accuracy Issues

The plan's assumptions were verified against the actual iceberg-rust codebase (`add-table-maintenance-primitives` branch). Several assumptions are incorrect and will block compilation.

### 3.1 `DataContentType` enum mismatch

**Severity: Compile error** | Affects: Tasks 4, 6, 7

The plan uses `DataContentType::EqualityDeletes` in match arms (e.g., `collect_expired_files` in Task 4). The actual enum in iceberg-rust is:

```rust
// Actual (iceberg-rust crates/iceberg/src/spec/data_file.rs)
pub enum DataContentType {
    Data = 0,
    Deletes = 1,        // NOT "EqualityDeletes"
    PositionDeletes = 2,
}
```

Every match arm using `DataContentType::EqualityDeletes` must be changed to `DataContentType::Deletes`.

### 3.2 `TableMetadata::refs()` is not publicly accessible

**Severity: Compile error** | Affects: Task 4

The plan's `compute_retained_snapshot_ids()` calls `metadata.refs().values()` to find snapshots referenced by branches and tags. However, the `refs` field on `TableMetadata` is declared `pub(crate)`:

```rust
// Actual (iceberg-rust crates/iceberg/src/spec/table_metadata.rs)
pub(crate) refs: HashMap<String, SnapshotReference>,
```

This is inaccessible from the `iceberg-actions` crate. Resolution options:
1. Add a public `refs()` accessor to `TableMetadata` in iceberg core (preferred — small, non-breaking change)
2. Use an alternative approach to discover branch/tag references via other public APIs
3. Access `current_snapshot()` only and accept reduced correctness (not recommended — breaks multi-branch tables)

### 3.3 Transaction creation pattern is wrong

**Severity: Compile error** | Affects: Task 6

The plan uses `self.table.new_transaction()` in `RewriteDataFiles::execute()`. The `Table` struct does not have a `new_transaction()` method. In iceberg-rust, transactions are created via:

```rust
Transaction::new(&table)
// or via the Transaction module directly
```

The subsequent commit chain (`action.apply(...)?.commit(self.catalog).await?`) is also speculative. The actual pattern should follow existing transaction actions like `FastAppendAction` in `crates/iceberg/src/transaction/append.rs`.

### 3.4 `file_size_in_bytes` type mismatch

**Severity: Compile error** | Affects: Task 6

The plan compares `f.file_size_in_bytes` (which is `i64` in iceberg-rust, matching the Avro spec) against `u64` constants like `DEFAULT_MIN_FILE_SIZE`. Either the constants should be `i64` or explicit casts are needed.

---

## 4. Implementation Plan — Completeness Gaps

### 4.1 Three critical `todo!()` sections are under-specified

**Severity: High** | Affects: Tasks 5, 9

The following functions are left as `todo!()` with only comments describing intent:

| Function | Task | Difficulty | Why it matters |
|----------|------|------------|----------------|
| `write_manifest()` | 5 | High | Core of RewriteManifests — must write Avro-encoded manifest files using `ManifestWriter` |
| `commit_new_manifest_list()` | 5 | High | Must create a new snapshot whose manifest list replaces old manifests with new merged ones; requires a new `TransactionAction` |
| `append_batch()` | 9 | Medium | The integration test cannot run without a way to write test data; must use DataFusion's write path or iceberg's `TaskWriter` |

The `write_manifest` and `commit_new_manifest_list` functions are arguably the hardest parts of Task 5. The plan acknowledges this ("Use option A: add a thin transaction action") but doesn't provide the implementation. The test helper `table_with_snapshots()` in Task 4 is similarly left as `todo!()`.

### 4.2 Polaris integration test is omitted

**Severity: Medium** | Affects: alignment with TASK.md

The TASK explicitly says: "you can use the local polaris (docker compose) catalog for testing and development." The plan uses `MemoryCatalog` for all tests and lists "Real Polaris integration test" under "Out of Scope."

Using `MemoryCatalog` is pragmatic — it makes tests hermetic and fast. However, the plan should include at least a skeleton `#[ignore]`-tagged test that connects to Polaris via `iceberg-catalog-rest`, even if it's not run in CI. This would:
- Validate the REST catalog code path
- Give the user a runnable smoke test against their local Polaris
- Align with the task's stated intent

### 4.3 Test helper scaffolding is underestimated

**Severity: Low** | Affects: Tasks 4-7

Each test file (expire_snapshots, rewrite_manifests, rewrite_data_files, remove_orphan_files) needs helpers to:
- Create a catalog and table
- Append data files to create snapshots
- Verify file existence in `FileIO`

The plan shows `todo!()` stubs but doesn't provide a shared test utilities module. In practice, duplicating this setup across four test files will be error-prone. Consider a `tests/common/mod.rs` in the `iceberg-actions` crate.

---

## 5. Implementation Plan — Structural Observations

### 5.1 Local path dependencies in datafusion

Task 9 adds `path = "../../../iceberg-rust/crates/iceberg"` to datafusion's `Cargo.toml`. This works on the feature branch but cannot be merged upstream. Acceptable for a work branch, but the plan should note this explicitly.

### 5.2 Test placement vs TASK intent

The TASK says "add an integration test ... to the datafusion repo." The plan places most tests (65+) in `iceberg-rust/crates/actions/tests/` and only the end-to-end test in datafusion. This is the right engineering choice — unit/integration tests belong with the code they test. But it's worth noting the split.

### 5.3 The `remove_dangling_deletes` field is declared but never used

The design doc mentions `remove_dangling_deletes: bool` on `RewriteDataFiles` but the implementation plan doesn't implement the logic for it. It's also missing from the `RewriteDataFilesResult` struct in the implementation (the design doc has `removed_delete_files_count` but the plan drops it).

---

## 6. Summary

| Aspect | Verdict | Notes |
|--------|---------|-------|
| TASK coherence | Good | Clear, well-scoped, one ambiguity (Polaris vs MemoryCatalog) |
| Design doc architecture | Good | Correct decomposition, algorithms match Java |
| Design doc spec discrepancies | Good | Valuable documentation of Java-vs-spec divergences |
| Plan task ordering | Good | Correct dependency chain (1→2→3→4-7→8→9→10) |
| Plan API accuracy | **Needs fixes** | 4 compile-blocking issues (sections 3.1-3.4) |
| Plan completeness | **Gaps** | 3 critical `todo!()` sections, Polaris test omitted |
| Plan test strategy | Reasonable | MemoryCatalog is pragmatic; diverges from TASK's Polaris preference |

### Recommended fixes before starting implementation

1. **Fix enum name**: `DataContentType::EqualityDeletes` → `DataContentType::Deletes` throughout
2. **Add `refs()` accessor**: Plan a small change to `TableMetadata` in iceberg core to expose `refs` publicly, or find an alternative API
3. **Fix transaction pattern**: Replace `self.table.new_transaction()` with the actual `Transaction::new()` pattern; study `FastAppendAction` for the correct commit flow
4. **Fix size type**: Use `i64` for file size constants or add explicit casts
5. **Flesh out `write_manifest()`**: Provide concrete code using `ManifestWriter` from `iceberg::spec::manifest::writer`
6. **Flesh out `commit_new_manifest_list()`**: Implement the `RewriteManifestsSnapshotAction` or specify the `TableUpdate` sequence
7. **Flesh out `append_batch()`**: Show how to write test data using `TaskWriter` or `FastAppendAction`
8. **Add Polaris skeleton test**: An `#[ignore]`-tagged test using `iceberg-catalog-rest` against local Polaris
9. **Add shared test helpers**: Create `tests/common/mod.rs` in `iceberg-actions` for catalog/table setup

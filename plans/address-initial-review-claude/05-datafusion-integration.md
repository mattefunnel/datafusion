# Phase 5: DataFusion Integration

Addresses finding: **#10** (DataFusion integration unclear — doesn't use
DataFusion execution, lives in DataFusion-specific crate).

Changes span `~/code/iceberg-rust/` and `~/code/datafusion/`.

## Prerequisites

Phase 4 (RewriteDataFiles redesign), specifically the new `FileRewriter`
trait and `RewriteFileGroup` abstraction.

## Current State

`DataFusionFileRewriter` in `crates/integrations/datafusion/src/actions/`
has two problems:

1. **It doesn't use DataFusion.** It reads parquet via
   `ParquetRecordBatchReaderBuilder` and writes via iceberg's writer stack.
   There is no `SessionContext`, no DataFusion plan, no DataFusion
   execution. The name is misleading.

2. **It lives in `iceberg-datafusion`.** This crate is specifically for
   DataFusion integration (table providers, catalog adapters). A rewriter
   that doesn't use DataFusion doesn't belong here.

The review identified two acceptable outcomes:

**Option A:** Make it a real DataFusion adapter (use DataFusion execution).
**Option B:** Move the engine-neutral rewriter elsewhere and keep
`iceberg-datafusion` for real DataFusion integration.

## Recommended Approach: Option B (with path to A)

Option B is simpler, more honest, and immediately useful:

1. Move the engine-neutral parquet rewriter into `iceberg-actions` as a
   default `FileRewriter` implementation.
2. Keep `iceberg-datafusion` clean for actual DataFusion integration.
3. Optionally, add a true DataFusion-backed rewriter later as a separate
   implementation.

This approach is recommended because:
- The current rewriter logic is useful and correct (after Phase 4 fixes)
- Placing it in `iceberg-actions` means users get a working rewriter
  without needing the DataFusion dependency
- It mirrors the Java pattern where `iceberg-core` includes a basic
  bin-pack implementation and Spark adds an optimized one

## Task 5.1: Move Engine-Neutral Rewriter to iceberg-actions

**Files:**
- Move from: `crates/integrations/datafusion/src/actions/datafusion_file_rewriter.rs`
- Move to: `crates/actions/src/parquet_file_rewriter.rs`

**What to change:**

1. Rename `DataFusionFileRewriter` to `ParquetFileRewriter` to accurately
   reflect what it does.

2. Move the implementation to `crates/actions/src/parquet_file_rewriter.rs`.

3. Update `crates/actions/src/lib.rs` to export `ParquetFileRewriter`.

4. Add the necessary parquet/arrow dependencies to `crates/actions/Cargo.toml`
   (they're already transitive through `iceberg`, so this should be
   lightweight).

5. Remove `crates/integrations/datafusion/src/actions/` entirely (or
   leave it with a re-export and deprecation notice pointing to the new
   location).

6. Update the rewriter to use `ArrowReaderBuilder` for delete-aware reads
   (if not already done in Phase 4).

## Task 5.2: (Optional) Add True DataFusion-Backed Rewriter

If there's value in having a DataFusion execution-based rewriter (e.g., for
sort-based compaction, filter pushdown, or distributed execution), add it
as a separate implementation in `iceberg-datafusion`:

```rust
/// A FileRewriter that uses DataFusion's execution engine for
/// sort-based compaction. This enables sort-optimized rewrites
/// and leverages DataFusion's query optimization.
pub struct DataFusionSortRewriter {
    session_ctx: SessionContext,
    sort_order: Vec<SortExpr>,
}
```

This is optional for this phase and can be deferred. The important thing
is that the engine-neutral rewriter is correctly placed.

## Task 5.3: Update DataFusion Integration Test

**File:** `~/code/datafusion/datafusion/core/tests/iceberg_maintenance.rs`

The integration test currently defines an inline `ParquetFileRewriter`
(lines 75-154) that duplicates the logic from `DataFusionFileRewriter`.

**What to change:**

1. Remove the inline `ParquetFileRewriter` from the test.

2. Import `ParquetFileRewriter` from `iceberg-actions` directly:

   ```rust
   use iceberg_actions::ParquetFileRewriter;
   ```

3. Update the test to use the imported rewriter, which now accepts
   `RewriteFileGroup` (from Phase 4).

4. Verify the test still passes end-to-end.

This simplifies the test and proves that the moved rewriter works correctly
from a downstream consumer perspective.

## Task 5.4: Clean Up iceberg-datafusion Actions Module

**File:** `crates/integrations/datafusion/src/actions/mod.rs`

If no DataFusion-specific rewriter is added in Task 5.2, the entire
`actions` module in `iceberg-datafusion` can be removed. If a
DataFusion-specific rewriter exists, keep the module with just that
implementation.

Update `crates/integrations/datafusion/src/lib.rs` accordingly.

## Tests

- Existing tests in `crates/integrations/datafusion/src/actions/datafusion_file_rewriter.rs`
  should be migrated to `crates/actions/tests/parquet_file_rewriter_test.rs`
  (or kept inline in the new module).
- The DataFusion end-to-end test should pass with the imported rewriter.
- `cargo test -p iceberg-actions` should include the migrated tests.
- `cargo test -p iceberg-datafusion` should still pass (with or without
  the actions module).

## Acceptance Criteria

- [ ] The engine-neutral rewriter lives in `iceberg-actions` as `ParquetFileRewriter`
- [ ] `iceberg-datafusion` does not contain engine-neutral code
- [ ] The crate boundary is easy to explain: `iceberg-actions` = operations + default rewriter, `iceberg-datafusion` = DataFusion-specific integration
- [ ] The DataFusion integration test imports from `iceberg-actions` instead of defining its own rewriter
- [ ] `cargo test -p iceberg-actions` passes
- [ ] `cargo test -p iceberg-datafusion` passes
- [ ] The datafusion end-to-end test passes

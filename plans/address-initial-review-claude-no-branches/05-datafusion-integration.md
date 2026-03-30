# Phase 5: DataFusion Integration Boundary

Addresses finding 10.

## Finding 10: DataFusion Integration Not Idiomatic for Either Project

### Problem

The current setup creates confusion in both directions:

- `DataFusionFileRewriter` does not meaningfully use DataFusion execution
  (it reads Parquet directly via Arrow/Parquet APIs and writes via Iceberg
  writers).
- It lives in `iceberg-datafusion`, implying it is DataFusion-specific.
- The local DataFusion repository changes use path dependencies and
  duplicate Arrow/Parquet crates, making them un-mergeable upstream.

### Decision

There are two acceptable outcomes. Choose one.

#### Option A: Move generic rewriter out of DataFusion crate (recommended)

If the rewriter does not use DataFusion execution APIs, it should not live
in `iceberg-datafusion`. Move it to `iceberg-actions` or a new
`iceberg-rewriters` module within the actions crate.

**Concrete steps:**

1. **Rename `DataFusionFileRewriter` to `ParquetFileRewriter`** (or
   `DefaultFileRewriter`). Move it from
   `iceberg-rust/crates/integrations/datafusion/src/actions/` to
   `iceberg-rust/crates/actions/src/rewriters/`.

2. **Remove the `iceberg-datafusion` actions module** if it becomes empty
   after the move.

3. **Update the datafusion integration test** to import from
   `iceberg-actions` instead of `iceberg-datafusion`. Remove the inline
   `ParquetFileRewriter` that was duplicated to work around version skew.

4. **Remove the `iceberg-datafusion` dev-dependency** from the datafusion
   test if no longer needed.

**Advantages:**
- Clear ownership: engine-agnostic code lives in engine-agnostic crate.
- No version coupling between `iceberg-datafusion` and DataFusion releases.
- The inline rewriter in the datafusion test can be deleted.

**Disadvantages:**
- `iceberg-actions` gains a direct Parquet/Arrow dependency (it currently
  depends on `iceberg` core only). This is acceptable since it already
  depends on `iceberg` which depends on Arrow.

#### Option B: Make it a real DataFusion adapter

If there is a future need for DataFusion-specific execution (e.g., sort
compaction using DataFusion's sort operator, or shuffle-based
repartitioning), keep the code in `iceberg-datafusion` but make it actually
use DataFusion.

**Concrete steps:**

1. **Rewrite `DataFusionFileRewriter` to use DataFusion execution.**

   Instead of reading Parquet directly:
   - Register the input files as a DataFusion `TableProvider` or use
     `ListingTable`.
   - Build a `LogicalPlan` (scan + optional sort/filter).
   - Execute via `SessionContext::execute_stream()`.
   - Write output batches through the Iceberg writer stack.

2. **Add DataFusion-specific rewrite strategies** (sort, z-order) that
   justify the DataFusion dependency.

3. **Keep a separate generic `ParquetFileRewriter`** in `iceberg-actions`
   for environments that do not want a DataFusion dependency.

**Advantages:**
- Justifies the DataFusion crate's existence.
- Enables richer rewrite strategies.

**Disadvantages:**
- More work.
- Creates a hard dependency on a specific DataFusion version.
- Not needed for bin-pack-only compaction.

### Recommendation

**Start with Option A.** Bin-pack compaction does not need DataFusion
execution. Move the rewriter to `iceberg-actions`. If sort or z-order
strategies are added later, Option B can be pursued at that time as an
additional implementation of the `FileRewriter` trait.

### Version Skew Cleanup

Regardless of which option is chosen:

1. **Remove the Arrow/Parquet version pinning** from the datafusion
   integration test's `Cargo.toml` (the `arrow-array-iceberg`,
   `arrow-schema-iceberg`, `parquet-iceberg` aliases). These exist only
   because the inline rewriter needed iceberg-compatible Arrow versions.

2. **Remove the path dependency on `iceberg-datafusion`** from the
   datafusion test if Option A is chosen.

3. **Keep path dependencies on `iceberg` and `iceberg-actions`** — these
   are inherent to the local prototype setup and are documented as such.

### Tests

No new test logic needed. The existing integration test continues to work;
it just imports from a different crate. Verify:

- `cargo test -p iceberg-actions` still passes (now includes the rewriter
  tests).
- `cargo test -p datafusion --test iceberg_maintenance` still passes.
- If Option A: `cargo test -p iceberg-datafusion` still passes (the
  rewriter tests have moved, but other tests remain).

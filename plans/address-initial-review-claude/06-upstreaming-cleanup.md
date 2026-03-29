# Phase 6: Upstreaming Cleanup

Cross-cutting cleanup that addresses the review's observations about the
local prototype setup not being an upstreaming path.

Changes span `~/code/iceberg-rust/` and `~/code/datafusion/`.

## Prerequisites

All prior phases (1-5).

## Context

The current setup uses local path dependencies from `datafusion/Cargo.toml`
to `iceberg-rust/crates/*`, and the Arrow/Parquet versions are pinned to
v57.1 to match iceberg-rust while DataFusion 53.x uses v58.x. This creates
duplicate crate instances and prevents the DataFusion changes from being
merged upstream.

The review correctly notes that the local DataFusion changes should be
treated as a validation harness, not a merge strategy. This phase makes
explicit decisions about what goes where.

## Task 6.1: Move End-to-End Test Into iceberg-rust

The most important validation — the end-to-end maintenance test — should
live in `iceberg-rust` rather than in a forked DataFusion repo.

**From:** `~/code/datafusion/datafusion/core/tests/iceberg_maintenance.rs`
**To:** `~/code/iceberg-rust/crates/actions/tests/maintenance_end_to_end.rs`

**What to change:**

1. Copy the end-to-end test into `iceberg-rust/crates/actions/tests/`.

2. Remove any DataFusion-specific imports (Arrow/Parquet should come from
   iceberg-rust's own dependency versions — no version conflict in this
   context).

3. Use `ParquetFileRewriter` from `iceberg-actions` (already moved in
   Phase 5).

4. The test structure mirrors `MaintenanceSingle.scala`:
   - Create table with multiple snapshots
   - `RewriteDataFiles` (compact)
   - `RewriteManifests` (merge)
   - `ExpireSnapshots` (clean metadata)
   - `RemoveOrphanFiles` (clean storage)
   - Validate table is healthy

5. This test uses `MemoryCatalog` with `LocalFsStorageFactory`, which does
   not require any external services.

## Task 6.2: Add Optional Polaris Smoke Test

The `TASK.md` mentions using the local Polaris (docker compose) catalog.
Add an optional smoke test that runs against Polaris:

**File:** `~/code/iceberg-rust/crates/actions/tests/maintenance_polaris.rs`

```rust
#[cfg(feature = "polaris-test")]
#[tokio::test]
async fn test_maintenance_against_polaris() {
    // Uses REST catalog pointed at local Polaris
    // Requires: POLARIS_URI, POLARIS_WAREHOUSE, POLARIS_CREDENTIAL env vars
    // Skip if not available
}
```

This test:
- Uses `iceberg-catalog-rest` to connect to local Polaris
- Creates a test namespace and table
- Runs the full maintenance sequence
- Cleans up afterward

Guard it behind a feature flag or `#[ignore]` so it doesn't run in CI
without Polaris available. Document how to run it locally with the
docker-compose setup from `~/code/transform/`.

**Configuration reference** (from `~/code/transform/iceberg-table-updater/`):
- `POLARIS_URI=http://localhost:8181/api/catalog`
- `POLARIS_WAREHOUSE=quickstart_catalog`
- `POLARIS_CREDENTIAL=root:s3cr3t`
- `S3_ENDPOINT=http://localhost:9000`
- `S3_ACCESS_KEY=polaris_root`
- `S3_SECRET_KEY=polaris_pass`

## Task 6.3: Clean Up DataFusion Repo

With the end-to-end test living in `iceberg-rust`, the DataFusion repo
changes become minimal:

1. **Keep** the documentation at `docs/source/user-guide/iceberg-maintenance.md`
   and `docs/iceberg-maintenance-known-limitations.md` — these are useful
   regardless.

2. **Keep** the design documents at `docs/plans/` — they document the
   design rationale.

3. **Remove or mark as example-only** the `iceberg_maintenance.rs` test
   file, since the authoritative test now lives in iceberg-rust.

4. **Remove** the iceberg dev-dependencies from
   `datafusion/core/Cargo.toml` (lines 185-190) since they're no longer
   needed for the test.

5. Update `docs/iceberg-maintenance-known-limitations.md` to reflect the
   resolved findings and the new test location.

## Task 6.4: Resolve Arrow/Parquet Version Skew

The version skew between iceberg-rust (Arrow/Parquet v57) and DataFusion
53.x (Arrow/Parquet v58) is an ecosystem-level issue. Document the current
state and the path forward:

1. **For iceberg-rust**: Track the upstream iceberg-rust version bumps.
   When iceberg-rust upgrades to Arrow/Parquet v58+, the version skew
   disappears.

2. **For the integration test in iceberg-rust**: No skew — iceberg-rust
   controls its own Arrow/Parquet versions.

3. **For consumers**: Document that `iceberg-actions` transitively depends
   on specific Arrow/Parquet versions, and consumers should align their
   versions accordingly.

Add a note to the known-limitations doc about this.

## Task 6.5: Document the Upstreaming Strategy

**File:** Create `~/code/iceberg-rust/crates/actions/UPSTREAM.md`

Document:

1. **What is upstream-ready now**: `ExpireSnapshots`, `RemoveOrphanFiles`
   (after Phase 2 fixes), `RewriteManifests` (after Phase 3 fixes).

2. **What needs more work**: `RewriteDataFiles` (the review's recommended
   merge order suggests landing this last).

3. **Recommended merge order** (from the review):
   - Small core API exposures and metadata/file-listing primitives
   - `RewriteFilesAction` correctness and snapshot-summary fixes
   - Safe `ExpireSnapshots` parity work
   - Safe `RemoveOrphanFiles` parity work
   - `RewriteManifests` on the shared snapshot path
   - `RewriteDataFiles` redesign around scan-task-aware rewrites
   - `iceberg-datafusion` boundary cleanup
   - Documentation and examples

4. **Relationship to DataFusion upstream**: The DataFusion repo is not the
   upstreaming path. The maintenance primitives live in iceberg-rust and
   are consumed by DataFusion users via crate dependencies.

## Task 6.6: Update Known Limitations Document

**File:** `~/code/datafusion/docs/iceberg-maintenance-known-limitations.md`

Review each existing limitation against the completed phases:

| Original Limitation | Status After All Phases |
|---|---|
| RemoveOrphanFiles: no mtime filtering | **Resolved** (Phase 2, Task 2.4) |
| ExpireSnapshots: simplified branch retention | **Resolved** (Phase 2, Task 2.3) |
| RewriteDataFiles: bin-pack only (no sort/z-order) | **Unchanged** — sort strategies are out of scope |
| RewriteDataFiles: no dangling delete cleanup | **Resolved** (Phase 4, Task 4.5) |
| RemoveOrphanFiles: no scheme/authority mapping | **Resolved** (Phase 2, Task 2.5) |
| DataFusion integration: path deps + version mismatch | **Resolved** (Phase 6, Tasks 6.1-6.4) |

Update the document accordingly, keeping any remaining limitations clearly
documented.

## Acceptance Criteria

- [ ] End-to-end maintenance test exists and passes in `iceberg-rust`
- [ ] Optional Polaris smoke test exists (guarded by feature flag)
- [ ] DataFusion repo is cleaned up (no stale test, no unnecessary deps)
- [ ] Arrow/Parquet version strategy is documented
- [ ] Upstreaming strategy is documented in `UPSTREAM.md`
- [ ] Known limitations document is updated
- [ ] `cargo test -p iceberg-actions` passes (including new e2e test)
- [ ] `cargo clippy` passes across all affected crates

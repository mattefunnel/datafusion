# DataFusion Boundary And Upstreaming

## Findings Addressed

- Finding 10: the DataFusion integration is not idiomatic for either project
- Reviewer-surprise items:
  - `DataFusionFileRewriter` does not really use DataFusion
  - the `datafusion` repo changes are not upstreamable as-is

## Recommendation

For the first upstream-ready version, treat bin-pack rewrite as **engine-neutral
Iceberg work**, not as DataFusion work.

That means the preferred path is:

1. move the current direct Parquet bin-pack implementation out of the
   DataFusion-specific crate,
2. keep `iceberg-datafusion` for a future adapter that actually uses DataFusion
   execution APIs,
3. keep the `datafusion` repository changes as local validation only.

## Why This Is The Preferred Path

The current implementation in `iceberg-datafusion`:

- does not build a DataFusion scan/plan/exec pipeline,
- instead reads Parquet directly and writes through Iceberg writer APIs,
- therefore behaves like a generic Parquet rewriter that happens to sit in a
  DataFusion crate,
- also cannot be cleanly consumed from the local `datafusion` repository
  because of the 52.x versus 53.x version split.

For bin-pack-only compaction, that is unnecessary complexity and an awkward
review story.

## Planned Changes

### 1. Re-scope the current bin-pack rewriter

Preferred outcome:

- move the current direct Parquet read/write loop into an engine-neutral home,
  either:
  - inside `iceberg-actions`, or
  - in a small adjacent crate with no DataFusion dependency

That gives `RewriteDataFiles` a default, honest implementation for bin-pack
compaction.

### 2. Narrow `iceberg-datafusion` to future real DataFusion value

If `iceberg-datafusion` stays in the picture, it should exist for capabilities
that genuinely benefit from DataFusion:

- sort compaction,
- z-order compaction,
- richer planning/query integration,
- execution over DataFusion physical plans.

At that point, a DataFusion-backed rewriter should:

- accept scan-task-aware rewrite groups,
- register or otherwise expose those tasks to DataFusion execution,
- collect output through a DataFusion-aware write path,
- justify its crate placement clearly in review.

### 3. Keep `datafusion` repo changes clearly local

The `datafusion/datafusion/core/tests/iceberg_maintenance.rs` test is useful,
but it should not be presented as the upstream path.

Planned work:

- keep the test as a local proving harness,
- stop relying on it as the main proof of correctness,
- move the authoritative action coverage into `iceberg-rust` tests,
- keep only a small local end-to-end harness here if it continues to add value.

### 4. Remove path-dependency assumptions from the story

The current cross-repo wiring is a prototype setup, not a merge strategy.

Planned work:

- document that local path dependencies are for validation only,
- avoid making the `datafusion` branch a prerequisite for `iceberg-rust`
  review,
- if a real DataFusion adapter becomes an upstream target later, align it to the
  same published crate/version story as the rest of the Rust ecosystem.

### 5. Resolve version skew only if a real adapter remains

The current 52.x versus 53.x mismatch matters only if `iceberg-datafusion`
remains part of the product story.

Planned work if that path is kept:

- upgrade `iceberg-datafusion` to the relevant DataFusion major,
- or isolate the adapter behind a crate boundary that does not leak DataFusion
  types across incompatible majors.

This is deliberately **not** the first priority. Correctness and ownership
clarity come first.

### 6. Align docs with the narrowed story

Documentation should explicitly say:

- `iceberg-rust` is the upstream target,
- `datafusion` changes are local validation only,
- the current bin-pack rewriter is engine-neutral unless/until a real
  DataFusion execution path lands,
- DataFusion becomes important mainly for sort-oriented rewrite strategies, not
  for the base bin-pack path.

## Deliverables

- a clear home for the default bin-pack rewriter
- a clear explanation of what `iceberg-datafusion` is for
- a `datafusion` local harness that is helpful but no longer central to the
  review story
- docs that no longer blur prototype validation and upstream scope

## Exit Criteria

This workstream is done when:

- reviewers can tell, in one paragraph, which repo owns which part,
- the default bin-pack path is not pretending to be DataFusion-specific,
- the `datafusion` repo branch is clearly optional validation, not required
  product plumbing,
- the version-skew/path-dependency story is no longer part of the main
  correctness narrative.

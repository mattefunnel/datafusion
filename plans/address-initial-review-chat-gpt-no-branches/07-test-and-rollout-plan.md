# Test And Rollout Plan

## Goal

Replace the current "happy-path only" confidence story with proof that covers
the exact cases the review called out: delete-aware rewrites, partition/spec
correctness, destructive-cleanup safety, commit conflicts, and failure cleanup.

## Coverage Matrix

| Gap called out in the review | Planned home | Depends on |
|---|---|---|
| partitioned table compaction | `iceberg-rust` action/integration tests | `05-rewrite-data-files.md` |
| compaction with position deletes | `iceberg-rust` action/integration tests | `02-core-correctness-and-shared-commit-machinery.md`, `05-rewrite-data-files.md` |
| compaction with equality deletes | `iceberg-rust` action/integration tests | `02-core-correctness-and-shared-commit-machinery.md`, `05-rewrite-data-files.md` |
| rewrite across spec evolution | `iceberg-rust` action tests | `04-rewrite-manifests.md`, `05-rewrite-data-files.md` |
| rewrite with non-default partition specs | `iceberg-rust` action tests | `04-rewrite-manifests.md`, `05-rewrite-data-files.md` |
| branch/tag-aware snapshot expiry | documentation-only in this plan | `00-scope-and-assumptions.md` |
| orphan cleanup with mtime guard | `iceberg-rust` action tests plus storage tests | `03-expire-snapshots-and-remove-orphan-files.md` |
| URI normalization / prefix mismatch | `iceberg-rust` action tests | `03-expire-snapshots-and-remove-orphan-files.md` |
| concurrent commit conflicts | `iceberg-rust` transaction/action tests | `02-core-correctness-and-shared-commit-machinery.md` |
| abort cleanup after failed rewrite commit | `iceberg-rust` action/integration tests | `05-rewrite-data-files.md` |

## Test Placement Rules

### `iceberg-rust` is the source of truth

Authoritative correctness coverage should live in `iceberg-rust`, because that
is where the real implementation changes belong.

Use:

- transaction/unit tests for shared machinery behavior,
- action/integration tests for end-to-end maintenance semantics,
- storage-layer tests for richer listing metadata and mtime behavior.

### `datafusion` is a small local harness

Keep only a narrow validation loop in `datafusion`, for example:

- one main-branch end-to-end maintenance scenario,
- documentation examples if useful,
- no attempt to prove correctness that really belongs in `iceberg-rust`.

## Suggested PR / Patch Series

### Series 1: Shared transaction correctness

- wire real rewrite validation
- wire sequence-number semantics
- fix snapshot summary inheritance
- finish retry/refresh audit

### Series 2: Safe cleanup operations

- fix `ExpireSnapshots` ordering
- rename/deprecate the misleading cleanup flag
- add listing metadata needed for `older_than`
- implement URI normalization controls

### Series 3: Manifest rewrite on shared machinery

- move manifest rewrite onto the shared snapshot path
- handle mixed content/spec buckets
- add target-size output shaping

### Series 4: Data-file rewrite redesign

- move planning to scan tasks
- add delete-aware reads
- preserve partition/spec context
- add abort cleanup
- clean up compaction knobs

### Series 5: Boundary cleanup and docs

- re-home the default bin-pack rewriter if needed
- narrow the `iceberg-datafusion` story
- update user guide and known limitations
- keep the `datafusion` harness clearly marked as local validation

## Documentation Deliverables

At the end of the series, update docs so they say:

- support is for main-branch tables only,
- branch/tag semantics are not implemented,
- `ExpireSnapshots` and `RemoveOrphanFiles` are conservative and what that
  means,
- the default bin-pack rewriter is engine-neutral unless a true DataFusion
  adapter lands later,
- local `datafusion` integration is not the upstream path.

## Verification Milestones

The implementation should not be considered ready for upstream review until all
of the following are true:

- delete-aware rewrite tests pass,
- partition/spec correctness tests pass,
- cleanup ordering and mtime-guard tests pass,
- commit-failure cleanup tests pass,
- no plan doc item marked "fix in code" is still only documented,
- docs match the actual supported scope.

## Exit Criteria

This rollout plan is complete when:

- every code workstream has a matching proof suite,
- `iceberg-rust` owns the real correctness evidence,
- `datafusion` remains useful without being the center of the story,
- unsupported branch/tag behavior is documented instead of implied.

# Scope And Assumptions

## Supported Table Shape For This Plan

This plan targets Iceberg tables that:

- use the `main` branch only,
- do not rely on tags,
- do not expect branch-aware retention policy behavior,
- do not need writes or maintenance commits against non-`main` refs.

That matches the prototype's actual usage much better than claiming general
branch/tag support.

## What Is Explicitly Out Of Scope

The following items are documentation-only in this plan:

- non-`main` branch ancestry retention,
- per-branch `min-snapshots-to-keep`,
- per-branch `max-snapshot-age-ms`,
- `max-ref-age-ms` for non-`main` refs,
- protection rules that only matter because a snapshot is reachable from a
  non-`main` branch or a tag,
- branch/tag-targeted rewrite commits.

These are not ignored; they are recorded as unsupported in docs instead of
being scheduled as implementation work.

## What Remains In Scope Even Without Branches/Tags

The no-branches scope does **not** relax the core safety bar. The plan still
includes:

- protecting the active `main` snapshot from invalid explicit expiry,
- correct snapshot-summary inheritance,
- delete-aware data-file rewrite semantics,
- safe cleanup ordering in `ExpireSnapshots`,
- real `older_than` safety checks in `RemoveOrphanFiles`,
- URI normalization controls for orphan detection,
- commit abort cleanup for rewritten output files,
- removal or deprecation of misleading no-op knobs.

## How Findings 4 And 9 Are Handled

The review's branch/tag-heavy findings are split into two parts:

1. The part that still matters for a main-branch-only table is planned as code
   work.
   Example: explicit snapshot expiry must still be unable to remove the active
   `main` snapshot.
2. The part that exists only to support non-`main` refs is planned as
   documentation.
   Example: per-branch retention traversal and tag-aware expiry behavior.

## Documentation Required By This Scope

The final implementation/doc set must clearly say:

- support is limited to main-branch tables,
- branch/tag behavior is not yet implemented,
- retention behavior is intentionally narrower than Java on branched tables,
- local `datafusion` integration is a prototype validation harness, not the
  upstream story,
- `RemoveOrphanFiles` and `ExpireSnapshots` should not be presented as
  branch/tag-safe operations.

At minimum, update:

- `datafusion/docs/iceberg-maintenance-known-limitations.md`
- `datafusion/docs/source/user-guide/iceberg-maintenance.md`
- `iceberg-rust` crate-level docs for the affected actions

## Optional Future Safety Guard

If maintainers want an extra safety belt later, a small follow-up can reject
destructive maintenance on tables with non-`main` refs. That guard is **not**
part of this plan because it is a product/scope decision, not a prerequisite
for making the current main-branch implementation correct.

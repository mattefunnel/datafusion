# Address Initial Review: Main-Branch-Only Plan

## Purpose

This plan set turns the findings in `~/Documents/notes/iceberg-compaction/architecture-overview-iceberg-rust-maintenance-deep.md`
into a concrete follow-up plan for the current prototype in `iceberg-rust`
and the local validation harness in `datafusion`.

The goal is not to preserve the current shape at all costs. The goal is to get
from "prototype that proves the idea" to "reviewable, upstream-friendly,
correct on main-branch tables."

## Scope

This plan assumes:

- `iceberg-rust` is the primary implementation target.
- `datafusion` remains a local proving ground and documentation host unless a
  later workstream explicitly turns some part of it into an upstream proposal.
- Iceberg branches and tags are out of scope for code changes in this plan.
  Anything that is only needed for non-`main` refs is documented instead of
  implemented.
- Safety requirements that still matter on a single-branch table remain in
  scope. For example, protecting the current `main` snapshot from unsafe expiry
  is still part of the plan.

More detail lives in `00-scope-and-assumptions.md`.

## Planning Principles

- Fix correctness before adding capability.
- Reuse shared snapshot/transaction machinery instead of hand-rolling commit
  paths in action code.
- Separate metadata decisions from physical deletion.
- Keep engine-neutral behavior out of DataFusion-specific crates.
- Remove, rename, or clearly document knobs that do not yet drive real
  behavior.

## Workstream Map

| Workstream | Purpose |
|---|---|
| `00-scope-and-assumptions.md` | Defines the no-branches/no-tags scope and the safety floor for main-branch tables |
| `01-finding-matrix.md` | Maps every numbered review finding, plus the main unnumbered reviewer-surprise items, to planned action |
| `02-core-correctness-and-shared-commit-machinery.md` | Fixes shared transaction, summary, retry, and rewrite commit semantics |
| `03-expire-snapshots-and-remove-orphan-files.md` | Makes destructive cleanup conservative and aligns naming/behavior |
| `04-rewrite-manifests.md` | Reworks manifest rewrite around content-aware planning and shared snapshot creation |
| `05-rewrite-data-files.md` | Redesigns compaction around scan-task-aware semantics and abort cleanup |
| `06-datafusion-boundary-and-upstreaming.md` | Clarifies crate ownership, local-vs-upstream scope, and the DataFusion adapter decision |
| `07-test-and-rollout-plan.md` | Adds the missing proof points, PR slicing, and rollout order |

## Recommended Execution Order

1. Land the core shared-machinery fixes in `iceberg-rust`.
2. Make `ExpireSnapshots` and `RemoveOrphanFiles` conservative enough for
   review.
3. Move `RewriteManifests` onto the shared commit path.
4. Redesign `RewriteDataFiles` around `FileScanTask`-aware rewrite groups.
5. Clean up the DataFusion boundary and narrow the upstreaming story.
6. Finish the missing docs, tests, and local validation updates.

## Definition Of Done

This plan is complete when:

- every review finding has either a code work item or an explicit
  documentation-only disposition,
- the implementation is safe on main-branch tables with no branch/tag support
  claims,
- destructive cleanup honors real safety guards,
- snapshot-producing actions share common commit machinery,
- compaction is delete-aware and partition-aware,
- the public API no longer contains misleading no-op knobs, or those knobs are
  clearly documented/deprecated,
- the local `datafusion` repository changes are clearly presented as validation
  only rather than the upstream path.

# Finding Matrix

## Numbered Findings

| # | Review finding | Disposition in this plan | Primary workstream |
|---|---|---|---|
| 1 | `RewriteDataFiles` is built on raw `DataFile`s, so delete files and partition/spec context are lost | Fix in code by redesigning planning and rewrite APIs around scan-task-aware groups | `05-rewrite-data-files.md` |
| 2 | `ExpireSnapshots` can leak manifests/data because cleanup deletes manifest lists before traversing them | Fix in code by separating reachability discovery from deletion order | `03-expire-snapshots-and-remove-orphan-files.md` |
| 3 | `RemoveOrphanFiles` lacks `older_than` enforcement and URI normalization safety | Fix in code by adding listing metadata, normalization controls, and conservative delete flow | `03-expire-snapshots-and-remove-orphan-files.md` |
| 4 | `ExpireSnapshots` does not fully enforce Java ref safety | Split: fix the main-branch safety part, document non-`main` ref support as out of scope | `00-scope-and-assumptions.md`, `03-expire-snapshots-and-remove-orphan-files.md` |
| 5 | `RewriteManifests` is not spec-safe for mixed content/spec tables | Fix in code by rewriting per content type/spec and using shared snapshot machinery | `04-rewrite-manifests.md` |
| 6 | `RewriteFilesAction` lacks concurrent-delete safety semantics | Fix in code by wiring real conflict validation and sequence handling | `02-core-correctness-and-shared-commit-machinery.md` |
| 7 | `SnapshotProducer::summary` appears to inherit totals incorrectly | Fix in code by inheriting from the parent/current snapshot rather than the new snapshot ID | `02-core-correctness-and-shared-commit-machinery.md` |
| 8 | Rewritten output files are not cleaned up on commit failure | Fix in code by adding explicit abort cleanup to rewrite execution paths | `05-rewrite-data-files.md` |
| 9 | `ExpireSnapshots` retention behavior is materially smaller than Java's | Split: align main-branch behavior where possible, document non-`main` refs and per-ref policies as unsupported | `00-scope-and-assumptions.md`, `03-expire-snapshots-and-remove-orphan-files.md` |
| 10 | DataFusion integration is not yet idiomatic for either project | Fix in design and repo boundaries: narrow DataFusion to validation or make it a real adapter later | `06-datafusion-boundary-and-upstreaming.md` |
| 11 | The public surface contains dead or misleading knobs | Fix by implementing, renaming, deprecating, or hiding knobs that do not drive behavior | `02-core-correctness-and-shared-commit-machinery.md`, `03-expire-snapshots-and-remove-orphan-files.md`, `05-rewrite-data-files.md` |
| 12 | `RewriteDataFiles` plans directly from manifests instead of scan planning | Fix in code by planning from `TableScan::plan_files()` or an equivalent task planner | `05-rewrite-data-files.md` |
| 13 | Candidate selection is broader than Java's size-focused planner | Fix in code by matching Java-style selection heuristics more closely | `05-rewrite-data-files.md` |
| 14 | `RewriteManifests` output shaping is too simplistic | Fix in code by writing multiple output manifests toward target sizing | `04-rewrite-manifests.md` |
| 15 | Transaction retry model deserves another parity pass | Fix in code/review by auditing refresh/retry behavior before upstreaming destructive actions | `02-core-correctness-and-shared-commit-machinery.md` |

## Reviewer-Surprise Items

These were not all numbered in the review, but they are important design
comments and are explicitly handled here.

| Review comment | Disposition in this plan | Primary workstream |
|---|---|---|
| `DataFusionFileRewriter` does not really use DataFusion | Resolve the ambiguity: either move the current generic Parquet rewrite path out of the DataFusion crate or replace it with a real DataFusion execution adapter | `05-rewrite-data-files.md`, `06-datafusion-boundary-and-upstreaming.md` |
| Compaction works on `DataFile` instead of `FileScanTask` | Replace the abstraction boundary with a scan-task-aware rewrite-group API | `05-rewrite-data-files.md` |
| `RewriteManifests` bypasses shared snapshot machinery | Move manifest rewrite onto common snapshot production instead of constructing snapshots in the actions crate | `04-rewrite-manifests.md` |
| `clean_expired_metadata` means something different than in Java | Rename/deprecate the current flag and separate metadata cleanup from physical file deletion | `03-expire-snapshots-and-remove-orphan-files.md` |
| Some knobs exist but do not affect behavior | Treat as API debt and clean them up before upstreaming | `02-core-correctness-and-shared-commit-machinery.md`, `03-expire-snapshots-and-remove-orphan-files.md`, `05-rewrite-data-files.md` |
| The DataFusion repo changes are not upstreamable as-is | Keep them as validation only, and put the upstream path in `iceberg-rust` | `06-datafusion-boundary-and-upstreaming.md` |

## Coverage Check

This plan intentionally gives every numbered finding one of three outcomes:

- `Fix in code`
- `Fix in code for main-branch tables, document the branch/tag-only remainder`
- `Document only because the issue exists solely to support branches/tags`

There are no unowned findings.

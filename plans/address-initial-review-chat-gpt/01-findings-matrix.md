# Findings Matrix

This document maps each deep-review finding to a concrete remediation. The
numbering below follows the review report so progress can be tracked directly
against it.

## Critical Findings

| ID | Finding | Planned response | Primary repo(s) | Exit criteria |
| --- | --- | --- | --- | --- |
| 1 | `RewriteDataFiles` and `DataFusionFileRewriter` operate on raw `DataFile`s, which drops delete-file, partition, and spec context. | Replace the `FileRewriter` contract with a scan-task-aware seam such as `RewriteFileGroup { scan_tasks, partition_context, target_file_size, starting_snapshot_id, starting_sequence_number }`. Plan rewrite work from `TableScan::plan_files()` and execute reads through Iceberg's delete-aware Arrow reader path. | `iceberg-rust` | Compaction no longer accepts only `Vec<DataFile>`, and partitioned-table, position-delete, and equality-delete rewrite tests pass. |
| 2 | `ExpireSnapshots` can delete a manifest list before using it to discover manifests and data files to clean. | Split expiry into two stages: compute reachability and cleanup plan first, then delete physical files in dependency order. Never reread structures after deleting them. | `iceberg-rust` | A regression test proves manifest lists, manifests, and data files are all collected before deletion and no leak occurs. |
| 3 | `RemoveOrphanFiles` lacks the production-safety semantics that make orphan deletion acceptable. | Add listing metadata needed for mtime checks, enforce `older_than`, implement URI normalization controls (`equal_schemes`, `equal_authorities`, prefix mismatch policy), and keep deletion conservative by default. | `iceberg-rust` | Orphan cleanup skips recent files, normalizes mixed URIs correctly, and has explicit tests for mismatch handling. |
| 4 | `ExpireSnapshots` can explicitly expire snapshots that are still live through refs. | Validate explicit `expire_snapshot_id` targets against live branches and tags before commit, and make ref-aware retention logic the single source of truth for both default and explicit expiration paths. | `iceberg-rust` | Explicit expiration of a referenced snapshot is rejected, and branch/tag coverage matches Java-style expectations. |
| 5 | `RewriteManifests` is not spec-safe for delete manifests, non-default specs, or output shaping. | Rewrite manifests by content type and source `spec_id`, produce multiple output manifests near the target size, and move the action onto shared snapshot-production logic instead of hand-building snapshots. | `iceberg-rust` | Mixed data/delete-manifest tables and mixed-spec tables rewrite correctly, and output shaping no longer collapses everything into one manifest. |

## High Findings

| ID | Finding | Planned response | Primary repo(s) | Exit criteria |
| --- | --- | --- | --- | --- |
| 6 | `RewriteFilesAction` stores `validate_from_snapshot` and `data_sequence_number` but does not use them to provide Java-like concurrent-delete safety. | Implement starting-snapshot validation, validate against new delete activity since that snapshot, and wire sequence-number assignment into the replace commit path. | `iceberg-rust` | Concurrent rewrite-vs-delete tests fail when they should, and new files inherit the intended sequence semantics. |
| 7 | `SnapshotProducer::summary` inherits totals from the wrong snapshot. | Fix the previous-snapshot lookup to inherit totals from the parent/current snapshot rather than the new snapshot ID being created, and add replace-operation summary tests. | `iceberg-rust` | `total-*` fields on replace snapshots match Java-like inherited summary behavior. |
| 8 | Newly written rewrite outputs are not cleaned up when commit/apply fails. | Extend the rewrite contract so the action can abort outputs on failure, for example via `RewriteGroupOutput { new_files, cleanup_targets }` or an explicit abort hook. Apply the same logic in atomic and partial-progress modes. | `iceberg-rust` | Failed commit tests show no leaked output files remain after rewrite failure. |
| 9 | `ExpireSnapshots` retention logic is materially weaker than Java's branch-aware behavior. | Implement retention using branch/tag refs plus per-ref and table-property defaults for `history.expire.min-snapshots-to-keep`, `history.expire.max-snapshot-age-ms`, and `history.expire.max-ref-age-ms`. | `iceberg-rust` | Retention decisions on branched tables match the expected Java-style model in targeted tests. |
| 10 | The current DataFusion integration is not idiomatic for either project. | Make a hard ownership decision: either build a real DataFusion adapter that uses DataFusion planning/execution APIs, or move generic rewrite code out of `iceberg-datafusion` and keep that crate thin. Treat `datafusion` as a local harness, not the main merge path. | `iceberg-rust`, `datafusion` | The crate boundary is easy to explain in review and no longer depends on a misleading "DataFusion" name for a generic Parquet loop. |
| 11 | Several public knobs are dead or misleading. | Run an API audit and require each exposed knob to be either implemented, hidden, removed, or clearly marked internal-only before upstreaming. | `iceberg-rust` | No public builder option remains functionally inert. |

## Medium Findings

| ID | Finding | Planned response | Primary repo(s) | Exit criteria |
| --- | --- | --- | --- | --- |
| 12 | `RewriteDataFiles` plans directly from manifests instead of scan planning. | Stop open-coding manifest walking for rewrite planning and derive candidate work from `TableScan::plan_files()` or a very thin helper over it. | `iceberg-rust` | Rewrite planning shares the same file-scan semantics used elsewhere in Iceberg Rust. |
| 13 | Candidate selection is broader than Java's size-focused bin-pack planning. | Rework candidate selection to target undersized / oversized files and Java-like thresholds first, rather than rewriting all files in a partition once the file count crosses a threshold. | `iceberg-rust` | Rewrite planning avoids unnecessary churn on already healthy files. |
| 14 | `RewriteManifests` output shaping is too simplistic. | Add target-size-based manifest packing so replacements are spread across multiple manifests when appropriate. | `iceberg-rust` | Manifest rewrite produces sensibly sized outputs instead of one merged manifest by default. |
| 15 | The transaction retry / refresh model needs another parity pass. | Perform an explicit parity review of transaction refresh and retry behavior for destructive actions, then add conflict-injection tests around the chosen semantics. | `iceberg-rust` | Retry behavior is documented, intentional, and covered by tests rather than inherited accidentally from prototype code. |

## Additional Reviewer-Surprise Issues

These overlap with some numbered findings, but they were called out separately in
the review as the things most likely to trigger immediate reviewer pushback.

| Issue | Why it surprises reviewers | Planned response |
| --- | --- | --- |
| `DataFusionFileRewriter` does not really use DataFusion. | The name suggests a DataFusion-backed execution adapter, but the current code is a direct Parquet loop. | Resolve the crate-boundary decision before more work lands: either make it a real DataFusion adapter or move the generic rewriter elsewhere. |
| Compaction works on `DataFile` instead of `FileScanTask`. | Iceberg maintainers expect delete-aware scan-task semantics for rewrites, not raw file metadata lists. | Redesign the rewrite planner and rewriter contract around scan tasks and delete-aware readers. |
| `RewriteManifests` bypasses shared snapshot machinery. | Hand-built snapshots drift from the rest of the commit path and are hard to review. | Put manifest rewrite on the same snapshot-production path used by other actions. |
| `clean_expired_metadata` means something different than in Java. | The current name suggests metadata-object pruning but actually controls physical file cleanup. | Split the semantics into clearly named controls before upstreaming; do not reuse Java's name for a different behavior. |
| Some knobs exist but do nothing important. | Reviewers read inert knobs as either incomplete implementation or misleading API design. | Audit and remove or implement these knobs early, not at the end. |
| The `datafusion` repo changes are not upstreamable. | Path dependencies and version skew make the local harness look like a merge plan when it is not. | Keep `datafusion` as a proving ground only and move the real upstream plan back to `iceberg-rust`. |

## Cross-Cutting Acceptance Conditions

The review should be considered addressed only when all of the following are
true:

- rewrite correctness is proven on partitioned tables and tables with delete
  files
- cleanup operations are conservative under refs, recent writes, and mixed-URI
  environments
- every snapshot-producing action uses shared commit machinery unless there is a
  documented reason not to
- public APIs no longer advertise semantics that do not exist
- the `datafusion` repo is no longer carrying the burden of the upstream story

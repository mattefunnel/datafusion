# ExpireSnapshots And RemoveOrphanFiles

## Findings Addressed

- Finding 2: `ExpireSnapshots` cleanup ordering bug
- Finding 3: `RemoveOrphanFiles` lacks production-safety semantics
- Main-branch portion of finding 4: explicit expiry must not remove the active
  `main` snapshot
- Main-branch portion of finding 9: retention behavior should be closer to Java
  where it still matters without branches/tags
- Reviewer-surprise item: `clean_expired_metadata` is named unlike Java's
  behavior
- Supporting API cleanup for finding 11

## Goal

Make the destructive maintenance actions conservative and reviewable for
main-branch tables.

This workstream is about two separate decisions that are currently entangled:

- what metadata is no longer live,
- what files are safe to physically delete.

Those need to become separate phases in both code and API.

## Primary Files

- `iceberg-rust/crates/actions/src/expire_snapshots.rs`
- `iceberg-rust/crates/actions/src/remove_orphan_files.rs`
- `iceberg-rust/crates/iceberg/src/io/file_io.rs`
- storage backends under `iceberg-rust/crates/iceberg/src/io/storage/`
- docs in `datafusion/docs/iceberg-maintenance-known-limitations.md`
- docs in `datafusion/docs/source/user-guide/iceberg-maintenance.md`

## Planned Changes

### 1. Split retention planning from physical deletion

Both actions should follow the same three-stage shape:

1. Build a reachability model from metadata.
2. Compute candidate files that are no longer referenced.
3. Apply conservative physical-deletion rules to those candidates.

This keeps review discussions clear and makes it much easier to test safety
properties without coupling them to storage deletion side effects.

### 2. Fix `ExpireSnapshots` cleanup ordering

The current implementation deletes a manifest list and then attempts to read it
again to discover manifests and data files. That ordering must be inverted.

Planned work:

- Precompute the full cleanup graph for expired snapshots before deleting
  anything.
- Traverse manifest lists, manifests, data files, delete files, statistics
  files, and partition statistics files first.
- Only after reachability has been computed should deletion begin.
- Delete leaf objects before container metadata where appropriate, or at least
  avoid deleting any metadata object before it has been fully traversed.

Deliverable:

- one explicit "collect" phase,
- one explicit "delete" phase,
- no storage reads after a file has already been scheduled for deletion.

### 3. Rename the misleading `clean_expired_metadata` behavior

In the current prototype, `clean_expired_metadata` means "physically delete
expired files." In Java, the same name is about cleaning unused metadata
objects inside table metadata.

Planned work:

- introduce a clearly named flag such as `clean_expired_files` or
  `delete_expired_files`,
- keep `clean_expired_metadata` only as a deprecated compatibility alias if
  needed,
- reserve the Java-style meaning for a future metadata-only cleanup feature.

This removes one of the most obvious reviewer-confusion points.

### 4. Tighten explicit expiry safety for main-branch tables

Within this plan's scope, explicit snapshot expiry must still be unable to
invalidate the active `main` branch.

Planned work:

- refuse to expire the current `main` snapshot explicitly,
- ensure `retain_last` and `older_than` logic never produce an empty live
  history while `main` still points at a snapshot,
- document that non-`main` refs are not supported by this implementation.

This addresses the part of finding 4 that still exists even on a branchless
deployment.

### 5. Bring main-branch retention behavior closer to Java

The full Java retention model is broader than this plan's scope, but the
main-branch behavior should still be made less ad hoc.

Planned work:

- compute retained snapshots from the `main` ancestry chain first,
- apply `retain_last` against that chain,
- apply `older_than` on top of it,
- keep the current head protected at all times,
- align stats and partition-stats cleanup with the retained/expired split,
- document that non-`main` branch ancestry, tags, and per-ref retention policies
  are unsupported.

### 6. Add real file-age support for orphan cleanup

`RemoveOrphanFiles` is not production-safe until `older_than` is real.

Planned work:

- extend file-listing support so callers can access at least:
  - path
  - size
  - last-modified timestamp
- preserve the existing simple `list()` convenience if desired, but add a
  richer listing API for maintenance actions
- implement `older_than` filtering before deletion
- keep `dry_run(true)` as the default recommendation in docs

Implementation direction:

- evolve `FileMetadata` beyond `size`,
- add a `ListedFile`/`FileStatus` type or equivalent,
- implement it in memory, local-fs, and OpenDAL storage backends.

### 7. Add URI normalization and prefix mismatch controls

Path comparison must stop being mostly raw-string equality.

Planned work:

- introduce a shared location-normalization utility used by
  `RemoveOrphanFiles` and, where relevant, other cleanup code,
- support scheme and authority equivalence controls analogous to Java's
  `equal_schemes` and `equal_authorities`,
- define explicit prefix mismatch behavior instead of silently treating all
  mismatches as orphan candidates,
- normalize both referenced metadata locations and listed storage paths before
  diffing them.

The minimal acceptable outcome is a conservative default that avoids unsafe
deletes in mixed-URI environments.

### 8. Document no-branches limitations honestly

Because branches and tags are out of scope for code work here, the docs must be
unambiguous.

Planned doc updates:

- state that branched/tagged tables are unsupported,
- call out that retention behavior is main-branch-only,
- state that orphan cleanup is only validated on main-branch tables,
- explain the new deletion flag name and any deprecated aliases.

## Tests To Add

- manifest-list cleanup-order regression test
- explicit-expiry test proving the active `main` snapshot is protected
- stats and partition-stats cleanup test
- real `older_than` mtime guard test
- `dry_run` versus delete behavior with fresh orphan files
- URI normalization test for equivalent schemes/authorities
- prefix mismatch test that proves the action stays conservative

## Exit Criteria

This workstream is done when:

- `ExpireSnapshots` never needs to reread something it already deleted,
- physical cleanup is controlled by a clearly named flag,
- the active `main` snapshot cannot be explicitly expired,
- `RemoveOrphanFiles` honors a real age guard,
- orphan detection is no longer simple raw-string path comparison,
- docs clearly say that non-`main` refs are unsupported.

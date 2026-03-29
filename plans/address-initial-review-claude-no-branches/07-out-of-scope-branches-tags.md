# Out of Scope: Branches and Tags

This document records the findings that require Iceberg branch/tag support
and explains why they are excluded from this plan.

## Decision

Iceberg branches and tags (table refs beyond the `main` branch) are out of
scope for this round of fixes. They will be documented in code comments
rather than implemented.

## Rationale

- The current use case targets tables with a single main branch. No tables
  in the target fleet use branches or tags for read isolation, audit, or
  time-travel beyond what snapshot retention provides.
- Branch/tag-aware retention logic is complex (per-branch min-snapshots,
  per-branch max-ref-age, branch history traversal) and represents a
  significant implementation surface with low near-term value.
- The Java implementation's branch/tag handling is one of the more
  intricate parts of `RemoveSnapshots`. Partially implementing it would be
  worse than documenting the gap.

## Finding 4: ExpireSnapshots Does Not Enforce Java's Ref Safety

### What Java Does

Java's `RemoveSnapshots` validates that no snapshot targeted for explicit
expiration is still referenced by a live branch or tag. If a caller calls
`expireSnapshotId(id)` and that snapshot is the head of a branch, Java
throws an error.

Additionally, Java evaluates `maxRefAgeMs` per ref to determine whether
branches/tags themselves have expired, and only then considers their
snapshots eligible for removal.

### Current Rust Behavior

The Rust implementation retains ref heads (branch/tag heads) in the default
retention flow. However, when explicit snapshot IDs are passed to
`snapshot_ids`, those IDs are removed from the retained set without
checking whether they are still referenced by live branches or tags.

### Risk

If a caller explicitly expires a snapshot that is the head of a branch, the
branch becomes dangling. This is a correctness issue for tables that use
branches.

For tables with only a `main` branch (the current target), the risk is
minimal: the caller would have to explicitly target the current snapshot,
which is an unusual operation.

### Action

Add a code comment in `expire_snapshots.rs` near the explicit-snapshot-ID
handling:

```rust
// TODO: When branch/tag support is added, validate that explicitly
// targeted snapshot IDs are not the head of any live branch or tag.
// Java's RemoveSnapshots throws if this is attempted.
// See: plans/address-initial-review-claude-no-branches/07-out-of-scope-branches-tags.md
```

## Finding 9: ExpireSnapshots Retention Behavior Weaker Than Java's

### What Java Does

Java's retention model includes:

- **Branch-aware history traversal:** For each branch, walk its snapshot
  ancestry chain independently to determine retained snapshots.
- **Per-branch `minSnapshotsToKeep`:** Each branch can specify how many
  recent snapshots to retain.
- **Per-branch `maxSnapshotAgeMs`:** Each branch can specify a time-based
  retention window.
- **`maxRefAgeMs`:** Branches and tags themselves can expire (e.g., a
  temporary audit branch that is no longer needed).
- **Unreferenced snapshot handling:** Snapshots not reachable from any
  branch but not yet old enough are retained.

### Current Rust Behavior

The Rust implementation:

- Retains all ref heads (correct for default flow).
- Retains `retain_last` recent ancestors of the main branch.
- Retains snapshots newer than `older_than`.
- Does not traverse branch-specific ancestry chains.
- Does not support per-branch retention settings.
- Does not support `maxRefAgeMs` for ref expiration.

### Risk

On tables with multiple branches, the Rust implementation may expire
snapshots that Java would retain (or retain snapshots that Java would
expire). The retention semantics diverge.

For tables with only a `main` branch, the behavior is close enough: the
main branch ancestry is traversed, `retain_last` applies, and
`older_than` provides time-based retention.

### Action

Add a code comment in `expire_snapshots.rs` near the retention calculation:

```rust
// NOTE: Branch/tag-aware retention is not yet implemented.
// Current behavior: retain ref heads, retain_last ancestors of main,
// and snapshots newer than older_than.
// Missing vs Java: per-branch minSnapshotsToKeep, per-branch
// maxSnapshotAgeMs, maxRefAgeMs for ref expiration, and independent
// branch history traversal.
// See: plans/address-initial-review-claude-no-branches/07-out-of-scope-branches-tags.md
```

## Future Work

When branch/tag support is needed:

1. Implement per-ref retention evaluation (walk each branch's ancestry).
2. Add `maxRefAgeMs` to determine if a ref itself has expired.
3. Validate explicit snapshot expiration against live refs.
4. Add tests for multi-branch tables with different retention settings.

This is estimated at 200-400 lines of retention logic plus 100-200 lines
of tests, roughly comparable to Java's `RemoveSnapshots.computeRetainedSnapshots`.

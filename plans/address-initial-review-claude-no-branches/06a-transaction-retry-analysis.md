# Transaction Retry Analysis: Java vs Rust Iceberg Implementations

## 1. Java's Retry Model

### 1.1 Architecture Overview

Java Iceberg uses two distinct commit/retry paths depending on the operation type:

- **SnapshotProducer** (base class for data-mutating operations like append, overwrite, delete):
  Performs retry at the `TableOperations` level, calling `ops.commit(base, updated)` inside
  the retry loop. On each retry, it calls `apply()` which internally calls `refresh()` to
  reload metadata from the catalog, then re-applies the operation against the refreshed base.

- **RemoveSnapshots** (metadata-only operations):
  Uses the same `Tasks.foreach(ops).retry(...)` pattern, calling `internalApply()` on each
  attempt, which also starts with `ops.refresh()`.

### 1.2 Retry Configuration (Table Properties)

All retry parameters are read from table properties with these defaults:

| Property                          | Key                              | Default    |
|-----------------------------------|----------------------------------|------------|
| `COMMIT_NUM_RETRIES`              | `commit.retry.num-retries`       | 4          |
| `COMMIT_MIN_RETRY_WAIT_MS`        | `commit.retry.min-wait-ms`       | 100 ms     |
| `COMMIT_MAX_RETRY_WAIT_MS`        | `commit.retry.max-wait-ms`       | 60,000 ms  |
| `COMMIT_TOTAL_RETRY_TIME_MS`      | `commit.retry.total-timeout-ms`  | 1,800,000 ms (30 min) |

The exponential backoff factor is hardcoded to `2.0`.

### 1.3 Retry Loop Mechanics (Tasks.runTaskWithRetry)

The `Tasks.Builder.runTaskWithRetry()` method in `Tasks.java` implements the core loop:

1. **Attempt counting**: `maxAttempts = retries + 1` (so 4 retries means 5 total attempts).
2. **Duration guard**: After the first attempt, if total elapsed time exceeds `maxDurationMs`,
   retries stop (even if `maxAttempts` has not been reached).
3. **Exception filtering**: `onlyRetryOn(CommitFailedException.class)` -- only
   `CommitFailedException` triggers a retry. Any other exception type propagates immediately.
4. **Backoff with jitter**: Each retry sleeps for
   `min(minSleep * 2^(attempt-1), maxSleep) + jitter`, where jitter is a random value
   up to 10% of the computed delay.

### 1.4 Metadata Refresh on Retry

In `SnapshotProducer.commit()`, each retry attempt calls `apply()` which calls `refresh()`
at the top (line 273 of SnapshotProducer.java): `this.base = ops.refresh()`. This reloads
the latest `TableMetadata` from the underlying catalog/filesystem before re-applying the
snapshot changes. This ensures that on retry, the operation is rebased onto the most
current table state, resolving conflicts when possible.

### 1.5 CommitStateUnknownException

`CommitStateUnknownException` represents a scenario where the catalog commit response was
ambiguous -- the client cannot determine whether the commit succeeded or failed. Key
properties:

- **Not retried**: In `SnapshotProducer.commit()`, `CommitStateUnknownException` is caught
  *before* the general `RuntimeException` catch and immediately re-thrown (line 504-505).
  The retry loop in `Tasks` only retries `CommitFailedException`, so `CommitStateUnknownException`
  (which does not extend `CommitFailedException`) also naturally escapes the retry loop.
- **No cleanup**: Because the commit may have succeeded, the `cleanAll()` method is NOT
  invoked. The code explicitly catches `CommitStateUnknownException` and re-throws it
  without cleanup, to avoid deleting manifests that might be part of a successfully
  committed snapshot.
- **User guidance**: The exception message advises manual intervention via "Remove Orphan
  Files" action and warns against automatic retry to prevent duplicates.

### 1.6 Post-Commit Cleanup

After a successful commit in `SnapshotProducer`:

1. `ops.refresh()` is called to get the committed metadata.
2. The committed snapshot's manifests are identified.
3. `cleanUncommitted(committedManifests)` deletes any manifest files that were created
   during failed retry attempts but not part of the final committed snapshot.
4. Unused manifest lists from earlier attempts are also deleted.

On failure (when the exception is `CleanableFailure` or `strictCleanup` is false):

- `cleanAll()` is invoked, which deletes ALL manifest lists and calls
  `cleanUncommitted(EMPTY_SET)` to delete all manifests created during the operation.

### 1.7 Exception Hierarchy

```
RuntimeException
  +-- CommitFailedException (implements CleanableFailure)  -- retryable
  +-- CommitStateUnknownException                          -- NOT retryable, NOT cleanable
  +-- ValidationException                                  -- NOT retryable
```

---

## 2. Rust's Current Retry Model

### 2.1 Architecture Overview

The Rust implementation in `transaction/mod.rs` uses a single `Transaction.commit()` method
that delegates retry to the `backon` crate's `RetryableWithContext` abstraction.

### 2.2 Retry Configuration

The Rust implementation reads the same table properties with identical defaults:

| Property                                    | Default    |
|---------------------------------------------|------------|
| `commit.retry.num-retries`                  | 4          |
| `commit.retry.min-wait-ms`                  | 100 ms     |
| `commit.retry.max-wait-ms`                  | 60,000 ms  |
| `commit.retry.total-timeout-ms`             | 1,800,000 ms (30 min) |

The exponential factor is also `2.0`.

### 2.3 Retry Loop Mechanics

```rust
pub async fn commit(self, catalog: &dyn Catalog) -> Result<Table> {
    // ...
    let backoff = Self::build_backoff(table_props)?;
    (|mut tx: Transaction| async {
        let result = tx.do_commit(catalog).await;
        (tx, result)
    })
    .retry(backoff)
    .sleep(tokio::time::sleep)
    .context(tx)
    .when(|e| e.retryable())
    .await
    .1
}
```

The `backon` crate's `ExponentialBackoff` provides:
- `with_min_delay`, `with_max_delay`, `with_total_delay`, `with_max_times`, `with_factor`
- The `.when(|e| e.retryable())` clause filters retries: only errors with `retryable == true`
  are retried.

### 2.4 Metadata Refresh on Retry

Inside `do_commit()`:

```rust
async fn do_commit(&mut self, catalog: &dyn Catalog) -> Result<Table> {
    let refreshed = catalog.load_table(self.table.identifier()).await?;
    if self.table.metadata() != refreshed.metadata()
        || self.table.metadata_location() != refreshed.metadata_location()
    {
        self.table = refreshed.clone();
    }
    // re-apply all actions against the refreshed table...
    // then call catalog.update_table(table_commit).await
}
```

On every attempt (including the first), the table metadata is reloaded from the catalog.
If it has changed, the base is updated and all transaction actions are re-applied. This
is functionally equivalent to the Java metadata refresh.

### 2.5 Error Model

The Rust `Error` struct carries a `retryable: bool` field (default `false`). The
`ErrorKind::CatalogCommitConflicts` variant is used for commit conflicts, and catalog
implementations set `.with_retryable(true)` on these errors.

There is no `CommitStateUnknownException` equivalent. The `ErrorKind` enum contains:
`PreconditionFailed`, `Unexpected`, `DataInvalid`, `NamespaceAlreadyExists`,
`TableAlreadyExists`, `NamespaceNotFound`, `TableNotFound`, `FeatureUnsupported`,
`CatalogCommitConflicts`.

### 2.6 Post-Commit Cleanup

There is **no** post-commit cleanup logic in the Rust transaction code. The comment
at `snapshot.rs:341` says "We should clean it up after all necessary actions are
supported." No manifest files from failed retry attempts are cleaned up.

### 2.7 Jitter

The `backon` `ExponentialBackoff` includes built-in jitter support. The default behavior
applies jitter to the delay. The Java implementation adds 0-10% jitter on top of the
computed delay.

---

## 3. Gap Analysis

### 3.1 Critical Gaps

| Gap | Description | Impact |
|-----|-------------|--------|
| **No CommitStateUnknownException equivalent** | Rust has no way to signal that a commit's outcome is ambiguous. If a network timeout occurs after the catalog received the commit but before the client receives the response, the Rust code will either retry (risking duplicate commits) or fail without indicating the ambiguity. | Data correctness risk: duplicate data files or snapshot corruption from double-apply. |
| **No post-commit manifest cleanup** | After retries, orphaned manifest files and manifest lists from failed attempts are never deleted. Over time this leads to storage leaks in the metadata directory. | Storage cost growth; confusing metadata directory state; potential issues with orphan file removal tools. |
| **No failed-commit cleanup (cleanAll)** | When a commit ultimately fails after exhausting retries, the Java implementation cleans up all created manifests and manifest lists. Rust does not. | Same storage leak as above, but also leaves behind artifacts from operations that never succeeded. |

### 3.2 Important Gaps

| Gap | Description | Impact |
|-----|-------------|--------|
| **No CleanableFailure distinction** | Java distinguishes between errors that are safe to clean up after (`CleanableFailure`, e.g., `CommitFailedException`) and those that are not (e.g., `CommitStateUnknownException`). Rust's boolean `retryable` flag does not capture this distinction. | Without this, any future cleanup logic cannot safely decide whether to delete orphaned files after a failure. |
| **load_table failure during refresh is not distinguished from commit failure** | In `do_commit()`, if `catalog.load_table()` fails, that error propagates with whatever `retryable` flag the catalog sets. In Java, the refresh is inside the retry body (via `ops.refresh()`), but a refresh failure there would be a `RuntimeException` that escapes the retry loop since it is not a `CommitFailedException`. The Rust code will retry if the load_table error happens to be marked retryable, which could lead to unnecessary retries on catalog read failures. | Minor behavioral difference, could mask underlying catalog availability issues by retrying reads when only writes should be retried. |
| **No commit metrics/attempt counting** | Java tracks commit attempt counts via `CommitMetrics` and reports them. Rust has no equivalent observability. | Reduced operational visibility into commit contention patterns. |

### 3.3 Nice-to-Have Gaps

| Gap | Description | Impact |
|-----|-------------|--------|
| **No event listener notification** | Java fires `CreateSnapshotEvent` after commit and reports `CommitMetricsResult`. Rust has no listener/event system for commits. | Reduced extensibility and observability. |
| **Jitter implementation difference** | Java adds 0-10% jitter on top of the exponential delay; `backon` applies jitter differently (typically full jitter within the delay range). Both are valid approaches, but behavior diverges slightly under high contention. | Negligible practical impact, but worth noting for exact behavioral parity. |
| **No strict cleanup mode** | Java has `strictCleanup` (from `ops.requireStrictCleanup()`) that controls whether cleanup runs on non-`CleanableFailure` exceptions. Rust has no equivalent. | Only relevant once cleanup is implemented. |
| **UUID re-generation on retry** | In Java's `SnapshotProducer`, the table UUID is re-created on each retry to handle the case where a concurrent operation assigned a UUID. Rust does not have this concern since it operates through the catalog API (updates/requirements) rather than direct metadata file writes. | Not a gap for catalog-based commits; only relevant for Hadoop-style filesystem commits. |

---

## 4. Recommendations

### 4.1 Immediate (Critical)

**R1: Implement CommitStateUnknown error semantics**

Add a new `ErrorKind::CommitStateUnknown` variant (or a separate boolean field like
`commit_state_unknown: bool` on `Error`). This error must:

- NOT be retryable (the `.when(|e| e.retryable())` check must return `false`).
- NOT trigger any file cleanup.
- Carry guidance in the error message about the need for manual verification.

Catalog implementations (REST, Glue, Hive) should raise this when they detect an
ambiguous commit outcome (e.g., HTTP timeout after sending the commit request).

**R2: Implement post-commit cleanup of orphaned manifests**

After a successful commit, the transaction should:
1. Identify which manifests belong to the committed snapshot.
2. Delete any manifest files and manifest lists that were created during the transaction
   but are not part of the committed snapshot.

This requires tracking all files written during the transaction (manifest files and
manifest list files) across retry attempts.

**R3: Implement failure cleanup**

When all retries are exhausted and the commit fails definitively (not `CommitStateUnknown`),
delete all manifests and manifest lists created during the transaction.

### 4.2 Short-Term (Important)

**R4: Add a cleanable-failure concept to the error model**

Extend the Rust error model so that cleanup safety is explicit. Options:
- Add a `cleanable: bool` field to `Error` (similar to `retryable`).
- Or rely on `ErrorKind`: e.g., `CatalogCommitConflicts` is cleanable,
  `CommitStateUnknown` is not, `Unexpected` defaults to not cleanable.

**R5: Add commit attempt metrics**

Track and expose the number of commit attempts per transaction. At minimum, log the
attempt count. Ideally, integrate with a metrics framework.

### 4.3 Longer-Term (Nice-to-Have)

**R6: Event/listener system for commit lifecycle**

Consider adding hooks or callbacks for commit events to enable monitoring, auditing,
and extensibility.

**R7: Separate refresh errors from commit errors in retry logic**

Consider wrapping the `catalog.load_table()` call in `do_commit()` so that failures
during metadata refresh are handled distinctly from failures during `catalog.update_table()`.
A refresh failure could be retried independently with a simpler backoff, or could use a
different retryable classification.

---

## Appendix: Source File References

- Java `SnapshotProducer.commit()`: `~/code/iceberg/core/src/main/java/org/apache/iceberg/SnapshotProducer.java` (lines 459-550)
- Java `RemoveSnapshots.commit()`: `~/code/iceberg/core/src/main/java/org/apache/iceberg/RemoveSnapshots.java` (lines 356-377)
- Java `Tasks.runTaskWithRetry()`: `~/code/iceberg/core/src/main/java/org/apache/iceberg/util/Tasks.java` (lines 403-470)
- Java `CommitStateUnknownException`: `~/code/iceberg/api/src/main/java/org/apache/iceberg/exceptions/CommitStateUnknownException.java`
- Java `CommitFailedException`: `~/code/iceberg/api/src/main/java/org/apache/iceberg/exceptions/CommitFailedException.java`
- Java `TableProperties` defaults: `~/code/iceberg/core/src/main/java/org/apache/iceberg/TableProperties.java` (lines 89-99)
- Rust `Transaction.commit()` / `do_commit()`: `~/code/iceberg-rust/crates/iceberg/src/transaction/mod.rs` (lines 175-242)
- Rust `Error` / `ErrorKind`: `~/code/iceberg-rust/crates/iceberg/src/error.rs`
- Rust `TableProperties` retry defaults: `~/code/iceberg-rust/crates/iceberg/src/spec/table_properties.rs` (lines 175-192)

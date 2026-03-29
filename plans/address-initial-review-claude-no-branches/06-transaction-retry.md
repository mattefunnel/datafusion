# Phase 6: Transaction Retry Model Review

Addresses finding 15.

## Finding 15: Transaction Retry Model Deserves a Parity Pass

### Problem

The review notes that the current transaction refresh/retry behavior
"looks weaker than Java's in some concurrent-update scenarios." This is
less crisply proven than the other findings — it is a concern rather than
a demonstrated bug.

### Scope

This phase is a review and documentation exercise, not a code change.
The goal is to produce a clear comparison of Java's retry semantics vs
the current Rust implementation so that gaps can be prioritized.

### Review Checklist

1. **Java's retry model:**

   Read `RemoveSnapshots.java`'s commit logic and the general
   `SnapshotProducer` retry behavior in Java Iceberg. Document:
   - How many retries?
   - Exponential backoff parameters?
   - What state is refreshed between retries?
   - Which operations are retried vs which fail immediately?
   - How does `CommitStateUnknownException` affect behavior?

2. **Rust's current retry model:**

   Read `iceberg-rust/crates/iceberg/src/transaction/mod.rs` and the
   catalog commit path. Document:
   - Does the transaction refresh table metadata before retrying?
   - Does the commit path retry on conflict?
   - If retries exist, what is the backoff strategy?
   - Does `RewriteFilesAction` re-validate after a metadata refresh?

3. **Gap analysis:**

   For each gap found, classify as:
   - **Critical for current use case:** The maintenance service will hit
     this in production (e.g., concurrent writers on the same table).
   - **Important for upstream:** Needed for parity but not immediately
     blocking.
   - **Nice to have:** Defensive improvement.

4. **Recommendations:**

   For each critical gap, recommend whether to:
   - Fix in `iceberg-rust` core.
   - Work around in the actions layer (e.g., caller-side retry loop).
   - Accept and document as a known limitation.

### Output

Write the results to a new file:
`datafusion/plans/address-initial-review-claude-no-branches/06a-transaction-retry-analysis.md`

This file should contain the comparison table, gap analysis, and
recommendations. It does not need to contain code changes — those would
be planned separately if critical gaps are found.

### Relationship to Other Phases

- Phase 1 (finding 6) adds conflict validation to `RewriteFilesAction`.
  The retry model determines what happens AFTER that validation fails: does
  the caller retry with refreshed metadata, or does it fail permanently?

- Phase 4 (finding 8) adds commit-failure cleanup. The retry model affects
  whether cleanup happens on every retry attempt or only on final failure.

Both of those phases should work correctly regardless of the retry model
(they handle the "commit failed" case), but the retry model determines how
often those paths are exercised.

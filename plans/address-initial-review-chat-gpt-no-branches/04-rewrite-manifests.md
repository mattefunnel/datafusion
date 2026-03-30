# RewriteManifests

## Findings Addressed

- Finding 5: `RewriteManifests` is not yet spec-safe for general tables
- Finding 14: output shaping is too simplistic
- Reviewer-surprise item: the action bypasses shared snapshot machinery

## Goal

Turn `RewriteManifests` into a metadata-only action that:

- respects manifest content type,
- respects the source manifest's partition spec,
- shapes output manifests toward a target size instead of collapsing
  everything into one file,
- commits through shared snapshot machinery instead of constructing snapshots in
  `iceberg-actions`.

## Primary Files

- `iceberg-rust/crates/actions/src/rewrite_manifests.rs`
- shared transaction/snapshot code under `iceberg-rust/crates/iceberg/src/transaction/`

## Planned Changes

### 1. Move snapshot creation out of the actions crate

The current action manually generates snapshot IDs, writes a manifest list, and
constructs `Snapshot` objects itself. That is exactly the kind of drift the
review called out.

Planned work:

- keep planning in `iceberg-actions`,
- move the actual snapshot-producing commit path into `iceberg` core,
- reuse the same summary, sequence-number, retry, and row-lineage behavior as
  other snapshot-producing actions.

Acceptable implementation shapes:

- a dedicated manifest-rewrite transaction action in `iceberg` core, or
- a small generalization of `SnapshotProducer` that accepts a planned manifest
  replacement set.

The important point is that `RewriteManifests` should stop hand-building
snapshots in the actions crate.

### 2. Plan rewrites by manifest content type and `spec_id`

The action must stop treating all selected manifests as interchangeable data
manifests under the default partition spec.

Planned work:

- partition candidate manifests by:
  - `ManifestContentType`
  - `partition_spec_id`
- never merge data manifests with delete manifests
- never write a manifest using the table's default spec when the source
  manifests belong to another spec
- preserve the manifest type-specific writer path for v2/v3 tables

This is the minimum needed to make rewrite behavior safe on mixed tables and on
tables that have evolved their partition spec.

### 3. Preserve manifest-entry semantics

The rewrite path should preserve the metadata that makes the manifests
equivalent to the originals.

Planned work:

- carry forward snapshot ID, sequence number, and file-sequence metadata
  correctly,
- preserve manifest-entry status semantics as expected for a manifest rewrite,
- avoid accidental conversion of delete content into data-manifest output,
- verify that row-lineage-related fields continue to flow through the shared
  commit path correctly once the action stops constructing snapshots manually.

### 4. Shape output manifests toward the target size

Always collapsing selected input manifests into one output file is too coarse.

Planned work:

- estimate output manifest size while writing,
- emit multiple replacement manifests when needed,
- preserve reasonable grouping rather than producing one oversized manifest or a
  single oddly distributed file,
- leave already-good manifests untouched.

The target is not byte-perfect parity with Java, but behavior that is close
enough to be unsurprising in review.

### 5. Reuse unchanged manifests aggressively

Manifest rewrite should touch as little metadata as possible.

Planned work:

- keep non-candidate manifests verbatim,
- keep manifests outside the selected content/spec bucket verbatim,
- minimize churn in manifest lists so the action does not look like a broad
  snapshot rebuild.

### 6. Remove ad hoc action-local helpers once the shared path exists

After the shared commit path is in place, delete local helpers such as:

- manual snapshot ID generation,
- manual snapshot construction,
- local manifest-list writing code that duplicates `SnapshotProducer` behavior.

## Tests To Add

- mixed data-manifest and delete-manifest rewrite test
- non-default `spec_id` rewrite test
- mixed-spec table test proving manifests are rewritten only within the correct
  spec bucket
- output-shaping test that produces multiple replacement manifests
- summary/sequence-number test through the shared snapshot path
- no-op test when there are zero or one rewrite candidates in a bucket

## Dependencies

This workstream depends on `02-core-correctness-and-shared-commit-machinery.md`
because manifest rewrite should land only after the shared snapshot path is
trustworthy.

## Exit Criteria

This workstream is done when:

- manifest rewrite no longer creates snapshots in action code,
- delete manifests and data manifests are handled separately,
- non-default partition specs are preserved,
- output manifests are shaped toward a target instead of always collapsed into
  one file,
- the resulting commit path looks like an Iceberg core change rather than a
  parallel snapshot implementation.

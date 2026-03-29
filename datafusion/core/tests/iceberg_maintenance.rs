// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! End-to-end integration test for Iceberg table maintenance operations.
//!
//! This test mirrors the structure of Spark's `MaintenanceSingle.scala`:
//! create a table, write data across multiple snapshots, then run all four
//! maintenance operations in sequence:
//!
//! 1. **RewriteDataFiles** -- compact small data files into fewer larger ones
//! 2. **RewriteManifests** -- merge small manifests into fewer larger ones
//! 3. **ExpireSnapshots** -- remove old snapshots and unreferenced metadata
//! 4. **RemoveOrphanFiles** -- detect (dry-run) files on disk not referenced
//!    by any snapshot
//!
//! The test uses `MemoryCatalog` backed by `LocalFsStorageFactory` so that
//! real parquet files are written to a temporary directory on the local
//! filesystem. An inline `ParquetFileRewriter` (equivalent to
//! `DataFusionFileRewriter` from `iceberg-datafusion`) reads and rewrites
//! parquet files through iceberg's writer stack.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow_array_iceberg::{Int64Array, RecordBatch, StringArray};
use arrow_schema_iceberg::{DataType, Field, Schema as ArrowSchema};
use async_trait::async_trait;
use bytes::Bytes;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFile, DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_actions::{
    ExpireSnapshots, FileRewriter, RemoveOrphanFiles, RewriteDataFiles, RewriteFileGroup,
    RewriteManifests,
};
use parquet_iceberg::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet_iceberg::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet_iceberg::file::properties::WriterProperties;

// ---------------------------------------------------------------------------
// Inline ParquetFileRewriter -- mirrors DataFusionFileRewriter from
// iceberg-datafusion but avoids the version conflict (iceberg-datafusion
// depends on datafusion 52.x while this test lives in datafusion 53.x).
// ---------------------------------------------------------------------------

/// A [`FileRewriter`] that reads input parquet files through the table's
/// `FileIO`, decodes record batches, and writes them back through the
/// standard iceberg writer stack, producing compacted output files.
struct ParquetFileRewriter;

#[async_trait]
impl FileRewriter for ParquetFileRewriter {
    async fn rewrite(
        &self,
        table: &Table,
        group: RewriteFileGroup,
    ) -> iceberg::Result<Vec<DataFile>> {
        if group.files.is_empty() {
            return Ok(Vec::new());
        }

        let metadata = table.metadata();
        let schema = metadata.current_schema().clone();
        let file_io = table.file_io().clone();

        let target_file_size = group.target_file_size_bytes;

        let parquet_writer_builder =
            ParquetWriterBuilder::new(WriterProperties::default(), schema.clone());
        let location_generator = DefaultLocationGenerator::new(metadata.clone())
            .map_err(|e| {
                iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    format!("Failed to create location generator: {e}"),
                )
            })?;
        let file_name_generator = DefaultFileNameGenerator::new(
            uuid::Uuid::now_v7().to_string(),
            None,
            DataFileFormat::Parquet,
        );
        let rolling_writer_builder = RollingFileWriterBuilder::new(
            parquet_writer_builder,
            target_file_size as usize,
            file_io.clone(),
            location_generator,
            file_name_generator,
        );
        let data_file_writer_builder = DataFileWriterBuilder::new(rolling_writer_builder);

        // Use partition key from the group for correct output metadata
        let partition_key = group.partition_value.as_ref().map(|pv| {
            iceberg::spec::PartitionKey::new(
                group.partition_spec.as_ref().clone(),
                schema,
                pv.clone(),
            )
        });
        let mut writer = data_file_writer_builder.build(partition_key).await?;

        for data_file in &group.files {
            let file_path = data_file.file_path();
            let input_file = file_io.new_input(file_path)?;
            let file_bytes = input_file.read().await.map_err(|e| {
                iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    format!("Failed to read input file {file_path}: {e}"),
                )
            })?;

            let reader_builder = ParquetRecordBatchReaderBuilder::try_new(file_bytes)
                .map_err(|e| {
                    iceberg::Error::new(
                        iceberg::ErrorKind::Unexpected,
                        format!("Failed to create parquet reader for {file_path}: {e}"),
                    )
                })?;
            let reader = reader_builder.build().map_err(|e| {
                iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    format!("Failed to build parquet reader for {file_path}: {e}"),
                )
            })?;

            for batch_result in reader {
                let batch = batch_result.map_err(|e| {
                    iceberg::Error::new(
                        iceberg::ErrorKind::Unexpected,
                        format!("Failed to read record batch from {file_path}: {e}"),
                    )
                })?;
                writer.write(batch).await?;
            }
        }

        writer.close().await
    }
}

// ---------------------------------------------------------------------------
// Helper: build an Arrow schema with PARQUET_FIELD_ID metadata matching
// the iceberg schema (field 1 = "id" Long, field 2 = "data" String).
// ---------------------------------------------------------------------------
fn arrow_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )])),
        Field::new("data", DataType::Utf8, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "2".to_string(),
        )])),
    ]))
}

// ---------------------------------------------------------------------------
// Helper: write a real parquet data file through iceberg's writer stack and
// commit it as a new snapshot via fast-append.
// ---------------------------------------------------------------------------
async fn write_and_commit_snapshot(
    catalog: &dyn Catalog,
    table_ident: &TableIdent,
    warehouse_path: &str,
    snapshot_idx: usize,
) {
    let table = catalog.load_table(table_ident).await.expect("load table");
    let schema = table.metadata().current_schema().clone();
    let file_io = table.file_io().clone();

    let location_gen =
        DefaultLocationGenerator::with_data_location(format!("{warehouse_path}/data"));
    let file_name_gen = DefaultFileNameGenerator::new(
        format!("snapshot-{snapshot_idx}"),
        None,
        DataFileFormat::Parquet,
    );

    let pw = ParquetWriterBuilder::new(WriterProperties::default(), schema);
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        pw,
        file_io.clone(),
        location_gen,
        file_name_gen,
    );
    let dfwb = DataFileWriterBuilder::new(rolling);
    let mut writer = dfwb.build(None).await.unwrap();

    // Create a small batch with a few rows unique to this snapshot.
    let ids: Vec<i64> = (0..10).map(|i| (snapshot_idx * 10 + i) as i64).collect();
    let data_strings: Vec<String> = ids.iter().map(|id| format!("row-{id}")).collect();
    let data_refs: Vec<&str> = data_strings.iter().map(|s| s.as_str()).collect();

    let batch = RecordBatch::try_new(
        arrow_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(data_refs)),
        ],
    )
    .expect("create record batch");

    writer.write(batch).await.expect("write batch");
    let data_files = writer.close().await.expect("close writer");

    // Commit via fast-append.
    let tx = Transaction::new(&table);
    let action = tx.fast_append().add_data_files(data_files);
    let tx = action.apply(tx).expect("apply fast_append");
    tx.commit(catalog).await.expect("commit fast_append");
}

// ---------------------------------------------------------------------------
// The main integration test.
// ---------------------------------------------------------------------------

/// End-to-end test that creates a table, writes 5 snapshots of real parquet
/// data, then runs all four maintenance operations in sequence.
#[tokio::test]
async fn test_iceberg_maintenance_end_to_end() {
    // -- Setup: create a temp directory, catalog, namespace, and table ------

    let temp_dir = tempfile::TempDir::new().expect("create temp dir");
    let warehouse_path = temp_dir.path().to_str().unwrap().to_string();

    let catalog: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "maintenance_test",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    warehouse_path.clone(),
                )]),
            )
            .await
            .expect("create MemoryCatalog"),
    );

    let namespace = NamespaceIdent::new("test_ns".to_string());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("create namespace");

    let iceberg_schema = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "data", Type::Primitive(PrimitiveType::String))
                .into(),
        ])
        .build()
        .expect("build schema");

    let table_creation = TableCreation::builder()
        .location(warehouse_path.clone())
        .name("maintenance_table".to_string())
        .schema(iceberg_schema)
        .properties(HashMap::new())
        .build();

    catalog
        .create_table(&namespace, table_creation)
        .await
        .expect("create table");

    let table_ident = TableIdent::from_strs(["test_ns", "maintenance_table"])
        .expect("build TableIdent");

    // -- Step 1: Write 5 snapshots, each with a real parquet data file -----

    for i in 0..5 {
        write_and_commit_snapshot(catalog.as_ref(), &table_ident, &warehouse_path, i)
            .await;
    }

    let table = catalog
        .load_table(&table_ident)
        .await
        .expect("load table after writes");

    let snapshot_count_before = table.metadata().snapshots().count();
    assert_eq!(
        snapshot_count_before, 5,
        "should have 5 snapshots after 5 appends"
    );

    // Verify 5 manifests in the current snapshot (one per fast-append).
    let current_snapshot = table.metadata().current_snapshot().unwrap();
    let manifest_list = current_snapshot
        .load_manifest_list(table.file_io(), table.metadata())
        .await
        .unwrap();
    let manifest_count_before = manifest_list.entries().len();
    assert_eq!(
        manifest_count_before, 5,
        "should have 5 manifests (one per snapshot)"
    );

    // -- Step 2a: RewriteDataFiles ----------------------------------------
    // The 5 data files are small (a few rows each), so they should all be
    // selected for compaction.

    let rewrite_result =
        RewriteDataFiles::new(&table, catalog.as_ref(), ParquetFileRewriter)
            .min_input_files(2) // ensure our 5 files qualify
            .execute()
            .await
            .expect("RewriteDataFiles should succeed");

    println!(
        "RewriteDataFiles: rewritten={}, added={}, bytes={}",
        rewrite_result.rewritten_data_files_count,
        rewrite_result.added_data_files_count,
        rewrite_result.rewritten_bytes_count,
    );

    assert!(
        rewrite_result.rewritten_data_files_count >= 2,
        "should have rewritten at least 2 data files, got {}",
        rewrite_result.rewritten_data_files_count,
    );
    assert!(
        rewrite_result.added_data_files_count >= 1,
        "should have produced at least 1 compacted file, got {}",
        rewrite_result.added_data_files_count,
    );
    assert_eq!(
        rewrite_result.failed_data_files_count, 0,
        "no file rewrites should have failed"
    );

    // -- Step 2b: RewriteManifests ----------------------------------------
    // After RewriteDataFiles the table has additional manifests. Merge them.

    let table = catalog
        .load_table(&table_ident)
        .await
        .expect("load table after rewrite data files");

    let rewrite_manifests_result = RewriteManifests::new(&table, catalog.as_ref())
        .target_size_bytes(u64::MAX) // treat all manifests as "small"
        .execute()
        .await
        .expect("RewriteManifests should succeed");

    println!(
        "RewriteManifests: rewritten={}, added={}",
        rewrite_manifests_result.rewritten_manifests_count,
        rewrite_manifests_result.added_manifests_count,
    );

    // After RewriteDataFiles, the snapshot has the original manifests plus
    // new ones from compaction. The merge should consolidate them.
    assert!(
        rewrite_manifests_result.rewritten_manifests_count >= 1,
        "should have rewritten at least 1 manifest, got {}",
        rewrite_manifests_result.rewritten_manifests_count,
    );

    // -- Step 2c: ExpireSnapshots with retain_last(2) ---------------------
    // Keep only the 2 most recent snapshots.

    let table = catalog
        .load_table(&table_ident)
        .await
        .expect("load table after rewrite manifests");

    let snapshot_count_before_expire = table.metadata().snapshots().count();
    println!("Snapshots before expire: {}", snapshot_count_before_expire);

    let far_future = SystemTime::now() + Duration::from_secs(3600);
    let expire_result = ExpireSnapshots::new(&table, catalog.as_ref())
        .older_than(far_future)
        .retain_last(2)
        .execute()
        .await
        .expect("ExpireSnapshots should succeed");

    println!(
        "ExpireSnapshots: deleted_data_files={}, deleted_manifest_files={}, deleted_manifest_lists={}",
        expire_result.deleted_data_files_count,
        expire_result.deleted_manifest_files_count,
        expire_result.deleted_manifest_lists_count,
    );

    let table = catalog
        .load_table(&table_ident)
        .await
        .expect("load table after expire");

    let snapshot_count_after_expire = table.metadata().snapshots().count();
    assert_eq!(
        snapshot_count_after_expire, 2,
        "should retain exactly 2 snapshots after expire"
    );
    assert!(
        expire_result.deleted_manifest_lists_count >= 1,
        "should have deleted at least 1 manifest list"
    );

    // -- Step 2d: RemoveOrphanFiles (dry_run) -----------------------------
    // Place a known orphan file on disk, then run dry-run to detect it.

    let table = catalog
        .load_table(&table_ident)
        .await
        .expect("load table for orphan check");

    let table_location = table.metadata().location().to_string();
    let orphan_path = format!("{table_location}/data/orphan-leftover.parquet");
    table
        .file_io()
        .new_output(&orphan_path)
        .unwrap()
        .write(Bytes::from("orphan sentinel data"))
        .await
        .expect("write orphan file");

    let orphan_result = RemoveOrphanFiles::new(&table)
        .dry_run(true)
        .execute()
        .await
        .expect("RemoveOrphanFiles (dry_run) should succeed");

    println!(
        "RemoveOrphanFiles (dry_run): orphans detected = {}",
        orphan_result.orphan_file_locations.len(),
    );

    // The planted orphan file should appear in the results.
    assert!(
        orphan_result.orphan_file_locations.contains(&orphan_path),
        "planted orphan file should be detected; found: {:?}",
        orphan_result.orphan_file_locations,
    );

    // Verify the orphan file was NOT deleted (dry run).
    let orphan_still_exists = table
        .file_io()
        .new_input(&orphan_path)
        .unwrap()
        .exists()
        .await
        .unwrap();
    assert!(
        orphan_still_exists,
        "orphan file should still exist after dry run"
    );

    // -- Final verification: table is still readable -----------------------
    let table = catalog
        .load_table(&table_ident)
        .await
        .expect("final table load");

    let current = table.metadata().current_snapshot();
    assert!(
        current.is_some(),
        "table should still have a current snapshot"
    );

    let manifest_list = current
        .unwrap()
        .load_manifest_list(table.file_io(), table.metadata())
        .await
        .unwrap();
    assert!(
        !manifest_list.entries().is_empty(),
        "current snapshot should have at least one manifest"
    );

    // Count total live data files.
    let mut total_live_files = 0usize;
    for manifest_file in manifest_list.entries() {
        let manifest = manifest_file.load_manifest(table.file_io()).await.unwrap();
        for entry in manifest.entries() {
            if entry.is_alive() {
                total_live_files += 1;
            }
        }
    }
    assert!(
        total_live_files >= 1,
        "table should have at least 1 live data file after maintenance, got {total_live_files}"
    );

    println!(
        "All maintenance operations completed successfully. Live data files: {total_live_files}"
    );
}

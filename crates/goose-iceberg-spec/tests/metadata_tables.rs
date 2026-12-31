// Copyright 2026 GeeseLabs Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;

use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::SnapshotRefKind;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest::raw::RawDataFile;
use goose_iceberg_spec::manifest::raw::RawManifestEntry;
use goose_iceberg_spec::manifest::raw::RawManifestListEntry;
use goose_iceberg_spec::manifest::raw::RawPartitionValue;
use goose_iceberg_spec::metadata_tables::MetadataTableKind;
use goose_iceberg_spec::metadata_tables::PartitionAggregator;
use goose_iceberg_spec::metadata_tables::extract_all_manifests;
use goose_iceberg_spec::metadata_tables::extract_data_files;
use goose_iceberg_spec::metadata_tables::extract_delete_files;
use goose_iceberg_spec::metadata_tables::extract_entries;
use goose_iceberg_spec::metadata_tables::extract_files;
use goose_iceberg_spec::metadata_tables::extract_history;
use goose_iceberg_spec::metadata_tables::extract_manifests;
use goose_iceberg_spec::metadata_tables::extract_metadata_log_entries;
use goose_iceberg_spec::metadata_tables::extract_refs;
use goose_iceberg_spec::metadata_tables::extract_snapshots;
use goose_iceberg_spec::metadata_tables::partition_to_json;
use goose_iceberg_spec::refs::RefUpdate;
use goose_iceberg_spec::refs::apply_ref_update;
use serde_json::json;

const TABLE_UUID: &str = "3b8e4c51-9b63-41fa-92c1-8242e81b6a12";

fn sample_table() -> TableMetadata {
    let mut table = TableMetadata::new(
        2,
        TABLE_UUID,
        "s3://lake/orders",
        1_000,
        &[
            Field::new(1, "id", "long", false),
            Field::new(2, "region", "string", true),
        ],
    )
    .unwrap();
    let s1 = Snapshot {
        snapshot_id: 10,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1_500,
        manifest_list: "s3://lake/orders/metadata/snap-10.avro".into(),
        summary: BTreeMap::from([("operation".into(), "append".into())]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    table = table.with_snapshot(&s1).unwrap();
    let s2 = Snapshot {
        snapshot_id: 20,
        parent_snapshot_id: Some(10),
        sequence_number: 2,
        timestamp_ms: 2_500,
        manifest_list: "s3://lake/orders/metadata/snap-20.avro".into(),
        summary: BTreeMap::from([
            ("operation".into(), "overwrite".into()),
            ("added-data-files".into(), "1".into()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    table = table.with_snapshot(&s2).unwrap();
    let (table, _) = apply_ref_update(
        &table,
        &RefUpdate::CreateTag {
            name: "v1".into(),
            snapshot_id: 10,
            max_ref_age_ms: Some(86_400_000),
            replace: false,
        },
        2_600,
    )
    .unwrap();
    let mut raw = table.json().clone();
    raw["last-updated-ms"] = json!(2_700);
    raw["metadata-log"] = json!([
        {"timestamp-ms": 1_500, "metadata-file": "s3://lake/orders/metadata/v1.metadata.json"},
        {"timestamp-ms": 2_500, "metadata-file": "s3://lake/orders/metadata/v2.metadata.json"}
    ]);
    TableMetadata::validate(raw).unwrap()
}

#[test]
fn all_eleven_metadata_table_kinds_roundtrip() {
    assert_eq!(MetadataTableKind::ALL.len(), 11);
    for &kind in MetadataTableKind::ALL {
        assert_eq!(MetadataTableKind::parse(kind.as_str()), Some(kind));
        assert_eq!(
            MetadataTableKind::parse(&format!("${}", kind.as_str().to_ascii_uppercase())),
            Some(kind)
        );
    }
    assert!(MetadataTableKind::AllManifests.scans_all_snapshots());
    assert!(!MetadataTableKind::Snapshots.requires_manifest_list());
    assert!(MetadataTableKind::Manifests.requires_manifest_list());
    assert!(!MetadataTableKind::Manifests.requires_manifests());
    assert!(MetadataTableKind::Partitions.requires_manifests());
}

#[test]
fn extract_metadata_only_tables_snapshots_history_refs_and_log() {
    let table = sample_table();

    let snaps = extract_snapshots(&table);
    assert_eq!(snaps.len(), 2);
    assert_eq!(snaps[0].snapshot_id, 10);
    assert_eq!(snaps[0].operation.as_deref(), Some("append"));
    assert_eq!(snaps[1].snapshot_id, 20);
    assert_eq!(snaps[1].parent_id, Some(10));

    let history = extract_history(&table);
    assert_eq!(history.len(), 2);
    assert!(history.iter().all(|h| h.is_current_ancestor));
    assert_eq!(history[1].snapshot_id, 20);

    let refs = extract_refs(&table).unwrap();
    assert_eq!(refs.len(), 2);
    assert_eq!(refs[0].name, "main");
    assert_eq!(refs[0].kind, SnapshotRefKind::Branch);
    assert_eq!(refs[0].snapshot_id, 20);
    assert_eq!(refs[1].name, "v1");
    assert_eq!(refs[1].kind, SnapshotRefKind::Tag);
    assert_eq!(refs[1].snapshot_id, 10);
    assert_eq!(refs[1].max_reference_age_in_ms, Some(86_400_000));

    // When `refs` omits an explicit `main` entry (or `refs` is omitted altogether) while
    // `current-snapshot-id` is set, `$refs` still synthesizes the implicit `main` branch.
    let mut no_refs_raw = table.json().clone();
    no_refs_raw.as_object_mut().unwrap().remove("refs");
    let no_refs_table = TableMetadata::validate(no_refs_raw).unwrap();
    let implicit_refs = extract_refs(&no_refs_table).unwrap();
    assert_eq!(implicit_refs.len(), 1);
    assert_eq!(implicit_refs[0].name, "main");
    assert_eq!(implicit_refs[0].kind, SnapshotRefKind::Branch);
    assert_eq!(implicit_refs[0].snapshot_id, 20);

    let log =
        extract_metadata_log_entries(&table, Some("s3://lake/orders/metadata/v3.metadata.json"));
    assert_eq!(log.len(), 3);
    assert_eq!(log[0].latest_snapshot_id, Some(10));
    assert_eq!(log[0].latest_sequence_number, Some(1));
    assert_eq!(log[1].latest_snapshot_id, Some(20));
    assert_eq!(log[2].file, "s3://lake/orders/metadata/v3.metadata.json");
    assert_eq!(log[2].latest_snapshot_id, Some(20));
    assert_eq!(log[2].latest_schema_id, Some(0));
}

#[test]
fn extract_manifests_files_entries_and_partitions() {
    let table = sample_table();

    let m1 = RawManifestListEntry {
        manifest_path: "s3://lake/orders/metadata/m1.avro".into(),
        manifest_length: 1024,
        partition_spec_id: 0,
        content: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 10,
        added_files_count: Some(2),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(100),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: None,
        first_row_id: None,
    };
    let m2 = RawManifestListEntry {
        manifest_path: "s3://lake/orders/metadata/m2.avro".into(),
        manifest_length: 512,
        partition_spec_id: 0,
        content: 1,
        sequence_number: 2,
        min_sequence_number: 2,
        added_snapshot_id: 20,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(5),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: None,
        first_row_id: None,
    };

    let manifests = extract_manifests(std::slice::from_ref(&m1));
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].reference_snapshot_id, None);

    // m1 appears in both snap 10 and snap 20; $all_manifests deduplicates it.
    let s10_list = [m1.clone()];
    let s20_list = [m1, m2];
    let all_manifests = extract_all_manifests(&[(10, &s10_list), (20, &s20_list)]);
    assert_eq!(all_manifests.len(), 2);
    assert_eq!(all_manifests[0].reference_snapshot_id, Some(10));
    assert_eq!(all_manifests[1].reference_snapshot_id, Some(20));

    let e_data_live = RawManifestEntry {
        status: 1,
        snapshot_id: None,
        sequence_number: None,
        file_sequence_number: None,
        first_row_id: Some(0),
        data_file: RawDataFile {
            content: 0,
            file_path: "s3://lake/orders/data/us-1.parquet".into(),
            file_format: "PARQUET".into(),
            partition: vec![("region".into(), RawPartitionValue::String("us".into()))],
            record_count: 100,
            file_size_in_bytes: 4096,
            ..Default::default()
        },
    };
    let e_data_deleted = RawManifestEntry {
        status: 2,
        snapshot_id: Some(10),
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: None,
        data_file: RawDataFile {
            content: 0,
            file_path: "s3://lake/orders/data/us-old.parquet".into(),
            file_format: "PARQUET".into(),
            partition: vec![("region".into(), RawPartitionValue::String("us".into()))],
            record_count: 50,
            file_size_in_bytes: 2048,
            ..Default::default()
        },
    };
    let e_pos_del = RawManifestEntry {
        status: 1,
        snapshot_id: Some(20),
        sequence_number: Some(2),
        file_sequence_number: Some(2),
        first_row_id: None,
        data_file: RawDataFile {
            content: 1,
            file_path: "s3://lake/orders/data/us-del.parquet".into(),
            file_format: "PARQUET".into(),
            partition: vec![("region".into(), RawPartitionValue::String("us".into()))],
            record_count: 5,
            file_size_in_bytes: 256,
            referenced_data_file: Some("s3://lake/orders/data/us-1.parquet".into()),
            ..Default::default()
        },
    };
    let raw_entries = [e_data_live, e_data_deleted, e_pos_del];

    assert_eq!(extract_files(0, &raw_entries).len(), 2);
    assert_eq!(extract_data_files(0, &raw_entries).len(), 1);
    assert_eq!(extract_delete_files(0, &raw_entries).len(), 1);

    let all_entries = extract_entries(0, 10, 1, &raw_entries);
    assert_eq!(all_entries.len(), 3);
    assert_eq!(all_entries[0].snapshot_id, Some(10));
    assert_eq!(all_entries[0].sequence_number, Some(1));
    assert_eq!(all_entries[1].status, 2);

    let mut agg = PartitionAggregator::new(&table);
    agg.observe_manifest(0, 10, &raw_entries);
    assert_eq!(agg.group_count(), 1);
    let partitions = agg.finish();
    assert_eq!(partitions.len(), 1);
    assert_eq!(
        partition_to_json(&partitions[0].partition),
        json!({"region": "us"})
    );
    assert_eq!(partitions[0].record_count, 100);
    assert_eq!(partitions[0].file_count, 1);
    assert_eq!(partitions[0].total_data_file_size_in_bytes, 4096);
    assert_eq!(partitions[0].position_delete_record_count, 5);
    assert_eq!(partitions[0].position_delete_file_count, 1);
    assert_eq!(partitions[0].last_updated_snapshot_id, Some(20));
    assert_eq!(partitions[0].last_updated_at_ms, Some(2_500));
}

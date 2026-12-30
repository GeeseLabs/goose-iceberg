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

//! End-to-end feature-parity tests for `goose-iceberg-spec` (zero-`anyhow` structured errors,
//! Puffin DV write/read/bounds helpers, v1/v2/v3 metadata, sort orders, snapshot selectors,
//! name-mapping, metadata discovery, and raw manifest row-lineage inheritance).

use std::io::Cursor;

use goose_iceberg_spec::Field;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::NullOrder;
use goose_iceberg_spec::PartitionField;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::SnapshotRefKind;
use goose_iceberg_spec::SnapshotSelector;
use goose_iceberg_spec::SortDirection;
use goose_iceberg_spec::SortField;
use goose_iceberg_spec::SortOrder;
use goose_iceberg_spec::SpecErrorKind;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::child_mapping_key;
use goose_iceberg_spec::discovery::is_metadata_marker;
use goose_iceberg_spec::discovery::parse_catalog_staged_metadata_version;
use goose_iceberg_spec::discovery::parse_metadata_filename_version;
use goose_iceberg_spec::discovery::select_metadata_file;
use goose_iceberg_spec::finalize_table_metadata_json;
use goose_iceberg_spec::legacy_partition_fields;
use goose_iceberg_spec::manifest::decimal_fixed_width;
use goose_iceberg_spec::manifest::raw::RawDataFile;
use goose_iceberg_spec::manifest::raw::RawManifestEntry;
use goose_iceberg_spec::manifest::raw::RawManifestListEntry;
use goose_iceberg_spec::manifest::raw::check_manifest_entry_counts;
use goose_iceberg_spec::manifest::raw::resolve_raw_entry_row_ids;
use goose_iceberg_spec::parse_name_mapping;
use goose_iceberg_spec::puffin;
use goose_iceberg_spec::timestamp_micros_to_nanos_bound;
use goose_iceberg_spec::transform::Transform;
use serde_json::json;

const UUID: &str = "a865af03-c178-4d48-87b3-97a230841462";

#[test]
fn structured_spec_errors_and_field_docs_round_trip() -> goose_iceberg_spec::Result<()> {
    let bad = TableMetadata::parse(b"{not-json").unwrap_err();
    assert_eq!(bad.kind(), SpecErrorKind::InvalidMetadata);

    let raw_schema = json!({
        "type": "struct",
        "schema-id": 2,
        "fields": [
            {"id": 1, "name": "id", "required": true, "doc": "primary key", "type": "long"},
            {
                "id": 2,
                "name": "tags",
                "required": false,
                "doc": "label list",
                "type": {
                    "type": "list",
                    "element-id": 3,
                    "element": "string",
                    "element-required": true,
                    "element-doc": "tag item"
                }
            },
            {
                "id": 4,
                "name": "attrs",
                "required": false,
                "type": {
                    "type": "map",
                    "key-id": 5,
                    "key": "string",
                    "key-doc": "attribute key",
                    "value-id": 6,
                    "value": "int",
                    "value-required": false,
                    "value-doc": "attribute val"
                }
            }
        ]
    });
    let schema: Schema = serde_json::from_value(raw_schema.clone())?;
    schema.validate()?;
    assert_eq!(schema.fields[0].doc.as_deref(), Some("primary key"));
    assert_eq!(serde_json::to_value(&schema)?, raw_schema);
    Ok(())
}

#[test]
fn flexible_defaults_nanos_bounds_and_transform_display() -> goose_iceberg_spec::Result<()> {
    let ts = Field::new(1, "ts", "timestamp", false)
        .with_initial_default(json!("1970-01-01T01:00:00.123456+01:00"))
        .with_write_default(json!(987_654));
    assert_eq!(ts.default_literal()?, Literal::Timestamp(123_456));
    assert_eq!(ts.write_default_literal()?, Literal::Timestamp(987_654));

    let date_int = Field::new(2, "d", "date", false).with_initial_default(json!(-1));
    assert_eq!(date_int.default_literal()?, Literal::Date(-1));

    let time_int = Field::new(3, "t", "time", false).with_initial_default(json!(3_600_000_000i64));
    assert_eq!(time_int.default_literal()?, Literal::Time(3_600_000_000));

    assert_eq!(timestamp_micros_to_nanos_bound(10, false), 10_000);
    assert_eq!(timestamp_micros_to_nanos_bound(10, true), 10_999);
    assert_eq!(timestamp_micros_to_nanos_bound(i64::MAX, true), i64::MAX);
    assert_eq!(timestamp_micros_to_nanos_bound(i64::MIN, false), i64::MIN);

    for name in [
        "identity",
        "year",
        "month",
        "day",
        "hour",
        "void",
        "bucket[16]",
        "truncate[8]",
    ] {
        let parsed: Transform = name.parse()?;
        assert_eq!(parsed.to_string(), name);
    }
    Ok(())
}

#[test]
fn puffin_encode_deletion_vectors_bounded_tail_and_reader() -> goose_iceberg_spec::Result<()> {
    let input = [
        ("s3://lake/data/file-b.parquet".to_owned(), vec![9u64, 1, 9]),
        ("s3://lake/data/empty.parquet".to_owned(), vec![]),
        (
            "s3://lake/data/file-a.parquet".to_owned(),
            vec![42, 1 << 35],
        ),
    ];
    let (bytes, written) = puffin::encode_deletion_vectors(
        input
            .iter()
            .map(|(path, positions)| (path.as_str(), positions.as_slice())),
    )?;
    assert_eq!(written.len(), 2);
    // Input order preserved (file-b before file-a, empty skipped).
    assert_eq!(
        written[0].referenced_data_file,
        "s3://lake/data/file-b.parquet"
    );
    assert_eq!(written[0].cardinality, 2);
    assert_eq!(
        written[1].referenced_data_file,
        "s3://lake/data/file-a.parquet"
    );
    assert_eq!(written[1].cardinality, 2);

    for w in &written {
        let slice =
            puffin::extract_dv_blob_from_puffin(&bytes, w.content_offset, w.content_size_in_bytes)?;
        let decoded = puffin::read_vector(slice)?;
        assert_eq!(decoded.len(), w.cardinality);

        let mut cursor = Cursor::new(&bytes);
        let streamed = puffin::read_dv_from_reader(
            &mut cursor,
            bytes.len() as u64,
            w.content_offset,
            w.content_size_in_bytes,
        )?;
        assert_eq!(streamed, decoded);
    }

    // Duplicate target path fails closed.
    let dup = [("a.parquet", &[1u64][..]), ("a.parquet", &[2u64][..])];
    let dup_err = puffin::encode_deletion_vectors(dup).unwrap_err();
    assert_eq!(dup_err.kind(), SpecErrorKind::InvalidPuffin);

    // Position > i64::MAX fails closed.
    let overflow = [("a.parquet", &[i64::MAX as u64 + 1][..])];
    assert!(puffin::encode_deletion_vectors(overflow).is_err());

    // Standalone vector codec round-trips.
    let single = puffin::encode_vector_positions(&[0, 7, 1024])?;
    let single_bm = puffin::read_vector(&single)?;
    assert_eq!(single_bm.iter().collect::<Vec<_>>(), vec![0, 7, 1024]);

    // Bounded footer check rejects oversize footer before allocation.
    let tail = &bytes[bytes.len() - 12..];
    assert!(puffin::parse_footer_tail_bounded(tail, bytes.len() as u64, 4).is_err());
    assert!(puffin::parse_footer_tail_bounded(tail, bytes.len() as u64, 4096).is_ok());
    assert!(puffin::validate_dv_bounds(3, 24).is_err());
    assert!(puffin::validate_dv_bounds(4, (puffin::MAX_DV_BLOB_BYTES + 1) as i64).is_err());
    Ok(())
}

#[test]
fn v1_normalization_selectors_sort_orders_name_mapping_and_finalize()
-> goose_iceberg_spec::Result<()> {
    let v1 = json!({
        "format-version": 1,
        "location": "s3://lake/legacy",
        "last-updated-ms": 500,
        "last-column-id": 2,
        "schema": {
            "fields": [
                {"id": 1, "name": "dt", "required": true, "type": "date"},
                {"id": 2, "name": "amt", "required": false, "type": "decimal(10, 2)"}
            ]
        },
        "partition-spec": [
            {"source-id": 1, "name": "dt_day", "transform": "day"}
        ],
        "current-snapshot-id": 10,
        "snapshots": [
            {"snapshot-id": 10, "timestamp-ms": 500, "manifest-list": "s3://lake/legacy/m10.avro"}
        ]
    });
    let parsed_v1 = TableMetadata::parse_v1_or_later(&serde_json::to_vec(&v1)?)?;
    assert_eq!(parsed_v1.location(), "s3://lake/legacy");
    assert_eq!(parsed_v1.last_partition_id()?, 1000);
    let spec = parsed_v1.active_partition_spec()?.unwrap();
    assert_eq!(spec.fields[0].field_id, 1000);
    assert_eq!(
        spec.fields[0].avro_type(parsed_v1.fields()),
        json!({"type": "int", "logicalType": "date"})
    );

    let dec_part = PartitionField::new(2, 1001, "amt_id", "identity");
    assert_eq!(
        dec_part.avro_type(parsed_v1.fields()),
        json!({
            "type": "fixed",
            "name": "decimal_1001",
            "size": decimal_fixed_width(10),
            "logicalType": "decimal",
            "precision": 10,
            "scale": 2
        })
    );
    assert_eq!(
        legacy_partition_fields(json!([{"source-id": 1, "name": "p", "transform": "year"}]))?[0]
            .field_id,
        1000
    );

    // Time-travel, branch/tag selectors, sort orders, and name mapping.
    let v3 = json!({
        "format-version": 3,
        "table-uuid": UUID,
        "location": "s3://lake/events",
        "last-sequence-number": 2,
        "next-row-id": 0,
        "last-updated-ms": 2000,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"}
        ]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 1,
        "sort-orders": [
            {"order-id": 0, "fields": []},
            {"order-id": 1, "fields": [{
                "transform": "identity",
                "source-id": 1,
                "direction": "asc",
                "null-order": "nulls-first"
            }]}
        ],
        "properties": {
            "write.metadata.previous-versions-max": "2",
            "schema.name-mapping.default": r#"[
                {"field-id": 1, "names": ["id", "event_id"]},
                {"field-id": 2, "names": ["meta"], "fields": [
                    {"field-id": 3, "names": [" nested "]}
                ]}
            ]"#
        },
        "current-snapshot-id": 20,
        "snapshots": [
            {"snapshot-id": 10, "sequence-number": 1, "timestamp-ms": 1000,
             "manifest-list": "s3://lake/m10.avro", "summary": {"operation": "append"},
             "first-row-id": 0, "added-rows": 0},
            {"snapshot-id": 20, "parent-snapshot-id": 10, "sequence-number": 2, "timestamp-ms": 2000,
             "manifest-list": "s3://lake/m20.avro", "summary": {"operation": "append"},
             "first-row-id": 0, "added-rows": 0}
        ],
        "snapshot-log": [
            {"timestamp-ms": 1000, "snapshot-id": 10},
            {"timestamp-ms": 2000, "snapshot-id": 20}
        ],
        "metadata-log": [
            {"timestamp-ms": 500, "metadata-file": "s3://lake/v1.metadata.json"},
            {"timestamp-ms": 1000, "metadata-file": "s3://lake/v2.metadata.json"}
        ],
        "refs": {
            "main": {"type": "branch", "snapshot-id": 20},
            "v1_tag": {"type": "tag", "snapshot-id": 10}
        }
    });
    let table = TableMetadata::validate(v3.clone())?;
    assert_eq!(
        table.sort_orders()?,
        vec![
            SortOrder::unsorted(),
            SortOrder {
                order_id: 1,
                fields: vec![SortField {
                    transform: "identity".into(),
                    source_id: 1,
                    direction: SortDirection::Asc,
                    null_order: NullOrder::NullsFirst,
                }],
            },
        ]
    );
    assert_eq!(
        table
            .resolve_selector(&SnapshotSelector::TimestampMs(1500))?
            .unwrap()
            .snapshot_id,
        10
    );
    assert!(
        table
            .resolve_selector(&SnapshotSelector::TimestampMs(999))
            .is_err()
    );
    assert_eq!(
        table
            .resolve_selector(&SnapshotSelector::Tag("v1_tag".into()))?
            .unwrap()
            .snapshot_id,
        10
    );
    assert!(
        table
            .resolve_snapshot_ref("v1_tag", Some(SnapshotRefKind::Branch))
            .is_err()
    );

    let mapping = table.name_mapping()?.unwrap();
    assert_eq!(mapping.get("event_id"), Some(&1));
    assert_eq!(mapping.get(&child_mapping_key(2, " nested ")), Some(&3));
    assert!(
        parse_name_mapping(r#"[{"field-id":1,"names":["dup"]},{"field-id":2,"names":["dup"]}]"#)
            .is_err()
    );

    let finalized_bytes =
        finalize_table_metadata_json(v3, Some((2000, "s3://lake/v3.metadata.json".into())))?;
    let finalized_val: serde_json::Value = serde_json::from_slice(&finalized_bytes)?;
    // Truncated to `write.metadata.previous-versions-max = 2`.
    let meta_log = finalized_val["metadata-log"].as_array().unwrap();
    assert_eq!(meta_log.len(), 2);
    assert_eq!(meta_log[1]["metadata-file"], "s3://lake/v3.metadata.json");
    Ok(())
}

#[test]
fn discovery_and_raw_row_lineage_helpers() -> goose_iceberg_spec::Result<()> {
    assert!(is_metadata_marker("version-hint.text"));
    assert!(is_metadata_marker("v3.metadata.json"));
    assert_eq!(
        parse_metadata_filename_version("v42.metadata.json"),
        Some(42)
    );
    assert_eq!(
        parse_metadata_filename_version("00007-abcd.metadata.json"),
        Some(7)
    );
    assert_eq!(
        parse_catalog_staged_metadata_version("catalog-v12-uuid.metadata.json"),
        Some(12)
    );

    let selected = select_metadata_file::<goose_iceberg_spec::SpecError, _, _, _>(
        vec![
            "v1.metadata.json".into(),
            "v2.metadata.json".into(),
            "catalog-v9-uuid.metadata.json".into(),
        ],
        Some("2"),
        "version-hint.text",
        |_| Ok(false),
        |_| Ok(0),
    )?;
    assert_eq!(selected, Some((2, "v2.metadata.json".into())));

    let mut entries = vec![
        RawManifestEntry {
            status: 1,
            first_row_id: None,
            data_file: RawDataFile {
                content: 0,
                record_count: 10,
                ..Default::default()
            },
            ..Default::default()
        },
        RawManifestEntry {
            status: 0,
            first_row_id: Some(500),
            data_file: RawDataFile {
                content: 0,
                record_count: 5,
                ..Default::default()
            },
            ..Default::default()
        },
        RawManifestEntry {
            status: 1,
            first_row_id: None,
            data_file: RawDataFile {
                content: 0,
                record_count: 7,
                ..Default::default()
            },
            ..Default::default()
        },
    ];
    resolve_raw_entry_row_ids(&mut entries, 0, Some(100))?;
    assert_eq!(entries[0].first_row_id, Some(100));
    assert_eq!(entries[1].first_row_id, Some(500));
    assert_eq!(entries[2].first_row_id, Some(110));

    let list_entry = RawManifestListEntry {
        added_files_count: Some(2),
        existing_files_count: Some(1),
        deleted_files_count: Some(0),
        ..Default::default()
    };
    check_manifest_entry_counts(&list_entry, 3)?;
    assert!(check_manifest_entry_counts(&list_entry, 2).is_err());
    Ok(())
}

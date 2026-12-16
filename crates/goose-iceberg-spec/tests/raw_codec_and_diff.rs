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

use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::Summary;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::decimal_from_be_bytes;
use goose_iceberg_spec::decimal_to_be_bytes;
use goose_iceberg_spec::decode_bound;
use goose_iceberg_spec::diff::diff_snapshots;
use goose_iceberg_spec::diff::is_ancestor;
use goose_iceberg_spec::diff::set_snapshot_summary_watermark;
use goose_iceberg_spec::diff::snapshot_summary_watermark;
use goose_iceberg_spec::encode_bound;
use goose_iceberg_spec::manifest::PartitionFieldSummary;
use goose_iceberg_spec::manifest::decode_manifest_one;
use goose_iceberg_spec::manifest::encode_manifest;
use goose_iceberg_spec::manifest::raw::RawDataFile;
use goose_iceberg_spec::manifest::raw::RawManifestEntry;
use goose_iceberg_spec::manifest::raw::RawManifestListEntry;
use goose_iceberg_spec::manifest::raw::RawPartitionFieldSpec;
use goose_iceberg_spec::manifest::raw::RawPartitionValue;
use goose_iceberg_spec::manifest::raw::decode_manifest as decode_manifest_raw;
use goose_iceberg_spec::manifest::raw::decode_manifest_list as decode_manifest_list_raw;
use goose_iceberg_spec::manifest::raw::encode_manifest as encode_manifest_raw;
use goose_iceberg_spec::manifest::raw::encode_manifest_list as encode_manifest_list_raw;
use serde_json::json;

fn field(id: i32, name: &str, ty: &str) -> Field {
    Field {
        id,
        name: name.to_owned(),
        required: true,
        ty: ty.to_owned(),
        initial_default: serde_json::Value::Null,
        write_default: serde_json::Value::Null,
    }
}

#[test]
fn raw_manifest_list_v2_and_v3_round_trip() {
    let entry = RawManifestListEntry {
        manifest_path: "s3://bucket/table/metadata/m-0.avro".to_owned(),
        manifest_length: 4096,
        partition_spec_id: 0,
        content: 0,
        sequence_number: 7,
        min_sequence_number: 5,
        added_snapshot_id: 1001,
        added_files_count: Some(3),
        existing_files_count: Some(1),
        deleted_files_count: Some(0),
        added_rows_count: Some(300),
        existing_rows_count: Some(100),
        deleted_rows_count: Some(0),
        partitions: Some(vec![PartitionFieldSummary {
            contains_null: false,
            contains_nan: Some(false),
            lower_bound: Some(10i32.to_le_bytes().to_vec()),
            upper_bound: Some(99i32.to_le_bytes().to_vec()),
        }]),
        first_row_id: Some(1000),
    };

    let v3_bytes =
        encode_manifest_list_raw(std::slice::from_ref(&entry), 3, 1001, Some(1000), 7).unwrap();
    let v3_decoded = decode_manifest_list_raw(&v3_bytes).unwrap();
    assert_eq!(v3_decoded, vec![entry.clone()]);

    let mut v2_expected = entry.clone();
    v2_expected.first_row_id = None;
    let v2_bytes = encode_manifest_list_raw(&[entry], 2, 1001, None, 7).unwrap();
    let v2_decoded = decode_manifest_list_raw(&v2_bytes).unwrap();
    assert_eq!(v2_decoded, vec![v2_expected]);

    // Negative counts must be rejected when writing.
    let mut bad = v2_decoded[0].clone();
    bad.deleted_rows_count = Some(-1);
    assert!(encode_manifest_list_raw(&[bad], 2, 1001, None, 7).is_err());
}

#[test]
fn raw_manifest_round_trip_with_goose_format_decimals_and_sequence_rules() {
    let part_specs = vec![
        RawPartitionFieldSpec {
            avro_name: "p_day".to_owned(),
            field_id: 1000,
            avro_type: json!({"type": "int", "logicalType": "date"}),
        },
        RawPartitionFieldSpec {
            avro_name: "p_dec".to_owned(),
            field_id: 1001,
            avro_type: json!({"type": "bytes", "logicalType": "decimal", "precision": 18, "scale": 4}),
        },
        RawPartitionFieldSpec {
            avro_name: "p_ts".to_owned(),
            field_id: 1002,
            avro_type: json!({"type": "long", "logicalType": "timestamp-micros"}),
        },
        RawPartitionFieldSpec {
            avro_name: "p_uuid".to_owned(),
            field_id: 1003,
            avro_type: json!({"type": "fixed", "name": "uuid_fixed", "size": 16, "logicalType": "uuid"}),
        },
        RawPartitionFieldSpec {
            avro_name: "p_null".to_owned(),
            field_id: 1004,
            avro_type: json!("string"),
        },
    ];

    let dec_bytes = decimal_to_be_bytes(-123456789i128);
    let uuid = [1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
    let added = RawManifestEntry {
        status: 1,
        snapshot_id: Some(100),
        sequence_number: Some(5),
        file_sequence_number: None, // ADDED inherits sequence_number
        first_row_id: Some(0),
        data_file: RawDataFile {
            content: 0,
            file_path: "s3://bucket/data/part-0.goose".to_owned(),
            file_format: "GOOSE".to_owned(),
            partition: vec![
                ("p_day".to_owned(), RawPartitionValue::Date(20_000)),
                (
                    "p_dec".to_owned(),
                    RawPartitionValue::Decimal {
                        bytes: dec_bytes.clone(),
                        precision: 18,
                        scale: 4,
                    },
                ),
                (
                    "p_ts".to_owned(),
                    RawPartitionValue::TimestampMicros(1_700_000_000_000_000),
                ),
                ("p_uuid".to_owned(), RawPartitionValue::Uuid(uuid)),
                ("p_null".to_owned(), RawPartitionValue::Null),
            ],
            record_count: 500,
            file_size_in_bytes: 8192,
            column_sizes: BTreeMap::from([(1, 2048), (2, 4096)]),
            value_counts: BTreeMap::from([(1, 500)]),
            null_value_counts: BTreeMap::from([(1, 0)]),
            nan_value_counts: BTreeMap::new(),
            lower_bounds: BTreeMap::from([(1, 1i64.to_le_bytes().to_vec())]),
            upper_bounds: BTreeMap::from([(1, 500i64.to_le_bytes().to_vec())]),
            split_offsets: vec![4, 4096],
            equality_ids: Vec::new(),
            sort_order_id: Some(1),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    };
    let existing = RawManifestEntry {
        status: 0,
        snapshot_id: Some(90),
        sequence_number: Some(4),
        file_sequence_number: None, // EXISTING must NOT silently inherit sequence_number
        first_row_id: Some(500),
        data_file: RawDataFile {
            content: 1,
            file_path: "s3://bucket/data/dv-0.puffin".to_owned(),
            file_format: "PUFFIN".to_owned(),
            partition: added.data_file.partition.clone(),
            record_count: 2,
            file_size_in_bytes: 256,
            referenced_data_file: Some("s3://bucket/data/part-0.goose".to_owned()),
            content_offset: Some(4),
            content_size_in_bytes: Some(40),
            ..RawDataFile::default()
        },
    };

    let meta = [
        ("format-version", "3".to_owned()),
        ("content", "data".to_owned()),
        ("schema-id", "0".to_owned()),
    ];
    let bytes =
        encode_manifest_raw(&[added.clone(), existing.clone()], &part_specs, 3, &meta).unwrap();
    let (header, decoded) = decode_manifest_raw(&bytes).unwrap();
    assert_eq!(header.metadata.get("format-version").unwrap(), b"3");
    assert_eq!(header.partition_field_ids.get(&1000).unwrap(), "p_day");
    assert_eq!(header.partition_decimals.get("p_dec"), Some(&(18, 4)));
    assert_eq!(decoded.len(), 2);

    let mut expected_added = added;
    expected_added.file_sequence_number = Some(5);
    assert_eq!(decoded[0], expected_added);
    assert_eq!(decoded[1].file_sequence_number, None);
    assert_eq!(decoded[1], existing);
}

#[test]
fn raw_ocf_rejects_malformed_and_oversized_inputs() {
    assert!(decode_manifest_list_raw(&[]).is_err());
    assert!(decode_manifest_list_raw(b"NOTAVRO").is_err());

    // Crafted OCF header claiming 5000 metadata entries (> 4096 cap).
    let mut crafted = b"Obj\x01".to_vec();
    // zigzag(5000) = 10000 = 0x2710 -> varint [0x90, 0x4e]
    crafted.extend_from_slice(&[0x90, 0x4e]);
    assert!(decode_manifest_raw(&crafted).is_err());

    // Trailing garbage after a valid manifest list must fail.
    let valid = encode_manifest_list_raw(&[], 2, 1, None, 1).unwrap();
    let mut trailing = valid.clone();
    trailing.extend_from_slice(b"junk");
    assert!(decode_manifest_list_raw(&trailing).is_err());

    // Truncated valid OCF must fail.
    assert!(decode_manifest_list_raw(&valid[..valid.len() - 4]).is_err());
}

#[test]
fn single_value_bounds_round_trip_and_strict_length_validation() {
    let cases = [
        ("boolean", Literal::Boolean(true)),
        ("int", Literal::Int(-42)),
        ("long", Literal::Long(9_000_000_000)),
        ("float", Literal::Float(1.5)),
        ("double", Literal::Double(-3.25)),
        ("string", Literal::String("goose".to_owned())),
        ("binary", Literal::Binary(vec![0xde, 0xad])),
        ("fixed[4]", Literal::Fixed(vec![1, 2, 3, 4])),
        ("uuid", Literal::Uuid([7u8; 16])),
        ("date", Literal::Date(19_800)),
        ("time", Literal::Time(12_345_678)),
        ("timestamp", Literal::Timestamp(1_700_000_000_000_000)),
        ("decimal(10, 2)", Literal::Decimal(-987_654_321)),
    ];
    for (ty, lit) in cases {
        let encoded = encode_bound(&lit).unwrap();
        let decoded = decode_bound(&encoded, ty).unwrap();
        assert_eq!(decoded, lit, "round-trip failed for {ty}");
    }
    assert_eq!(encode_bound(&Literal::Null), None);

    // Explicit Iceberg Appendix D endianness & two's-complement Decimal boundary checks.
    assert_eq!(
        encode_bound(&Literal::Int(0x0102_0304)).unwrap(),
        [0x04, 0x03, 0x02, 0x01]
    );
    assert_eq!(
        encode_bound(&Literal::Date(0x0102_0304)).unwrap(),
        [0x04, 0x03, 0x02, 0x01]
    );
    assert_eq!(
        encode_bound(&Literal::Long(0x0102_0304_0506_0708)).unwrap(),
        [0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01]
    );
    assert_eq!(
        encode_bound(&Literal::Float(1.5)).unwrap(),
        1.5f32.to_le_bytes()
    );
    assert_eq!(
        encode_bound(&Literal::Double(-3.25)).unwrap(),
        (-3.25f64).to_le_bytes()
    );
    assert_eq!(
        encode_bound(&Literal::Time(0x0102)).unwrap(),
        0x0102i64.to_le_bytes()
    );
    assert_eq!(
        encode_bound(&Literal::Timestamp(0x0102)).unwrap(),
        0x0102i64.to_le_bytes()
    );

    assert_eq!(decimal_to_be_bytes(0), vec![0x00]);
    assert_eq!(decimal_to_be_bytes(-1), vec![0xff]);
    assert_eq!(decimal_to_be_bytes(-128), vec![0x80]);
    assert_eq!(decimal_to_be_bytes(-129), vec![0xff, 0x7f]);
    assert_eq!(decimal_to_be_bytes(127), vec![0x7f]);
    assert_eq!(decimal_to_be_bytes(128), vec![0x00, 0x80]);
    assert_eq!(decimal_from_be_bytes(&[0x00]), Some(0));
    assert_eq!(decimal_from_be_bytes(&[0xff]), Some(-1));
    assert_eq!(decimal_from_be_bytes(&[0x80]), Some(-128));
    assert_eq!(decimal_from_be_bytes(&[0xff, 0x7f]), Some(-129));
    assert_eq!(decimal_from_be_bytes(&[0x00, 0x80]), Some(128));
    let min_bytes = decimal_to_be_bytes(i128::MIN);
    assert_eq!(min_bytes.len(), 16);
    assert_eq!(min_bytes[0], 0x80);
    assert_eq!(decimal_from_be_bytes(&min_bytes), Some(i128::MIN));
    assert_eq!(
        decimal_from_be_bytes(&decimal_to_be_bytes(i128::MAX)),
        Some(i128::MAX)
    );
    assert_eq!(
        decode_bound(&[0xff], "decimal(10, 2)"),
        Some(Literal::Decimal(-1))
    );
    assert_eq!(
        decode_bound(&[0xff, 0x7f], "decimal(10, 2)"),
        Some(Literal::Decimal(-129))
    );

    // Exact byte length rejections.
    assert_eq!(decode_bound(&[], "boolean"), None);
    assert_eq!(decode_bound(&[1, 0], "boolean"), None);
    assert_eq!(decode_bound(&[1, 2, 3], "int"), None);
    assert_eq!(decode_bound(&[1, 2, 3, 4, 5], "int"), None);
    assert_eq!(decode_bound(&[0; 7], "long"), None);
    assert_eq!(decode_bound(&[0; 15], "uuid"), None);
    assert_eq!(decode_bound(&[1, 2, 3], "fixed[4]"), None);
    // Decimal precision overflow: 1000 does not fit decimal(3, 0).
    let overflow = decimal_to_be_bytes(1000);
    assert_eq!(decimal_from_be_bytes(&overflow), Some(1000));
    assert_eq!(decode_bound(&overflow, "decimal(3, 0)"), None);
    assert_eq!(decode_bound(&[], "decimal(10, 2)"), None);
}

#[test]
fn high_level_manifest_supports_goose_data_file_format() {
    let table = TableMetadata::new(
        2,
        "11111111-1111-1111-1111-111111111111",
        "file:///tmp/t",
        1_700_000_000_000,
        &[field(1, "id", "long")],
    )
    .unwrap();
    let snap = Snapshot {
        snapshot_id: 10,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1_700_000_000_001,
        manifest_list: "file:///tmp/t/metadata/snap-10.avro".to_owned(),
        summary: Summary::from([("operation".to_owned(), "append".to_owned())]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let table = table.with_snapshot(&snap).unwrap();
    let entry = Entry {
        path: "file:///tmp/t/data/part-0.goose".to_owned(),
        count: 100,
        size: 4096,
        snapshot: 10,
        sequence: 1,
        file_sequence: 1,
        file_format: Some("GOOSE".to_owned()),
        ..Entry::default()
    };
    let (mf, bytes) = encode_manifest(
        &table,
        &snap,
        "file:///tmp/t/metadata/m-10.avro".to_owned(),
        std::slice::from_ref(&entry),
        &[],
        *b"0123456789abcdef",
    )
    .unwrap();
    let decoded = decode_manifest_one(&table, &snap, &mf, &bytes).unwrap();
    assert_eq!(decoded.entries, vec![entry]);
}

#[test]
fn snapshot_diff_tracks_lineage_data_dvs_and_watermarks() {
    let base = TableMetadata::new(
        3,
        "22222222-2222-2222-2222-222222222222",
        "file:///tmp/t",
        1_700_000_000_000,
        &[field(1, "id", "long")],
    )
    .unwrap();
    let s1 = Snapshot {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1_700_000_000_001,
        manifest_list: "file:///tmp/t/metadata/s1.avro".to_owned(),
        summary: Summary::from([("operation".to_owned(), "append".to_owned())]),
        schema_id: Some(0),
        first_row_id: Some(0),
        added_rows: Some(10),
    };
    let mut s2_summary = Summary::from([("operation".to_owned(), "overwrite".to_owned())]);
    set_snapshot_summary_watermark(&mut s2_summary, "gooseflow.ivm.source_snapshot_id", "1")
        .unwrap();
    assert_eq!(
        snapshot_summary_watermark(&s2_summary, "gooseflow.ivm.source_snapshot_id"),
        Some("1")
    );
    assert!(set_snapshot_summary_watermark(&mut s2_summary, "operation", "append").is_err());
    let s2 = Snapshot {
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
        timestamp_ms: 1_700_000_000_002,
        manifest_list: "file:///tmp/t/metadata/s2.avro".to_owned(),
        summary: s2_summary,
        schema_id: Some(0),
        first_row_id: Some(10),
        added_rows: Some(5),
    };
    let s3_replace = Snapshot {
        snapshot_id: 3,
        parent_snapshot_id: Some(2),
        sequence_number: 3,
        timestamp_ms: 1_700_000_000_003,
        manifest_list: "file:///tmp/t/metadata/s3.avro".to_owned(),
        summary: Summary::from([("operation".to_owned(), "replace".to_owned())]),
        schema_id: Some(0),
        first_row_id: Some(15),
        added_rows: Some(0),
    };
    let s4_branch = Snapshot {
        snapshot_id: 4,
        parent_snapshot_id: Some(1),
        sequence_number: 4,
        timestamp_ms: 1_700_000_000_004,
        manifest_list: "file:///tmp/t/metadata/s4.avro".to_owned(),
        summary: Summary::from([("operation".to_owned(), "append".to_owned())]),
        schema_id: Some(0),
        first_row_id: Some(15),
        added_rows: Some(5),
    };
    let linear = base
        .with_snapshot(&s1)
        .unwrap()
        .with_snapshot(&s2)
        .unwrap()
        .with_snapshot(&s3_replace)
        .unwrap();
    let mut branched_json = linear.json().clone();
    branched_json["snapshots"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::to_value(&s4_branch).unwrap());
    branched_json["last-sequence-number"] = json!(4);
    branched_json["next-row-id"] = json!(20);
    let table = TableMetadata::validate(branched_json).unwrap();

    assert!(is_ancestor(&table, 1, 2));
    assert!(is_ancestor(&table, 1, 3));
    assert!(is_ancestor(&table, 2, 2));
    assert!(!is_ancestor(&table, 2, 4));

    let f1 = Entry {
        path: "file:///tmp/t/data/f1.parquet".to_owned(),
        count: 10,
        size: 100,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let f2 = Entry {
        path: "file:///tmp/t/data/f2.parquet".to_owned(),
        count: 5,
        size: 80,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        ..Entry::default()
    };
    let dv_a = Entry {
        path: "file:///tmp/t/data/dvs.puffin".to_owned(),
        content: 1,
        count: 1,
        size: 200,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        reference: Some(f1.path.clone()),
        offset: Some(4),
        length: Some(32),
        ..Entry::default()
    };
    let dv_b = Entry {
        offset: Some(64),
        length: Some(40),
        ..dv_a.clone()
    };

    // Initial load None -> s1 (never classified as pure replace)
    let init = diff_snapshots(&table, None, &[], 1, std::slice::from_ref(&f1)).unwrap();
    assert!(init.is_append_only());
    assert!(!init.is_pure_replace());
    assert_eq!(init.operations, vec!["append"]);
    assert_eq!(init.added_data_files, vec![f1.clone()]);

    // s1 -> s2 adds f2 and dv_a
    let d12 = diff_snapshots(
        &table,
        Some(1),
        std::slice::from_ref(&f1),
        2,
        &[f1.clone(), f2.clone(), dv_a.clone()],
    )
    .unwrap();
    assert!(!d12.is_append_only());
    assert!(!d12.is_pure_replace());
    assert_eq!(d12.operations, vec!["overwrite"]);
    assert!(!d12.has_equality_deletes());
    assert_eq!(d12.added_data_files, vec![f2.clone()]);
    assert!(d12.deleted_data_files.is_empty());
    assert_eq!(d12.added_delete_files, vec![dv_a.clone()]);

    // Pure compaction step s2 -> s3 (only "replace") is classified as is_pure_replace()
    let d23 = diff_snapshots(
        &table,
        Some(2),
        &[f1.clone(), f2.clone(), dv_a.clone()],
        3,
        &[f1.clone(), dv_b.clone()],
    )
    .unwrap();
    assert!(d23.is_pure_replace());
    assert_eq!(d23.operations, vec!["replace"]);
    assert_eq!(d23.deleted_data_files, vec![f2.clone()]);
    assert_eq!(d23.added_delete_files, vec![dv_b.clone()]);
    assert_eq!(d23.deleted_delete_files, vec![dv_a.clone()]);

    // Mixed range s1 -> s3 (overwrite + replace) MUST NOT be classified as pure replace!
    let d13 = diff_snapshots(
        &table,
        Some(1),
        std::slice::from_ref(&f1),
        3,
        &[f1.clone(), dv_b.clone()],
    )
    .unwrap();
    assert!(!d13.is_pure_replace());
    assert_eq!(d13.operations, vec!["overwrite", "replace"]);

    // Non-ancestor branch s2 -> s4 MUST fail closed rather than blind-diffing files!
    assert!(diff_snapshots(&table, Some(2), &[f1.clone(), f2], 4, &[f1.clone(), dv_b]).is_err());

    // No-op s2 -> s2
    let noop = diff_snapshots(
        &table,
        Some(2),
        std::slice::from_ref(&f1),
        2,
        std::slice::from_ref(&f1),
    )
    .unwrap();
    assert!(noop.is_empty() && noop.operations.is_empty() && !noop.is_pure_replace());
}

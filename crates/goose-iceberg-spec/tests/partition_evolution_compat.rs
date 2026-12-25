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

//! Counterexample-first regression tests for `G-P0-5` and `G-P1-3`:
//! - Historical partition source resolution after partition evolution + `DROP COLUMN`
//! - Canonical `_xHH` Avro identifier escaping and `field-id` `r102` matching
//! - Apache Iceberg `day` transform `"date"` (`logicalType: date`) bidirectional compat
//! - Iceberg v3 `timestamp_ns` and `timestamptz_ns` identity partitions

use std::collections::BTreeMap;

use anyhow::Result;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::IcebergType;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::Summary;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
use goose_iceberg_spec::manifest::raw::RawDataFile;
use goose_iceberg_spec::manifest::raw::RawManifestEntry;
use goose_iceberg_spec::manifest::raw::RawPartitionFieldSpec;
use goose_iceberg_spec::manifest::raw::RawPartitionValue;
use goose_iceberg_spec::manifest::raw::encode_manifest as encode_raw_manifest;
use goose_iceberg_spec::transform::Transform;
use serde_json::Value;
use serde_json::json;

fn empty_snap(id: i64, parent: Option<i64>, seq: u64, schema_id: i32, list_path: &str) -> Snapshot {
    Snapshot {
        snapshot_id: id,
        parent_snapshot_id: parent,
        sequence_number: seq,
        timestamp_ms: id * 1_000,
        manifest_list: list_path.to_owned(),
        summary: Summary::from([("operation".to_owned(), "append".to_owned())]),
        schema_id: Some(schema_id),
        first_row_id: None,
        added_rows: None,
    }
}

/// G-P0-5 counterexample:
/// A table partitioned by `region` (col 2, spec 0) evolves to unpartitioned (spec 1) and then
/// runs `DROP COLUMN region` (schema 1). Rewriting/encoding and decoding a spec-0 data manifest
/// under latest `schema-id: 1` must resolve source col 2 from historical schemas instead of
/// deadlocking with `"partition source missing from writer schema"`.
#[test]
fn dropped_partition_source_column_manifest_roundtrips_under_latest_schema() -> Result<()> {
    let base = TableMetadata::new(
        3,
        "11111111-2222-4333-8444-555555555555",
        "s3://bucket/drop-part",
        1_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "region", "string", false),
        ],
    )?;
    let mut j = base.json().clone();
    j["partition-specs"] = json!([
        {
            "spec-id": 0,
            "fields": [{"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]
        },
        {
            "spec-id": 1,
            "fields": []
        }
    ]);
    j["default-spec-id"] = json!(1);
    j["last-partition-id"] = json!(1000);
    // Schema 1 drops column 2 (`region`).
    j["schemas"].as_array_mut().unwrap().push(json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
    }));
    j["current-schema-id"] = json!(1);
    let table = TableMetadata::validate(j)?;

    let mut snap = empty_snap(1, None, 1, 1, "s3://bucket/drop-part/metadata/list-1.avro");
    let entry = Entry {
        path: "s3://bucket/drop-part/data/old-spec0.parquet".to_owned(),
        spec_id: 0,
        partition: BTreeMap::from([("region".to_owned(), Literal::String("us".to_owned()))]),
        count: 5,
        size: 1024,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };

    let (mf, mfb) = manifest::encode_manifest(
        &table,
        &snap,
        "s3://bucket/drop-part/metadata/m-1.avro".to_owned(),
        std::slice::from_ref(&entry),
        &[],
        [0x11; 16],
    )?;
    let mut list = vec![mf];
    manifest::allocate_list(&table, &mut snap, &mut list)?;
    let list_bytes = manifest::encode_list(&snap, &list, [0x12; 16])?;
    let next = table.with_snapshot(&snap)?;
    let decoded = manifest::decode(
        &next,
        &snap,
        &list_bytes,
        &BTreeMap::from([(list[0].manifest_path.clone(), mfb)]),
    )?;
    assert_eq!(decoded.len(), 1);
    assert_eq!(
        decoded[0].partition.get("region"),
        Some(&Literal::String("us".to_owned()))
    );
    Ok(())
}

/// G-P0-5 special-character and colliding partition names counterexample:
/// Partition fields like `"a-b"`, `"a_x2Db"`, `"1day"`, `"_1day"`, `"order.day"`, and `"鹅 1"`
/// must escape deterministically without Avro schema rejection or name collision, round-trip
/// back to their exact logical Iceberg partition keys, and accept external engines' valid
/// Avro-escaped `r102` names matched strictly by `field-id`.
#[test]
fn special_char_and_colliding_partition_names_escape_and_decode_by_field_id() -> Result<()> {
    let base = TableMetadata::new(
        3,
        "22222222-3333-4444-8555-666666666666",
        "s3://bucket/special-part",
        1_000,
        &[
            Field::new(1, "c1", "string", false),
            Field::new(2, "c2", "string", false),
            Field::new(3, "c3", "int", false),
            Field::new(4, "c4", "int", false),
        ],
    )?;
    let mut j = base.json().clone();
    j["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [
            {"source-id": 1, "field-id": 1000, "name": "a-b", "transform": "identity"},
            {"source-id": 2, "field-id": 1001, "name": "a_x2Db", "transform": "identity"},
            {"source-id": 3, "field-id": 1002, "name": "1day", "transform": "identity"},
            {"source-id": 4, "field-id": 1003, "name": "_1day", "transform": "identity"}
        ]
    }]);
    j["default-spec-id"] = json!(0);
    j["last-partition-id"] = json!(1003);
    let table = TableMetadata::validate(j)?;

    let mut snap = empty_snap(
        1,
        None,
        1,
        0,
        "s3://bucket/special-part/metadata/list-1.avro",
    );
    let partition = BTreeMap::from([
        ("a-b".to_owned(), Literal::String("dash".to_owned())),
        ("a_x2Db".to_owned(), Literal::String("literal".to_owned())),
        ("1day".to_owned(), Literal::Int(7)),
        ("_1day".to_owned(), Literal::Int(8)),
    ]);
    let entry = Entry {
        path: "s3://bucket/special-part/data/f1.parquet".to_owned(),
        spec_id: 0,
        partition: partition.clone(),
        count: 3,
        size: 512,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let (mf, mfb) = manifest::encode_manifest(
        &table,
        &snap,
        "s3://bucket/special-part/metadata/m-1.avro".to_owned(),
        std::slice::from_ref(&entry),
        &[],
        [0x21; 16],
    )?;
    let mut list = vec![mf];
    manifest::allocate_list(&table, &mut snap, &mut list)?;
    let list_bytes = manifest::encode_list(&snap, &list, [0x22; 16])?;
    let next = table.with_snapshot(&snap)?;
    let decoded = manifest::decode(
        &next,
        &snap,
        &list_bytes,
        &BTreeMap::from([(list[0].manifest_path.clone(), mfb)]),
    )?;
    assert_eq!(decoded[0].partition, partition);

    // External engine writing an alternate valid Avro name for field-id 1000 (`ext_ab`) must
    // still decode cleanly by `field-id` back to logical name `"a-b"`.
    let spec_json = table.json()["partition-specs"][0]["fields"].to_string();
    let schema_json = table.schema().to_string();
    let raw_bytes = encode_raw_manifest(
        &[RawManifestEntry {
            status: 1,
            snapshot_id: Some(2),
            sequence_number: Some(2),
            file_sequence_number: Some(2),
            first_row_id: None,
            data_file: RawDataFile {
                content: 0,
                file_path: "s3://bucket/special-part/data/ext.parquet".to_owned(),
                file_format: "PARQUET".to_owned(),
                partition: vec![
                    (
                        "ext_ab".to_owned(),
                        RawPartitionValue::String("from-spark".into()),
                    ),
                    ("a_x2Db".to_owned(), RawPartitionValue::String("lit".into())),
                    ("ext_1day".to_owned(), RawPartitionValue::Int(11)),
                    ("_1day".to_owned(), RawPartitionValue::Int(12)),
                ],
                record_count: 2,
                file_size_in_bytes: 256,
                ..RawDataFile::default()
            },
        }],
        &[
            RawPartitionFieldSpec {
                avro_name: "ext_ab".to_owned(),
                field_id: 1000,
                avro_type: json!("string"),
            },
            RawPartitionFieldSpec {
                avro_name: "a_x2Db".to_owned(),
                field_id: 1001,
                avro_type: json!("string"),
            },
            RawPartitionFieldSpec {
                avro_name: "ext_1day".to_owned(),
                field_id: 1002,
                avro_type: json!("int"),
            },
            RawPartitionFieldSpec {
                avro_name: "_1day".to_owned(),
                field_id: 1003,
                avro_type: json!("int"),
            },
        ],
        3,
        &[
            ("schema", schema_json),
            ("schema-id", "0".to_owned()),
            ("partition-spec", spec_json),
            ("partition-spec-id", "0".to_owned()),
            ("format-version", "3".to_owned()),
            ("content", "data".to_owned()),
        ],
    )?;
    let mut snap2 = empty_snap(
        2,
        Some(1),
        2,
        0,
        "s3://bucket/special-part/metadata/list-2.avro",
    );
    let mut mf2 = manifest::ManifestFile {
        manifest_path: "s3://bucket/special-part/metadata/m-ext.avro".to_owned(),
        manifest_length: raw_bytes.len() as u64,
        partition_spec_id: 0,
        content: 0,
        sequence_number: 2,
        min_sequence_number: 2,
        added_snapshot_id: 2,
        added_files_count: 1,
        existing_files_count: 0,
        deleted_files_count: 0,
        added_rows_count: 2,
        existing_rows_count: 0,
        deleted_rows_count: 0,
        first_row_id: None,
        partitions: None,
        key_metadata: None,
    };
    let mut list2 = vec![mf2.clone()];
    manifest::allocate_list(&next, &mut snap2, &mut list2)?;
    mf2 = list2[0].clone();
    let list2_bytes = manifest::encode_list(&snap2, &list2, [0x23; 16])?;
    let next2 = next.with_snapshot(&snap2)?;
    let ext_decoded = manifest::decode(
        &next2,
        &snap2,
        &list2_bytes,
        &BTreeMap::from([(mf2.manifest_path, raw_bytes)]),
    )?;
    assert_eq!(
        ext_decoded[0].partition.get("a-b"),
        Some(&Literal::String("from-spark".to_owned()))
    );
    assert_eq!(
        ext_decoded[0].partition.get("1day"),
        Some(&Literal::Int(11))
    );
    Ok(())
}

/// G-P1-3 counterexample (`day` transform):
/// Apache Iceberg specifies `day(date|timestamp|timestamptz) -> date` (Avro
/// `{"type":"int","logicalType":"date"}`). Writing must emit `logicalType: date`, and reading
/// must accept BOTH Spark/Trino/PyIceberg `logicalType: date` AND legacy bare `"int"` manifests
/// while rejecting invalid logical types.
#[test]
fn day_transform_uses_iceberg_date_type_and_reads_legacy_int_manifests() -> Result<()> {
    assert_eq!(
        Transform::Day.result_type(&IcebergType::from("timestamp"))?,
        "date"
    );
    assert_eq!(
        Transform::Day.result_type(&IcebergType::from("date"))?,
        "date"
    );
    assert_eq!(
        Transform::Day.apply(&Literal::Timestamp(-1))?,
        Literal::Date(-1)
    );
    assert_eq!(
        Transform::Day.apply(&Literal::Date(19_000))?,
        Literal::Date(19_000)
    );

    let base = TableMetadata::new(
        3,
        "33333333-4444-4555-8666-777777777777",
        "s3://bucket/day-part",
        1_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "ts", "timestamptz", false),
        ],
    )?;
    let mut j = base.json().clone();
    j["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [{"source-id": 2, "field-id": 1000, "name": "ts_day", "transform": "day"}]
    }]);
    j["default-spec-id"] = json!(0);
    j["last-partition-id"] = json!(1000);
    let table = TableMetadata::validate(j)?;

    // 1. Native `encode_manifest` emits `{"type":"int","logicalType":"date"}` and round-trips.
    let mut snap = empty_snap(1, None, 1, 0, "s3://bucket/day-part/metadata/list-1.avro");
    let entry = Entry {
        path: "s3://bucket/day-part/data/d1.parquet".to_owned(),
        spec_id: 0,
        partition: BTreeMap::from([("ts_day".to_owned(), Literal::Date(19_723))]),
        count: 4,
        size: 512,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let (mf, mfb) = manifest::encode_manifest(
        &table,
        &snap,
        "s3://bucket/day-part/metadata/m-1.avro".to_owned(),
        std::slice::from_ref(&entry),
        &[],
        [0x31; 16],
    )?;
    let header = manifest::raw::decode_manifest(&mfb)?.0;
    let avro_schema: Value = serde_json::from_slice(&header.metadata["avro.schema"])?;
    let df_fields = avro_schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"] == "data_file")
        .unwrap()["type"]["fields"]
        .as_array()
        .unwrap();
    let part_fields =
        df_fields.iter().find(|f| f["name"] == "partition").unwrap()["type"]["fields"]
            .as_array()
            .unwrap();
    assert_eq!(
        part_fields[0]["type"][1],
        json!({"type": "int", "logicalType": "date"})
    );

    let mut list = vec![mf];
    manifest::allocate_list(&table, &mut snap, &mut list)?;
    let list_bytes = manifest::encode_list(&snap, &list, [0x32; 16])?;
    let next = table.with_snapshot(&snap)?;
    let decoded = manifest::decode(
        &next,
        &snap,
        &list_bytes,
        &BTreeMap::from([(list[0].manifest_path.clone(), mfb)]),
    )?;
    assert_eq!(
        decoded[0].partition.get("ts_day"),
        Some(&Literal::Date(19_723))
    );

    // 2. Reading a Spark-style manifest (`logicalType: date`) AND a legacy bare `"int"` manifest
    //    both decode cleanly to `Literal::Date`.
    let spec_json = table.json()["partition-specs"][0]["fields"].to_string();
    let schema_json = table.schema().to_string();
    for (idx, (avro_type, val)) in [
        (
            json!({"type": "int", "logicalType": "date"}),
            RawPartitionValue::Date(19_724),
        ),
        (json!("int"), RawPartitionValue::Int(19_725)),
    ]
    .into_iter()
    .enumerate()
    {
        let raw_bytes = encode_raw_manifest(
            &[RawManifestEntry {
                status: 1,
                snapshot_id: Some(2 + idx as i64),
                sequence_number: Some(2 + idx as i64),
                file_sequence_number: Some(2 + idx as i64),
                first_row_id: None,
                data_file: RawDataFile {
                    content: 0,
                    file_path: format!("s3://bucket/day-part/data/ext-{idx}.parquet"),
                    file_format: "PARQUET".to_owned(),
                    partition: vec![("ts_day".to_owned(), val)],
                    record_count: 1,
                    file_size_in_bytes: 128,
                    ..RawDataFile::default()
                },
            }],
            &[RawPartitionFieldSpec {
                avro_name: "ts_day".to_owned(),
                field_id: 1000,
                avro_type,
            }],
            3,
            &[
                ("schema", schema_json.clone()),
                ("schema-id", "0".to_owned()),
                ("partition-spec", spec_json.clone()),
                ("partition-spec-id", "0".to_owned()),
                ("format-version", "3".to_owned()),
                ("content", "data".to_owned()),
            ],
        )?;
        let sid = 2 + idx as i64;
        let mut s = empty_snap(
            sid,
            Some(1),
            sid as u64,
            0,
            &format!("s3://bucket/day-part/metadata/list-{sid}.avro"),
        );
        let mf_ext = manifest::ManifestFile {
            manifest_path: format!("s3://bucket/day-part/metadata/m-ext-{idx}.avro"),
            manifest_length: raw_bytes.len() as u64,
            partition_spec_id: 0,
            content: 0,
            sequence_number: sid as u64,
            min_sequence_number: sid as u64,
            added_snapshot_id: sid,
            added_files_count: 1,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: 1,
            existing_rows_count: 0,
            deleted_rows_count: 0,
            first_row_id: None,
            partitions: None,
            key_metadata: None,
        };
        let mut l = vec![mf_ext];
        manifest::allocate_list(&next, &mut s, &mut l)?;
        let lb = manifest::encode_list(&s, &l, [0x33 + idx as u8; 16])?;
        let n_tbl = next.with_snapshot(&s)?;
        let dec = manifest::decode(
            &n_tbl,
            &s,
            &lb,
            &BTreeMap::from([(l[0].manifest_path.clone(), raw_bytes)]),
        )?;
        assert_eq!(
            dec[0].partition.get("ts_day"),
            Some(&Literal::Date(19_724 + idx as i32))
        );
    }

    // 3. Mismatched logical type (e.g. `time-millis` on a `day` partition) must fail closed.
    let bad_bytes = encode_raw_manifest(
        &[RawManifestEntry {
            status: 1,
            snapshot_id: Some(9),
            sequence_number: Some(9),
            file_sequence_number: Some(9),
            first_row_id: None,
            data_file: RawDataFile {
                content: 0,
                file_path: "s3://bucket/day-part/data/bad.parquet".to_owned(),
                file_format: "PARQUET".to_owned(),
                partition: vec![("ts_day".to_owned(), RawPartitionValue::Int(1))],
                record_count: 1,
                file_size_in_bytes: 128,
                ..RawDataFile::default()
            },
        }],
        &[RawPartitionFieldSpec {
            avro_name: "ts_day".to_owned(),
            field_id: 1000,
            avro_type: json!({"type": "int", "logicalType": "time-millis"}),
        }],
        3,
        &[
            ("schema", schema_json),
            ("schema-id", "0".to_owned()),
            ("partition-spec", spec_json),
            ("partition-spec-id", "0".to_owned()),
            ("format-version", "3".to_owned()),
            ("content", "data".to_owned()),
        ],
    )?;
    let mut bad_snap = empty_snap(
        9,
        Some(1),
        9,
        0,
        "s3://bucket/day-part/metadata/list-9.avro",
    );
    let bad_mf = manifest::ManifestFile {
        manifest_path: "s3://bucket/day-part/metadata/m-bad.avro".to_owned(),
        manifest_length: bad_bytes.len() as u64,
        partition_spec_id: 0,
        content: 0,
        sequence_number: 9,
        min_sequence_number: 9,
        added_snapshot_id: 9,
        added_files_count: 1,
        existing_files_count: 0,
        deleted_files_count: 0,
        added_rows_count: 1,
        existing_rows_count: 0,
        deleted_rows_count: 0,
        first_row_id: None,
        partitions: None,
        key_metadata: None,
    };
    let mut bad_l = vec![bad_mf];
    manifest::allocate_list(&next, &mut bad_snap, &mut bad_l)?;
    let bad_lb = manifest::encode_list(&bad_snap, &bad_l, [0x39; 16])?;
    let bad_tbl = next.with_snapshot(&bad_snap)?;
    assert!(
        manifest::decode(
            &bad_tbl,
            &bad_snap,
            &bad_lb,
            &BTreeMap::from([(bad_l[0].manifest_path.clone(), bad_bytes)]),
        )
        .is_err(),
        "time-millis logicalType must be rejected for day() partition"
    );
    Ok(())
}

/// G-P1-3 counterexample (Iceberg v3 `timestamp_ns` & `timestamptz_ns` identity partitions):
/// Both v3 nanosecond timestamp primitives must encode to standard Avro `timestamp-nanos`
/// logicalType and round-trip cleanly (including negative pre-epoch values and NULL), while
/// remaining compatible with raw Avro manifest decoding.
#[test]
fn v3_timestamp_ns_and_timestamptz_ns_identity_partitions_roundtrip() -> Result<()> {
    let base = TableMetadata::new(
        3,
        "44444444-5555-4666-8777-888888888888",
        "s3://bucket/ts-ns",
        1_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "ts_local_ns", "timestamp_ns", false),
            Field::new(3, "ts_utc_ns", "timestamptz_ns", false),
        ],
    )?;
    let mut j = base.json().clone();
    j["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [
            {"source-id": 2, "field-id": 1000, "name": "ts_local_ns", "transform": "identity"},
            {"source-id": 3, "field-id": 1001, "name": "ts_utc_ns", "transform": "identity"}
        ]
    }]);
    j["default-spec-id"] = json!(0);
    j["last-partition-id"] = json!(1001);
    let table = TableMetadata::validate(j)?;

    let mut snap = empty_snap(1, None, 1, 0, "s3://bucket/ts-ns/metadata/list-1.avro");
    let e1 = Entry {
        path: "s3://bucket/ts-ns/data/f1.parquet".to_owned(),
        spec_id: 0,
        partition: BTreeMap::from([
            (
                "ts_local_ns".to_owned(),
                Literal::Timestamp(1_700_000_000_123_456_789),
            ),
            ("ts_utc_ns".to_owned(), Literal::Timestamp(-1_000_000_001)),
        ]),
        count: 2,
        size: 512,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let e2 = Entry {
        path: "s3://bucket/ts-ns/data/f2.parquet".to_owned(),
        spec_id: 0,
        partition: BTreeMap::from([
            ("ts_local_ns".to_owned(), Literal::Null),
            ("ts_utc_ns".to_owned(), Literal::Timestamp(0)),
        ]),
        count: 1,
        size: 256,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let (mf, mfb) = manifest::encode_manifest(
        &table,
        &snap,
        "s3://bucket/ts-ns/metadata/m-1.avro".to_owned(),
        &[e1.clone(), e2.clone()],
        &[],
        [0x41; 16],
    )?;
    let mut list = vec![mf];
    manifest::allocate_list(&table, &mut snap, &mut list)?;
    let list_bytes = manifest::encode_list(&snap, &list, [0x42; 16])?;
    let next = table.with_snapshot(&snap)?;
    let decoded = manifest::decode(
        &next,
        &snap,
        &list_bytes,
        &BTreeMap::from([(list[0].manifest_path.clone(), mfb.clone())]),
    )?;
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].partition, e1.partition);
    assert_eq!(decoded[1].partition, e2.partition);

    // Raw manifest decoder must also read the nanosecond timestamp Avro datums cleanly.
    let (_, raw_entries) = manifest::raw::decode_manifest(&mfb)?;
    assert_eq!(raw_entries.len(), 2);
    assert_eq!(
        raw_entries[0].data_file.partition,
        vec![
            (
                "ts_local_ns".to_owned(),
                RawPartitionValue::Long(1_700_000_000_123_456_789)
            ),
            (
                "ts_utc_ns".to_owned(),
                RawPartitionValue::Long(-1_000_000_001)
            ),
        ]
    );
    Ok(())
}

/// Edge-case matrix for `avro_partition_names`, `validate_logical_primitive`,
/// `validate_type`, reordered / omitted `r102` fields (including 0-entry manifests),
/// and promoted (`int -> long`, `float -> double`, `decimal(9,2) -> decimal(18,2)`) + `DROP
/// COLUMN`.
#[test]
fn avro_escaping_logical_type_matrix_empty_r102_and_promoted_drop() -> Result<()> {
    // 1. `avro_partition_names` collision-free edge cases.
    let names = manifest::avro_partition_names([
        (1000, ""),
        (1001, "123"),
        (1002, "order.day"),
        (1003, "鹅 1"),
        (1004, "region"),
        (1005, "region"),
        (1006, "_"),
        (-1, "1-a"),
        (i32::MIN, "_1-a"),
    ]);
    let unique: std::collections::BTreeSet<&str> = names.iter().map(String::as_str).collect();
    assert_eq!(
        unique.len(),
        names.len(),
        "all Avro names must be unique: {names:?}"
    );
    for n in &names {
        let mut chars = n.chars();
        let first = chars.next().expect("non-empty Avro name");
        assert!(
            first.is_ascii_alphabetic() || first == '_',
            "bad start `{n}`"
        );
        assert!(
            chars.all(|c| c.is_ascii_alphanumeric() || c == '_'),
            "bad Avro identifier `{n}`"
        );
    }
    assert_eq!(names[2], "order_x2Eday");
    assert_eq!(names[4], "region");
    assert_eq!(names[5], "region_1005");

    // 2. Promoted (`int -> long`, `float -> double`, `decimal(9,2) -> decimal(18,2)`) + DROP
    //    COLUMN.
    let base = TableMetadata::new(
        3,
        "55555555-6666-4777-8888-999999999999",
        "s3://bucket/promo-drop",
        1_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "k_int", "int", false),
            Field::new(3, "k_flt", "float", false),
            Field::new(4, "k_dec", "decimal(9,2)", false),
        ],
    )?;
    let mut j = base.json().clone();
    j["partition-specs"] = json!([
        {
            "spec-id": 0,
            "fields": [
                {"source-id": 2, "field-id": 1000, "name": "order.day", "transform": "identity"},
                {"source-id": 3, "field-id": 1001, "name": "鹅 1", "transform": "identity"},
                {"source-id": 4, "field-id": 1002, "name": "k_dec", "transform": "identity"}
            ]
        },
        {"spec-id": 1, "fields": []}
    ]);
    j["default-spec-id"] = json!(0);
    j["last-partition-id"] = json!(1002);
    let t0 = TableMetadata::validate(j.clone())?;
    let mut s1 = empty_snap(1, None, 1, 0, "s3://bucket/promo-drop/metadata/list-1.avro");
    let e1 = Entry {
        path: "s3://bucket/promo-drop/data/f1.parquet".to_owned(),
        spec_id: 0,
        partition: BTreeMap::from([
            ("order.day".to_owned(), Literal::Int(42)),
            ("鹅 1".to_owned(), Literal::Float(1.5)),
            ("k_dec".to_owned(), Literal::Decimal(12345)),
        ]),
        count: 2,
        size: 256,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let (mf1, b1) = manifest::encode_manifest(
        &t0,
        &s1,
        "s3://bucket/promo-drop/metadata/m-1.avro".to_owned(),
        std::slice::from_ref(&e1),
        &[],
        [0x51; 16],
    )?;
    let mut l1 = vec![mf1];
    manifest::allocate_list(&t0, &mut s1, &mut l1)?;
    let lb1 = manifest::encode_list(&s1, &l1, [0x52; 16])?;
    let t1 = t0.with_snapshot(&s1)?;

    // Promote types in schema 1, then drop all 3 partition columns in schema 2 (spec 1).
    let mut j2 = t1.json().clone();
    j2["schemas"].as_array_mut().unwrap().push(json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "k_int", "required": false, "type": "long"},
            {"id": 3, "name": "k_flt", "required": false, "type": "double"},
            {"id": 4, "name": "k_dec", "required": false, "type": "decimal(18,2)"}
        ]
    }));
    j2["schemas"].as_array_mut().unwrap().push(json!({
        "type": "struct",
        "schema-id": 2,
        "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
    }));
    j2["current-schema-id"] = json!(2);
    j2["default-spec-id"] = json!(1);
    let t2 = TableMetadata::validate(j2)?;
    let mut s2 = empty_snap(
        2,
        Some(1),
        2,
        2,
        "s3://bucket/promo-drop/metadata/list-2.avro",
    );
    let e1_promoted = Entry {
        partition: BTreeMap::from([
            ("order.day".to_owned(), Literal::Long(42)),
            ("鹅 1".to_owned(), Literal::Double(1.5)),
            ("k_dec".to_owned(), Literal::Decimal(12345)),
        ]),
        first_row: Some(0),
        ..e1.clone()
    };
    let (mf2, b2) = manifest::encode_manifest(
        &t2,
        &s2,
        "s3://bucket/promo-drop/metadata/m-2.avro".to_owned(),
        std::slice::from_ref(&e1_promoted),
        &[],
        [0x53; 16],
    )?;
    let mut l2 = vec![mf2];
    manifest::allocate_list(&t2, &mut s2, &mut l2)?;
    let lb2 = manifest::encode_list(&s2, &l2, [0x54; 16])?;
    let t3 = t2.with_snapshot(&s2)?;
    let objs = BTreeMap::from([
        (l1[0].manifest_path.clone(), b1),
        (l2[0].manifest_path.clone(), b2),
    ]);
    let d1 = manifest::decode(&t3, &s1, &lb1, &objs)?;
    let d2 = manifest::decode(&t3, &s2, &lb2, &objs)?;
    let mut history = manifest::AllocationHistory::default();
    history.observe(&s1, &l1, &d1)?;
    history.observe(&s2, &l2, &d2)?;
    assert_eq!(d1[0].provenance()?, d2[0].provenance()?);

    // 3. Logical-type validation matrix + reordered `r102` + 0-entry missing `r102` field.
    let base_l = TableMetadata::new(
        3,
        "66666666-7777-4888-8999-aaaaaaaaaaaa",
        "s3://bucket/logical-mat",
        1_000,
        &[
            Field::new(1, "k_int", "int", false),
            Field::new(2, "ts_local", "timestamp", false),
            Field::new(3, "ts_utc", "timestamptz", false),
        ],
    )?;
    let mut jl = base_l.json().clone();
    jl["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [
            {"source-id": 1, "field-id": 1000, "name": "k_int", "transform": "identity"},
            {"source-id": 2, "field-id": 1001, "name": "ts_local", "transform": "identity"},
            {"source-id": 3, "field-id": 1002, "name": "ts_utc", "transform": "identity"}
        ]
    }]);
    jl["default-spec-id"] = json!(0);
    jl["last-partition-id"] = json!(1002);
    let tl = TableMetadata::validate(jl)?;
    let spec_json = tl.json()["partition-specs"][0]["fields"].to_string();
    let schema_json = tl.schema().to_string();

    let try_decode_raw = |sid: i64,
                          specs: Vec<RawPartitionFieldSpec>,
                          entries: Vec<RawManifestEntry>|
     -> Result<Vec<Entry>> {
        let bytes = encode_raw_manifest(
            &entries,
            &specs,
            3,
            &[
                ("schema", schema_json.clone()),
                ("schema-id", "0".to_owned()),
                ("partition-spec", spec_json.clone()),
                ("partition-spec-id", "0".to_owned()),
                ("format-version", "3".to_owned()),
                ("content", "data".to_owned()),
            ],
        )?;
        let mut s = empty_snap(
            sid,
            None,
            sid as u64,
            0,
            &format!("s3://bucket/logical-mat/metadata/list-{sid}.avro"),
        );
        let mf = manifest::ManifestFile {
            manifest_path: format!("s3://bucket/logical-mat/metadata/m-{sid}.avro"),
            manifest_length: bytes.len() as u64,
            partition_spec_id: 0,
            content: 0,
            sequence_number: sid as u64,
            min_sequence_number: sid as u64,
            added_snapshot_id: sid,
            added_files_count: entries.len() as u32,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: entries.len() as u64,
            existing_rows_count: 0,
            deleted_rows_count: 0,
            first_row_id: None,
            partitions: None,
            key_metadata: None,
        };
        let mut l = vec![mf];
        manifest::allocate_list(&tl, &mut s, &mut l)?;
        let lb = manifest::encode_list(&s, &l, [sid as u8; 16])?;
        let tn = tl.with_snapshot(&s)?;
        manifest::decode(
            &tn,
            &s,
            &lb,
            &BTreeMap::from([(l[0].manifest_path.clone(), bytes)]),
        )
    };

    // Valid: reordered `r102`, object-form bare `{"type":"long"}`, `local-timestamp-micros` on
    // `timestamp`, and `{"type":"int"}` on `k_int`.
    let ok_dec = try_decode_raw(
        1,
        vec![
            RawPartitionFieldSpec {
                avro_name: "ts_utc".to_owned(),
                field_id: 1002,
                avro_type: json!({"type": "long"}),
            },
            RawPartitionFieldSpec {
                avro_name: "k_int".to_owned(),
                field_id: 1000,
                avro_type: json!({"type": "int"}),
            },
            RawPartitionFieldSpec {
                avro_name: "ts_local".to_owned(),
                field_id: 1001,
                avro_type: json!({"type": "long", "logicalType": "local-timestamp-micros"}),
            },
        ],
        vec![RawManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: RawDataFile {
                content: 0,
                file_path: "s3://bucket/logical-mat/data/ok.parquet".to_owned(),
                file_format: "PARQUET".to_owned(),
                partition: vec![
                    ("ts_utc".to_owned(), RawPartitionValue::Long(100)),
                    ("k_int".to_owned(), RawPartitionValue::Int(7)),
                    (
                        "ts_local".to_owned(),
                        RawPartitionValue::TimestampMicros(200),
                    ),
                ],
                record_count: 1,
                file_size_in_bytes: 128,
                ..RawDataFile::default()
            },
        }],
    )?;
    assert_eq!(ok_dec[0].partition.get("k_int"), Some(&Literal::Int(7)));
    assert_eq!(
        ok_dec[0].partition.get("ts_local"),
        Some(&Literal::Timestamp(200))
    );
    assert_eq!(
        ok_dec[0].partition.get("ts_utc"),
        Some(&Literal::Timestamp(100))
    );

    // Invalid cases MUST all fail closed (including 0-entry manifest missing a partition field!):
    let bad_cases = [
        // 0-entry manifest omitting field-id 1002 (`ts_utc`)
        (
            2,
            vec![
                RawPartitionFieldSpec {
                    avro_name: "k_int".into(),
                    field_id: 1000,
                    avro_type: json!("int"),
                },
                RawPartitionFieldSpec {
                    avro_name: "ts_local".into(),
                    field_id: 1001,
                    avro_type: json!("long"),
                },
            ],
        ),
        // Unexpected `logicalType` (`date` or `bogus`) on plain `int`
        (
            3,
            vec![
                RawPartitionFieldSpec {
                    avro_name: "k_int".into(),
                    field_id: 1000,
                    avro_type: json!({"type": "int", "logicalType": "bogus"}),
                },
                RawPartitionFieldSpec {
                    avro_name: "ts_local".into(),
                    field_id: 1001,
                    avro_type: json!("long"),
                },
                RawPartitionFieldSpec {
                    avro_name: "ts_utc".into(),
                    field_id: 1002,
                    avro_type: json!("long"),
                },
            ],
        ),
        // Contradictory `adjust-to-utc: true` on `local-timestamp-micros`
        (
            4,
            vec![
                RawPartitionFieldSpec {
                    avro_name: "k_int".into(),
                    field_id: 1000,
                    avro_type: json!("int"),
                },
                RawPartitionFieldSpec {
                    avro_name: "ts_local".into(),
                    field_id: 1001,
                    avro_type: json!({"type": "long", "logicalType": "local-timestamp-micros", "adjust-to-utc": true}),
                },
                RawPartitionFieldSpec {
                    avro_name: "ts_utc".into(),
                    field_id: 1002,
                    avro_type: json!("long"),
                },
            ],
        ),
        // `local-timestamp-micros` rejected on `timestamptz`
        (
            5,
            vec![
                RawPartitionFieldSpec {
                    avro_name: "k_int".into(),
                    field_id: 1000,
                    avro_type: json!("int"),
                },
                RawPartitionFieldSpec {
                    avro_name: "ts_local".into(),
                    field_id: 1001,
                    avro_type: json!("long"),
                },
                RawPartitionFieldSpec {
                    avro_name: "ts_utc".into(),
                    field_id: 1002,
                    avro_type: json!({"type": "long", "logicalType": "local-timestamp-micros"}),
                },
            ],
        ),
        // `adjust-to-utc: false` rejected on `timestamptz`
        (
            6,
            vec![
                RawPartitionFieldSpec {
                    avro_name: "k_int".into(),
                    field_id: 1000,
                    avro_type: json!("int"),
                },
                RawPartitionFieldSpec {
                    avro_name: "ts_local".into(),
                    field_id: 1001,
                    avro_type: json!("long"),
                },
                RawPartitionFieldSpec {
                    avro_name: "ts_utc".into(),
                    field_id: 1002,
                    avro_type: json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": false}),
                },
            ],
        ),
    ];
    for (sid, specs) in bad_cases {
        assert!(
            try_decode_raw(sid, specs, vec![]).is_err(),
            "bad logical-type / missing-r102 case {sid} must fail closed"
        );
    }
    Ok(())
}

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
                Literal::TimestampNanos(1_700_000_000_123_456_789),
            ),
            (
                "ts_utc_ns".to_owned(),
                Literal::TimestampNanos(-1_000_000_001),
            ),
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
            ("ts_utc_ns".to_owned(), Literal::TimestampNanos(0)),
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
        Ok(manifest::decode(
            &tn,
            &s,
            &lb,
            &BTreeMap::from([(l[0].manifest_path.clone(), bytes)]),
        )?)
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

/// `[P0-A]` + `[P0-B]`: Iceberg v3 `timestamp_ns`/`timestamptz_ns` temporal transforms,
/// distinct `Literal::TimestampNanos(i64)` type boundary, official Appendix B Murmur3 vectors,
/// negative pre-1970 Euclidean floor division, and `TableMetadata` partition/sort validation.
#[test]
fn v3_timestamp_ns_transforms_appendix_b_and_type_boundary() -> Result<()> {
    use goose_iceberg_spec::decode_bound;
    use goose_iceberg_spec::encode_bound;
    use goose_iceberg_spec::transform::hash;

    // Type boundary: microseconds and nanoseconds are distinct literals even with identical i64.
    assert_ne!(Literal::Timestamp(1_000), Literal::TimestampNanos(1_000));
    assert_eq!(
        Literal::TimestampNanos(1_000),
        Literal::TimestampNanos(1_000)
    );

    // `[P0-A]`: Year/Month/Day/Hour support both `timestamp_ns` and `timestamptz_ns`.
    for ty in ["timestamp_ns", "timestamptz_ns"] {
        let it = goose_iceberg_spec::IcebergType::Primitive(ty.to_owned());
        for t in [
            Transform::Identity,
            Transform::Year,
            Transform::Month,
            Transform::Day,
            Transform::Hour,
            Transform::Bucket(16),
            Transform::Void,
        ] {
            assert!(t.supports(&it), "{t:?} must support {ty}");
        }
        assert_eq!(Transform::Day.result_type(&it)?, "date");
        assert_eq!(Transform::Year.result_type(&it)?, "int");
        assert_eq!(Transform::Month.result_type(&it)?, "int");
        assert_eq!(Transform::Hour.result_type(&it)?, "int");
    }

    // Valid Iceberg v3 TableMetadata with `day(ts_ns)`, `hour(ts_utc_ns)`, `year(ts_ns)`,
    // `month(ts_utc_ns)` partition & sort fields must validate cleanly.
    let base = TableMetadata::new(
        3,
        "77777777-8888-4999-8aaa-bbbbbbbbbbbb",
        "s3://bucket/ts-ns-part",
        1_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "ts_ns", "timestamp_ns", false),
            Field::new(3, "ts_utc_ns", "timestamptz_ns", false),
        ],
    )?;
    let mut j = base.json().clone();
    j["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [
            {"source-id": 2, "field-id": 1000, "name": "ts_day", "transform": "day"},
            {"source-id": 3, "field-id": 1001, "name": "ts_hour", "transform": "hour"},
            {"source-id": 2, "field-id": 1002, "name": "ts_month", "transform": "month"},
            {"source-id": 3, "field-id": 1003, "name": "ts_year", "transform": "year"}
        ]
    }]);
    j["default-spec-id"] = json!(0);
    j["last-partition-id"] = json!(1003);
    j["sort-orders"] = json!([{
        "order-id": 1,
        "fields": [
            {"source-id": 2, "transform": "day", "direction": "asc", "null-order": "nulls-first"},
            {"source-id": 3, "transform": "hour", "direction": "desc", "null-order": "nulls-last"}
        ]
    }]);
    j["default-sort-order-id"] = json!(1);
    let _validated = TableMetadata::validate(j)?;

    // `[P0-B]`: Official Iceberg v3 Spec Appendix B Note 3 (`BucketTimestampNano`) vectors:
    // 2017-11-16T22:31:08 = 1_510_871_468_000_000_000 ns -> microsecond floor hash = -2047944441
    let ns_exact = Literal::TimestampNanos(1_510_871_468_000_000_000);
    assert_eq!(hash(&ns_exact)? as i32, -2_047_944_441);
    assert_eq!(Transform::Bucket(16).apply(&ns_exact)?, Literal::Int(7));
    // 2017-11-16T22:31:08.000001001 = 1_510_871_468_000_001_001 ns -> -1207196810, bucket[16]=6
    let ns_sub = Literal::TimestampNanos(1_510_871_468_000_001_001);
    assert_eq!(hash(&ns_sub)? as i32, -1_207_196_810);
    assert_eq!(Transform::Bucket(16).apply(&ns_sub)?, Literal::Int(6));
    // Pre-1970 negative nanosecond floor division: (-1_500).div_euclid(1_000) == -2
    assert_eq!(
        hash(&Literal::TimestampNanos(-1_500))? as i32,
        -1_438_076_027
    );
    assert_eq!(
        hash(&Literal::TimestampNanos(-1_500))?,
        hash(&Literal::Timestamp(-2))?
    );
    assert_eq!(
        hash(&Literal::TimestampNanos(-1))?,
        hash(&Literal::Timestamp(-1))?
    );

    // Temporal transforms on `TimestampNanos`: 2023-11-14T22:13:20.000000000Z = 1_700_000_000s
    let t_ns = Literal::TimestampNanos(1_700_000_000_123_456_789);
    let t_us = Literal::Timestamp(1_700_000_000_123_456);
    assert_eq!(Transform::Day.apply(&t_ns)?, Literal::Date(19_675));
    assert_eq!(Transform::Day.apply(&t_ns)?, Transform::Day.apply(&t_us)?);
    assert_eq!(Transform::Hour.apply(&t_ns)?, Transform::Hour.apply(&t_us)?);
    assert_eq!(
        Transform::Month.apply(&t_ns)?,
        Transform::Month.apply(&t_us)?
    );
    assert_eq!(Transform::Year.apply(&t_ns)?, Transform::Year.apply(&t_us)?);

    // Pre-1970 negative nanosecond temporal transforms (-1 ns = 1969-12-31T23:59:59.999999999).
    let pre_epoch_ns = Literal::TimestampNanos(-1);
    assert_eq!(Transform::Day.apply(&pre_epoch_ns)?, Literal::Date(-1));
    assert_eq!(Transform::Hour.apply(&pre_epoch_ns)?, Literal::Int(-1));
    assert_eq!(Transform::Month.apply(&pre_epoch_ns)?, Literal::Int(-1));
    assert_eq!(Transform::Year.apply(&pre_epoch_ns)?, Literal::Int(-1));

    // Defaults & Appendix D single-value bounds keep Timestamp vs TimestampNanos distinct.
    let mut f_ns = Field::new(10, "t", "timestamp_ns", true);
    f_ns.initial_default = json!("1970-01-01T00:00:00.000000001");
    assert_eq!(f_ns.default_literal()?, Literal::TimestampNanos(1));
    let mut f_utc_ns = Field::new(11, "tu", "timestamptz_ns", true);
    f_utc_ns.initial_default = json!("1969-12-31T23:59:59.999999999Z");
    assert_eq!(f_utc_ns.default_literal()?, Literal::TimestampNanos(-1));

    let bound_bytes = encode_bound(&Literal::TimestampNanos(-1_500)).unwrap();
    assert_eq!(
        decode_bound(&bound_bytes, "timestamp_ns"),
        Some(Literal::TimestampNanos(-1_500))
    );
    assert_eq!(
        decode_bound(&bound_bytes, "timestamptz_ns"),
        Some(Literal::TimestampNanos(-1_500))
    );
    assert_eq!(
        decode_bound(&bound_bytes, "timestamp"),
        Some(Literal::Timestamp(-1_500))
    );

    // Cross-unit partition write mismatch (micros literal into `timestamp_ns` field) fails closed!
    let mut ns_tbl_j = TableMetadata::new(
        3,
        "88888888-9999-4aaa-8bbb-cccccccccccc",
        "s3://bucket/ts-mismatch",
        1_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "ts_ns", "timestamp_ns", false),
        ],
    )?
    .json()
    .clone();
    ns_tbl_j["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [{"source-id": 2, "field-id": 1000, "name": "ts_ns", "transform": "identity"}]
    }]);
    ns_tbl_j["default-spec-id"] = json!(0);
    ns_tbl_j["last-partition-id"] = json!(1000);
    let ns_tbl = TableMetadata::validate(ns_tbl_j)?;
    let snap = empty_snap(1, None, 1, 0, "s3://bucket/ts-mismatch/metadata/l1.avro");
    let wrong_unit = Entry {
        path: "s3://bucket/ts-mismatch/data/f1.parquet".into(),
        spec_id: 0,
        partition: BTreeMap::from([("ts_ns".into(), Literal::Timestamp(42))]),
        count: 1,
        size: 64,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    assert!(
        manifest::encode_manifest(
            &ns_tbl,
            &snap,
            "s3://bucket/ts-mismatch/metadata/m1.avro".into(),
            &[wrong_unit],
            &[],
            [0x55; 16],
        )
        .is_err(),
        "microsecond Literal::Timestamp must be rejected for timestamp_ns partition field"
    );
    Ok(())
}

/// `[P1-C]`: `manifest::raw::{encode_manifest, decode_manifest}` fail closed on `r102`
/// `field-id < 1000`, duplicate `field-id`, duplicate `avro_name`, malformed non-integer
/// `"field-id"`, and missing `"field-id"` in v2/v3 manifests.
#[test]
fn raw_manifest_enforces_r102_partition_field_ids() -> Result<()> {
    use goose_iceberg_spec::manifest::raw::decode_manifest as decode_raw_manifest;

    // 1. encode_manifest rejects field_id < 1000, duplicate field_id, and duplicate avro_name.
    for (label, specs) in [
        (
            "field_id < 1000",
            vec![RawPartitionFieldSpec {
                avro_name: "p".into(),
                field_id: 999,
                avro_type: json!("int"),
            }],
        ),
        (
            "duplicate field_id",
            vec![
                RawPartitionFieldSpec {
                    avro_name: "p1".into(),
                    field_id: 1000,
                    avro_type: json!("int"),
                },
                RawPartitionFieldSpec {
                    avro_name: "p2".into(),
                    field_id: 1000,
                    avro_type: json!("int"),
                },
            ],
        ),
        (
            "duplicate avro_name",
            vec![
                RawPartitionFieldSpec {
                    avro_name: "p1".into(),
                    field_id: 1000,
                    avro_type: json!("int"),
                },
                RawPartitionFieldSpec {
                    avro_name: "p1".into(),
                    field_id: 1001,
                    avro_type: json!("int"),
                },
            ],
        ),
    ] {
        assert!(
            encode_raw_manifest(&[], &specs, 3, &[("format-version", "3".into())]).is_err(),
            "encode_manifest must reject {label}"
        );
    }

    // Helper to synthesize a raw Avro OCF manifest with arbitrary `r102` schema JSON.
    let make_ocf = |r102_fields: Value, format_version: &str| -> Result<Vec<u8>> {
        let avro_schema = json!({
            "type": "record",
            "name": "manifest_entry",
            "fields": [
                {"field-id": 0, "name": "status", "type": "int"},
                {"field-id": 2, "name": "data_file", "type": {
                    "type": "record",
                    "name": "r2",
                    "fields": [
                        {"field-id": 100, "name": "file_path", "type": "string"},
                        {"field-id": 101, "name": "file_format", "type": "string"},
                        {"field-id": 102, "name": "partition", "type": {
                            "type": "record",
                            "name": "r102",
                            "fields": r102_fields
                        }},
                        {"field-id": 103, "name": "record_count", "type": "long"},
                        {"field-id": 104, "name": "file_size_in_bytes", "type": "long"}
                    ]
                }}
            ]
        });
        let parsed = apache_avro::Schema::parse_str(&avro_schema.to_string())?;
        let mut writer = apache_avro::Writer::new(&parsed, Vec::new())?;
        writer.add_user_metadata("format-version".to_owned(), format_version.as_bytes())?;
        Ok(writer.into_inner()?)
    };

    for (label, r102_fields, ver) in [
        (
            "field-id < 1000",
            json!([{"name": "p", "field-id": 500, "type": ["null", "int"], "default": null}]),
            "3",
        ),
        (
            "duplicate field-id",
            json!([
                {"name": "p1", "field-id": 1000, "type": ["null", "int"], "default": null},
                {"name": "p2", "field-id": 1000, "type": ["null", "int"], "default": null}
            ]),
            "3",
        ),
        (
            "non-integer string field-id",
            json!([{"name": "p", "field-id": "1000", "type": ["null", "int"], "default": null}]),
            "2",
        ),
        (
            "missing field-id in v2",
            json!([{"name": "p", "type": ["null", "int"], "default": null}]),
            "2",
        ),
        (
            "missing field-id in v3",
            json!([{"name": "p", "type": ["null", "int"], "default": null}]),
            "3",
        ),
    ] {
        let bytes = make_ocf(r102_fields, ver)?;
        assert!(
            decode_raw_manifest(&bytes).is_err(),
            "decode_manifest must reject {label}"
        );
    }

    // v1 manifest omitting `field-id` remains accepted for backwards compatibility.
    let v1_ok = make_ocf(
        json!([{"name": "p", "type": ["null", "int"], "default": null}]),
        "1",
    )?;
    assert!(decode_raw_manifest(&v1_ok)?.1.is_empty());
    Ok(())
}

/// `[P1-D]`: Type promotion (`int -> long`, `float -> double`, `decimal(9, 2) -> decimal(18, 2)`)
/// followed by `DROP COLUMN` allows decoding external manifests carrying pre-promotion `r102`
/// physical types AND encoding pre-promotion `Entry` literals losslessly without failing.
#[test]
fn type_promotion_plus_drop_column_decode_and_encode_widening() -> Result<()> {
    // Schema 0: int / float / decimal(9, 2) + keep
    let s0 = TableMetadata::new(
        3,
        "99999999-aaaa-4bbb-8ccc-dddddddddddd",
        "s3://bucket/promo-drop",
        1_000,
        &[
            Field::new(1, "keep", "long", true),
            Field::new(2, "k_int", "int", false),
            Field::new(3, "k_flt", "float", false),
            Field::new(4, "k_dec", "decimal(9,2)", false),
        ],
    )?;
    let mut j = s0.json().clone();
    j["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [
            {"source-id": 2, "field-id": 1000, "name": "k_int", "transform": "identity"},
            {"source-id": 3, "field-id": 1001, "name": "k_flt", "transform": "identity"},
            {"source-id": 4, "field-id": 1002, "name": "k_dec", "transform": "identity"}
        ]
    }]);
    j["default-spec-id"] = json!(0);
    j["last-partition-id"] = json!(1002);
    // Schema 1: promote int->long, float->double, decimal(9,2)->decimal(18,2).
    // Schema 2: DROP COLUMN k_int, k_flt, k_dec.
    j["schemas"] = json!([
        j["schemas"][0],
        {
            "type": "struct",
            "schema-id": 1,
            "fields": [
                {"id": 1, "name": "keep", "required": true, "type": "long"},
                {"id": 2, "name": "k_int", "required": false, "type": "long"},
                {"id": 3, "name": "k_flt", "required": false, "type": "double"},
                {"id": 4, "name": "k_dec", "required": false, "type": "decimal(18,2)"}
            ]
        },
        {
            "type": "struct",
            "schema-id": 2,
            "fields": [
                {"id": 1, "name": "keep", "required": true, "type": "long"}
            ]
        }
    ]);
    j["current-schema-id"] = json!(2);
    let table = TableMetadata::validate(j)?;

    // 1. Decode an external manifest written under schema 2 (after DROP COLUMN) whose `r102`
    //    retained pre-promotion physical types (`int`, `float`, `fixed[4] decimal(9,2)`).
    let mut snap1 = empty_snap(1, None, 1, 0, "s3://bucket/promo-drop/metadata/list-1.avro");
    snap1.schema_id = Some(2);
    let dec_neg = (-12_345i128).to_be_bytes()[12..].to_vec(); // 4-byte fixed for decimal(9,2)
    let raw_bytes = encode_raw_manifest(
        &[RawManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: RawDataFile {
                content: 0,
                file_path: "s3://bucket/promo-drop/data/ext.parquet".into(),
                file_format: "PARQUET".into(),
                partition: vec![
                    ("k_int".into(), RawPartitionValue::Int(-7)),
                    ("k_flt".into(), RawPartitionValue::Float(1.5)),
                    ("k_dec".into(), RawPartitionValue::Fixed(dec_neg)),
                ],
                record_count: 3,
                file_size_in_bytes: 128,
                ..RawDataFile::default()
            },
        }],
        &[
            RawPartitionFieldSpec {
                avro_name: "k_int".into(),
                field_id: 1000,
                avro_type: json!("int"),
            },
            RawPartitionFieldSpec {
                avro_name: "k_flt".into(),
                field_id: 1001,
                avro_type: json!("float"),
            },
            RawPartitionFieldSpec {
                avro_name: "k_dec".into(),
                field_id: 1002,
                avro_type: json!({
                    "type": "fixed",
                    "name": "dec9",
                    "size": 4,
                    "logicalType": "decimal",
                    "precision": 9,
                    "scale": 2
                }),
            },
        ],
        3,
        &[
            ("schema", table.schema().to_string()),
            ("schema-id", "2".into()),
            (
                "partition-spec",
                table.json()["partition-specs"][0]["fields"].to_string(),
            ),
            ("partition-spec-id", "0".into()),
            ("format-version", "3".into()),
            ("content", "data".into()),
        ],
    )?;
    let mf1 = manifest::ManifestFile {
        manifest_path: "s3://bucket/promo-drop/metadata/m-1.avro".into(),
        manifest_length: raw_bytes.len() as u64,
        partition_spec_id: 0,
        content: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 1,
        added_files_count: 1,
        existing_files_count: 0,
        deleted_files_count: 0,
        added_rows_count: 3,
        existing_rows_count: 0,
        deleted_rows_count: 0,
        first_row_id: Some(0),
        partitions: None,
        key_metadata: None,
    };
    snap1.first_row_id = Some(0);
    snap1.added_rows = Some(3);
    let dec1 = manifest::decode_manifest_one(&table, &snap1, &mf1, &raw_bytes)?;
    assert_eq!(
        dec1.entries[0].partition.get("k_int"),
        Some(&Literal::Long(-7))
    );
    assert_eq!(
        dec1.entries[0].partition.get("k_flt"),
        Some(&Literal::Double(1.5))
    );
    assert_eq!(
        dec1.entries[0].partition.get("k_dec"),
        Some(&Literal::Decimal(-12_345))
    );

    // 2. Encode pre-promotion Entry literals (`Int`, `Float`, `Decimal`) under schema 2 (dropped,
    //    resolving to promoted `long`/`double`/`decimal(18,2)`) -> lossless widening round-trip!
    let mut snap2 = empty_snap(2, None, 2, 0, "s3://bucket/promo-drop/metadata/list-2.avro");
    snap2.schema_id = Some(2);
    snap2.first_row_id = Some(0);
    snap2.added_rows = Some(2);
    let pre_promo_entry = Entry {
        path: "s3://bucket/promo-drop/data/rewritten.parquet".into(),
        spec_id: 0,
        partition: BTreeMap::from([
            ("k_int".into(), Literal::Int(42)),
            ("k_flt".into(), Literal::Float(-0.0)),
            ("k_dec".into(), Literal::Decimal(-98_765)),
        ]),
        count: 2,
        size: 256,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        ..Entry::default()
    };
    let (mf2, mfb2) = manifest::encode_manifest(
        &table,
        &snap2,
        "s3://bucket/promo-drop/metadata/m-2.avro".into(),
        &[pre_promo_entry],
        &[],
        [0x66; 16],
    )?;
    let mut list2 = vec![mf2];
    snap2.first_row_id = None;
    snap2.added_rows = None;
    manifest::allocate_list(&table, &mut snap2, &mut list2)?;
    let dec2 = manifest::decode_manifest_one(&table, &snap2, &list2[0], &mfb2)?;
    assert_eq!(
        dec2.entries[0].partition.get("k_int"),
        Some(&Literal::Long(42))
    );
    assert_eq!(
        dec2.entries[0].partition.get("k_flt"),
        Some(&Literal::Double(-0.0))
    );
    assert_eq!(
        dec2.entries[0].partition.get("k_dec"),
        Some(&Literal::Decimal(-98_765))
    );

    // 3. Fail-closed decimal widening guards: (a) `precision < scale` (e.g. `decimal(1, 2)` on
    //    `decimal(18, 2)`) MUST fail even on NULL partition values; (b) `fixed[4] decimal(9, 2)`
    //    overflowing `10^9` (`0x7fffffff = 2_147_483_647`) MUST fail against the Avro schema's
    //    `actual_p = 9`, not promoted `p = 18`!
    let bad_p_lt_s = encode_raw_manifest(
        &[RawManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: RawDataFile {
                content: 0,
                file_path: "s3://bucket/promo-drop/data/bad-ps.parquet".into(),
                file_format: "PARQUET".into(),
                partition: vec![
                    ("k_int".into(), RawPartitionValue::Null),
                    ("k_flt".into(), RawPartitionValue::Null),
                    ("k_dec".into(), RawPartitionValue::Null),
                ],
                record_count: 1,
                file_size_in_bytes: 64,
                ..RawDataFile::default()
            },
        }],
        &[
            RawPartitionFieldSpec {
                avro_name: "k_int".into(),
                field_id: 1000,
                avro_type: json!("int"),
            },
            RawPartitionFieldSpec {
                avro_name: "k_flt".into(),
                field_id: 1001,
                avro_type: json!("float"),
            },
            RawPartitionFieldSpec {
                avro_name: "k_dec".into(),
                field_id: 1002,
                avro_type: json!({
                    "type": "fixed",
                    "name": "bad_dec_p1_s2",
                    "size": 1,
                    "logicalType": "decimal",
                    "precision": 1,
                    "scale": 2
                }),
            },
        ],
        3,
        &[
            ("schema", table.schema().to_string()),
            ("schema-id", "2".into()),
            (
                "partition-spec",
                table.json()["partition-specs"][0]["fields"].to_string(),
            ),
            ("partition-spec-id", "0".into()),
            ("format-version", "3".into()),
            ("content", "data".into()),
        ],
    )?;
    let mut bad_mf = mf1.clone();
    bad_mf.manifest_length = bad_p_lt_s.len() as u64;
    bad_mf.added_rows_count = 1;
    let mut bad_snap = snap1.clone();
    bad_snap.added_rows = Some(1);
    assert!(
        manifest::decode_manifest_one(&table, &bad_snap, &bad_mf, &bad_p_lt_s).is_err(),
        "decimal with precision < scale must be rejected even on NULL values"
    );

    let overflow_dec9 = encode_raw_manifest(
        &[RawManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: RawDataFile {
                content: 0,
                file_path: "s3://bucket/promo-drop/data/overflow-dec9.parquet".into(),
                file_format: "PARQUET".into(),
                partition: vec![
                    ("k_int".into(), RawPartitionValue::Int(1)),
                    ("k_flt".into(), RawPartitionValue::Float(1.0)),
                    (
                        "k_dec".into(),
                        RawPartitionValue::Fixed(vec![0x7f, 0xff, 0xff, 0xff]),
                    ),
                ],
                record_count: 1,
                file_size_in_bytes: 64,
                ..RawDataFile::default()
            },
        }],
        &[
            RawPartitionFieldSpec {
                avro_name: "k_int".into(),
                field_id: 1000,
                avro_type: json!("int"),
            },
            RawPartitionFieldSpec {
                avro_name: "k_flt".into(),
                field_id: 1001,
                avro_type: json!("float"),
            },
            RawPartitionFieldSpec {
                avro_name: "k_dec".into(),
                field_id: 1002,
                avro_type: json!({
                    "type": "fixed",
                    "name": "dec9_ovf",
                    "size": 4,
                    "logicalType": "decimal",
                    "precision": 9,
                    "scale": 2
                }),
            },
        ],
        3,
        &[
            ("schema", table.schema().to_string()),
            ("schema-id", "2".into()),
            (
                "partition-spec",
                table.json()["partition-specs"][0]["fields"].to_string(),
            ),
            ("partition-spec-id", "0".into()),
            ("format-version", "3".into()),
            ("content", "data".into()),
        ],
    )?;
    bad_mf.manifest_length = overflow_dec9.len() as u64;
    let ovf_err = match manifest::decode_manifest_one(&table, &bad_snap, &bad_mf, &overflow_dec9) {
        Ok(_) => panic!("payload exceeding Avro actual_p=9 must fail with decimal overflow"),
        Err(err) => err.to_string(),
    };
    assert!(
        ovf_err.contains("decimal overflow"),
        "payload exceeding Avro actual_p=9 must fail with decimal overflow, got: {ovf_err}"
    );
    Ok(())
}

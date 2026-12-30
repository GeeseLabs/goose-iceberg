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

use anyhow::Result;
use apache_avro::Codec;
use apache_avro::types::Value as Avro;
use goose_iceberg_spec::location::*;
use goose_iceberg_spec::manifest::*;
use goose_iceberg_spec::puffin::*;
use goose_iceberg_spec::transform::*;
use goose_iceberg_spec::*;
use serde_json::Value;
use serde_json::json;

fn table(version: u8) -> Result<TableMetadata> {
    Ok(TableMetadata::new(
        version,
        "75571def-3975-4f2e-aa05-6c6c2c553372",
        "s3://bucket/warehouse",
        1,
        &[Field::new(1, "value", "long", true)],
    )?)
}
fn snap(id: i64) -> Snapshot {
    Snapshot {
        snapshot_id: id,
        parent_snapshot_id: (id > 1).then_some(id - 1),
        sequence_number: id as u64,
        timestamp_ms: id,
        manifest_list: format!("list-{id}"),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    }
}
fn data(id: i64) -> Entry {
    Entry {
        path: format!("s3://bucket/data/{id}"),
        count: 2,
        size: 200,
        snapshot: id,
        sequence: id as u64,
        file_sequence: id as u64,
        ..Entry::default()
    }
}

#[test]
fn references_history_and_high_water() -> Result<()> {
    let mut t = table(3)?;
    for i in 1..=2 {
        let mut s = snap(i);
        t.reserve(&mut s, [2])?;
        t = t.with_snapshot(&s)?;
    }
    let mut meta = t.json().clone();
    meta["current-snapshot-id"] = json!(1);
    meta["refs"] =
        json!({"main":{"type":"branch","snapshot-id":1},"side":{"type":"branch","snapshot-id":2}});
    meta["snapshots"].as_array_mut().unwrap().reverse();
    let valid = TableMetadata::validate(meta.clone())?;
    assert_eq!(
        valid.to_bytes()?,
        TableMetadata::parse(&valid.to_bytes()?)?.to_bytes()?
    );
    for (pointer, value) in [
        ("/refs", json!([])),
        ("/refs", Value::Null),
        ("/refs", json!({})),
        ("/refs/main/type", json!("tag")),
        ("/refs/main/snapshot-id", json!(2)),
        ("/refs/side/snapshot-id", json!(3)),
        ("/current-snapshot-id", json!(0)),
        ("/next-row-id", json!(3)),
        ("/next-row-id", json!(u64::MAX)),
        ("/snapshots/0/first-row-id", json!(1)),
        ("/snapshots/0/added-rows", json!(u64::MAX)),
        ("/snapshots/0/first-row-id", Value::Null),
        ("/snapshots/0/sequence-number", json!(1)),
        ("/schemas/0/fields/0/id", json!(2)),
        ("/default-spec-id", json!(1)),
    ] {
        let mut bad = meta.clone();
        *bad.pointer_mut(pointer).unwrap() = value;
        assert!(TableMetadata::validate(bad).is_err(), "{pointer}");
    }
    meta["snapshots"].as_array_mut().unwrap().remove(0);
    meta["refs"].as_object_mut().unwrap().remove("side");
    let t = TableMetadata::validate(meta)?;
    assert_eq!(t.reserve(&mut snap(3), [3, 1])?, [4, 7]);
    assert!(t.reserve(&mut snap(3), [i64::MAX as u64]).is_err());
    Ok(())
}

#[test]
fn upgrade_assigns_retained_v2_manifests_once() -> Result<()> {
    let t = table(2)?;
    let (old, bytes) = encode_manifest(&t, &snap(1), "old".into(), &[data(1)], &[], [1; 16])?;
    let mut meta = t.with_snapshot(&snap(1))?.json().clone();
    meta["format-version"] = json!(3);
    meta["next-row-id"] = json!(10);
    let t = TableMetadata::validate(meta)?;
    let mut s = snap(2);
    let (new, new_bytes) = encode_manifest(&t, &s, "new".into(), &[data(2)], &[], [2; 16])?;
    let objects = BTreeMap::from([("old".into(), bytes), ("new".into(), new_bytes)]);
    let mut list = [old, new];
    allocate_list(&t, &mut s, &mut list)?;
    assert_eq!(s.allocation()?, Some(10..14));
    let t = t.with_snapshot(&s)?;
    let files = decode(&t, &s, &encode_list(&s, &list, [3; 16])?, &objects)?;
    assert_eq!(
        (files[0].first_row, files[1].first_row),
        (Some(10), Some(12))
    );
    let mut next = snap(3);
    allocate_list(&t, &mut next, &mut list)?;
    assert_eq!(next.allocation()?, Some(14..14));
    assert_eq!(
        decode(&t, &next, &encode_list(&next, &list, [4; 16])?, &objects)?,
        files
    );
    list.swap(0, 1);
    assert!(decode(&t, &s, &encode_list(&s, &list, [5; 16])?, &objects).is_err());
    list.swap(0, 1);
    list[1].first_row_id = Some(11);
    assert!(decode(&t, &s, &encode_list(&s, &list, [5; 16])?, &objects).is_err());
    list[1].first_row_id = Some(13);
    assert!(decode(&t, &s, &encode_list(&s, &list, [6; 16])?, &objects).is_err());
    Ok(())
}

#[test]
fn partition_and_delete_semantics() -> Result<()> {
    let mut meta = table(2)?.json().clone();
    meta["partition-specs"][0]["fields"] =
        json!([{"name":"shard","source-id":1,"field-id":1000,"transform":"bucket[32]"}]);
    meta["last-partition-id"] = json!(1000);
    let t = TableMetadata::validate(meta)?;
    let mut d = data(1);
    d.partition.insert("shard".into(), Literal::Int(3));
    let (m, bytes) = encode_manifest(&t, &snap(1), "manifest".into(), &[d.clone()], &[], [4; 16])?;
    let list = encode_list(&snap(1), &[m], [5; 16])?;
    assert_eq!(
        decode(&t, &snap(1), &list, &[("manifest".into(), bytes)].into())?,
        [d.clone()]
    );
    let mut pos = Entry {
        content: 1,
        ..d.clone()
    };
    let mut eq = Entry {
        content: 2,
        equality_ids: vec![1],
        ..d.clone()
    };
    let dv = Entry {
        offset: Some(4),
        reference: Some(d.path.clone()),
        ..pos.clone()
    };
    assert_eq!(deletes::plan(&d, [&pos, &dv, &eq])?, [&dv]);
    eq.sequence += 1;
    assert_eq!(deletes::plan(&d, [&eq, &dv, &pos])?, [&eq, &dv]);
    assert!(deletes::plan(&d, [&dv, &dv]).is_err());
    pos.partition.clear();
    assert!(!deletes::applies(&d, &pos)?);
    Ok(())
}

#[test]
fn hash_and_transforms() -> Result<()> {
    use Literal::*;
    assert_eq!(hash(&Int(34))?, 2017239379);
    assert_eq!(hash(&Long(34))?, 2017239379);
    assert_eq!(hash(&Decimal(1420))? as i32, -500754589);
    assert_eq!(hash(&String("iceberg".into()))? as i32, 1210000089);
    assert_eq!(hash(&Date(17486))? as i32, -653330422);
    assert_eq!(Transform::Bucket(100).apply(&Int(34))?, Int(79));
    assert_eq!(Transform::Identity.apply(&Long(40))?, Long(40));
    for transform in [Transform::Year, Transform::Month, Transform::Hour] {
        assert_eq!(transform.apply(&Timestamp(-1))?, Int(-1));
        assert_eq!(transform.apply(&Null)?, Null);
    }
    assert_eq!(Transform::Day.apply(&Timestamp(-1))?, Date(-1));
    assert_eq!(Transform::Day.apply(&Null)?, Null);
    assert_eq!(Transform::Truncate(10).apply(&Long(-1))?, Long(-10));
    assert_eq!(
        Transform::Truncate(2).apply(&String("a鹅b".into()))?,
        String("a鹅".into())
    );
    assert!("bucket[0]".parse::<Transform>().is_err());
    Ok(())
}

#[test]
fn defaults_and_paths() -> Result<()> {
    use Literal::*;
    for (ty, value, expected) in [
        (
            "double",
            "1.0000000000000007",
            Double(f64::from_bits(1f64.to_bits() + 3)),
        ),
        (
            "double",
            "1.0000000000000009",
            Double(f64::from_bits(1f64.to_bits() + 4)),
        ),
        ("date", r#""1969-12-31""#, Date(-1)),
        ("timestamp", r#""1970-01-01T00:00:00.000001""#, Timestamp(1)),
        ("decimal(5,2)", r#""-14.20""#, Decimal(-1420)),
        ("fixed[2]", r#""ff00""#, Fixed(vec![255, 0])),
    ] {
        let mut f = Field::new(3, "added", ty, true);
        f.initial_default = serde_json::from_str(value)?;
        assert_eq!(f.default_literal()?, expected);
    }
    for path in ["/data/鹅 space", "/data/%20?#", "/"] {
        assert_eq!(local_path(&file_uri(path)?)?, path);
        assert_eq!(local_path(&duckdb_location(path)?)?, path);
    }
    for alias in ["/a//b", "/a/./b", "file:///a/%2E/b", "file:///a%2F/b"] {
        assert_eq!(local_path(alias)?, "/a/b");
        assert_eq!(object_key(alias)?, "/a/b");
    }
    for path in ["/a/../b", "file:///a/%2e%2e/b", "file:///bad%"] {
        assert!(object_key(path).is_err());
    }
    for key in ["s3://b/a/./b", "gs://b/a/../b", "s3://b/a//%2e/b"] {
        assert_eq!(object_key(key)?, key);
    }
    assert_ne!(
        object_key("s3://b/data/a//b.parquet")?,
        object_key("s3://b/data/a/b.parquet")?
    );
    Ok(())
}

#[test]
fn puffin_directory_and_integrity() -> Result<()> {
    let vectors = Vectors::from([
        ("a".into(), [1, 1u64 << 40].into_iter().collect()),
        ("b".into(), [4].into_iter().collect()),
    ]);
    let bytes = write_puffin(&vectors)?;
    let blobs = puffin_blobs(&bytes)?;
    let index = VectorIndex::new(&bytes)?;
    for (path, b) in ["a", "b"].into_iter().zip(&blobs) {
        let (off, len) = (b.offset as u64, b.length as u64);
        assert_eq!(
            index.get(path, off, len, vectors[path].len())?,
            vectors[path]
        );
        assert!(index.get(path, off, len, 0).is_err());
        assert!(index.get("other", off, len, 1).is_err());
    }
    for i in [0, bytes.len() - 1, bytes.len() - 8, bytes.len() - 9] {
        let mut bad = bytes.clone();
        bad[i] ^= 1;
        assert!(puffin_blobs(&bad).is_err());
    }
    let first = &blobs[0];
    let payload = &bytes[first.offset..first.offset + first.length];
    assert_eq!(&payload[4..8], &[0xd1, 0xd3, 0x39, 0x64]);
    assert_eq!(&payload[8..16], &2u64.to_le_bytes());
    for i in [0, 4, 12, payload.len() - 1] {
        let mut bad = payload.to_vec();
        bad[i] ^= 1;
        assert!(read_vector(&bad).is_err());
    }
    let mut bad = bytes.clone();
    let target = bad.windows(6).position(|b| b == b"\":\"b\"}").unwrap();
    bad[target + 3] = b'a';
    assert!(puffin_blobs(&bad).is_err());
    Ok(())
}
// Independent OCF fixture adapted from GooseFlow (Copyright 2026 GooseFlow Developers, Apache-2.0).
struct ExternalAvro {
    schema: Value,
    metadata: std::collections::HashMap<String, Vec<u8>>,
    rows: Vec<apache_avro::types::Value>,
}

fn avro_field<'a>(row: &'a mut Avro, name: &str) -> &'a mut Avro {
    let Avro::Record(fields) = row else {
        panic!("expected record")
    };
    &mut fields.iter_mut().find(|(key, _)| key == name).unwrap().1
}

impl ExternalAvro {
    fn read(bytes: &[u8]) -> Result<Self> {
        let reader = apache_avro::Reader::new(bytes)?;
        Ok(Self {
            schema: serde_json::to_value(reader.writer_schema())?,
            metadata: reader.user_metadata().clone(),
            rows: reader.collect::<std::result::Result<_, _>>()?,
        })
    }
    fn write(&self, codec: apache_avro::Codec) -> Result<Vec<u8>> {
        let schema = apache_avro::Schema::parse_str(&self.schema.to_string())?;
        let mut writer = apache_avro::Writer::builder()
            .schema(&schema)
            .writer(Vec::new())
            .codec(codec)
            .marker([0xA7; 16])
            .build()?;
        for (key, value) in &self.metadata {
            writer.add_user_metadata(key.clone(), value)?;
        }
        for row in &self.rows {
            writer.append_value_ref(row)?;
        }
        Ok(writer.into_inner()?)
    }
    fn set_long(&mut self, field: &str, value: i64) {
        let apache_avro::types::Value::Record(fields) = &mut self.rows[0] else {
            panic!("expected record")
        };
        fields.iter_mut().find(|(name, _)| name == field).unwrap().1 =
            apache_avro::types::Value::Long(value);
    }
}

#[test]
fn independent_ocf_detects_hidden_records_and_bad_headers() -> Result<()> {
    let t = table(2)?;
    let s = snap(2);
    let (m, body) = encode_manifest(&t, &s, "m".into(), &[data(1), data(2)], &[], [1; 16])?;
    let mut other = m.clone();
    other.manifest_path = "m2".into();
    let list = encode_list(&s, &[m.clone(), other], [2; 16])?;
    for codec in [Codec::Null, Codec::Deflate(Default::default())] {
        let mut bytes = ExternalAvro::read(&list)?.write(codec)?;
        assert_eq!(decode_list(&s, &bytes)?.len(), 2);
        let count = bytes.windows(16).position(|w| w == [0xa7; 16]).unwrap() + 16;
        assert_eq!(bytes[count], 4);
        bytes[count] = 2;
        assert!(
            decode_list(&s, &bytes)
                .unwrap_err()
                .to_string()
                .contains("unconsumed Avro")
        );
    }
    let mut bad = ExternalAvro::read(&list)?;
    bad.schema["fields"][0]["field-id"] = json!(999);
    assert!(decode_list(&s, &bad.write(Codec::Null)?).is_err());
    let mut bad = ExternalAvro::read(&list)?;
    bad.set_long("min_sequence_number", 3);
    assert!(decode_list(&s, &bad.write(Codec::Null)?).is_err());
    for key in [
        "valid",
        "content",
        "format-version",
        "partition-spec-id",
        "schema",
        "schema-id",
        "partition-spec",
        "id",
        "missing",
    ] {
        let mut a = ExternalAvro::read(&body)?;
        match key {
            "valid" => {}
            "id" => a.schema["fields"][4]["type"]["fields"][0]["field-id"] = json!(999),
            "missing" => {
                a.metadata.remove("content");
            }
            _ => {
                a.metadata.insert(key.into(), b"42".to_vec());
            }
        }
        let bytes = a.write(Codec::Null)?;
        let mut desc = m.clone();
        desc.manifest_length = bytes.len() as u64;
        let list = encode_list(&s, &[desc], [9; 16])?;
        let result = decode(&t, &s, &list, &[("m".into(), bytes)].into());
        assert_eq!(result.is_ok(), key == "valid", "{key} {result:?}");
    }
    Ok(())
}

#[test]
fn independent_inheritance_and_deleted_counters() -> Result<()> {
    for version in [2, 3] {
        let t = table(version)?;
        let mut s = snap(3);
        let mut existing = data(2);
        existing.sequence = 1;
        let (m, body) = encode_manifest(
            &t,
            &s,
            "a".into(),
            &[existing, data(3)],
            &[data(1)],
            [1; 16],
        )?;
        let mut list = [m];
        allocate_list(&t, &mut s, &mut list)?;
        let mut a = ExternalAvro::read(&body)?;
        let null = Avro::Union(0, Box::new(Avro::Null));
        for row in &mut a.rows {
            *avro_field(row, "snapshot_id") = null.clone();
            if *avro_field(row, "status") == Avro::Int(1) {
                *avro_field(row, "sequence_number") = null.clone();
                *avro_field(row, "file_sequence_number") = null.clone();
            }
            *avro_field(avro_field(row, "data_file"), "file_format") =
                Avro::String("pArQuEt".into());
        }
        let read = |a: &ExternalAvro, mut list: [ManifestFile; 1]| -> Result<Vec<Entry>> {
            let bytes = a.write(Codec::Deflate(Default::default()))?;
            list[0].manifest_length = bytes.len() as u64;
            Ok(decode(
                &t,
                &s,
                &encode_list(&s, &list, [4; 16])?,
                &[("a".into(), bytes)].into(),
            )?)
        };
        let result = read(&a, list.clone())?;
        assert_eq!(result.len(), 2);
        assert_eq!(
            (
                result[0].snapshot,
                result[0].sequence,
                result[0].file_sequence
            ),
            (3, 1, 2)
        );
        assert_eq!(
            (
                result[1].snapshot,
                result[1].sequence,
                result[1].file_sequence
            ),
            (3, 3, 3)
        );
        let mut bad = list.clone();
        bad[0].deleted_files_count = 0;
        assert!(read(&a, bad).is_err());
        *avro_field(&mut a.rows[0], "sequence_number") = null;
        assert!(read(&a, list).is_err());
    }
    Ok(())
}

#[test]
fn retention_and_summary_round_trip() -> Result<()> {
    let mut meta = table(2)?.with_snapshot(&snap(1))?.json().clone();
    let mut branch = json!({"type":"branch","snapshot-id":1,"min-snapshots-to-keep":20,
        "max-snapshot-age-ms":2592000000u64,"custom":{"policy":"keep"}});
    meta["refs"]["main"] = branch.clone();
    let t = TableMetadata::validate(meta.clone())?.with_snapshot(&snap(2))?;
    branch["snapshot-id"] = json!(2);
    assert_eq!(
        TableMetadata::parse(&t.to_bytes()?)?.json()["refs"]["main"],
        branch
    );
    for bad in [
        json!({}),
        json!({"operation":""}),
        json!({"operation":"merge"}),
    ] {
        let mut m = meta.clone();
        m["snapshots"][0]["summary"] = bad;
        assert!(TableMetadata::validate(m).is_err());
    }
    for bad in [Value::Null, json!([]), json!({"key":true})] {
        meta["properties"] = bad;
        assert!(TableMetadata::validate(meta.clone()).is_err());
    }
    Ok(())
}

#[test]
fn required_field_additions_need_typed_defaults() -> Result<()> {
    let mut meta = table(3)?.json().clone();
    meta["last-column-id"] = json!(2);
    meta["current-schema-id"] = json!(1);
    meta["schemas"]
        .as_array_mut()
        .unwrap()
        .push(json!({"schema-id":1,"type":"struct","fields":[
        {"id":2,"name":"score","type":"long","required":true}]}));
    assert!(TableMetadata::validate(meta.clone()).is_err());
    meta["schemas"][1]["fields"][0]["initial-default"] = json!(4);
    assert!(TableMetadata::validate(meta.clone()).is_err());
    meta["schemas"][1]["fields"][0]["write-default"] = json!(5);
    TableMetadata::validate(meta.clone())?;
    for key in ["initial-default", "write-default"] {
        for bad in [Value::Null, json!("four")] {
            let mut m = meta.clone();
            m["schemas"][1]["fields"][0][key] = bad;
            assert!(TableMetadata::validate(m).is_err());
        }
    }
    Ok(())
}

#[test]
fn v3_only_retains_legacy_position_files() -> Result<()> {
    let v3 = table(3)?;
    let mut s = snap(2);
    let pos = Entry {
        content: 1,
        ..data(2)
    };
    assert!(
        encode_manifest(
            &v3,
            &s,
            "m".into(),
            std::slice::from_ref(&pos),
            &[],
            [1; 16]
        )
        .is_err()
    );
    encode_manifest(&table(2)?, &s, "m".into(), &[pos], &[], [1; 16])?;
    let legacy = Entry {
        content: 1,
        ..data(1)
    };
    let (m, bytes) = encode_manifest(
        &v3,
        &s,
        "m".into(),
        std::slice::from_ref(&legacy),
        &[],
        [2; 16],
    )?;
    v3.reserve(&mut s, [])?;
    let mut forged = ExternalAvro::read(&bytes)?;
    let list = encode_list(&s, std::slice::from_ref(&m), [3; 16])?;
    assert_eq!(
        decode(&v3, &s, &list, &[("m".into(), bytes)].into())?,
        [legacy]
    );
    // Mutate a valid manifest independently of the writer, including all
    // sequence and counter fields so only the ADDED position rule fails.
    let row = &mut forged.rows[0];
    *avro_field(row, "status") = Avro::Int(1);
    for field in ["snapshot_id", "file_sequence_number", "sequence_number"] {
        *avro_field(row, field) = Avro::Union(1, Box::new(Avro::Long(2)));
    }
    let bytes = forged.write(Codec::Null)?;
    let bad = ManifestFile {
        manifest_length: bytes.len() as u64,
        min_sequence_number: 2,
        existing_files_count: 0,
        existing_rows_count: 0,
        added_files_count: 1,
        added_rows_count: 2,
        ..m
    };
    let list = encode_list(&s, &[bad], [4; 16])?;
    let err = decode(&v3, &s, &list, &[("m".into(), bytes)].into()).unwrap_err();
    assert!(err.to_string().contains("Parquet descriptor"));

    let old = Entry {
        content: 1,
        ..data(1)
    };
    let (m, bytes) = encode_manifest(
        &table(2)?,
        &snap(1),
        "old".into(),
        std::slice::from_ref(&old),
        &[],
        [5; 16],
    )?;
    let list = encode_list(&s, &[m], [6; 16])?;
    assert_eq!(
        decode(&v3, &s, &list, &[("old".into(), bytes)].into())?,
        [old]
    );
    Ok(())
}

fn add_optional(row: &mut Avro, schema: &mut Value, field: Value) {
    let Avro::Record(fields) = row else {
        panic!("expected record")
    };
    fields.push((
        field["name"].as_str().unwrap().into(),
        Avro::Union(0, Box::new(Avro::Null)),
    ));
    schema["fields"].as_array_mut().unwrap().push(field);
}

#[test]
fn discarded_statistics_require_nested_ids_and_types() -> Result<()> {
    let t = table(2)?;
    let s = snap(1);
    let (m, bytes) = encode_manifest(&t, &s, "m".into(), &[data(1)], &[], [1; 16])?;
    for (id, ty, valid) in [
        (126, "bytes", true),
        (999, "bytes", false),
        (126, "long", false),
    ] {
        let mut a = ExternalAvro::read(&bytes)?;
        add_optional(
            avro_field(&mut a.rows[0], "data_file"),
            &mut a.schema["fields"][4]["type"],
            json!({"name":"lower_bounds","field-id":125,"type":["null",{"type":"array","logicalType":"map",
              "items":{"name":"pair","type":"record","fields":[{"name":"key","type":"int","field-id":id},
                  {"name":"value","type":ty,"field-id":127}]}}]}),
        );
        let body = a.write(Codec::Null)?;
        let mut desc = m.clone();
        desc.manifest_length = body.len() as u64;
        let result = decode(
            &t,
            &s,
            &encode_list(&s, &[desc], [2; 16])?,
            &[("m".into(), body)].into(),
        );
        assert_eq!(result.is_ok(), valid, "{result:?}");
    }
    let list = encode_list(&s, &[m], [3; 16])?;
    for (element, id, valid) in [(508, 509, true), (999, 509, false), (508, 999, false)] {
        let mut a = ExternalAvro::read(&list)?;
        add_optional(
            &mut a.rows[0],
            &mut a.schema,
            json!({"name":"partitions","field-id":507,"type":["null",{"type":"array","element-id":element,
                "items":{"type":"record","name":"summary","fields":[{"name":"contains_null","type":"boolean","field-id":id}]}}]}),
        );
        let result = decode_list(&s, &a.write(Codec::Null)?);
        assert_eq!(result.is_ok(), valid, "{result:?}");
    }
    Ok(())
}

fn partition_table(ty: &str, transform: &str) -> Result<TableMetadata> {
    let mut meta = table(2)?.json().clone();
    meta["schemas"][0]["fields"][0]["type"] = json!(ty);
    meta["partition-specs"][0]["fields"] =
        json!([{"name":"x","source-id":1,"field-id":1000,"transform":transform}]);
    meta["last-partition-id"] = json!(1000);
    Ok(TableMetadata::validate(meta)?)
}

fn promote(t: &TableMetadata, ty: &str) -> Result<TableMetadata> {
    let mut meta = t.json().clone();
    let mut schema = t.schema().clone();
    schema["schema-id"] = json!(1);
    schema["fields"][0]["type"] = json!(ty);
    meta["schemas"].as_array_mut().unwrap().push(schema);
    meta["current-schema-id"] = json!(1);
    Ok(TableMetadata::validate(meta)?)
}

fn partition_round_trip(
    writer: &TableMetadata,
    reader: &TableMetadata,
    value: Literal,
) -> Result<Entry> {
    let mut s = snap(1);
    s.schema_id = Some(writer.schema_id());
    let mut d = data(1);
    d.partition.insert("x".into(), value);
    let (m, bytes) = encode_manifest(writer, &s, "m".into(), &[d], &[], [1; 16])?;
    let list = encode_list(&s, &[m], [2; 16])?;
    Ok(decode(reader, &s, &list, &[("m".into(), bytes)].into())?.remove(0))
}

#[test]
fn partition_promotions_use_the_manifest_writer_schema() -> Result<()> {
    for (before, after, value, expected) in [
        ("int", "long", Literal::Int(-12), Literal::Long(-12)),
        (
            "float",
            "double",
            Literal::Float(0.1),
            Literal::Double(f64::from(0.1f32)),
        ),
    ] {
        let t = partition_table(before, "identity")?;
        let next = promote(&t, after)?;
        let old = partition_round_trip(&t, &next, value)?;
        assert_eq!(old.partition["x"], expected);
        let mut delete = partition_round_trip(&next, &next, expected)?;
        delete.content = 1;
        assert!(deletes::applies(&old, &delete)?);
    }
    Ok(())
}

#[test]
fn negative_decimal_truncate_and_partition_widening() -> Result<()> {
    let t = partition_table("decimal(9,2)", "truncate[10]")?;
    let next = promote(&t, "decimal(18,2)")?;
    assert!(promote(&t, "decimal(8,2)").is_err());
    assert!(promote(&t, "decimal(18,3)").is_err());
    let value = Transform::Truncate(10).apply(&Literal::Decimal(-123))?;
    assert_eq!(value, Literal::Decimal(-130));
    let old = partition_round_trip(&t, &next, value.clone())?;
    let new = partition_round_trip(&next, &next, value.clone())?;
    assert_eq!(old.partition["x"], value);
    assert_eq!(old.partition, new.partition);
    assert!(partition_round_trip(&t, &t, Literal::Decimal(1_000_000_000)).is_err());
    Ok(())
}

#[test]
fn floating_partitions_compare_signed_zero_and_nan_by_iceberg_rules() -> Result<()> {
    for (ty, negative, positive, nan, other_nan) in [
        (
            "float",
            Literal::Float(-0.0),
            Literal::Float(0.0),
            Literal::Float(f32::NAN),
            Literal::Float(f32::from_bits(0xffc00002)),
        ),
        (
            "double",
            Literal::Double(-0.0),
            Literal::Double(0.0),
            Literal::Double(f64::NAN),
            Literal::Double(f64::from_bits(0xfff8000000000002)),
        ),
    ] {
        let t = partition_table(ty, "identity")?;
        for (a, b, applies) in [(negative, positive, false), (nan, other_nan, true)] {
            let d = partition_round_trip(&t, &t, a.clone())?;
            assert_eq!(d.partition["x"], a);
            let mut delete = partition_round_trip(&t, &t, b)?;
            delete.sequence += 1;
            for content in [1, 2] {
                delete.content = content;
                assert_eq!(deletes::applies(&d, &delete)?, applies);
            }
        }
    }
    Ok(())
}

#[test]
fn optional_score_cannot_become_required() -> Result<()> {
    let mut meta = table(3)?.json().clone();
    let id = Field::new(1, "id", "long", true);
    meta["schemas"][0]["fields"] = json!([id]);
    meta["schemas"]
        .as_array_mut()
        .unwrap()
        .extend([Value::Null, Value::Null]);
    meta["last-column-id"] = json!(2);
    for default in [Value::Null, json!(4)] {
        let mut score = Field::new(2, "score", "long", false);
        score.initial_default = default.clone();
        score.write_default = default;
        meta["schemas"][1] = json!({"schema-id":1,"type":"struct","fields":[id,score]});
        score.required = true;
        meta["schemas"][2] = json!({"schema-id":2,"type":"struct","fields":[id,score]});
        meta["current-schema-id"] = json!(2);
        let error = TableMetadata::validate(meta.clone()).unwrap_err();
        assert!(error.to_string().contains("optional"), "{error}");
    }
    Ok(())
}

#[test]
fn uuid_and_fixed_identity_partitions_round_trip() -> Result<()> {
    let bytes = [0x80, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 255];
    for (ty, literal) in [
        ("uuid", Literal::Uuid(bytes)),
        ("fixed[16]", Literal::Fixed(bytes.to_vec())),
        ("fixed[3]", Literal::Fixed(vec![1, 0, 255])),
    ] {
        let t = partition_table(ty, "identity")?;
        let value = Transform::Identity.apply(&literal)?;
        assert_eq!(partition_round_trip(&t, &t, value)?.partition["x"], literal);
        assert_eq!(
            partition_round_trip(&t, &t, Literal::Null)?.partition["x"],
            Literal::Null
        );
    }
    Ok(())
}

#[test]
fn fixed_partitions_validate_width_and_uuid_annotation() -> Result<()> {
    for (ty, value) in [
        ("uuid", Literal::Uuid([1; 16])),
        ("fixed[16]", Literal::Fixed(vec![1; 16])),
    ] {
        let t = partition_table(ty, "identity")?;
        for width in [15, 17] {
            assert!(partition_round_trip(&t, &t, Literal::Fixed(vec![1; width])).is_err());
        }
        let s = snap(1);
        let mut d = data(1);
        d.partition.insert("x".into(), value);
        let (m, bytes) = encode_manifest(&t, &s, "m".into(), &[d], &[], [1; 16])?;
        let list = encode_list(&s, &[m], [2; 16])?;
        let schema = String::from_utf8_lossy(&bytes);
        assert!(schema.contains(r#""type":"fixed""#));
        assert_eq!(schema.contains(r#""logicalType":"uuid""#), ty == "uuid");
        for (from, to) in [
            (r#""size":16"#, r#""size":15"#),
            (r#""logicalType":"uuid""#, r#""logicalType":"junk""#),
        ] {
            if ty != "uuid" && from.contains("uuid") {
                continue;
            }
            let mut bad = bytes.clone();
            let offset = bad
                .windows(from.len())
                .position(|b| b == from.as_bytes())
                .unwrap();
            bad[offset..offset + from.len()].copy_from_slice(to.as_bytes());
            assert!(decode(&t, &s, &list, &[("m".into(), bad)].into()).is_err());
        }
    }
    Ok(())
}

#[test]
fn named_uuid_and_fixed_partition_references() -> Result<()> {
    for ty in ["uuid", "fixed[16]"] {
        let mut meta = partition_table(ty, "identity")?.json().clone();
        meta["last-column-id"] = json!(2);
        meta["schemas"][0]["fields"]
            .as_array_mut()
            .unwrap()
            .push(json!(Field::new(2, "other", ty, false)));
        meta["last-partition-id"] = json!(1001);
        meta["partition-specs"][0]["fields"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":"y","source-id":2,"field-id":1001,"transform":"identity"}));
        let t = TableMetadata::validate(meta)?;
        let s = snap(1);
        let mut d = data(1);
        for (name, byte) in [("x", 1), ("y", 2)] {
            let value = if ty == "uuid" {
                Literal::Uuid([byte; 16])
            } else {
                Literal::Fixed(vec![byte; 16])
            };
            d.partition.insert(name.into(), value);
        }
        let (mut m, bytes) =
            encode_manifest(&t, &s, "m".into(), std::slice::from_ref(&d), &[], [1; 16])?;
        let mut external = ExternalAvro::read(&bytes)?;
        let fields = &mut external.schema["fields"][4]["type"]["fields"][3]["type"]["fields"];
        let definition = &fields[0]["type"][1];
        assert_eq!(definition["type"], "fixed");
        assert_eq!(fields[1]["type"][1], definition["name"]);
        let partition = avro_field(avro_field(&mut external.rows[0], "data_file"), "partition");
        for (name, byte) in [("x", 1), ("y", 2)] {
            let expected = if ty == "uuid" {
                Avro::Uuid(uuid::Uuid::from_bytes([byte; 16]))
            } else {
                Avro::Fixed(16, vec![byte; 16])
            };
            assert_eq!(
                *avro_field(partition, name),
                Avro::Union(1, Box::new(expected))
            );
        }
        // Exercise both the local writer and a namespaced external writer.
        external.schema["namespace"] = json!("org.example.iceberg");
        for body in [bytes, external.write(Codec::Null)?] {
            assert_eq!(ExternalAvro::read(&body)?.rows, external.rows);
            m.manifest_length = body.len() as u64;
            let list = encode_list(&s, std::slice::from_ref(&m), [2; 16])?;
            assert_eq!(
                decode(&t, &s, &list, &[("m".into(), body)].into())?,
                [d.clone()]
            );
        }
    }
    Ok(())
}

#[test]
fn position_provenance_preserves_partition_values_across_promotions() -> Result<()> {
    use Literal::*;
    for (from, to, before, after, changed) in [
        ("int", "long", Int(7), Long(7), Long(8)),
        ("float", "double", Float(-0.0), Double(-0.0), Double(0.0)),
        (
            "float",
            "double",
            Float(f32::NAN),
            Double(f64::NAN),
            Double(1.0),
        ),
        (
            "decimal(9,2)",
            "decimal(18,2)",
            Decimal(-120),
            Decimal(-120),
            Decimal(-121),
        ),
    ] {
        let writer = partition_table(from, "identity")?;
        let reader = promote(&writer, to)?;
        let mut pos = Entry {
            content: 1,
            ..data(1)
        };
        pos.partition.insert("x".into(), before);
        let s = snap(1);
        let (m, body) = encode_manifest(
            &writer,
            &s,
            "m".into(),
            std::slice::from_ref(&pos),
            &[],
            [1; 16],
        )?;
        let list = encode_list(&s, &[m], [2; 16])?;
        let mut promoted = decode(&reader, &s, &list, &[("m".into(), body)].into())?.remove(0);
        assert_eq!(promoted.partition["x"], after);
        assert_eq!(pos.provenance()?, promoted.provenance()?);
        promoted.partition.insert("x".into(), changed);
        assert_ne!(pos.provenance()?, promoted.provenance()?);
    }
    Ok(())
}

#[test]
fn column_stats_and_partition_summaries_round_trip() -> Result<()> {
    for version in [2u8, 3u8] {
        let mut t = TableMetadata::new(
            version,
            "75571def-3975-4f2e-aa05-6c6c2c553372",
            "s3://bucket/warehouse",
            1,
            &[
                Field::new(1, "value", "long", true),
                Field::new(2, "tag", "string", false),
            ],
        )?;
        let mut meta = t.json().clone();
        meta["partition-specs"] = json!([
            {"spec-id": 0, "fields": []},
            {"spec-id": 1, "fields": [
                {"source-id": 1, "field-id": 1000, "name": "value_part", "transform": "identity"},
                {"source-id": 2, "field-id": 1001, "name": "tag_part", "transform": "identity"}
            ]}
        ]);
        meta["last-partition-id"] = json!(1001);
        t = TableMetadata::validate(meta)?;
        let mut s = snap(1);
        let mut with_stats = data(1);
        with_stats.spec_id = 1;
        with_stats.partition = [
            ("value_part".into(), Literal::Long(10)),
            ("tag_part".into(), Literal::Null),
        ]
        .into();
        with_stats.stats = ColumnStats {
            column_sizes: [(1, 128), (2, 256)].into(),
            value_counts: [(1, 2), (2, 2)].into(),
            null_value_counts: [(1, 0), (2, 1)].into(),
            nan_value_counts: [(2, 0)].into(),
            lower_bounds: [(1, 10i64.to_le_bytes().to_vec()), (2, b"alpha".to_vec())].into(),
            upper_bounds: [(1, 99i64.to_le_bytes().to_vec()), (2, b"omega".to_vec())].into(),
        };
        let mut without_stats = data(1);
        without_stats.path = "s3://bucket/data/1b".into();
        without_stats.spec_id = 1;
        without_stats.partition = [
            ("value_part".into(), Literal::Long(10)),
            ("tag_part".into(), Literal::Null),
        ]
        .into();
        let (mut m1, body1) = encode_manifest(
            &t,
            &s,
            "s3://bucket/metadata/m1.avro".into(),
            &[with_stats.clone(), without_stats.clone()],
            &[],
            [11; 16],
        )?;
        let mut other = data(1);
        other.path = "s3://bucket/data/1c".into();
        let (mut m2, body2) = encode_manifest(
            &t,
            &s,
            "s3://bucket/metadata/m2.avro".into(),
            std::slice::from_ref(&other),
            &[],
            [12; 16],
        )?;
        // Manifest without any stats omits optional stat columns from Avro schema.
        let m2_avro = ExternalAvro::read(&body2)?;
        assert!(
            !m2_avro.schema.to_string().contains("lower_bounds"),
            "manifests without stats must stay compact"
        );

        m1.partitions = Some(vec![
            PartitionFieldSummary {
                contains_null: false,
                contains_nan: Some(false),
                lower_bound: Some(10i64.to_le_bytes().to_vec()),
                upper_bound: Some(10i64.to_le_bytes().to_vec()),
            },
            PartitionFieldSummary {
                contains_null: true,
                contains_nan: None,
                lower_bound: None,
                upper_bound: None,
            },
        ]);
        m2.partitions = Some(vec![]);

        let mut list = [m1, m2];
        allocate_list(&t, &mut s, &mut list)?;
        t = t.with_snapshot(&s)?;
        let list_bytes = encode_list(&s, &list, [13; 16])?;
        let decoded_list = decode_list(&s, &list_bytes)?;
        assert_eq!(decoded_list, list);

        // Single-manifest lazy decoding works without supplying pruned manifests.
        let single1 = decode_manifest_one(&t, &s, &decoded_list[0], &body1)?;
        assert_eq!(single1.writer_schema_id, 0);
        assert_eq!(single1.entries.len(), 2);
        assert_eq!(single1.entries[0].stats, with_stats.stats);
        assert!(single1.entries[1].stats.is_empty());
        if version == 3 {
            assert_eq!(single1.entries[0].first_row, Some(0));
            assert_eq!(single1.entries[1].first_row, Some(2));
        }

        // Mismatched partition summary count is rejected.
        let mut wrong_summaries = decoded_list[0].clone();
        wrong_summaries.partitions = Some(vec![]);
        assert!(decode_manifest_one(&t, &s, &wrong_summaries, &body1).is_err());

        let single2 = decode_manifest_one(&t, &s, &decoded_list[1], &body2)?;
        assert_eq!(single2.entries.len(), 1);
        assert!(single2.entries[0].stats.is_empty());
        if version == 3 {
            assert_eq!(single2.entries[0].first_row, Some(4));
        }

        // Full snapshot decode matches single-manifest decodes.
        let all = decode(
            &t,
            &s,
            &list_bytes,
            &[
                (decoded_list[0].manifest_path.clone(), body1),
                (decoded_list[1].manifest_path.clone(), body2),
            ]
            .into(),
        )?;
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].stats, with_stats.stats);
        assert!(all[1].stats.is_empty());
        assert!(all[2].stats.is_empty());

        // Provenance strips optional stats so rewrites remain compatible.
        let mut stripped = with_stats.clone();
        stripped.stats = ColumnStats::default();
        assert_eq!(with_stats.provenance()?, stripped.provenance()?);
    }
    Ok(())
}

#[test]
fn column_stats_and_single_decode_reject_invalid_inputs() -> Result<()> {
    let mut t = table(3)?;
    let mut s = snap(1);

    // Reject negative field ID and > i64::MAX metric on encode.
    let mut bad_id = data(1);
    bad_id.stats.column_sizes.insert(-1, 10);
    assert!(encode_manifest(&t, &s, "m".into(), &[bad_id], &[], [1; 16]).is_err());

    let mut bad_val = data(1);
    bad_val.stats.value_counts.insert(1, (i64::MAX as u64) + 1);
    assert!(encode_manifest(&t, &s, "m".into(), &[bad_val], &[], [1; 16]).is_err());

    // Build a valid stats manifest, then corrupt Avro maps with duplicate keys and negative counts.
    let mut good = data(1);
    good.stats.column_sizes.insert(1, 64);
    let (mut m, body) = encode_manifest(&t, &s, "m".into(), &[good], &[], [2; 16])?;
    let mut list = [m.clone()];
    allocate_list(&t, &mut s, &mut list)?;
    m = list[0].clone();
    t = t.with_snapshot(&s)?;

    // Reject wrong manifest_length and invalid descriptor in decode_manifest_one.
    let mut bad_len = m.clone();
    bad_len.manifest_length += 1;
    assert!(decode_manifest_one(&t, &s, &bad_len, &body).is_err());

    let mut missing_row_id = m.clone();
    missing_row_id.first_row_id = None;
    assert!(decode_manifest_one(&t, &s, &missing_row_id, &body).is_err());

    // Duplicate key in column_sizes Avro map must fail.
    let mut dup = ExternalAvro::read(&body)?;
    let pair = Avro::Record(vec![
        ("key".into(), Avro::Int(1)),
        ("value".into(), Avro::Long(64)),
    ]);
    *avro_field(avro_field(&mut dup.rows[0], "data_file"), "column_sizes") =
        Avro::Union(1, Box::new(Avro::Array(vec![pair.clone(), pair])));
    let dup_bytes = dup.write(Codec::Null)?;
    let mut dup_m = m.clone();
    dup_m.manifest_length = dup_bytes.len() as u64;
    assert!(decode_manifest_one(&t, &s, &dup_m, &dup_bytes).is_err());

    // Negative count in column_sizes Avro map must fail.
    let mut neg = ExternalAvro::read(&body)?;
    let neg_pair = Avro::Record(vec![
        ("key".into(), Avro::Int(1)),
        ("value".into(), Avro::Long(-5)),
    ]);
    *avro_field(avro_field(&mut neg.rows[0], "data_file"), "column_sizes") =
        Avro::Union(1, Box::new(Avro::Array(vec![neg_pair])));
    let neg_bytes = neg.write(Codec::Null)?;
    let mut neg_m = m.clone();
    neg_m.manifest_length = neg_bytes.len() as u64;
    assert!(decode_manifest_one(&t, &s, &neg_m, &neg_bytes).is_err());

    // Omitting partitions on all manifests keeps manifest-list schema compact.
    let compact_list = encode_list(&s, &[m], [3; 16])?;
    let list_avro = ExternalAvro::read(&compact_list)?;
    assert!(!list_avro.schema.to_string().contains("partitions"));
    assert_eq!(decode_list(&s, &compact_list)?[0].partitions, None);
    Ok(())
}

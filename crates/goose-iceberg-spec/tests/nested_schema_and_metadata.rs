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

use anyhow::Result;
use goose_iceberg_spec::deletes::equality_fields;
use goose_iceberg_spec::puffin::*;
use goose_iceberg_spec::transform::Transform;
use goose_iceberg_spec::*;
use serde_json::Value;
use serde_json::json;

const UUID: &str = "6f60799c-b802-4ead-9d91-d322e4d6c094";

fn nested() -> Result<TableMetadata> {
    let fields: Vec<Field> = serde_json::from_value(json!([
        {"id":1,"name":"id","required":false,"type":"long"},
        {"id":2,"name":"c","required":false,"type":{"type":"list","element-id":3,"element":"int","element-required":false}},
        {"id":4,"name":"s","required":true,"type":{"type":"struct","fields":[
            {"id":5,"name":"id","type":"int","required":true}]}},
        {"id":6,"name":"m","required":true,"type":{"type":"map","key-id":7,"key":"int",
            "value-id":8,"value":"float","value-required":false}}
    ]))?;
    Ok(TableMetadata::new(2, UUID, "s3://lake", 0, &fields)?)
}

#[test]
fn registration_and_recursive_ids() -> Result<()> {
    let t = nested()?;
    assert_eq!(t.json()["last-column-id"], 8);
    assert_eq!(t.historical_field(5)?.ty, "int");
    for id in [3, 7, 8] {
        assert!(t.historical_field(id).is_err());
    }
    for element in ["int", "string"] {
        let mut m = t.json().clone();
        let fields = &mut m["schemas"][0]["fields"];
        fields.as_array_mut().unwrap().truncate(2);
        fields[1]["type"]["element"] = json!(element);
        fields[1]["doc"] = json!("optional list");
        m["last-column-id"] = json!(3);
        let parsed = TableMetadata::parse(&serde_json::to_vec(&m)?)?;
        assert_eq!(parsed.json(), &m);
        assert_eq!(
            json!(parsed.fields()[1].ty),
            m["schemas"][0]["fields"][1]["type"]
        );
    }
    assert_eq!(TableMetadata::parse(&t.to_bytes()?)?.fields(), t.fields());
    for (path, value) in [
        ("/last-column-id", json!(7)),
        ("/current-schema-id", json!(0.0)),
        ("/current-snapshot-id", json!("-1")),
        ("/schemas/0/fields/1/type/element-id", json!(7)),
        ("/schemas/0/fields/2/type/fields/0/id", json!(0)),
        ("/schemas/0/fields/3/type/key-id", json!(2147483448)),
        ("/schemas/0/fields/3/type/value", json!("decimal(2,3)")),
        ("/schemas/0/fields/1/type/element", json!("bogus")),
        ("/schemas/0/fields/1/initial-default", json!([])),
        ("/schemas/0/fields/3/write-default", json!({})),
    ] {
        let mut m = t.json().clone();
        let (parent, key) = path.rsplit_once('/').unwrap();
        m.pointer_mut(parent).unwrap()[key] = value;
        assert!(TableMetadata::validate(m).is_err(), "{path}");
    }
    Ok(())
}

#[test]
fn primitive_only_roles() -> Result<()> {
    let t = nested()?;
    let mut schema: Schema = serde_json::from_value(t.schema().clone())?;
    schema.identifier_field_ids = vec![5];
    schema.validate()?;
    schema.fields[2].required = false;
    assert!(schema.validate().is_err());
    for id in [2, 4, 6] {
        let ty = &t.historical_field(id)?.ty;
        assert!(ty.as_primitive().is_none());
        for op in [Transform::Identity, Transform::Bucket(4), Transform::Void] {
            assert!(!op.supports(ty));
            assert!(op.result_type(ty).is_err());
        }
        assert!(equality_fields(&t, &[id]).is_err());
        let mut m = t.json().clone();
        m["schemas"][0]["identifier-field-ids"] = json!([id]);
        assert!(TableMetadata::validate(m).is_err());
        let mut m = t.json().clone();
        m["last-partition-id"] = json!(1000);
        m["partition-specs"][0]["fields"] =
            json!([{"source-id":id,"field-id":1000,"name":"p","transform":"bucket[4]"}]);
        assert!(TableMetadata::validate(m).is_err());
        let mut m = t.json().clone();
        m["sort-orders"][0] = json!({"order-id":1,"fields":[{"source-id":id,"transform":"identity","direction":"asc","null-order":"nulls-first"}]});
        m["default-sort-order-id"] = json!(1);
        assert!(TableMetadata::validate(m).is_err());
    }
    Ok(())
}

fn evolve(t: &TableMetadata, edit: impl FnOnce(&mut Value)) -> Result<TableMetadata> {
    let mut m = t.json().clone();
    let mut schema = t.schema().clone();
    schema["schema-id"] = json!(t.schema_id() + 1);
    edit(&mut schema["fields"]);
    m["current-schema-id"] = schema["schema-id"].clone();
    m["last-column-id"] = json!(12);
    m["schemas"].as_array_mut().unwrap().push(schema);
    Ok(TableMetadata::validate(m)?)
}

#[test]
fn evolution_preserves_collection_slots_and_struct_history() -> Result<()> {
    let t = nested()?;
    let next = evolve(&t, |f| {
        f[1]["type"]["element"] = json!("long");
        f[2]["type"]["fields"][0]["type"] = json!("long");
        f[2]["type"]["fields"][0]["required"] = json!(false);
        f[3]["type"]["key"] = json!("long");
        f[3]["type"]["value"] = json!("double");
    })?;
    next.validate_schema_transition(Some(&t))?;
    for (path, v) in [
        ("/1/type/element-required", json!(true)),
        ("/1/type/element-id", json!(9)),
        ("/2/type/fields/0/required", json!(true)),
        ("/2/type/fields/0/type", json!("int")),
        ("/3/type/value-required", json!(true)),
        ("/3/type/key-id", json!(9)),
        ("/3/type/value-id", json!(9)),
    ] {
        assert!(
            evolve(&next, |f| *f.pointer_mut(path).unwrap() = v).is_err(),
            "{path}"
        );
    }
    for (name, required, valid) in [
        ("id", false, false),
        ("new", true, false),
        ("new", false, true),
    ] {
        assert_eq!(
            evolve(&next, |f| f[2]["type"]["fields"]
                .as_array_mut()
                .unwrap()
                .push(json!(Field::new(9, name, "string", required))))
            .is_ok(),
            valid
        );
    }
    let dropped = evolve(&next, |f| *f = json!([f[0]]))?;
    for id in [3, 5, 7, 8] {
        let revived = evolve(&dropped, |f| {
            f.as_array_mut()
                .unwrap()
                .push(json!(Field::new(id, "other", "int", false)))
        });
        assert!(
            revived
                .and_then(|r| Ok(r.validate_schema_transition(Some(&dropped))?))
                .is_err()
        );
    }
    let empty = evolve(&next, |f| f[2]["type"]["fields"] = json!([]))?;
    let revived = evolve(&empty, |f| f[2] = next.schema()["fields"][2].clone())?;
    assert!(revived.validate_schema_transition(None).is_err());
    Ok(())
}

#[test]
fn incremental_snapshots_match_full_validation() -> Result<()> {
    for version in [2, 3] {
        let mut t = TableMetadata::new(version, UUID, "s3://lake", 0, &[])?;
        let mut expected = t.json().clone();
        for id in 1..=50 {
            let mut s = Snapshot {
                snapshot_id: id,
                parent_snapshot_id: (id > 1).then_some(id - 1),
                sequence_number: id as u64,
                timestamp_ms: id,
                manifest_list: format!("{id}.avro"),
                summary: [("operation".into(), "append".into())].into(),
                schema_id: Some(0),
                first_row_id: None,
                added_rows: None,
            };
            if version == 3 {
                t.reserve(&mut s, [2])?;
                expected["next-row-id"] = json!(2 * id);
            }
            expected["current-snapshot-id"] = json!(id);
            expected["last-sequence-number"] = json!(id);
            expected["last-updated-ms"] = json!(id);
            expected["refs"]["main"] = json!({"type":"branch","snapshot-id":id});
            expected["snapshots"].as_array_mut().unwrap().push(json!(s));
            expected["snapshot-log"]
                .as_array_mut()
                .unwrap()
                .push(json!({"timestamp-ms":id,"snapshot-id":id}));
            let parsed = TableMetadata::parse(&serde_json::to_vec(&expected)?)?;
            let next = t.with_snapshot(&s)?;
            assert_eq!(next.json(), parsed.json());
            assert_eq!(json!(next.snapshots()), json!(parsed.snapshots()));
            assert_eq!(next.next_row_id(), parsed.next_row_id());
            assert_eq!(t.snapshots().len(), id as usize - 1);
            t = if id == 25 { parsed } else { next };
        }
        let mut s = t.current().unwrap().clone();
        s.parent_snapshot_id = Some(50);
        s.sequence_number = 51;
        s.snapshot_id = 51;
        if version == 3 {
            t.reserve(&mut s, [1])?;
            expected["next-row-id"] = json!(101);
        }
        for (key, v) in [
            ("snapshot-id", json!(0)),
            ("snapshot-id", json!(1)),
            ("snapshot-id", json!(40)),
            ("parent-snapshot-id", json!(51)),
            ("schema-id", json!(8)),
            ("summary", json!({})),
            ("sequence-number", json!(u64::MAX)),
            ("sequence-number", json!(50)),
            ("timestamp-ms", json!(-1)),
            ("manifest-list", json!("")),
            ("added-rows", json!(u64::MAX)),
        ] {
            let mut bad = json!(s);
            bad[key] = v;
            let mut full = expected.clone();
            full["last-sequence-number"] = bad["sequence-number"].clone();
            full["snapshots"].as_array_mut().unwrap().push(bad.clone());
            assert!(
                TableMetadata::parse(&serde_json::to_vec(&full)?).is_err(),
                "{key}"
            );
            assert!(
                t.with_snapshot(&serde_json::from_value(bad)?).is_err(),
                "{key}"
            );
        }
    }
    Ok(())
}

#[test]
fn puffin_ranges_match_whole_file() -> Result<()> {
    let bytes = write_puffin(&Vectors::from([("a".into(), [2, 7].into_iter().collect())]))?;
    let len = bytes.len() as u64;
    let tail = &bytes[bytes.len() - 12..];
    let (range, flags) = parse_footer_tail(tail, len)?;
    let payload = &bytes[range.start as usize..range.end as usize];
    assert_eq!(
        json!(parse_footer_payload(payload, flags, len)?),
        json!(puffin_blobs(&bytes)?)
    );
    for n in 0..12 {
        assert!(parse_footer_tail(&tail[..n], len).is_err());
    }
    assert!(parse_footer_tail(tail, 19).is_err());
    assert!(parse_footer_payload(&payload[1..], flags, len).is_err());
    assert!(parse_footer_payload(&payload[..payload.len() - 1], flags, len).is_err());
    assert!(parse_footer_payload(payload, flags, len - 1).is_err());
    assert!(parse_footer_payload(payload, 1, len).is_err());
    // Overflow bounds on 32-bit and 64-bit platforms must fail cleanly, never panic.
    let mut big_tail = [0u8; 12];
    big_tail[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    big_tail[8..].copy_from_slice(b"PFA1");
    let (big_range, big_flags) = parse_footer_tail(&big_tail, u64::MAX)?;
    assert_eq!(big_flags, 0);
    assert_eq!(
        big_range,
        (u64::MAX - 12 - (u64::from(u32::MAX) + 4))..(u64::MAX - 12)
    );
    let mut overflow_footer = b"PFA1".to_vec();
    overflow_footer.extend(serde_json::to_vec(&json!({
        "blobs": [{
            "type": "deletion-vector-v1",
            "fields": [POS_ID],
            "snapshot-id": -1,
            "sequence-number": -1,
            "offset": usize::MAX - 10,
            "length": 20,
            "properties": {
                "referenced-data-file": "s3://lake/a.parquet",
                "cardinality": "1"
            }
        }]
    }))?);
    assert!(parse_footer_payload(&overflow_footer, 0, u64::MAX).is_err());
    Ok(())
}

#[test]
fn external_nested_docs_empty_struct_identifiers_and_transforms() -> Result<()> {
    // External Iceberg v2 metadata with doc/element-doc/key-doc/value-doc,
    // empty struct, and deeply nested struct-in-list/map.
    let raw = json!({
        "format-version": 2,
        "table-uuid": UUID,
        "location": "s3://lake/ext",
        "last-sequence-number": 0,
        "last-updated-ms": 1,
        "last-column-id": 13,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "empty", "required": true, "doc": "empty struct",
                 "type": {"type": "struct", "fields": []}},
                {"id": 2, "name": "req_struct", "required": true, "doc": "outer",
                 "type": {"type": "struct", "fields": [
                     {"id": 3, "name": "k", "required": true, "doc": "nested id", "type": "long"}
                 ]}},
                {"id": 4, "name": "opt_struct", "required": false,
                 "type": {"type": "struct", "fields": [
                     {"id": 5, "name": "k", "required": true, "type": "long"}
                 ]}},
                {"id": 6, "name": "items", "required": true,
                 "type": {"type": "list", "element-id": 7, "element-required": true,
                          "element-doc": "item struct",
                          "element": {"type": "struct", "fields": [
                              {"id": 8, "name": "k", "required": true, "type": "int"}
                          ]}}},
                {"id": 9, "name": "kv", "required": true,
                 "type": {"type": "map", "key-id": 10, "key": "string", "key-doc": "kdoc",
                          "value-id": 11, "value-required": true, "value-doc": "vdoc",
                          "value": {"type": "struct", "fields": [
                              {"id": 12, "name": "v", "required": true, "type": "int"}
                          ]}}},
                {"id": 13, "name": "unk", "required": true, "type": "unknown"}
            ]
        }],
        "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "properties": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {}
    });
    let parsed = TableMetadata::parse(&serde_json::to_vec(&raw)?)?;
    assert_eq!(parsed.json(), &raw);
    let schema: Schema = serde_json::from_value(parsed.schema().clone())?;
    assert_eq!(schema.max_field_id(), 13);

    // Required primitive inside required struct is a valid identifier.
    let mut valid_ident = schema.clone();
    valid_ident.identifier_field_ids = vec![3];
    valid_ident.validate()?;

    // Empty struct, nested containers, collection slots, primitives inside optional
    // struct or inside list/map, and `unknown` are all rejected as identifiers.
    for bad_id in [1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13] {
        let mut bad = schema.clone();
        bad.identifier_field_ids = vec![bad_id];
        assert!(bad.validate().is_err(), "identifier {bad_id} must fail");
    }

    // All 8 transform variants must reject Struct, List, and Map.
    let all_transforms = [
        Transform::Identity,
        Transform::Void,
        Transform::Bucket(8),
        Transform::Truncate(4),
        Transform::Year,
        Transform::Month,
        Transform::Day,
        Transform::Hour,
    ];
    for id in [1, 2, 6, 9] {
        let ty = &parsed.historical_field(id)?.ty;
        for op in all_transforms {
            assert!(!op.supports(ty), "{op:?} must not support {ty}");
        }
    }
    Ok(())
}

#[test]
fn nested_gap_revival_cannot_mutate_type_or_tighten_optionality() -> Result<()> {
    let t = nested()?;
    let dropped = evolve(&t, |f| f[2]["type"]["fields"] = json!([]))?;
    // Reviving nested field 5 with an incompatible type (int -> string) must fail in validate().
    let bad_type = evolve(&dropped, |f| {
        f[2]["type"]["fields"] =
            json!([{"id": 5, "name": "id", "type": "string", "required": false}]);
    });
    assert!(bad_type.is_err());

    // Relax field 5 to optional, drop it, then revive as required -> must fail in validate().
    let relaxed = evolve(&t, |f| f[2]["type"]["fields"][0]["required"] = json!(false))?;
    let dropped2 = evolve(&relaxed, |f| f[2]["type"]["fields"] = json!([]))?;
    let tightened = evolve(&dropped2, |f| {
        f[2]["type"]["fields"] = json!([{
            "id": 5, "name": "id", "type": "int", "required": true,
            "initial-default": 0, "write-default": 0
        }]);
    });
    assert!(tightened.is_err());
    Ok(())
}

#[test]
fn with_snapshot_branches_expired_parent_and_ref_retention() -> Result<()> {
    let base = TableMetadata::new(2, UUID, "s3://lake", 0, &[])?;
    let mk = |id, parent, seq| Snapshot {
        snapshot_id: id,
        parent_snapshot_id: parent,
        sequence_number: seq,
        timestamp_ms: seq as i64 * 10,
        manifest_list: format!("{id}.avro"),
        summary: [("operation".into(), "append".into())].into(),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    // Independent branching proposals from the same base never interfere.
    let s1 = mk(10, None, 1);
    let s2 = mk(20, None, 1);
    let b1 = base.with_snapshot(&s1)?;
    let b2 = base.with_snapshot(&s2)?;
    assert_eq!(b1.current().unwrap().snapshot_id, 10);
    assert_eq!(b2.current().unwrap().snapshot_id, 20);
    assert!(base.current().is_none());
    assert_eq!(b1.snapshots().len(), 1);
    assert_eq!(b2.snapshots().len(), 1);

    // Reject v2 snapshot with dangling added_rows and v3 snapshot with missing added_rows.
    let mut bad_v2 = mk(11, Some(10), 2);
    bad_v2.added_rows = Some(1);
    assert!(b1.with_snapshot(&bad_v2).is_err());

    let v3 = TableMetadata::new(3, UUID, "s3://lake", 0, &[])?;
    let mut bad_v3 = mk(1, None, 1);
    bad_v3.first_row_id = Some(0);
    assert!(v3.with_snapshot(&bad_v3).is_err());

    // Expired parent ID in base must stay reserved; refs.main retention properties survive.
    let mut meta = b1.with_snapshot(&mk(11, Some(10), 2))?.json().clone();
    meta["snapshots"].as_array_mut().unwrap().remove(0);
    meta["refs"]["main"]["min-snapshots-to-keep"] = json!(5);
    let expired = TableMetadata::validate(meta)?;
    assert!(expired.with_snapshot(&mk(10, Some(11), 3)).is_err());
    let next = expired.with_snapshot(&mk(12, Some(11), 3))?;
    assert_eq!(next.json()["refs"]["main"]["snapshot-id"], 12);
    assert_eq!(next.json()["refs"]["main"]["min-snapshots-to-keep"], 5);
    let reparsed = TableMetadata::parse(&next.to_bytes()?)?;
    assert_eq!(reparsed.json(), next.json());
    Ok(())
}

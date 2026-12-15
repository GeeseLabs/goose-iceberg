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
use std::sync::Arc;

use anyhow::Result;
use arrow_array::Array;
use arrow_array::Float64Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use bytes::Bytes;
use goose_iceberg_arrow::*;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::puffin::Vectors;
use goose_iceberg_spec::puffin::puffin_blobs;
use goose_iceberg_spec::puffin::write_puffin;
use serde_json::json;

fn batch(fields: &[Field], values: Vec<Vec<Option<i64>>>) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(
        arrow_schema(fields)?,
        values
            .into_iter()
            .map(|v| Arc::new(Int64Array::from(v)) as _)
            .collect(),
    )?)
}
fn column(b: &RecordBatch, i: usize) -> Vec<i64> {
    b.column(i)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}
fn file(path: &str, bytes: &[u8], count: u64) -> Entry {
    Entry {
        path: path.into(),
        size: bytes.len() as u64,
        count,
        sequence: 7,
        first_row: Some(200),
        ..Entry::default()
    }
}
#[test]
fn nullable_lineage_and_renamed_projection() -> Result<()> {
    let mut fields = vec![Field::new(1, "a", "long", true)];
    fields.extend(lineage_fields());
    let physical = batch(
        &fields,
        vec![
            vec![Some(1), Some(2), Some(3)],
            vec![Some(19), None, None],
            vec![None, Some(3), None],
        ],
    )?;
    let bytes = Bytes::from(write_parquet(&physical)?);
    let entry = file("data", &bytes, 3);
    fields[0].name = "renamed".into();
    fields.insert(
        0,
        Field {
            initial_default: json!(1.0000000000000007),
            ..Field::new(3, "score", "double", true)
        },
    );
    fields.push(Field::new(4, "optional", "boolean", false));
    let result = read_parquet(bytes.clone(), &entry, &fields)?;
    let b = &result[0];
    assert_eq!(
        b.column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0)
            .to_bits(),
        1f64.to_bits() + 3
    );
    assert_eq!(column(b, 1), [1, 2, 3]);
    assert_eq!(column(b, 2), [19, 201, 202]);
    assert_eq!(column(b, 3), [7, 3, 7]);
    assert_eq!(b.column(4).null_count(), 3);
    assert!(
        validate_readability(
            bytes.clone(),
            &Entry {
                count: 4,
                ..entry.clone()
            },
            &fields
        )
        .is_err()
    );
    assert!(
        validate_readability(
            bytes.clone(),
            &Entry {
                size: 5,
                ..entry.clone()
            },
            &fields
        )
        .is_err()
    );
    assert!(
        validate_readability(bytes.clone(), &entry, &[Field::new(2, "a", "long", true)]).is_err()
    );
    let mut bad = bytes.to_vec();
    let n = bad.len();
    bad[n - 8..n - 4].fill(255);
    assert!(validate_readability(bad.into(), &entry, &fields).is_err());
    Ok(())
}

#[test]
fn grouped_vectors_override_positions_and_union_with_historical_equality() -> Result<()> {
    let fields = [
        Field::new(1, "id", "long", true),
        Field::new(2, "old", "long", true),
    ];
    let mut meta = TableMetadata::new(
        3,
        "7c658bbd-c066-4702-aefe-6d17a435ec33",
        "s3://lake",
        0,
        &fields,
    )?
    .json()
    .clone();
    meta["schemas"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"struct","schema-id":1,"fields":[fields[0]]}));
    meta["current-schema-id"] = json!(1);
    let t = TableMetadata::validate(meta)?;
    let mut objects = BTreeMap::new();
    let mut live = vec![];
    let mut vectors = Vectors::new();
    let paths = ["s3://b/a//b", "s3://b/a/b"];
    for (i, path) in paths.iter().enumerate() {
        let bytes = write_parquet(&batch(
            &fields,
            vec![
                vec![Some(1), Some(2), Some(3)],
                vec![Some(4), Some(5), Some(6)],
            ],
        )?)?;
        live.push(file(path, &bytes, 3));
        objects.insert(path.to_string(), bytes);
        vectors.insert(path.to_string(), [i as u64].into_iter().collect());
    }
    let legacy = position_deletes(&[(paths[0].into(), [1].into_iter().collect())].into())?;
    live.push(Entry {
        content: 1,
        ..file("pos", &legacy, 1)
    });
    objects.insert("pos".into(), legacy);
    let bytes = write_puffin(&vectors)?;
    for b in puffin_blobs(&bytes)? {
        live.push(Entry {
            content: 1,
            reference: Some(b.properties["referenced-data-file"].clone()),
            offset: Some(b.offset as u64),
            length: Some(b.length as u64),
            ..file("dv", &bytes, 1)
        });
    }
    objects.insert("dv".into(), bytes);
    let eq = write_parquet(&batch(&fields[1..], vec![vec![Some(6)]])?)?;
    live.push(Entry {
        content: 2,
        equality_ids: vec![2],
        ..file("eq", &eq, 1)
    });
    objects.insert("eq".into(), eq);
    let mut reads = 0;
    for sequence in [7, 8] {
        live.last_mut().unwrap().sequence = sequence;
        let result = scan(&t, &live, t.fields(), |p| {
            if p == "dv" {
                reads += 1;
            }
            Ok(objects[p].clone().into())
        })?;
        let values = result.iter().flat_map(|b| column(b, 0)).collect::<Vec<_>>();
        assert_eq!(
            values,
            if sequence == 7 {
                vec![2, 3, 1, 3]
            } else {
                vec![2, 1]
            }
        );
    }
    assert_eq!(reads, 2);
    live[3].size += 1;
    assert!(scan(&t, &live, t.fields(), |p| Ok(objects[p].clone().into())).is_err());
    Ok(())
}

#[test]
fn empty_files_still_require_physical_ids_and_projectable_types() -> Result<()> {
    use arrow_schema::DataType;
    use arrow_schema::Schema;
    use parquet::arrow::ArrowWriter;
    let f = Field::new(1, "id", "long", true);
    let fields = std::slice::from_ref(&f);
    let b = batch(fields, vec![vec![]])?;
    let bytes = write_parquet(&b)?;
    let entry = file("empty", &bytes, 0);
    validate_readability(bytes.clone().into(), &entry, fields)?;
    for bad in [
        Field::new(2, "id", "long", true),
        Field::new(1, "id", "boolean", true),
    ] {
        assert!(validate_readability(bytes.clone().into(), &entry, &[bad]).is_err());
    }
    let schema = Arc::new(Schema::new(vec![arrow_schema::Field::new(
        "id",
        DataType::Int64,
        false,
    )]));
    let writer = ArrowWriter::try_new(Vec::new(), schema, None)?;
    let bytes = writer.into_inner()?;
    let entry = file("missing-id", &bytes, 0);
    assert!(validate_readability(bytes.into(), &entry, fields).is_err());
    Ok(())
}

#[test]
fn distinct_float_bits_and_escaped_duplicate_deletes() -> Result<()> {
    let fields = [Field::new(1, "x", "double", true)];
    let bits = [
        0,
        (-0.0f64).to_bits(),
        0x7ff8000000000011,
        0x7ff8000000000022,
    ];
    let b = RecordBatch::try_new(
        arrow_schema(&fields)?,
        vec![Arc::new(Float64Array::from(
            bits.map(f64::from_bits).to_vec(),
        ))],
    )?;
    let data = write_parquet(&b)?;
    let d = file("file:///data/鹅 lake", &data, 4);
    let deletes = position_deletes(&Vectors::from([(
        "file:///data/%E9%B9%85%20lake".into(),
        [1].into_iter().collect(),
    )]))?;
    let pos = Entry {
        content: 1,
        ..file("pos1", &deletes, 1)
    };
    let other = Entry {
        path: "pos2".into(),
        ..pos.clone()
    };
    let t = TableMetadata::new(
        2,
        "7c658bbd-c066-4702-aefe-6d17a435ec33",
        "file:///data",
        0,
        &fields,
    )?;
    let rows = scan(&t, &[d, pos, other], &fields, |path| {
        Ok(if path.starts_with("pos") {
            deletes.clone()
        } else {
            data.clone()
        }
        .into())
    })?;
    let actual = rows[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .values()
        .iter()
        .map(|x| x.to_bits())
        .collect::<Vec<_>>();
    assert_eq!(actual, [bits[0], bits[2], bits[3]]);
    Ok(())
}

#[test]
fn uuid_and_fixed_have_distinct_parquet_annotations() -> Result<()> {
    use arrow_array::FixedSizeBinaryArray;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::LogicalType;
    let schema = arrow_schema(&[
        Field::new(1, "uuid", "uuid", true),
        Field::new(2, "raw", "fixed[16]", true),
    ])?;
    let values = Arc::new(FixedSizeBinaryArray::try_from_iter(
        [[0u8; 16]].into_iter(),
    )?);
    let bytes = write_parquet(&RecordBatch::try_new(schema, vec![values.clone(), values])?)?;
    let footer = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))?;
    let columns = footer.parquet_schema().columns();
    assert_eq!(columns[0].logical_type_ref(), Some(&LogicalType::Uuid));
    assert_eq!(columns[1].logical_type_ref(), None);
    Ok(())
}

#[test]
fn decimal_widening_keeps_unscaled_values_and_nulls() -> Result<()> {
    use arrow_array::Decimal128Array;
    let schema = arrow_schema(&[Field::new(1, "x", "decimal(9,2)", false)])?;
    let values = Decimal128Array::from(vec![Some(-123), None]).with_precision_and_scale(9, 2)?;
    let bytes = Bytes::from(write_parquet(&RecordBatch::try_new(
        schema,
        vec![Arc::new(values)],
    )?)?);
    let d = file("decimal", &bytes, 2);
    let read = |ty| read_parquet(bytes.clone(), &d, &[Field::new(1, "x", ty, false)]);
    let result = read("decimal(18,2)")?;
    let a = result[0]
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(
        (a.precision(), a.scale(), a.value(0), a.is_null(1)),
        (18, 2, -123, true)
    );
    assert!(read("decimal(8,2)").is_err());
    assert!(read("decimal(18,3)").is_err());
    Ok(())
}

#[test]
fn count_only_projections_preserve_visible_rows() -> Result<()> {
    let fields = [Field::new(1, "x", "long", true)];
    let data = write_parquet(&batch(&fields, vec![vec![Some(1), Some(2), Some(3)]])?)?;
    let vectors = Vectors::from([("data".into(), [1].into_iter().collect())]);
    for version in [2, 3] {
        let t = TableMetadata::new(
            version,
            "7c658bbd-c066-4702-aefe-6d17a435ec33",
            "s3://lake",
            0,
            &fields,
        )?;
        let mask = if version == 2 {
            position_deletes(&vectors)?
        } else {
            write_puffin(&vectors)?
        };
        let mut delete = Entry {
            content: 1,
            ..file("delete", &mask, 1)
        };
        if version == 3 {
            let blob = &puffin_blobs(&mask)?[0];
            delete.offset = Some(blob.offset as u64);
            delete.length = Some(blob.length as u64);
            delete.reference = Some("data".into());
        }
        let rows = scan(&t, &[file("data", &data, 3), delete], &[], |p| {
            Ok(if p == "data" {
                data.clone()
            } else {
                mask.clone()
            }
            .into())
        })?;
        assert_eq!((rows[0].num_columns(), rows[0].num_rows()), (0, 2));
    }
    Ok(())
}

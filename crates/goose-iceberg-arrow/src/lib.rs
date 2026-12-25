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

//! Flat Iceberg projection by physical Parquet field ID.
//!
//! ```
//! use goose_iceberg_arrow::position_deletes;
//! use goose_iceberg_arrow::read_positions;
//! use goose_iceberg_spec::Entry;
//! use goose_iceberg_spec::puffin::Vectors;
//!
//! let masks = Vectors::from([("s3://lake/a//b".into(), [1, 7].into_iter().collect())]);
//! let bytes = position_deletes(&masks)?;
//! let delete = Entry {
//!     content: 1,
//!     count: 2,
//!     size: bytes.len() as u64,
//!     ..Entry::default()
//! };
//! assert_eq!(read_positions(bytes.into(), &delete)?, masks);
//! # Ok::<(), anyhow::Error>(())
//! ```
mod visibility;
mod writer;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use anyhow::ensure;
use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::BooleanArray;
use arrow_array::Date32Array;
use arrow_array::Decimal128Array;
use arrow_array::FixedSizeBinaryArray;
use arrow_array::Float32Array;
use arrow_array::Float64Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchOptions;
use arrow_array::StringArray;
use arrow_array::Time64MicrosecondArray;
use arrow_array::TimestampMicrosecondArray;
use arrow_array::TimestampNanosecondArray;
use arrow_array::new_null_array;
use arrow_schema::DataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema;
use arrow_schema::TimeUnit;
use bytes::Bytes;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::IcebergType;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::ROW_ID;
use goose_iceberg_spec::UPDATED_ID;
use goose_iceberg_spec::decimal_type;
use goose_iceberg_spec::fixed_width;
use parquet::arrow::ArrowWriter;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
pub use visibility::*;
pub use writer::*;

fn data_type(ty: &IcebergType) -> Result<DataType> {
    let ty = ty
        .as_primitive()
        .with_context(|| format!("nested {ty} projection is unsupported"))?;
    use DataType::*;
    Ok(match ty {
        "long" => Int64,
        "int" => Int32,
        "double" => Float64,
        "float" => Float32,
        "string" => Utf8,
        "boolean" => Boolean,
        "binary" => Binary,
        "uuid" => FixedSizeBinary(16),
        "date" => Date32,
        "time" => Time64(TimeUnit::Microsecond),
        "timestamp" => Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" => Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        "timestamp_ns" => Timestamp(TimeUnit::Nanosecond, None),
        "timestamptz_ns" => Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        _ => {
            if let Some(n) = fixed_width(ty) {
                FixedSizeBinary(n.try_into()?)
            } else if let Some((p, s)) = decimal_type(ty) {
                Decimal128(p, s)
            } else {
                bail!("unsupported type {ty}")
            }
        }
    })
}

pub fn arrow_schema(fields: &[Field]) -> Result<Arc<Schema>> {
    let mut ids = BTreeSet::new();
    let fields = fields
        .iter()
        .map(|f| {
            ensure!(f.id > 0 && ids.insert(f.id), "invalid projection");
            let mut field = ArrowField::new(&f.name, data_type(&f.ty)?, !f.required).with_metadata(
                std::collections::HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    f.id.to_string(),
                )]),
            );
            if f.ty == "uuid" {
                field.try_with_extension_type(arrow_schema::extension::Uuid)?;
            }
            Ok(field)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

pub fn lineage_fields() -> [Field; 2] {
    [
        Field::new(ROW_ID, "_row_id", "long", false),
        Field::new(UPDATED_ID, "_last_updated_sequence_number", "long", false),
    ]
}

pub fn write_parquet(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut ids = BTreeSet::new();
    for f in batch.schema().fields() {
        let id = f
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .context("missing Parquet field ID")?
            .parse::<i32>()?;
        ensure!(id > 0 && ids.insert(id), "invalid Parquet field ID");
    }
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
    writer.write(batch)?;
    Ok(writer.into_inner()?)
}

fn fill(field: &Field, value: &Literal, n: usize) -> Result<ArrayRef> {
    Ok(match value {
        Literal::Null => {
            ensure!(!field.required, "missing required field {}", field.id);
            new_null_array(&data_type(&field.ty)?, n)
        }
        Literal::Boolean(v) => Arc::new(BooleanArray::from(vec![*v; n])),
        Literal::Long(v) => Arc::new(Int64Array::from(vec![*v; n])),
        Literal::Int(v) => Arc::new(Int32Array::from(vec![*v; n])),
        Literal::Float(v) => Arc::new(Float32Array::from(vec![*v; n])),
        Literal::Double(v) => Arc::new(Float64Array::from(vec![*v; n])),
        Literal::String(v) => Arc::new(StringArray::from(vec![v.as_str(); n])),
        Literal::Binary(v) => Arc::new(BinaryArray::from(vec![v.as_slice(); n])),
        Literal::Uuid(v) => Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::repeat_n(
            v, n,
        ))?),
        Literal::Fixed(v) => Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::repeat_n(
            v.as_slice(),
            n,
        ))?),
        Literal::Date(v) => Arc::new(Date32Array::from(vec![*v; n])),
        Literal::Time(v) => Arc::new(Time64MicrosecondArray::from(vec![*v; n])),
        Literal::Timestamp(v) => Arc::new(
            TimestampMicrosecondArray::from(vec![*v; n])
                .with_timezone_opt((field.ty == "timestamptz").then_some("UTC")),
        ),
        Literal::TimestampNanos(v) => Arc::new(
            TimestampNanosecondArray::from(vec![*v; n])
                .with_timezone_opt((field.ty == "timestamptz_ns").then_some("UTC")),
        ),
        Literal::Decimal(v) => {
            let (p, s) = decimal_type(field.ty.as_str()).context("invalid decimal")?;
            Arc::new(Decimal128Array::from(vec![*v; n]).with_precision_and_scale(p, s)?)
        }
    })
}

fn lineage(
    file: &Entry,
    id: i32,
    column: Option<&ArrayRef>,
    base: u64,
    n: usize,
) -> Result<ArrayRef> {
    if file.pre_upgrade && file.first_row.is_none() {
        return Ok(new_null_array(&DataType::Int64, n));
    }
    let values = column
        .map(|a| {
            a.as_any()
                .downcast_ref::<Int64Array>()
                .context("invalid lineage type")
        })
        .transpose()?;
    let mut output = Vec::with_capacity(n);
    for i in 0..n {
        let value = if let Some(values) = values
            && values.is_valid(i)
        {
            values.value(i)
        } else if id == ROW_ID {
            file.first_row
                .context("missing row allocation")?
                .checked_add(base + i as u64)
                .context("row ID overflow")?
                .try_into()?
        } else {
            file.sequence.try_into()?
        };
        ensure!(value >= 0, "negative lineage");
        output.push(value)
    }
    Ok(Arc::new(Int64Array::from(output)))
}

/// Validate footer, physical IDs and types even for zero-row files. Read all
/// batches so corrupt pages cannot pass validation behind a delete mask.
pub fn read_parquet(bytes: Bytes, file: &Entry, fields: &[Field]) -> Result<Vec<RecordBatch>> {
    read_batches(bytes, file, fields, true)
}

fn read_batches(
    bytes: Bytes,
    file: &Entry,
    fields: &[Field],
    project: bool,
) -> Result<Vec<RecordBatch>> {
    ensure!(
        bytes.len() as u64 == file.size && bytes.starts_with(b"PAR1") && bytes.ends_with(b"PAR1"),
        "invalid Parquet size or envelope"
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    ensure!(
        reader.metadata().file_metadata().num_rows() == i64::try_from(file.count)?,
        "wrong record count"
    );
    let mut indices = BTreeMap::new();
    for (i, f) in reader
        .parquet_schema()
        .root_schema()
        .get_fields()
        .iter()
        .enumerate()
    {
        let info = f.get_basic_info();
        ensure!(
            info.has_id() && info.id() > 0 && indices.insert(info.id(), i).is_none(),
            "missing or duplicate physical field ID"
        );
    }
    let schema = arrow_schema(fields)?;
    let mut defaults = BTreeMap::new();
    let mut roots = Vec::new();
    for (field, target) in fields.iter().zip(schema.fields()) {
        if matches!(field.id, ROW_ID | UPDATED_ID) {
            ensure!(
                file.first_row.is_some() || file.pre_upgrade,
                "missing row allocation"
            );
        }
        if let Some(&i) = indices.get(&field.id) {
            roots.push(i);
            let actual = reader.schema().field(i).data_type();
            ensure!(
                actual == target.data_type()
                    || matches!((actual,target.data_type()),
                        (DataType::Decimal128(p,s),DataType::Decimal128(q,t)) if p <= q && s == t)
                    || matches!(
                        (actual, target.data_type()),
                        (DataType::Int32, DataType::Int64) | (DataType::Float32, DataType::Float64)
                    ) && !matches!(field.id, ROW_ID | UPDATED_ID | goose_iceberg_spec::POS_ID),
                "wrong physical type for {}",
                field.id
            )
        } else if file.content != 0 {
            bail!("missing delete field {}", field.id)
        } else if !matches!(field.id, ROW_ID | UPDATED_ID) {
            let value = field.default_literal()?;
            ensure!(
                !field.required || value != Literal::Null,
                "missing required field {}",
                field.id
            );
            defaults.insert(field.id, value);
        }
    }
    let reader = if project {
        // Parquet emits projected roots in physical order, independent of request order.
        roots.sort_unstable();
        indices.retain(|_, index| {
            if let Ok(projected) = roots.binary_search(index) {
                *index = projected;
                true
            } else {
                false
            }
        });
        let mask = ProjectionMask::roots(reader.parquet_schema(), roots);
        reader.with_projection(mask)
    } else {
        reader
    };
    let mut base = 0;
    let mut output = Vec::new();
    for batch in reader.build()? {
        let batch = batch?;
        let n = batch.num_rows();
        let mut arrays = Vec::new();
        for f in fields {
            let column = indices.get(&f.id).map(|i| batch.column(*i));
            let array: ArrayRef = if matches!(f.id, ROW_ID | UPDATED_ID) {
                lineage(file, f.id, column, base, n)?
            } else if let Some(a) = column {
                ensure!(
                    !f.required || a.null_count() == 0,
                    "null in required field {}",
                    f.id
                );
                match (a.data_type(), f.ty.as_str()) {
                    (DataType::Int32, "long") => Arc::new(Int64Array::from_iter(
                        a.as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap()
                            .iter()
                            .map(|v| v.map(i64::from)),
                    )),
                    (DataType::Float32, "double") => Arc::new(Float64Array::from_iter(
                        a.as_any()
                            .downcast_ref::<Float32Array>()
                            .unwrap()
                            .iter()
                            .map(|v| v.map(f64::from)),
                    )),
                    (DataType::Decimal128(..), ty) => {
                        let (p, s) = decimal_type(ty).context("invalid decimal")?;
                        Arc::new(
                            a.as_any()
                                .downcast_ref::<Decimal128Array>()
                                .unwrap()
                                .clone()
                                .with_precision_and_scale(p, s)?,
                        )
                    }
                    _ => a.clone(),
                }
            } else {
                fill(f, &defaults[&f.id], n)?
            };
            arrays.push(array)
        }
        output.push(RecordBatch::try_new_with_options(
            schema.clone(),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )?);
        base += n as u64;
    }
    ensure!(base == file.count, "incomplete Parquet file");
    Ok(output)
}
pub fn validate_readability(bytes: Bytes, file: &Entry, fields: &[Field]) -> Result<()> {
    read_batches(bytes, file, fields, false).map(drop)
}

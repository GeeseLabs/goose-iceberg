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

//! Flat Iceberg writers with field-ID projection and untruncated Iceberg metrics.
use std::cmp::Ordering;

use goose_iceberg_spec::encode_bound;
use goose_iceberg_spec::puffin::Roaring64Bitmap;
use goose_iceberg_spec::puffin::{self};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use super::*;

#[derive(Clone, Copy, Debug, Default)]
pub enum ParquetCompression {
    #[default]
    Zstd,
    Snappy,
    Uncompressed,
}

#[derive(Debug)]
pub struct WrittenParquet {
    pub bytes: Vec<u8>,
    pub record_count: u64,
    pub file_size_in_bytes: u64,
    pub value_counts: BTreeMap<i32, u64>,
    pub nan_value_counts: BTreeMap<i32, u64>,
    pub null_value_counts: BTreeMap<i32, u64>,
    /// Iceberg single-value binary encoding. All-null and all-NaN columns have no bounds.
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
}

fn extrema<T: Copy>(
    mut values: impl Iterator<Item = T>,
    cmp: impl Fn(&T, &T) -> Ordering,
    literal: impl Fn(T) -> Literal,
) -> Option<(Literal, Literal)> {
    let mut min = values.next()?;
    let mut max = min;
    for v in values {
        if cmp(&v, &min).is_lt() {
            min = v;
        }
        if cmp(&v, &max).is_gt() {
            max = v;
        }
    }
    Some((literal(min), literal(max)))
}

// Compare before encoding. Little-endian bounds cannot be ordered as bytes.
fn compare(a: &Literal, b: &Literal) -> Ordering {
    use Literal::*;
    match (a, b) {
        (Boolean(x), Boolean(y)) => x.cmp(y),
        (Int(x), Int(y)) => x.cmp(y),
        (Long(x), Long(y)) => x.cmp(y),
        (Decimal(x), Decimal(y)) => x.cmp(y),
        (Float(x), Float(y)) => x.total_cmp(y),
        (Double(x), Double(y)) => x.total_cmp(y),
        (Binary(x), Binary(y)) => x.cmp(y),
        _ => unreachable!("column type checked during projection"),
    }
}

#[derive(Default)]
struct Metrics {
    rows: u64,
    nulls: u64,
    nans: u64,
    bounds: Option<(Literal, Literal)>,
}

impl Metrics {
    fn update(&mut self, column: &ArrayRef) -> Result<()> {
        self.rows += column.len() as u64;
        self.nulls += column.null_count() as u64;
        macro_rules! values {
            ($array:ty) => {
                column
                    .as_any()
                    .downcast_ref::<$array>()
                    .context("unexpected array implementation")?
                    .iter()
                    .flatten()
            };
        }
        macro_rules! floats {
            ($array:ty) => {
                values!($array).filter(|v| {
                    self.nans += u64::from(v.is_nan());
                    !v.is_nan()
                })
            };
        }
        let bytes = |v: &[u8]| Literal::Binary(v.to_vec());
        let batch = match column.data_type() {
            DataType::Boolean => extrema(values!(BooleanArray), Ord::cmp, Literal::Boolean),
            DataType::Int32 => extrema(values!(Int32Array), Ord::cmp, Literal::Int),
            DataType::Int64 => extrema(values!(Int64Array), Ord::cmp, Literal::Long),
            DataType::Date32 => extrema(values!(Date32Array), Ord::cmp, Literal::Int),
            DataType::Time64(_) => {
                extrema(values!(Time64MicrosecondArray), Ord::cmp, Literal::Long)
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                extrema(values!(TimestampNanosecondArray), Ord::cmp, Literal::Long)
            }
            DataType::Timestamp(..) => {
                extrema(values!(TimestampMicrosecondArray), Ord::cmp, Literal::Long)
            }
            DataType::Decimal128(..) => {
                extrema(values!(Decimal128Array), Ord::cmp, Literal::Decimal)
            }
            DataType::Float32 => extrema(floats!(Float32Array), f32::total_cmp, Literal::Float),
            DataType::Float64 => extrema(floats!(Float64Array), f64::total_cmp, Literal::Double),
            DataType::Utf8 => extrema(values!(StringArray).map(str::as_bytes), Ord::cmp, bytes),
            DataType::Binary => extrema(values!(BinaryArray), Ord::cmp, bytes),
            DataType::FixedSizeBinary(_) => extrema(values!(FixedSizeBinaryArray), Ord::cmp, bytes),
            _ => bail!("unsupported Iceberg type"),
        };
        if let Some((lo, hi)) = batch {
            if let Some((min, max)) = &mut self.bounds {
                if compare(&lo, min).is_lt() {
                    *min = lo;
                }
                if compare(&hi, max).is_gt() {
                    *max = hi;
                }
            } else {
                self.bounds = Some((lo, hi));
            }
        }
        Ok(())
    }
}

// Accept an ID-annotated batch (renames allowed) or unannotated fields
// identified by exact names. Never infer a column's identity by position.
fn project(
    fields: &[Field],
    selected: &[Field],
    schema: Arc<Schema>,
    batch: &RecordBatch,
) -> Result<RecordBatch> {
    let mut columns = BTreeMap::new();
    for (input, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let field = if let Some(id) = input.metadata().get(PARQUET_FIELD_ID_META_KEY) {
            let id = id.parse::<i32>()?;
            fields.iter().find(|f| f.id == id)
        } else {
            fields.iter().find(|f| &f.name == input.name())
        }
        .context("unknown input column")?;
        ensure!(
            columns.insert(field.id, column.clone()).is_none(),
            "duplicate input field"
        );
        ensure!(
            &data_type(&field.ty)? == column.data_type(),
            "wrong type for field {}",
            field.id
        );
        if let DataType::Decimal128(p, _) = column.data_type() {
            column
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .context("expected decimal")?
                .validate_decimal_precision(*p)?;
        }
    }
    let arrays = selected
        .iter()
        .map(|f| {
            let array = columns.remove(&f.id).context("missing input field")?;
            ensure!(
                !f.required || array.null_count() == 0,
                "null in required field {}",
                f.id
            );
            Ok(array)
        })
        .collect::<Result<_>>()?;
    Ok(RecordBatch::try_new(schema, arrays)?)
}

fn write(
    fields: &[Field],
    selected: &[Field],
    batches: &[RecordBatch],
    compression: ParquetCompression,
) -> Result<WrittenParquet> {
    let mut names = BTreeSet::new();
    let mut ids = BTreeSet::new();
    ensure!(
        !selected.is_empty()
            && fields.iter().all(|f| f.id > 0
                && ids.insert(f.id)
                && !f.name.is_empty()
                && names.insert(&f.name)),
        "empty or ambiguous schema"
    );
    let schema = arrow_schema(selected)?;
    let codec = match compression {
        ParquetCompression::Zstd => Compression::ZSTD(Default::default()),
        ParquetCompression::Snappy => Compression::SNAPPY,
        ParquetCompression::Uncompressed => Compression::UNCOMPRESSED,
    };
    let props = WriterProperties::builder().set_compression(codec).build();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props))?;
    let mut metrics = selected
        .iter()
        .map(|_| Metrics::default())
        .collect::<Vec<_>>();
    let mut record_count = 0u64;
    for batch in batches {
        let batch = project(fields, selected, schema.clone(), batch)?;
        record_count = record_count
            .checked_add(batch.num_rows() as u64)
            .context("row count overflow")?;
        for (stats, column) in metrics.iter_mut().zip(batch.columns()) {
            stats.update(column)?;
        }
        writer.write(&batch)?;
    }
    let bytes = writer.into_inner()?;
    let mut value_counts = BTreeMap::new();
    let mut nan_value_counts = BTreeMap::new();
    let mut null_value_counts = BTreeMap::new();
    let mut lower_bounds = BTreeMap::new();
    let mut upper_bounds = BTreeMap::new();
    for (f, stats) in selected.iter().zip(metrics) {
        value_counts.insert(f.id, stats.rows);
        null_value_counts.insert(f.id, stats.nulls);
        if matches!(f.ty.as_primitive(), Some("float" | "double")) {
            nan_value_counts.insert(f.id, stats.nans);
        }
        if let Some((lo, hi)) = stats.bounds {
            lower_bounds.insert(f.id, encode_bound(&lo).context("null lower bound")?);
            upper_bounds.insert(f.id, encode_bound(&hi).context("null upper bound")?);
        }
    }
    Ok(WrittenParquet {
        file_size_in_bytes: bytes.len() as u64,
        bytes,
        record_count,
        value_counts,
        nan_value_counts,
        null_value_counts,
        lower_bounds,
        upper_bounds,
    })
}

pub fn write_data_file(
    fields: &[Field],
    batches: &[RecordBatch],
    compression: ParquetCompression,
) -> Result<WrittenParquet> {
    write(fields, fields, batches, compression)
}

/// Accept full rows or projected delete keys. Emit only the requested IDs in order.
pub fn write_equality_deletes(
    fields: &[Field],
    delete_field_ids: &[i32],
    batches: &[RecordBatch],
) -> Result<WrittenParquet> {
    let selected = delete_field_ids
        .iter()
        .map(|id| {
            let f = fields
                .iter()
                .find(|f| f.id == *id)
                .context("unknown equality field")?;
            ensure!(
                f.ty.as_primitive()
                    .is_some_and(|ty| !matches!(ty, "float" | "double" | "unknown" | "variant")),
                "invalid nested or floating-point equality key"
            );
            Ok(f.clone())
        })
        .collect::<Result<Vec<_>>>()?;
    write(fields, &selected, batches, ParquetCompression::Zstd)
}

#[derive(Debug)]
pub struct WrittenPuffin {
    pub bytes: Vec<u8>,
    pub file_size_in_bytes: u64,
    pub offset: u64,
    pub length: u64,
    pub cardinality: u64,
    /// Fill in path and partition information when staging. Snapshot and
    /// sequence belong to the manifest entry. The DV footer uses -1 for both.
    pub entry: Entry,
}

pub fn write_puffin_dv_for_file(
    referenced_data_file: &str,
    positions: &Roaring64Bitmap,
    snapshot_id: i64,
    sequence_number: i64,
) -> Result<WrittenPuffin> {
    ensure!(
        snapshot_id > 0 && sequence_number > 0 && !positions.is_empty(),
        "invalid DV descriptor"
    );
    let bytes =
        puffin::write_puffin(&[(referenced_data_file.to_owned(), positions.clone())].into())?;
    let blob = puffin::puffin_blobs(&bytes)?
        .pop()
        .context("missing DV blob")?;
    let offset = blob.offset as u64;
    let length = blob.length as u64;
    let cardinality = positions.len();
    let file_size_in_bytes = bytes.len() as u64;
    let entry = Entry {
        content: 1,
        count: cardinality,
        size: file_size_in_bytes,
        snapshot: snapshot_id,
        sequence: sequence_number as u64,
        file_sequence: sequence_number as u64,
        reference: Some(referenced_data_file.to_owned()),
        offset: Some(offset),
        length: Some(length),
        ..Entry::default()
    };
    Ok(WrittenPuffin {
        bytes,
        file_size_in_bytes,
        offset,
        length,
        cardinality,
        entry,
    })
}

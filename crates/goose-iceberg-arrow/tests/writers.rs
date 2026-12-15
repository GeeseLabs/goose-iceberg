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

use std::sync::Arc;

use anyhow::Result;
use arrow_array::Decimal128Array;
use arrow_array::FixedSizeBinaryArray;
use arrow_array::Float64Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use bytes::Bytes;
use goose_iceberg_arrow::ParquetCompression;
use goose_iceberg_arrow::arrow_schema;
use goose_iceberg_arrow::write_data_file;
use goose_iceberg_arrow::write_equality_deletes;
use goose_iceberg_arrow::write_puffin_dv_for_file;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::puffin;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::basic::LogicalType;

#[test]
fn metrics_and_physical_schema() -> Result<()> {
    let fields = [
        Field::new(7, "key", "long", false),
        Field::new(3, "label", "string", false),
        Field::new(4, "float", "double", true),
        Field::new(8, "cost", "decimal(10,2)", true),
        Field::new(9, "id", "uuid", true),
        Field::new(10, "missing", "long", false),
    ];
    let schema = arrow_schema(&fields)?;
    let make = |k, f, d| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(k), None])),
                Arc::new(StringArray::from(vec!["z", "é"])),
                Arc::new(Float64Array::from(vec![f, f64::NAN])),
                Arc::new(Decimal128Array::from(vec![d, 0]).with_precision_and_scale(10, 2)?),
                Arc::new(FixedSizeBinaryArray::try_from_iter(
                    [[0u8; 16], [255; 16]].into_iter(),
                )?),
                Arc::new(Int64Array::from(vec![None, None])),
            ],
        )
    };
    let batches = [make(256, 0.0, 128)?, make(-1, -0.0, -129)?];
    for codec in [
        ParquetCompression::Snappy,
        ParquetCompression::Zstd,
        ParquetCompression::Uncompressed,
    ] {
        let w = write_data_file(&fields, &batches, codec)?;
        assert_eq!(w.file_size_in_bytes, w.bytes.len() as u64);
        assert_eq!(w.record_count, 4);
        assert_eq!(w.null_value_counts[&7], 2);
        assert_eq!(w.null_value_counts[&10], 4);
        assert!(!w.lower_bounds.contains_key(&10));
        assert_eq!(w.lower_bounds[&7], (-1i64).to_le_bytes());
        assert_eq!(w.upper_bounds[&7], 256i64.to_le_bytes());
        assert_eq!(w.upper_bounds[&3], "é".as_bytes());
        assert_eq!(w.lower_bounds[&4], (-0.0f64).to_le_bytes());
        assert_eq!(w.upper_bounds[&4], 0.0f64.to_le_bytes());
        assert_eq!(w.lower_bounds[&8], [255, 127]);
        assert_eq!(w.upper_bounds[&8], [0, 128]);
        assert_eq!(w.upper_bounds[&9], [255; 16]);
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(w.bytes))?;
        for (column, f) in reader.parquet_schema().columns().iter().zip(&fields) {
            assert_eq!(column.self_type().get_basic_info().id(), f.id);
        }
        assert_eq!(
            reader.parquet_schema().columns()[4].logical_type_ref(),
            Some(&LogicalType::Uuid)
        );
        let actual = reader.metadata().row_group(0).column(0).compression();
        assert!(matches!(
            (codec, actual),
            (ParquetCompression::Snappy, Compression::SNAPPY)
                | (ParquetCompression::Zstd, Compression::ZSTD(_))
                | (ParquetCompression::Uncompressed, Compression::UNCOMPRESSED)
        ));
    }
    let keys = write_equality_deletes(&fields, &[3, 7], &batches)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(keys.bytes))?;
    assert_eq!(
        reader
            .parquet_schema()
            .columns()
            .iter()
            .map(|c| c.self_type().get_basic_info().id())
            .collect::<Vec<_>>(),
        [3, 7]
    );
    for ids in [&[][..], &[7, 7], &[4], &[99]] {
        assert!(write_equality_deletes(&fields, ids, &batches).is_err());
    }
    let mut required = fields.clone();
    required[0].required = true;
    assert!(write_data_file(&required, &batches, ParquetCompression::Snappy).is_err());
    let mut unknown = fields.clone();
    unknown[0].id = 42;
    assert!(write_data_file(&unknown, &batches, ParquetCompression::Snappy).is_err());
    Ok(())
}

#[test]
fn dv_entry_and_footer_agree() -> Result<()> {
    let target = "s3://lake/data/a//b";
    let positions = [1, 5, 1u64 << 33].into_iter().collect();
    let dv = write_puffin_dv_for_file(target, &positions, 34, 7)?;
    assert_eq!(dv.entry.snapshot, 34);
    assert_eq!(dv.entry.file_sequence, 7);
    assert_eq!(dv.entry.count, 3);
    assert_eq!(dv.entry.size, dv.bytes.len() as u64);
    assert_eq!(
        puffin::checked_vector(&dv.bytes, target, dv.offset, dv.length, dv.cardinality)?,
        positions
    );
    assert!(write_puffin_dv_for_file("", &positions, 34, 7).is_err());
    Ok(())
}

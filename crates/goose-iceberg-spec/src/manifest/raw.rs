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

//! Standalone sans-IO Avro OCF codecs for Iceberg v1/v2/v3 manifest lists and manifests.
//!
//! Unlike the high-level [`super::decode`] / [`super::encode_manifest`] API (which validates
//! against a v2/v3 [`crate::TableMetadata`]), these codecs operate directly on raw Avro records
//! so callers with v1 tables, nested/variant schemas, or custom data file formats (e.g. `"GOOSE"`)
//! can share one hardened Avro OCF implementation.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use apache_avro::Schema;
use apache_avro::schema::ResolvedSchema;
use apache_avro::types::Value as Datum;
use serde_json::Value;
use serde_json::json;

use super::Avro;
use super::Container;
use super::PartitionFieldSummary;
use super::field;
use super::opt;
use super::record;
use super::stats;
use crate::error::Context;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::SpecErrorKind;
use crate::error::bail;
use crate::error::ensure;

const RAW_SYNC_MARKER: [u8; 16] = *b"GOOSEICEBERGRAW!";

/// Raw manifest-list entry preserving optional v1 counters distinctly from explicit values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawManifestListEntry {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    pub content: i32,
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files_count: Option<i32>,
    pub existing_files_count: Option<i32>,
    pub deleted_files_count: Option<i32>,
    pub added_rows_count: Option<i64>,
    pub existing_rows_count: Option<i64>,
    pub deleted_rows_count: Option<i64>,
    pub partitions: Option<Vec<PartitionFieldSummary>>,
    pub first_row_id: Option<i64>,
}

/// Avro schema descriptor for a single field inside `data_file.partition`.
#[derive(Clone, Debug, PartialEq)]
pub struct RawPartitionFieldSpec {
    pub avro_name: String,
    pub field_id: i32,
    pub avro_type: Value,
}

/// Typed partition value stored in `data_file.partition`.
#[derive(Clone, Debug, PartialEq)]
pub enum RawPartitionValue {
    Null,
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(String),
    Bytes(Vec<u8>),
    Fixed(Vec<u8>),
    Date(i32),
    TimestampMicros(i64),
    TimeMicros(i64),
    Uuid([u8; 16]),
    Decimal {
        bytes: Vec<u8>,
        precision: u8,
        scale: i8,
    },
}

/// Raw `data_file` record inside an Iceberg manifest entry.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RawDataFile {
    pub content: i32,
    pub file_path: String,
    pub file_format: String,
    pub partition: Vec<(String, RawPartitionValue)>,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub column_sizes: BTreeMap<i32, i64>,
    pub value_counts: BTreeMap<i32, i64>,
    pub null_value_counts: BTreeMap<i32, i64>,
    pub nan_value_counts: BTreeMap<i32, i64>,
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
    pub split_offsets: Vec<i64>,
    pub equality_ids: Vec<i32>,
    pub sort_order_id: Option<i32>,
    pub referenced_data_file: Option<String>,
    pub content_offset: Option<i64>,
    pub content_size_in_bytes: Option<i64>,
}

/// Raw Iceberg manifest entry (`status`, sequence/snapshot metadata, `data_file`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RawManifestEntry {
    pub status: i32,
    pub snapshot_id: Option<i64>,
    pub sequence_number: Option<i64>,
    pub file_sequence_number: Option<i64>,
    pub first_row_id: Option<i64>,
    pub data_file: RawDataFile,
}

/// Parsed Avro OCF header metadata and partition-field schema attributes for a manifest file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawManifestHeader {
    pub metadata: BTreeMap<String, Vec<u8>>,
    /// Maps Iceberg partition `field-id` to its Avro field name inside `data_file.partition`.
    pub partition_field_ids: BTreeMap<i32, String>,
    /// Maps Avro field name inside `data_file.partition` to `(precision, scale)` for decimal
    /// fields.
    pub partition_decimals: BTreeMap<String, (u8, i8)>,
}

fn raw_manifest_list_schema(format_version: u8) -> Value {
    let mut fields = vec![
        field(500, "manifest_path", "string"),
        field(501, "manifest_length", "long"),
        field(502, "partition_spec_id", "int"),
        field(517, "content", "int"),
        field(515, "sequence_number", "long"),
        field(516, "min_sequence_number", "long"),
        field(503, "added_snapshot_id", "long"),
        field(504, "added_files_count", "int"),
        field(505, "existing_files_count", "int"),
        field(506, "deleted_files_count", "int"),
        field(512, "added_rows_count", "long"),
        field(513, "existing_rows_count", "long"),
        field(514, "deleted_rows_count", "long"),
        stats::list_partitions_field(),
        opt(519, "key_metadata", "bytes"),
    ];
    if format_version >= 3 {
        fields.push(opt(520, "first_row_id", "long"));
    }
    record("manifest_file", fields)
}

fn raw_manifest_entry_schema(
    partition_fields: &[RawPartitionFieldSpec],
    format_version: u8,
) -> Value {
    let part_schema_fields: Vec<Value> = partition_fields
        .iter()
        .map(|pf| {
            json!({
                "field-id": pf.field_id,
                "name": pf.avro_name,
                "type": ["null", pf.avro_type],
                "default": null,
            })
        })
        .collect();
    let mut df_fields = vec![
        field(134, "content", "int"),
        field(100, "file_path", "string"),
        field(101, "file_format", "string"),
        json!({"field-id": 102, "name": "partition", "type": record("r102", part_schema_fields)}),
        field(103, "record_count", "long"),
        field(104, "file_size_in_bytes", "long"),
    ];
    df_fields.extend(stats::entry_stats_fields());
    df_fields.extend([
        opt(131, "key_metadata", "bytes"),
        json!({
            "field-id": 132,
            "name": "split_offsets",
            "type": ["null", {"type": "array", "element-id": 133, "items": "long"}],
            "default": null,
        }),
        json!({
            "field-id": 135,
            "name": "equality_ids",
            "type": ["null", {"type": "array", "element-id": 136, "items": "int"}],
            "default": null,
        }),
        opt(140, "sort_order_id", "int"),
    ]);
    if format_version >= 3 {
        df_fields.extend([
            opt(142, "first_row_id", "long"),
            opt(143, "referenced_data_file", "string"),
            opt(144, "content_offset", "long"),
            opt(145, "content_size_in_bytes", "long"),
        ]);
    } else {
        df_fields.push(opt(143, "referenced_data_file", "string"));
    }
    record(
        "manifest_entry",
        vec![
            field(0, "status", "int"),
            opt(1, "snapshot_id", "long"),
            opt(3, "sequence_number", "long"),
            opt(4, "file_sequence_number", "long"),
            json!({"field-id": 2, "name": "data_file", "type": record("r2", df_fields)}),
        ],
    )
}

fn write_opt_i64(body: &mut Avro, v: Option<i64>) {
    body.long(u64::from(v.is_some()));
    if let Some(n) = v {
        body.long(n as u64);
    }
}

fn write_opt_i32(body: &mut Avro, v: Option<i32>) {
    body.long(u64::from(v.is_some()));
    if let Some(n) = v {
        body.long(i64::from(n) as u64);
    }
}

fn write_opt_str(body: &mut Avro, v: Option<&str>) {
    body.long(u64::from(v.is_some()));
    if let Some(s) = v {
        body.string(s);
    }
}

fn write_opt_bytes(body: &mut Avro, v: Option<&[u8]>) {
    body.long(u64::from(v.is_some()));
    if let Some(b) = v {
        body.bytes(b);
    }
}

fn write_i64_map_opt(body: &mut Avro, map: &BTreeMap<i32, i64>) {
    body.long(u64::from(!map.is_empty()));
    if !map.is_empty() {
        body.long(map.len() as u64);
        for (&k, &v) in map {
            body.long(i64::from(k) as u64);
            body.long(v as u64);
        }
        body.long(0);
    }
}

fn write_bytes_map_opt(body: &mut Avro, map: &BTreeMap<i32, Vec<u8>>) {
    body.long(u64::from(!map.is_empty()));
    if !map.is_empty() {
        body.long(map.len() as u64);
        for (&k, v) in map {
            body.long(i64::from(k) as u64);
            body.bytes(v);
        }
        body.long(0);
    }
}

fn write_i64_array_opt(body: &mut Avro, values: &[i64]) {
    body.long(u64::from(!values.is_empty()));
    if !values.is_empty() {
        body.long(values.len() as u64);
        for &v in values {
            body.long(v as u64);
        }
        body.long(0);
    }
}

fn write_i32_array_opt(body: &mut Avro, values: &[i32]) {
    body.long(u64::from(!values.is_empty()));
    if !values.is_empty() {
        body.long(values.len() as u64);
        for &v in values {
            body.long(i64::from(v) as u64);
        }
        body.long(0);
    }
}

fn write_partition_value(body: &mut Avro, value: &RawPartitionValue) {
    match value {
        RawPartitionValue::Null => body.long(0),
        RawPartitionValue::Boolean(b) => {
            body.long(1);
            body.bool(*b);
        }
        RawPartitionValue::Int(v) | RawPartitionValue::Date(v) => {
            body.long(1);
            body.long(i64::from(*v) as u64);
        }
        RawPartitionValue::Long(v)
        | RawPartitionValue::TimestampMicros(v)
        | RawPartitionValue::TimeMicros(v) => {
            body.long(1);
            body.long(*v as u64);
        }
        RawPartitionValue::Float(v) => {
            body.long(1);
            body.0.extend(v.to_le_bytes());
        }
        RawPartitionValue::Double(v) => {
            body.long(1);
            body.0.extend(v.to_le_bytes());
        }
        RawPartitionValue::String(s) => {
            body.long(1);
            body.string(s);
        }
        RawPartitionValue::Bytes(b) | RawPartitionValue::Decimal { bytes: b, .. } => {
            body.long(1);
            body.bytes(b);
        }
        RawPartitionValue::Fixed(b) => {
            body.long(1);
            body.0.extend(b);
        }
        RawPartitionValue::Uuid(u) => {
            body.long(1);
            body.0.extend(u);
        }
    }
}

/// Encodes an Iceberg manifest list as a Deflate-compressed Avro OCF byte buffer.
pub fn encode_manifest_list(
    entries: &[RawManifestListEntry],
    format_version: u8,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
) -> Result<Vec<u8>> {
    let mut blocks = Avro::default();
    let mut block_count = 0u64;
    let mut body = Avro::default();
    for e in entries {
        let added_files = e
            .added_files_count
            .context("missing added_files_count in output manifest list")?;
        let existing_files = e
            .existing_files_count
            .context("missing existing_files_count in output manifest list")?;
        let deleted_files = e
            .deleted_files_count
            .context("missing deleted_files_count in output manifest list")?;
        let added_rows = e
            .added_rows_count
            .context("missing added_rows_count in output manifest list")?;
        let existing_rows = e
            .existing_rows_count
            .context("missing existing_rows_count in output manifest list")?;
        let deleted_rows = e
            .deleted_rows_count
            .context("missing deleted_rows_count in output manifest list")?;
        ensure!(
            added_files >= 0
                && existing_files >= 0
                && deleted_files >= 0
                && added_rows >= 0
                && existing_rows >= 0
                && deleted_rows >= 0,
            "unresolved negative manifest count in output manifest list"
        );
        body.string(&e.manifest_path);
        body.long(e.manifest_length as u64);
        body.long(i64::from(e.partition_spec_id) as u64);
        body.long(i64::from(e.content) as u64);
        body.long(e.sequence_number as u64);
        body.long(e.min_sequence_number as u64);
        body.long(e.added_snapshot_id as u64);
        body.long(i64::from(added_files) as u64);
        body.long(i64::from(existing_files) as u64);
        body.long(i64::from(deleted_files) as u64);
        body.long(added_rows as u64);
        body.long(existing_rows as u64);
        body.long(deleted_rows as u64);
        match &e.partitions {
            None => body.long(0),
            Some(summaries) => {
                body.long(1);
                if !summaries.is_empty() {
                    body.long(summaries.len() as u64);
                    for s in summaries {
                        body.bool(s.contains_null);
                        body.long(u64::from(s.contains_nan.is_some()));
                        if let Some(v) = s.contains_nan {
                            body.bool(v);
                        }
                        write_opt_bytes(&mut body, s.lower_bound.as_deref());
                        write_opt_bytes(&mut body, s.upper_bound.as_deref());
                    }
                }
                body.long(0);
            }
        }
        // key_metadata = null
        body.long(0);
        if format_version >= 3 {
            write_opt_i64(&mut body, e.first_row_id);
        }
        block_count += 1;
        if block_count == 4096 || body.0.len() >= 8 << 20 {
            blocks.append_deflate(&mut body, block_count, RAW_SYNC_MARKER)?;
            block_count = 0;
        }
    }
    blocks.append_deflate(&mut body, block_count, RAW_SYNC_MARKER)?;
    let metadata = [
        ("avro.codec", "deflate".to_owned()),
        ("snapshot-id", snapshot_id.to_string()),
        (
            "parent-snapshot-id",
            parent_snapshot_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| "null".to_owned()),
        ),
        ("sequence-number", sequence_number.to_string()),
        ("format-version", format_version.to_string()),
    ];
    let mut data = Avro::default().file(
        raw_manifest_list_schema(format_version),
        &metadata,
        0,
        RAW_SYNC_MARKER,
    );
    data.extend(blocks.0);
    Ok(data)
}

/// Decodes a v1/v2/v3 Iceberg manifest list Avro OCF byte buffer.
pub fn decode_manifest_list(bytes: &[u8]) -> Result<Vec<RawManifestListEntry>> {
    let container = Container::open(bytes)?;
    let schema = Schema::parse_str(container.header("avro.schema")?)?;
    let records = container.decode_blocks(&schema)?;
    let mut out = Vec::with_capacity(records.len());
    for record in records {
        let fields = record_fields(&record, "manifest list entry")?;
        let partitions = match fields.get("partitions").map(unwrap_union) {
            Some(Datum::Array(items)) => {
                let mut summaries = Vec::with_capacity(items.len());
                for item in items {
                    let sfields = record_fields(item, "partition summary")?;
                    let contains_null = match sfields.get("contains_null").map(unwrap_union) {
                        Some(Datum::Boolean(b)) => *b,
                        _ => false,
                    };
                    let contains_nan = match sfields.get("contains_nan").map(unwrap_union) {
                        Some(Datum::Boolean(b)) => Some(*b),
                        _ => None,
                    };
                    summaries.push(PartitionFieldSummary {
                        contains_null,
                        contains_nan,
                        lower_bound: get_bytes(&sfields, "lower_bound"),
                        upper_bound: get_bytes(&sfields, "upper_bound"),
                    });
                }
                Some(summaries)
            }
            _ => None,
        };
        out.push(RawManifestListEntry {
            manifest_path: get_string(&fields, "manifest_path")
                .context("manifest list entry missing manifest_path")?,
            manifest_length: get_i64(&fields, "manifest_length").unwrap_or(0),
            partition_spec_id: get_i32(&fields, "partition_spec_id").unwrap_or(0),
            content: get_i32(&fields, "content").unwrap_or(0),
            sequence_number: get_i64(&fields, "sequence_number").unwrap_or(0),
            min_sequence_number: get_i64(&fields, "min_sequence_number").unwrap_or(0),
            added_snapshot_id: get_i64(&fields, "added_snapshot_id").unwrap_or(0),
            added_files_count: get_i32(&fields, "added_files_count"),
            existing_files_count: get_i32(&fields, "existing_files_count"),
            deleted_files_count: get_i32(&fields, "deleted_files_count"),
            added_rows_count: get_i64(&fields, "added_rows_count"),
            existing_rows_count: get_i64(&fields, "existing_rows_count"),
            deleted_rows_count: get_i64(&fields, "deleted_rows_count"),
            partitions,
            first_row_id: get_i64(&fields, "first_row_id"),
        });
    }
    Ok(out)
}

/// Encodes an Iceberg manifest file as a Deflate-compressed Avro OCF byte buffer.
pub fn encode_manifest(
    entries: &[RawManifestEntry],
    partition_fields: &[RawPartitionFieldSpec],
    format_version: u8,
    user_metadata: &[(&str, String)],
) -> Result<Vec<u8>> {
    let mut seen_ids = BTreeSet::new();
    let mut seen_names = BTreeSet::new();
    for pf in partition_fields {
        ensure!(
            pf.field_id >= 1000,
            "invalid Iceberg partition field-id {} (must be >= 1000)",
            pf.field_id
        );
        ensure!(
            seen_ids.insert(pf.field_id),
            "duplicate Iceberg partition field-id {}",
            pf.field_id
        );
        ensure!(
            seen_names.insert(pf.avro_name.as_str()),
            "duplicate Iceberg partition Avro field name '{}'",
            pf.avro_name
        );
    }
    let mut blocks = Avro::default();
    let mut block_count = 0u64;
    let mut body = Avro::default();
    for entry in entries {
        ensure!(
            entry.data_file.partition.len() == partition_fields.len(),
            "partition value count mismatch: expected {}, got {}",
            partition_fields.len(),
            entry.data_file.partition.len()
        );
        body.long(i64::from(entry.status) as u64);
        write_opt_i64(&mut body, entry.snapshot_id);
        write_opt_i64(&mut body, entry.sequence_number);
        let file_seq = if entry.status == 1 {
            entry.file_sequence_number.or(entry.sequence_number)
        } else {
            entry.file_sequence_number
        };
        write_opt_i64(&mut body, file_seq);

        let df = &entry.data_file;
        body.long(i64::from(df.content) as u64);
        body.string(&df.file_path);
        body.string(&df.file_format);
        for (spec, (name, value)) in partition_fields.iter().zip(&df.partition) {
            ensure!(
                name == &spec.avro_name,
                "partition field order mismatch: expected '{}', got '{name}'",
                spec.avro_name
            );
            write_partition_value(&mut body, value);
        }
        body.long(df.record_count as u64);
        body.long(df.file_size_in_bytes as u64);
        write_i64_map_opt(&mut body, &df.column_sizes);
        write_i64_map_opt(&mut body, &df.value_counts);
        write_i64_map_opt(&mut body, &df.null_value_counts);
        write_i64_map_opt(&mut body, &df.nan_value_counts);
        write_bytes_map_opt(&mut body, &df.lower_bounds);
        write_bytes_map_opt(&mut body, &df.upper_bounds);
        // key_metadata = null
        body.long(0);
        write_i64_array_opt(&mut body, &df.split_offsets);
        write_i32_array_opt(&mut body, &df.equality_ids);
        write_opt_i32(&mut body, df.sort_order_id);
        if format_version >= 3 {
            write_opt_i64(&mut body, entry.first_row_id);
            write_opt_str(&mut body, df.referenced_data_file.as_deref());
            write_opt_i64(&mut body, df.content_offset);
            write_opt_i64(&mut body, df.content_size_in_bytes);
        } else {
            write_opt_str(&mut body, df.referenced_data_file.as_deref());
        }
        block_count += 1;
        if block_count == 4096 || body.0.len() >= 8 << 20 {
            blocks.append_deflate(&mut body, block_count, RAW_SYNC_MARKER)?;
            block_count = 0;
        }
    }
    blocks.append_deflate(&mut body, block_count, RAW_SYNC_MARKER)?;
    let mut all_meta = Vec::with_capacity(user_metadata.len() + 1);
    all_meta.push(("avro.codec", "deflate".to_owned()));
    all_meta.extend_from_slice(user_metadata);
    let mut data = Avro::default().file(
        raw_manifest_entry_schema(partition_fields, format_version),
        &all_meta,
        0,
        RAW_SYNC_MARKER,
    );
    data.extend(blocks.0);
    Ok(data)
}

/// Decodes a v1/v2/v3 Iceberg manifest Avro OCF byte buffer into its header metadata and entries.
pub fn decode_manifest(bytes: &[u8]) -> Result<(RawManifestHeader, Vec<RawManifestEntry>)> {
    let container = Container::open(bytes)?;
    let schema = Schema::parse_str(container.header("avro.schema")?)?;
    let records = container.decode_blocks(&schema)?;
    let mut header = RawManifestHeader {
        metadata: container
            .metadata
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_vec()))
            .collect(),
        partition_field_ids: BTreeMap::new(),
        partition_decimals: BTreeMap::new(),
    };
    let format_version = match container.metadata.get("format-version") {
        Some(_) => Some(container.header("format-version")?.parse::<u8>()?),
        None => None,
    };
    extract_partition_schema_attrs(&schema, format_version, &mut header)?;

    let mut out = Vec::with_capacity(records.len());
    for record in records {
        let fields = record_fields(&record, "manifest entry")?;
        let status = get_i32(&fields, "status").unwrap_or(1);
        let snapshot_id = get_i64(&fields, "snapshot_id");
        let sequence_number = get_i64(&fields, "sequence_number");
        let file_sequence_number = get_i64(&fields, "file_sequence_number");
        let legacy_first_row_id = get_i64(&fields, "first_row_id");

        let df_val = fields
            .get("data_file")
            .map(unwrap_union)
            .context("manifest entry missing data_file")?;
        let df_fields = record_fields(df_val, "data_file")?;
        let first_row_id = get_i64(&df_fields, "first_row_id").or(legacy_first_row_id);

        let mut partition = Vec::new();
        if let Some(p_val) = df_fields.get("partition").map(unwrap_union) {
            match p_val {
                Datum::Record(p_items) => {
                    for (k, v) in p_items {
                        let pv =
                            decode_partition_datum(v, header.partition_decimals.get(k).copied())?;
                        partition.push((k.clone(), pv));
                    }
                }
                Datum::Null => {}
                _ => bail!("invalid Iceberg partition record"),
            }
        }

        let data_file = RawDataFile {
            content: get_i32(&df_fields, "content").unwrap_or(0),
            file_path: get_string(&df_fields, "file_path")
                .context("manifest data_file missing file_path")?,
            file_format: get_string(&df_fields, "file_format")
                .unwrap_or_else(|| "PARQUET".to_owned()),
            partition,
            record_count: get_i64(&df_fields, "record_count").unwrap_or(0),
            file_size_in_bytes: get_i64(&df_fields, "file_size_in_bytes").unwrap_or(0),
            column_sizes: get_i64_map(&df_fields, "column_sizes"),
            value_counts: get_i64_map(&df_fields, "value_counts"),
            null_value_counts: get_i64_map(&df_fields, "null_value_counts"),
            nan_value_counts: get_i64_map(&df_fields, "nan_value_counts"),
            lower_bounds: get_bytes_map(&df_fields, "lower_bounds"),
            upper_bounds: get_bytes_map(&df_fields, "upper_bounds"),
            split_offsets: get_i64_vec(&df_fields, "split_offsets"),
            equality_ids: get_i32_vec(&df_fields, "equality_ids"),
            sort_order_id: get_i32(&df_fields, "sort_order_id"),
            referenced_data_file: get_string(&df_fields, "referenced_data_file"),
            content_offset: get_i64(&df_fields, "content_offset"),
            content_size_in_bytes: get_i64(&df_fields, "content_size_in_bytes"),
        };

        out.push(RawManifestEntry {
            status,
            snapshot_id,
            sequence_number,
            file_sequence_number,
            first_row_id,
            data_file,
        });
    }
    Ok((header, out))
}

fn extract_partition_schema_attrs<'a>(
    schema: &'a Schema,
    format_version: Option<u8>,
    header: &mut RawManifestHeader,
) -> Result<()> {
    let resolved = ResolvedSchema::new(schema)?;
    let inner = |ty: &'a Schema| {
        let ty = match ty {
            Schema::Union(union) => union
                .variants()
                .iter()
                .find(|s| !matches!(s, Schema::Null))
                .unwrap_or(ty),
            _ => ty,
        };
        match ty {
            Schema::Ref { name } => resolved.get_names().get(name).copied().unwrap_or(ty),
            _ => ty,
        }
    };
    let mut ty = schema;
    for name in ["data_file", "partition"] {
        let Schema::Record(record) = inner(ty) else {
            return Ok(());
        };
        let Some(field) = record.fields.iter().find(|f| f.name == name) else {
            return Ok(());
        };
        ty = &field.schema;
    }
    if let Schema::Record(record) = inner(ty) {
        let require_ids = format_version.is_some_and(|v| v >= 2);
        let mut seen_ids = BTreeSet::new();
        for field in &record.fields {
            match field.custom_attributes.get("field-id") {
                Some(raw_id) => {
                    let id = raw_id
                        .as_i64()
                        .and_then(|v| i32::try_from(v).ok())
                        .with_context(|| {
                            format!(
                                "invalid non-integer partition field-id on '{}': {raw_id}",
                                field.name
                            )
                        })?;
                    ensure!(
                        id >= 1000,
                        "invalid Iceberg partition field-id {id} on '{}' (must be >= 1000)",
                        field.name
                    );
                    ensure!(
                        seen_ids.insert(id),
                        "duplicate Iceberg partition field-id {id}"
                    );
                    header.partition_field_ids.insert(id, field.name.clone());
                }
                None if require_ids => {
                    bail!("partition field '{}' missing required field-id", field.name);
                }
                None => {}
            }
            if let Schema::Decimal(d) = inner(&field.schema)
                && let (Ok(p), Ok(s)) = (u8::try_from(d.precision.get()), i8::try_from(d.scale))
            {
                header.partition_decimals.insert(field.name.clone(), (p, s));
            }
        }
    }
    Ok(())
}

fn decode_partition_datum(
    datum: &Datum,
    decimal_spec: Option<(u8, i8)>,
) -> Result<RawPartitionValue> {
    Ok(match unwrap_union(datum) {
        Datum::Null => RawPartitionValue::Null,
        Datum::Boolean(b) => RawPartitionValue::Boolean(*b),
        Datum::Int(v) => RawPartitionValue::Int(*v),
        Datum::Date(v) => RawPartitionValue::Date(*v),
        Datum::Long(v) | Datum::TimestampNanos(v) | Datum::LocalTimestampNanos(v) => {
            RawPartitionValue::Long(*v)
        }
        Datum::TimestampMicros(v) | Datum::LocalTimestampMicros(v) => {
            RawPartitionValue::TimestampMicros(*v)
        }
        Datum::TimeMicros(v) => RawPartitionValue::TimeMicros(*v),
        Datum::Float(v) => RawPartitionValue::Float(*v),
        Datum::Double(v) => RawPartitionValue::Double(*v),
        Datum::String(s) => RawPartitionValue::String(s.clone()),
        Datum::Uuid(u) => RawPartitionValue::Uuid(*u.as_bytes()),
        Datum::Fixed(_, b) => {
            if let Some((precision, scale)) = decimal_spec {
                RawPartitionValue::Decimal {
                    bytes: b.clone(),
                    precision,
                    scale,
                }
            } else {
                RawPartitionValue::Fixed(b.clone())
            }
        }
        Datum::Decimal(d) => {
            let bytes = Vec::<u8>::try_from(d.clone())?;
            let (precision, scale) = decimal_spec.unwrap_or((38, 0));
            RawPartitionValue::Decimal {
                bytes,
                precision,
                scale,
            }
        }
        Datum::Bytes(b) => {
            if let Some((precision, scale)) = decimal_spec {
                RawPartitionValue::Decimal {
                    bytes: b.clone(),
                    precision,
                    scale,
                }
            } else {
                RawPartitionValue::Bytes(b.clone())
            }
        }
        other => bail!("unsupported Iceberg partition Avro datum: {other:?}"),
    })
}

fn unwrap_union(mut d: &Datum) -> &Datum {
    while let Datum::Union(_, inner) = d {
        d = inner;
    }
    d
}

struct Fields<'a>(&'a [(String, Datum)]);

fn record_fields<'a>(datum: &'a Datum, label: &str) -> Result<Fields<'a>> {
    match datum {
        Datum::Record(fields) => Ok(Fields(fields)),
        _ => bail!("expected Avro record for {label}"),
    }
}

impl Fields<'_> {
    fn get(&self, key: &str) -> Option<&Datum> {
        self.0
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value)
    }
}

fn get_string(map: &Fields<'_>, key: &str) -> Option<String> {
    match map.get(key).map(unwrap_union)? {
        Datum::String(s) => Some(s.clone()),
        _ => None,
    }
}

fn get_bytes(map: &Fields<'_>, key: &str) -> Option<Vec<u8>> {
    match map.get(key).map(unwrap_union)? {
        Datum::Bytes(b) | Datum::Fixed(_, b) => Some(b.clone()),
        _ => None,
    }
}

fn get_i32(map: &Fields<'_>, key: &str) -> Option<i32> {
    match map.get(key).map(unwrap_union)? {
        Datum::Int(v) => Some(*v),
        Datum::Long(v) => i32::try_from(*v).ok(),
        _ => None,
    }
}

fn get_i64(map: &Fields<'_>, key: &str) -> Option<i64> {
    match map.get(key).map(unwrap_union)? {
        Datum::Long(v) => Some(*v),
        Datum::Int(v) => Some(i64::from(*v)),
        _ => None,
    }
}

fn get_i64_vec(map: &Fields<'_>, key: &str) -> Vec<i64> {
    let Some(Datum::Array(items)) = map.get(key).map(unwrap_union) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|v| match unwrap_union(v) {
            Datum::Long(n) => Some(*n),
            Datum::Int(n) => Some(i64::from(*n)),
            _ => None,
        })
        .collect()
}

fn get_i32_vec(map: &Fields<'_>, key: &str) -> Vec<i32> {
    let Some(Datum::Array(items)) = map.get(key).map(unwrap_union) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|v| match unwrap_union(v) {
            Datum::Int(n) => Some(*n),
            Datum::Long(n) => i32::try_from(*n).ok(),
            _ => None,
        })
        .collect()
}

fn get_i64_map(map: &Fields<'_>, key: &str) -> BTreeMap<i32, i64> {
    let mut out = BTreeMap::new();
    let Some(Datum::Array(items)) = map.get(key).map(unwrap_union) else {
        return out;
    };
    for item in items {
        let Ok(kv) = record_fields(unwrap_union(item), "kv") else {
            continue;
        };
        if let (Some(k), Some(v)) = (get_i32(&kv, "key"), get_i64(&kv, "value")) {
            out.insert(k, v);
        }
    }
    out
}

fn get_bytes_map(map: &Fields<'_>, key: &str) -> BTreeMap<i32, Vec<u8>> {
    let mut out = BTreeMap::new();
    let Some(Datum::Array(items)) = map.get(key).map(unwrap_union) else {
        return out;
    };
    for item in items {
        let Ok(kv) = record_fields(unwrap_union(item), "kv") else {
            continue;
        };
        if let (Some(k), Some(v)) = (get_i32(&kv, "key"), get_bytes(&kv, "value")) {
            out.insert(k, v);
        }
    }
    out
}

/// Resolve inherited Iceberg v3 `first_row_id` assignments across raw manifest entries in manifest
/// order before filtering out `DELETED` or pruned entries.
pub fn resolve_raw_entry_row_ids(
    entries: &mut [RawManifestEntry],
    manifest_content: i32,
    mut cursor: Option<i64>,
) -> Result<()> {
    ensure!(
        cursor.is_none_or(|id| id >= 0),
        SpecErrorKind::InvalidManifest,
        "Negative manifest first row ID"
    );
    for entry in entries {
        ensure!(
            entry.first_row_id.is_none_or(|id| id >= 0),
            SpecErrorKind::InvalidManifest,
            "Negative file first row ID"
        );
        ensure!(
            entry.data_file.record_count >= 0 && matches!(entry.status, 0..=2),
            SpecErrorKind::InvalidManifest,
            "Invalid manifest entry status or row count"
        );
        if manifest_content == 0 && entry.data_file.content == 0 {
            if entry.first_row_id.is_none()
                && let Some(start) = cursor
            {
                entry.first_row_id = Some(start);
                cursor = Some(
                    start
                        .checked_add(entry.data_file.record_count)
                        .ok_or_else(|| SpecError::manifest("Iceberg row ID overflow"))?,
                );
            }
        } else {
            entry.first_row_id = None;
        }
    }
    Ok(())
}

/// Validate a decoded manifest's entry count against the file counters recorded in its
/// [`RawManifestListEntry`].
///
/// Missing optional v1 counters (`None` or `-1` sentinel) skip the count comparison; negative
/// counters `< -1` fail closed.
pub fn check_manifest_entry_counts(
    manifest: &RawManifestListEntry,
    actual_entries: usize,
) -> Result<()> {
    let added = manifest.added_files_count.unwrap_or(-1);
    let existing = manifest.existing_files_count.unwrap_or(-1);
    let deleted = manifest.deleted_files_count.unwrap_or(-1);
    ensure!(
        added >= -1 && existing >= -1 && deleted >= -1,
        SpecErrorKind::InvalidManifest,
        "Invalid negative file counts ({added}, {existing}, {deleted})"
    );
    if added == -1 || existing == -1 || deleted == -1 {
        return Ok(());
    }
    let expected = (added as u64) + (existing as u64) + (deleted as u64);
    ensure!(
        (actual_entries as u64) >= expected,
        SpecErrorKind::InvalidManifest,
        "Manifest has {actual_entries} entries, but manifest list records {expected}"
    );
    Ok(())
}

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

use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use anyhow::ensure;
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
    }
    let metadata = [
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
    body.file_deflate(
        raw_manifest_list_schema(format_version),
        &metadata,
        entries.len() as u64,
        RAW_SYNC_MARKER,
    )
}

/// Decodes a v1/v2/v3 Iceberg manifest list Avro OCF byte buffer.
pub fn decode_manifest_list(bytes: &[u8]) -> Result<Vec<RawManifestListEntry>> {
    let container = Container::open(bytes)?;
    let (_, records) = container.records_raw()?;
    let mut out = Vec::with_capacity(records.len());
    for record in records {
        let fields = record_fields(record, "manifest list entry")?;
        let partitions = match fields.get("partitions").map(unwrap_union) {
            Some(Datum::Array(items)) => {
                let mut summaries = Vec::with_capacity(items.len());
                for item in items {
                    let sfields = record_fields_ref(item, "partition summary")?;
                    let contains_null =
                        match sfields.get("contains_null").copied().map(unwrap_union) {
                            Some(Datum::Boolean(b)) => *b,
                            _ => false,
                        };
                    let contains_nan = match sfields.get("contains_nan").copied().map(unwrap_union)
                    {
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
    }
    body.file_deflate(
        raw_manifest_entry_schema(partition_fields, format_version),
        user_metadata,
        entries.len() as u64,
        RAW_SYNC_MARKER,
    )
}

/// Decodes a v1/v2/v3 Iceberg manifest Avro OCF byte buffer into its header metadata and entries.
pub fn decode_manifest(bytes: &[u8]) -> Result<(RawManifestHeader, Vec<RawManifestEntry>)> {
    let container = Container::open(bytes)?;
    let (schema_json, records) = container.records_raw()?;
    let mut header = RawManifestHeader {
        metadata: container
            .metadata
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_vec()))
            .collect(),
        partition_field_ids: BTreeMap::new(),
        partition_decimals: BTreeMap::new(),
    };
    extract_partition_schema_attrs(&schema_json, &mut header);

    let mut out = Vec::with_capacity(records.len());
    for record in records {
        let fields = record_fields(record, "manifest entry")?;
        let status = get_i32(&fields, "status").unwrap_or(1);
        let snapshot_id = get_i64(&fields, "snapshot_id");
        let sequence_number = get_i64(&fields, "sequence_number");
        let file_sequence_number = get_i64(&fields, "file_sequence_number");
        let legacy_first_row_id = get_i64(&fields, "first_row_id");

        let df_val = fields
            .get("data_file")
            .map(unwrap_union)
            .context("manifest entry missing data_file")?;
        let df_fields = record_fields_ref(df_val, "data_file")?;
        let first_row_id = get_i64(&df_fields, "first_row_id").or(legacy_first_row_id);

        let mut partition = Vec::new();
        if let Some(p_val) = df_fields.get("partition").copied().map(unwrap_union) {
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

fn unwrap_schema_option(ty: &Value) -> &Value {
    if let Some(arr) = ty.as_array() {
        for item in arr {
            if item != "null" {
                return item;
            }
        }
    }
    ty
}

fn extract_partition_schema_attrs(schema_json: &Value, header: &mut RawManifestHeader) {
    let Some(df_field) = schema_json["fields"]
        .as_array()
        .and_then(|fs| fs.iter().find(|f| f["name"] == "data_file"))
    else {
        return;
    };
    let df_ty = unwrap_schema_option(&df_field["type"]);
    let Some(part_field) = df_ty["fields"]
        .as_array()
        .and_then(|fs| fs.iter().find(|f| f["name"] == "partition"))
    else {
        return;
    };
    let part_ty = unwrap_schema_option(&part_field["type"]);
    let Some(pfields) = part_ty["fields"].as_array() else {
        return;
    };
    for pf in pfields {
        let Some(name) = pf["name"].as_str() else {
            continue;
        };
        if let Some(id) = pf["field-id"].as_i64().and_then(|v| i32::try_from(v).ok()) {
            header.partition_field_ids.insert(id, name.to_owned());
        }
        let inner = unwrap_schema_option(&pf["type"]);
        if inner["logicalType"] == "decimal"
            && let (Some(p), Some(s)) = (
                inner["precision"]
                    .as_u64()
                    .and_then(|v| u8::try_from(v).ok()),
                inner["scale"].as_i64().and_then(|v| i8::try_from(v).ok()),
            )
        {
            header.partition_decimals.insert(name.to_owned(), (p, s));
        }
    }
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
        Datum::Long(v) => RawPartitionValue::Long(*v),
        Datum::TimestampMicros(v) => RawPartitionValue::TimestampMicros(*v),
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

fn record_fields(datum: Datum, label: &str) -> Result<BTreeMap<String, Datum>> {
    match datum {
        Datum::Record(fields) => Ok(fields.into_iter().collect()),
        _ => bail!("expected Avro record for {label}"),
    }
}

fn record_fields_ref<'a>(datum: &'a Datum, label: &str) -> Result<BTreeMap<&'a str, &'a Datum>> {
    match datum {
        Datum::Record(fields) => Ok(fields.iter().map(|(k, v)| (k.as_str(), v)).collect()),
        _ => bail!("expected Avro record for {label}"),
    }
}

trait DatumLookup {
    fn lookup(&self, key: &str) -> Option<&Datum>;
}

impl DatumLookup for BTreeMap<String, Datum> {
    fn lookup(&self, key: &str) -> Option<&Datum> {
        self.get(key)
    }
}

impl DatumLookup for BTreeMap<&str, &Datum> {
    fn lookup(&self, key: &str) -> Option<&Datum> {
        self.get(key).copied()
    }
}

fn get_string(map: &impl DatumLookup, key: &str) -> Option<String> {
    match map.lookup(key).map(unwrap_union)? {
        Datum::String(s) => Some(s.clone()),
        _ => None,
    }
}

fn get_bytes(map: &impl DatumLookup, key: &str) -> Option<Vec<u8>> {
    match map.lookup(key).map(unwrap_union)? {
        Datum::Bytes(b) | Datum::Fixed(_, b) => Some(b.clone()),
        _ => None,
    }
}

fn get_i32(map: &impl DatumLookup, key: &str) -> Option<i32> {
    match map.lookup(key).map(unwrap_union)? {
        Datum::Int(v) => Some(*v),
        Datum::Long(v) => i32::try_from(*v).ok(),
        _ => None,
    }
}

fn get_i64(map: &impl DatumLookup, key: &str) -> Option<i64> {
    match map.lookup(key).map(unwrap_union)? {
        Datum::Long(v) => Some(*v),
        Datum::Int(v) => Some(i64::from(*v)),
        _ => None,
    }
}

fn get_i64_vec(map: &impl DatumLookup, key: &str) -> Vec<i64> {
    let Some(Datum::Array(items)) = map.lookup(key).map(unwrap_union) else {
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

fn get_i32_vec(map: &impl DatumLookup, key: &str) -> Vec<i32> {
    let Some(Datum::Array(items)) = map.lookup(key).map(unwrap_union) else {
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

fn get_i64_map(map: &impl DatumLookup, key: &str) -> BTreeMap<i32, i64> {
    let mut out = BTreeMap::new();
    let Some(Datum::Array(items)) = map.lookup(key).map(unwrap_union) else {
        return out;
    };
    for item in items {
        let Ok(kv) = record_fields_ref(unwrap_union(item), "kv") else {
            continue;
        };
        if let (Some(k), Some(v)) = (get_i32(&kv, "key"), get_i64(&kv, "value")) {
            out.insert(k, v);
        }
    }
    out
}

fn get_bytes_map(map: &impl DatumLookup, key: &str) -> BTreeMap<i32, Vec<u8>> {
    let mut out = BTreeMap::new();
    let Some(Datum::Array(items)) = map.lookup(key).map(unwrap_union) else {
        return out;
    };
    for item in items {
        let Ok(kv) = record_fields_ref(unwrap_union(item), "kv") else {
            continue;
        };
        if let (Some(k), Some(v)) = (get_i32(&kv, "key"), get_bytes(&kv, "value")) {
            out.insert(k, v);
        }
    }
    out
}

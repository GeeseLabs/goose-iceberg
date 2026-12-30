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

// Adapted from GooseFlow and Postberg (Copyright 2026 GooseFlow Developers
// and Postberg Developers, Apache-2.0).
//! Decode the list first, then supply the referenced OCF objects in list order.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

use serde_json::Value;
use serde_json::json;

mod partition;
pub mod raw;
mod stats;
use apache_avro::Schema;
use apache_avro::schema::NamesRef;
use apache_avro::schema::ResolvedSchema;
use apache_avro::types::Value as Datum;
use partition::PartitionField;
pub use partition::avro_partition_names;
pub use partition::decimal_fixed_width;
pub use stats::ColumnStats;
pub use stats::PartitionFieldSummary;

use crate::Literal;
use crate::Snapshot;
use crate::TableMetadata as Table;
use crate::error::Context;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::bail;
use crate::error::ensure;
use crate::location::object_key;

#[derive(Default)]
struct Avro(Vec<u8>);
impl Avro {
    fn long(&mut self, n: u64) {
        let mut x = (n << 1) ^ (0u64.wrapping_sub(n >> 63));
        while x >= 128 {
            self.0.push(x as u8 | 128);
            x >>= 7
        }
        self.0.push(x as u8);
    }
    fn string(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }
    fn bytes(&mut self, b: &[u8]) {
        self.long(b.len() as u64);
        self.0.extend(b);
    }
    fn bool(&mut self, v: bool) {
        self.0.push(u8::from(v));
    }
    fn optional(&mut self, n: Option<u64>) {
        self.long(n.is_some() as u64);
        if let Some(n) = n {
            self.long(n)
        }
    }
    fn file(
        self,
        schema: Value,
        metadata: &[(&str, String)],
        count: u64,
        marker: [u8; 16],
    ) -> Vec<u8> {
        let mut f = Self(b"Obj\x01".to_vec());
        f.long(1 + metadata.len() as u64);
        f.string("avro.schema");
        f.string(&schema.to_string());
        for (key, value) in metadata {
            f.string(key);
            f.string(value)
        }
        f.long(0);

        f.0.extend(marker);
        if count > 0 {
            f.long(count);
            f.long(self.0.len() as u64);
            f.0.extend(self.0);
            f.0.extend(marker)
        }
        f.0
    }

    fn append_deflate(&mut self, body: &mut Self, count: u64, marker: [u8; 16]) -> Result<()> {
        if count != 0 {
            ensure!(
                body.0.len() <= MAX_BLOCK_BYTES,
                "manifest block exceeds 64 MiB"
            );
            apache_avro::Codec::Deflate(Default::default()).compress(&mut body.0)?;
            ensure!(
                body.0.len() <= 16 << 20,
                "compressed manifest block exceeds 16 MiB"
            );
            self.long(count);
            self.bytes(&body.0);
            self.0.extend(marker);
            body.0.clear();
        }
        Ok(())
    }
}
fn field(id: u32, name: &str, ty: &str) -> Value {
    json!({"field-id":id,"name":name,"type":ty})
}
fn opt(id: u32, name: &str, ty: &str) -> Value {
    json!({"field-id":id,"name":name,"type":["null",ty],"default":null})
}
fn record(name: &str, fields: Vec<Value>) -> Value {
    json!({"type":"record","name":name,"fields":fields})
}
fn entry_schema(v3: bool, partition: Vec<Value>, with_stats: bool) -> Value {
    let mut fields = vec![
        field(134, "content", "int"),
        field(100, "file_path", "string"),
        field(101, "file_format", "string"),
        json!({"field-id":102,"name":"partition","type":record("r102",partition)}),
        field(103, "record_count", "long"),
        field(104, "file_size_in_bytes", "long"),
        json!({"field-id":135,"name":"equality_ids",
            "type":["null",{"type":"array","element-id":136,"items":"int"}],"default":null}),
    ];
    if v3 {
        fields.push(opt(142, "first_row_id", "long"));
    }
    fields.push(opt(143, "referenced_data_file", "string"));
    if v3 {
        fields.extend([
            opt(144, "content_offset", "long"),
            opt(145, "content_size_in_bytes", "long"),
        ])
    }
    if with_stats {
        fields.extend(stats::entry_stats_fields());
    }
    record(
        "manifest_entry",
        vec![
            field(0, "status", "int"),
            opt(1, "snapshot_id", "long"),
            opt(3, "sequence_number", "long"),
            opt(4, "file_sequence_number", "long"),
            json!({"field-id":2,"name":"data_file","type":record("r2",fields)}),
        ],
    )
}
fn list_schema(v3: bool, with_partitions: bool, with_key: bool) -> Value {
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
    ];
    if v3 {
        fields.push(opt(520, "first_row_id", "long"))
    }
    if with_partitions {
        fields.push(stats::list_partitions_field());
    }
    if with_key {
        fields.push(opt(519, "key_metadata", "bytes"));
    }
    record("manifest_file", fields)
}
// Read the OCF header ourselves so we can validate Iceberg IDs before
// decoding records and enforce exact block boundaries.
struct Container<'a> {
    metadata: BTreeMap<&'a str, &'a [u8]>,
    marker: &'a [u8],
    blocks: &'a [u8],
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    let (head, tail) = input.split_at_checked(len).context("truncated Avro")?;
    *input = tail;
    Ok(head)
}
fn long(input: &mut &[u8]) -> Result<i64> {
    let mut n = 0u64;
    for shift in (0..64).step_by(7) {
        let b = take(input, 1)?[0];
        ensure!(shift != 63 || b <= 1, "invalid Avro integer");
        n |= ((b & 127) as u64) << shift;
        if b < 128 {
            return Ok(((n >> 1) as i64) ^ -((n & 1) as i64));
        }
    }
    bail!("invalid Avro varint")
}
fn sized<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = long(input)?.try_into()?;
    take(input, len)
}

const MAX_HEADER_META_ENTRIES: usize = 4096;
const MAX_TOTAL_HEADER_META_BYTES: usize = 16 * 1024 * 1024;
const MAX_BLOCK_BYTES: usize = 64 << 20;
const MAX_RECORDS_PER_BLOCK: usize = 16 * 1024 * 1024;

impl<'a> Container<'a> {
    fn open(mut input: &'a [u8]) -> Result<Self> {
        ensure!(take(&mut input, 4)? == b"Obj\x01", "bad Avro header");
        let mut metadata = BTreeMap::new();
        let mut total_meta_bytes = 0usize;
        loop {
            let n = long(&mut input)?;
            if n == 0 {
                break;
            }
            let count = usize::try_from(n.unsigned_abs()).context("Avro header count overflow")?;
            ensure!(
                metadata.len().saturating_add(count) <= MAX_HEADER_META_ENTRIES,
                "Avro header metadata entry count exceeds limit"
            );
            let mut block = if n < 0 { sized(&mut input)? } else { input };
            for _ in 0..count {
                let key_bytes = sized(&mut block)?;
                let val_bytes = sized(&mut block)?;
                total_meta_bytes = total_meta_bytes
                    .saturating_add(key_bytes.len())
                    .saturating_add(val_bytes.len());
                ensure!(
                    total_meta_bytes <= MAX_TOTAL_HEADER_META_BYTES,
                    "Avro header metadata size exceeds limit"
                );
                let key = std::str::from_utf8(key_bytes)?;
                ensure!(
                    metadata.insert(key, val_bytes).is_none(),
                    "duplicate Avro metadata key"
                );
            }
            if n < 0 {
                ensure!(block.is_empty(), "invalid Avro header block");
            } else {
                input = block;
            }
        }
        Ok(Self {
            metadata,
            marker: take(&mut input, 16)?,
            blocks: input,
        })
    }

    fn header(&self, key: &str) -> Result<&str> {
        Ok(std::str::from_utf8(
            self.metadata
                .get(key)
                .with_context(|| format!("missing Avro header {key}"))?,
        )?)
    }

    fn decode_blocks(&self, schema: &Schema) -> Result<Vec<Datum>> {
        // Avro's allocation budget is process-wide and first-use wins. Also
        // check the result if another reader initialized a larger budget.
        apache_avro::util::max_allocation_bytes(MAX_BLOCK_BYTES);
        let decoder = apache_avro::reader::datum::GenericDatumReader::builder(schema).build()?;
        let codec = match self.metadata.get("avro.codec") {
            None => apache_avro::Codec::Null,
            Some(_) => self
                .header("avro.codec")?
                .parse::<apache_avro::Codec>()
                .map_err(|_| SpecError::manifest("unsupported Avro codec"))?,
        };
        let mut input = self.blocks;
        let mut records = Vec::new();
        while !input.is_empty() {
            let count = usize::try_from(long(&mut input)?)?;
            let payload = sized(&mut input)?;
            ensure!(
                count > 0 && count <= MAX_RECORDS_PER_BLOCK && payload.len() <= 16 << 20,
                "invalid Avro block"
            );
            ensure!(take(&mut input, 16)? == self.marker, "bad Avro sync marker");
            let mut data;
            let mut remaining = if matches!(codec, apache_avro::Codec::Null) {
                payload
            } else {
                data = payload.to_vec();
                codec.decompress(&mut data)?;
                ensure!(data.len() <= MAX_BLOCK_BYTES, "Avro block exceeds 64 MiB");
                &data[..]
            };
            for _ in 0..count {
                records.push(decoder.read_value(&mut remaining)?);
            }
            ensure!(remaining.is_empty(), "unconsumed Avro block data");
        }
        Ok(records)
    }

    fn records(&self, expected: Value) -> Result<Vec<Datum>> {
        let empty = BTreeSet::new();
        Ok(self.records_with_r102(expected, &empty)?.0)
    }

    fn records_with_r102(
        &self,
        expected: Value,
        dropped_partition_ids: &BTreeSet<u64>,
    ) -> Result<(Vec<Datum>, R102Info)> {
        let raw = self.header("avro.schema")?;
        let schema = Schema::parse_str(raw)?;
        let mut actual: Value = serde_json::from_str(raw)?;
        let resolved = ResolvedSchema::new(&schema)?;
        resolve_fixed_refs(&schema, &mut actual, resolved.get_names())?;
        let mut r102 = R102Info::default();
        validate_record(
            &actual,
            &expected,
            dropped_partition_ids,
            &mut BTreeSet::new(),
            &mut r102,
        )?;
        Ok((self.decode_blocks(&schema)?, r102))
    }
}

#[derive(Default)]
pub(super) struct R102Info {
    pub(super) names: BTreeMap<u64, String>,
    pub(super) decimal_precisions: BTreeMap<u64, u8>,
}

// Keep raw attributes for strict Iceberg validation. Avro resolves names in
// declaration order and qualifies references with the enclosing namespace.
// Expand only fixed leaves, never recursive records.
fn resolve_fixed_refs(schema: &Schema, raw: &mut Value, names: &NamesRef<'_>) -> Result<()> {
    match schema {
        Schema::Record(record) => {
            let fields = raw["fields"]
                .as_array_mut()
                .context("missing Avro fields")?;
            for (field, json) in record.fields.iter().zip(fields) {
                resolve_fixed_refs(&field.schema, &mut json["type"], names)?;
            }
        }
        Schema::Union(union) => {
            let variants = raw.as_array_mut().context("invalid Avro union")?;
            for (variant, json) in union.variants().iter().zip(variants) {
                resolve_fixed_refs(variant, json, names)?;
            }
        }
        Schema::Array(array) => resolve_fixed_refs(&array.items, &mut raw["items"], names)?,
        Schema::Ref { name } => {
            let definition = names.get(name).context("unknown Avro name")?;
            if matches!(
                definition,
                Schema::Fixed(_) | Schema::Uuid(_) | Schema::Decimal(_)
            ) {
                *raw = serde_json::to_value(definition)?;
            }
        }
        _ => {}
    }
    Ok(())
}

// Unprojected statistics still participate in field-ID and type validation.
// Iceberg maps with integer keys use an Avro array of key/value records.
fn statistic(parent: &str, name: &str) -> Option<Value> {
    let (id, ty) = match (parent, name) {
        ("manifest_file", "partitions") => (
            507,
            json!({"type":"array","element-id":508,
            "items":record("summary",vec![field(509,"contains_null","boolean"),
                opt(518,"contains_nan","boolean"),opt(510,"lower_bound","bytes"),opt(511,"upper_bound","bytes")])}),
        ),
        ("manifest_file", "key_metadata") => (519, json!("bytes")),
        ("r2", "key_metadata") => (131, json!("bytes")),
        ("r2", "split_offsets") => (132, json!({"type":"array","element-id":133,"items":"long"})),
        ("r2", "sort_order_id") => (140, json!("int")),
        ("r2", _) => {
            let (id, key, value_type) = match name {
                "column_sizes" => (108, 117, "long"),
                "value_counts" => (109, 119, "long"),
                "null_value_counts" => (110, 121, "long"),
                "distinct_counts" => (111, 123, "long"),
                "nan_value_counts" => (137, 138, "long"),
                "lower_bounds" => (125, 126, "bytes"),
                "upper_bounds" => (128, 129, "bytes"),
                _ => return None,
            };
            (
                id,
                json!({"type":"array","logicalType":"map","items":record("pair",
                vec![field(key,"key","int"),field(key+1,"value",value_type)])}),
            )
        }
        _ => return None,
    };
    Some(json!({"name":name,"field-id":id,"type":["null",ty]}))
}

fn validate_logical_primitive(ty: &Value, target: &Value) -> bool {
    let Some(base) = target["type"].as_str() else {
        return false;
    };
    let Some(target_logical) = target["logicalType"].as_str() else {
        return false;
    };
    // Accept legacy bare physical primitive (`"int"` / `{"type":"int"}` for date, `"long"` /
    // `{"type":"long"}` for time/timestamps).
    if ty.as_str() == Some(base)
        || (ty["type"].as_str() == Some(base)
            && ty.get("logicalType").is_none_or(Value::is_null)
            && ty.get("adjust-to-utc").is_none_or(Value::is_null))
    {
        return true;
    }
    if ty["type"].as_str() != Some(base) {
        return false;
    }
    let Some(actual_logical) = ty["logicalType"].as_str() else {
        return false;
    };
    let adjust_false = target.get("adjust-to-utc") == Some(&Value::Bool(false));
    let logical_ok = actual_logical == target_logical
        || (adjust_false
            && ((target_logical == "timestamp-micros"
                && actual_logical == "local-timestamp-micros")
                || (target_logical == "timestamp-nanos"
                    && actual_logical == "local-timestamp-nanos")));
    if !logical_ok {
        return false;
    }
    if let Some(expected_utc) = target.get("adjust-to-utc")
        && let Some(actual_utc) = ty.get("adjust-to-utc")
        && !actual_utc.is_null()
    {
        return actual_utc == expected_utc;
    }
    true
}

fn matches_plain_primitive(ty: &Value, expected: &str) -> bool {
    ty.as_str() == Some(expected)
        || (ty["type"].as_str() == Some(expected)
            && ty.get("logicalType").is_none_or(Value::is_null))
}

fn validate_type(
    ty: &Value,
    target: &Value,
    allow_widening: bool,
    dropped_partition_ids: &BTreeSet<u64>,
    ids: &mut BTreeSet<u64>,
    r102: &mut R102Info,
) -> Result<()> {
    if target["type"] == "record" {
        validate_record(ty, target, dropped_partition_ids, ids, r102)?;
    } else if target["type"] == "array" {
        ensure!(
            ty["type"] == "array"
                && ty["logicalType"] == target["logicalType"]
                && ty["element-id"] == target["element-id"],
            "invalid Avro list or map"
        );
        if let Some(id) = target["element-id"].as_u64() {
            ensure!(ids.insert(id), "duplicate element ID");
        }
        validate_type(
            &ty["items"],
            &target["items"],
            false,
            dropped_partition_ids,
            ids,
            r102,
        )?;
    } else if target["type"] == "fixed" {
        if allow_widening
            && target["logicalType"].as_str() == Some("decimal")
            && ty["type"] == "fixed"
            && ty["logicalType"] == target["logicalType"]
            && ty["scale"] == target["scale"]
            && let (Some(actual_p), Some(target_p), Some(scale), Some(actual_size)) = (
                ty["precision"].as_u64().and_then(|v| u8::try_from(v).ok()),
                target["precision"]
                    .as_u64()
                    .and_then(|v| u8::try_from(v).ok()),
                target["scale"].as_u64().and_then(|v| u8::try_from(v).ok()),
                ty["size"].as_u64().and_then(|v| usize::try_from(v).ok()),
            )
            && (scale.max(1)..=target_p).contains(&actual_p)
            && actual_size == partition::decimal_width(actual_p)
        {
            return Ok(());
        }
        for key in ["type", "logicalType", "size", "precision", "scale"] {
            ensure!(ty[key] == target[key], "incorrect Avro fixed {key}");
        }
    } else if target.is_object() && target.get("logicalType").is_some() {
        ensure!(
            validate_logical_primitive(ty, target),
            "incorrect Avro logical type"
        );
    } else {
        let widened_ok = allow_widening
            && ((target.as_str() == Some("long") && matches_plain_primitive(ty, "int"))
                || (target.as_str() == Some("double") && matches_plain_primitive(ty, "float")));
        ensure!(
            widened_ok
                || ty == target
                || (ty["type"] == *target && ty.get("logicalType").is_none_or(Value::is_null)),
            "incorrect Avro type"
        );
    }
    Ok(())
}

// Match by name AND Iceberg ID (and strictly by Iceberg field-id inside `r102`
// partition structs where external engines may use different valid Avro escapes).
// Extra statistics fields are allowed, and optional fields may be omitted.
// Record names and field order may vary.
fn validate_record(
    actual: &Value,
    expected: &Value,
    dropped_partition_ids: &BTreeSet<u64>,
    ids: &mut BTreeSet<u64>,
    r102: &mut R102Info,
) -> Result<()> {
    ensure!(actual["type"] == "record", "expected Avro record");
    let fields = actual["fields"].as_array().context("missing Avro fields")?;
    let required = expected["fields"].as_array().unwrap();
    let is_partition_record = string(expected, "name")? == "r102";
    let mut names = BTreeSet::new();
    for f in fields {
        let name = string(f, "name")?;
        let id = number(f, "field-id")?;
        ensure!(
            ids.insert(id) && names.insert(name),
            "duplicate Avro field or ID"
        );
        let extra;
        let want = if is_partition_record {
            required
                .iter()
                .find(|w| w["field-id"] == id)
                .with_context(|| format!("unknown partition field {name} ({id})"))?
        } else if let Some(want) = required
            .iter()
            .find(|w| w["name"] == name || w["field-id"] == id)
        {
            want
        } else {
            extra = statistic(string(expected, "name")?, name)
                .with_context(|| format!("unknown or misplaced Iceberg field {name} ({id})"))?;
            &extra
        };
        if is_partition_record {
            r102.names.insert(id, name.to_owned());
        } else {
            ensure!(
                want["name"] == name && want["field-id"] == id,
                "incorrect Iceberg field ID for {name}"
            );
        }
        let (mut ty, mut target) = (&f["type"], &want["type"]);
        if target.is_array() {
            let union = ty.as_array().context("expected optional Avro field")?;
            ensure!(
                union.len() == 2 && union[0] == "null",
                "invalid optional field {name}"
            );
            ty = &union[1];
            target = &target[1];
        }
        let allow_widening = is_partition_record && dropped_partition_ids.contains(&id);
        validate_type(ty, target, allow_widening, dropped_partition_ids, ids, r102)
            .with_context(|| format!("invalid Avro field {name}"))?;
        if is_partition_record
            && ty["logicalType"].as_str() == Some("decimal")
            && let Some(actual_p) = ty["precision"].as_u64().and_then(|v| u8::try_from(v).ok())
        {
            r102.decimal_precisions.insert(id, actual_p);
        }
    }
    for want in required {
        if is_partition_record {
            let id = number(want, "field-id")?;
            ensure!(
                r102.names.contains_key(&id),
                "missing partition Avro field {} ({id})",
                want["name"]
            );
        } else {
            ensure!(
                want["type"].is_array() || names.contains(string(want, "name")?),
                "missing required Avro field {}",
                want["name"]
            );
        }
    }
    Ok(())
}

fn manifest_header<'a>(
    table: &'a Table,
    file: &Container<'_>,
    content: u64,
    spec: &Value,
) -> Result<(bool, &'a Value)> {
    let version = file.header("format-version")?.parse::<u8>()?;
    ensure!(
        (2..=table.format()).contains(&version),
        "invalid manifest version"
    );
    let schema_id = file.header("schema-id")?.parse::<i32>()?;
    let schema: Value = serde_json::from_str(file.header("schema")?)?;
    let known = table.metadata["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["schema-id"] == schema_id)
        .context("unknown manifest schema")?;
    ensure!(
        schema["type"] == "struct"
            && schema["schema-id"] == schema_id
            && schema["fields"] == known["fields"],
        "manifest schema mismatch"
    );
    ensure!(
        file.header("partition-spec-id")?.parse::<i32>()? == spec["spec-id"]
            && serde_json::from_str::<Value>(file.header("partition-spec")?)? == spec["fields"],
        "invalid manifest spec"
    );
    ensure!(
        file.header("content")? == if content == 0 { "data" } else { "deletes" },
        "manifest content mismatch"
    );
    Ok((version == 3, known))
}
fn number(v: &Value, name: &str) -> Result<u64> {
    v[name]
        .as_u64()
        .with_context(|| format!("invalid Iceberg {name}"))
}
fn string<'a>(v: &'a Value, name: &str) -> Result<&'a str> {
    v[name]
        .as_str()
        .with_context(|| format!("invalid Iceberg {name}"))
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
/// Live file descriptor after snapshot and sequence inheritance. The writer
/// infers ADDED from the proposed snapshot ID and takes removals separately.
pub struct Entry {
    pub path: String,
    pub spec_id: i32,
    pub partition: BTreeMap<String, Literal>,
    pub count: u64,
    pub size: u64,
    pub snapshot: i64,
    /// Data sequence used to determine which deletes apply.
    pub sequence: u64,
    pub file_sequence: u64,
    pub first_row: Option<u64>,
    /// Decoded from a retained, unallocated snapshot of an upgraded table.
    pub pre_upgrade: bool,
    /// 0 for data, 1 for position deletes (including DVs), 2 for equality deletes.
    pub content: u64,
    pub reference: Option<String>,
    pub offset: Option<u64>,
    pub length: Option<u64>,
    pub equality_ids: Vec<i32>,
    /// Optional column-level metrics and min/max bounds for pruning.
    pub stats: ColumnStats,
    /// Optional non-default data file format (e.g. `"GOOSE"`, `"ORC"`, `"AVRO"`).
    /// `None` denotes the default `"PARQUET"` (or `"PUFFIN"` when `offset.is_some()`).
    pub file_format: Option<String>,
}

impl Entry {
    /// Immutable file identity across rewrites and schema promotions. Row
    /// assignments are checked separately because v2 files can acquire them
    /// independently on sibling branches.
    pub fn provenance(&self) -> Result<Self> {
        let mut file = self.clone();
        file.path = object_key(&self.path)?;
        file.reference = self.reference.as_deref().map(object_key).transpose()?;
        file.pre_upgrade = false;
        file.first_row = None;
        file.stats = ColumnStats::default();
        // Decimal literals are already unscaled integers. Schema evolution
        // requires the scale to stay fixed when precision increases.
        for value in file.partition.values_mut() {
            match value {
                Literal::Int(n) => *value = Literal::Long((*n).into()),
                Literal::Float(x) => *value = Literal::Double((*x).into()),
                _ => {}
            }
        }
        Ok(file)
    }
}

fn partition_spec(table: &Table, id: i32) -> Result<&Value> {
    table.json()["partition-specs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["spec-id"] == id)
        .context("unknown partition spec")
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ManifestFile {
    pub manifest_path: String,
    pub manifest_length: u64,
    pub partition_spec_id: i32,
    pub content: u64,
    pub sequence_number: u64,
    pub min_sequence_number: u64,
    pub added_snapshot_id: i64,
    pub added_files_count: u32,
    pub existing_files_count: u32,
    pub deleted_files_count: u32,
    pub added_rows_count: u64,
    pub existing_rows_count: u64,
    pub deleted_rows_count: u64,
    pub first_row_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitions: Option<Vec<PartitionFieldSummary>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_metadata: Option<Vec<u8>>,
}

fn validate_manifest_descriptor(snap: &Snapshot, m: &ManifestFile, v3: bool) -> Result<()> {
    ensure!(
        m.manifest_length > 0
            && m.partition_spec_id >= 0
            && m.content <= 1
            && m.min_sequence_number <= m.sequence_number
            && m.sequence_number <= snap.sequence_number
            && m.added_snapshot_id > 0
            && (m.sequence_number == snap.sequence_number)
                == (m.added_snapshot_id == snap.snapshot_id),
        "invalid manifest descriptor"
    );
    ensure!(
        m.first_row_id.is_some() == (v3 && m.content == 0),
        "invalid manifest first row"
    );
    Ok(())
}

// Schema validation has already checked field names, IDs and types.
// Consume fields in any writer order without allocating a lookup map.
struct Record(Vec<(String, Datum)>);

impl Record {
    fn new(value: Datum) -> Result<Self> {
        let Datum::Record(fields) = value else {
            bail!("expected Avro record")
        };
        Ok(Self(fields))
    }

    fn take(&mut self, name: &str) -> Datum {
        let Some(i) = self.0.iter().position(|(k, _)| k == name) else {
            return Datum::Null;
        };
        match self.0.swap_remove(i).1 {
            Datum::Union(_, inner) => *inner,
            value => value,
        }
    }

    fn optional<T: TryFrom<i64>>(&mut self, name: &str) -> Result<Option<T>> {
        let n = match self.take(name) {
            Datum::Null => return Ok(None),
            Datum::Long(n) => n,
            Datum::Int(n) => i64::from(n),
            _ => bail!("invalid Iceberg {name}"),
        };
        Ok(Some(
            T::try_from(n)
                .ok()
                .with_context(|| format!("invalid Iceberg {name}"))?,
        ))
    }

    fn number<T: TryFrom<i64>>(&mut self, name: &str) -> Result<T> {
        self.optional(name)?
            .with_context(|| format!("missing Iceberg {name}"))
    }

    fn string(&mut self, name: &str) -> Result<String> {
        let Datum::String(s) = self.take(name) else {
            bail!("invalid Iceberg {name}")
        };
        Ok(s)
    }
}

pub fn decode_list(snap: &Snapshot, bytes: &[u8]) -> Result<Vec<ManifestFile>> {
    let list = Container::open(bytes)?;
    let v3 = check_list_header(snap, bytes, &list)?;
    let mut paths = BTreeSet::new();
    list.records(list_schema(v3, false, false))?
        .into_iter()
        .map(|mut v| {
            let partitions = stats::read_partition_summaries(&mut v)?;
            let mut r = Record::new(v)?;
            let m = ManifestFile {
                manifest_path: r.string("manifest_path")?,
                manifest_length: r.number("manifest_length")?,
                partition_spec_id: r.number("partition_spec_id")?,
                content: r.number("content")?,
                sequence_number: r.number("sequence_number")?,
                min_sequence_number: r.number("min_sequence_number")?,
                added_snapshot_id: r.number("added_snapshot_id")?,
                added_files_count: r.number("added_files_count")?,
                existing_files_count: r.number("existing_files_count")?,
                deleted_files_count: r.number("deleted_files_count")?,
                added_rows_count: r.number("added_rows_count")?,
                existing_rows_count: r.number("existing_rows_count")?,
                deleted_rows_count: r.number("deleted_rows_count")?,
                first_row_id: r.optional("first_row_id")?,
                partitions,
                key_metadata: match r.take("key_metadata") {
                    Datum::Null => None,
                    Datum::Bytes(bytes) => Some(bytes),
                    _ => bail!("invalid key metadata"),
                },
            };
            ensure!(
                paths.insert(object_key(&m.manifest_path)?),
                "invalid manifest descriptor"
            );
            validate_manifest_descriptor(snap, &m, v3)?;
            Ok(m)
        })
        .collect()
}

/// Recheck snapshot-specific constraints on a shared, already decoded list.
pub fn validate_shared_list(
    snap: &Snapshot,
    bytes: &[u8],
    manifests: &[ManifestFile],
) -> Result<()> {
    let v3 = check_list_header(snap, bytes, &Container::open(bytes)?)?;
    for m in manifests {
        validate_manifest_descriptor(snap, m, v3)?;
    }
    Ok(())
}

fn check_list_header(snap: &Snapshot, bytes: &[u8], list: &Container<'_>) -> Result<bool> {
    if let Some(check) = snap.summary.get("gooseflow.manifest-crc32") {
        ensure!(
            check == &crc32fast::hash(bytes).to_string(),
            "list checksum mismatch"
        );
    }
    let v3 = snap.allocation()?.is_some();
    for (key, value) in [
        ("snapshot-id", snap.snapshot_id.to_string()),
        ("sequence-number", snap.sequence_number.to_string()),
        (
            "parent-snapshot-id",
            json!(snap.parent_snapshot_id).to_string(),
        ),
        ("format-version", if v3 { "3" } else { "2" }.to_string()),
    ] {
        if list.metadata.contains_key(key) {
            ensure!(list.header(key)? == value, "invalid manifest list {key}");
        }
    }

    Ok(v3)
}

/// Typed history-validation error raised when an incremental (Tier 2b) pass
/// encounters a reference that may only be provable with full snapshot history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryValidationError(String);

impl HistoryValidationError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl std::fmt::Display for HistoryValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for HistoryValidationError {}

#[derive(Default)]
struct PathHistory {
    // A missing key means the object wasn't live. A null allocation means it
    // was live in a pre-upgrade snapshot.
    by_snapshot: BTreeMap<i64, Option<u64>>,
    published: BTreeSet<Option<u64>>,
}

impl PathHistory {
    fn ancestor(
        &self,
        parents: &BTreeMap<i64, Option<i64>>,
        snapshot: &Snapshot,
    ) -> Option<Option<u64>> {
        if self.by_snapshot.is_empty() {
            return None;
        }
        let mut ancestor = snapshot.parent_snapshot_id;
        while let Some(id) = ancestor {
            // Only fully validated snapshots have a parent-map entry.
            ancestor = *parents.get(&id)?;
            if let Some(first) = self.by_snapshot.get(&id) {
                return Some(*first);
            }
        }
        None
    }

    fn check(
        &self,
        previous: Option<Option<u64>>,
        snapshot: &Snapshot,
        path: &str,
        first: Option<u64>,
    ) -> Result<()> {
        match previous {
            Some(Some(old)) => ensure!(first == Some(old), "changed row allocation for {path}"),
            Some(None) => {
                // A sibling upgrading the same v2 object may copy a published
                // assignment or reserve its own disjoint IDs.
                if !(first.is_none()
                    || self.published.contains(&first)
                    || snapshot.allocation()?.is_some_and(|range| {
                        first.is_some_and(|start| start >= range.start && start <= range.end)
                    }))
                {
                    return Err(HistoryValidationError::new(format!(
                        "unreserved upgrade allocation for {path}"
                    ))
                    .into());
                }
            }
            None => ensure!(
                self.by_snapshot.is_empty() || self.published.contains(&first),
                "changed row allocation for {path}"
            ),
        }
        Ok(())
    }

    fn record(&mut self, snapshot: &Snapshot, first: Option<u64>, anchor: bool) {
        self.by_snapshot.insert(snapshot.snapshot_id, first);
        if anchor {
            self.published.insert(first);
        }
    }
}

struct DataFileHistory {
    origin: Entry,
    allocations: PathHistory,
    writer: Option<i32>,
    newly_added: bool,
}

/// Track the nearest live ancestor of each canonical path. Callers supply
/// snapshots in sequence order, including ancestors about to expire.
#[derive(Default)]
pub struct AllocationHistory {
    parents: BTreeMap<i64, Option<i64>>,
    manifests: BTreeMap<String, PathHistory>,
    files: BTreeMap<String, DataFileHistory>,
    // Sequence at which each new maximum writer schema ID was observed.
    max_schema_by_sequence: BTreeMap<u64, i32>,
}

/// Check whether existing branch heads still have the same reader.
pub fn retains_branch_heads(prior: &Table, next: &Table) -> bool {
    let old = prior.branch_heads();
    next.branch_heads()
        .iter()
        .all(|id| old.contains(id) || !prior.snapshots.contains_key(id))
}

impl AllocationHistory {
    /// Seed the exact monotonic schema-usage staircase from immutable prior snapshot metadata
    /// when historical snapshot manifests are skipped (zero I/O).
    pub fn seed_writers(&mut self, prior: &Table) {
        let mut ordered: Vec<_> = prior.snapshots().values().collect();
        ordered.sort_unstable_by_key(|s| s.sequence_number);
        let single_schema = prior.json()["schemas"]
            .as_array()
            .is_some_and(|schemas| schemas.len() == 1);
        for s in ordered {
            let id = s
                .schema_id
                .or_else(|| single_schema.then_some(prior.schema_id()));
            if let Some(id) = id
                && self
                    .max_schema_by_sequence
                    .last_key_value()
                    .is_none_or(|(_, &last)| id > last)
            {
                self.max_schema_by_sequence.insert(s.sequence_number, id);
            }
        }
    }

    /// Validate a standalone history in sequence order.
    pub fn observe(
        &mut self,
        snapshot: &Snapshot,
        list: &[ManifestFile],
        entries: &[Entry],
    ) -> Result<()> {
        self.observe_commit(None, snapshot, list, entries)
    }

    /// The catalog verifies retained snapshots are immutable before calling
    /// this method. Seed their assignments even if their original donor has
    /// expired. A new snapshot can establish provenance for its descendants
    /// without making its allocations available to sibling branches.
    pub fn observe_commit(
        &mut self,
        prior: Option<&Table>,
        snapshot: &Snapshot,
        list: &[ManifestFile],
        entries: &[Entry],
    ) -> Result<()> {
        let published = prior.is_some_and(|t| t.snapshots.contains_key(&snapshot.snapshot_id));
        let anchor = published || prior.is_none();
        for m in list.iter().filter(|m| m.content == 0) {
            let history = self
                .manifests
                .entry(object_key(&m.manifest_path)?)
                .or_default();
            if !published {
                let previous = history.ancestor(&self.parents, snapshot);
                history.check(previous, snapshot, &m.manifest_path, m.first_row_id)?;
            }
            history.record(snapshot, m.first_row_id, anchor);
        }
        for e in entries.iter().filter(|e| e.content == 0) {
            let file = e.provenance()?;
            let data = self
                .files
                .entry(file.path.clone())
                .or_insert_with(|| DataFileHistory {
                    origin: file.clone(),
                    allocations: PathHistory::default(),
                    writer: None,
                    newly_added: false,
                });
            let history = &mut data.allocations;
            if !published {
                let previous = history.ancestor(&self.parents, snapshot);
                let added = e.snapshot == snapshot.snapshot_id
                    && e.file_sequence == snapshot.sequence_number;
                if !added && previous.is_none() {
                    return Err(HistoryValidationError::new(format!(
                        "unpublished existing data file {}",
                        e.path
                    ))
                    .into());
                }
                history.check(previous, snapshot, &e.path, e.first_row)?;
                if added {
                    ensure!(
                        history.by_snapshot.is_empty(),
                        "reintroduced data file {}",
                        e.path
                    );
                }
            }
            ensure!(
                data.origin == file,
                "inconsistent data file provenance for {}",
                e.path
            );
            history.record(snapshot, e.first_row, anchor);
        }
        self.parents
            .insert(snapshot.snapshot_id, snapshot.parent_snapshot_id);
        Ok(())
    }

    /// Track writers alongside immutable file identities, in sequence order.
    /// Only an ADDED entry can establish a file's original writer schema.
    pub fn observe_decoded(
        &mut self,
        prior: Option<&Table>,
        snapshot: &Snapshot,
        list: &[ManifestFile],
        decoded: &DecodedSnapshot,
    ) -> Result<()> {
        self.observe_commit(prior, snapshot, list, &decoded.entries)?;
        let published = prior.is_some_and(|t| t.snapshots.contains_key(&snapshot.snapshot_id));
        let mut schema = snapshot.schema_id;
        for (key, &id) in &decoded.added_data {
            let data = self.files.get_mut(key).context("unknown data file")?;
            let added_here = data.origin.snapshot == snapshot.snapshot_id;
            if added_here {
                data.newly_added = !published;
                // A snapshot may omit its schema ID. Its new ADDED manifests
                // still prove which schemas were in use at this sequence.
                schema = schema.max(Some(id));
            }
            // Retained ADDED manifests can outlive their creating snapshot.
            // A proposal cannot invent an expired origin or change its writer.
            if !(data.writer == Some(id) || (data.writer.is_none() && (published || added_here))) {
                return Err(HistoryValidationError::new(format!(
                    "unverified or conflicting writer schema for {key}"
                ))
                .into());
            }
            data.writer = Some(id);
        }
        if let Some(id) = schema
            && self
                .max_schema_by_sequence
                .last_key_value()
                .is_none_or(|(_, &last)| id > last)
        {
            self.max_schema_by_sequence
                .insert(snapshot.sequence_number, id);
        }
        Ok(())
    }

    /// After observing the union of snapshots, check every proposed write
    /// (including ones replaced in this update) and each live branch file.
    pub fn validate_writers(&self, prior: Option<&Table>, next: &Table) -> Result<()> {
        let heads = next.branch_heads();
        // Once an addition expires, an unchanged reader can keep reading
        // the same live files. A rollback or a newly exposed file still
        // needs proof of its original writer.
        let unchanged_heads = prior
            .filter(|p| p.schema_id() == next.schema_id())
            .map(Table::branch_heads)
            .unwrap_or_default();
        // For a given writer the latest file sequence (when the file was physically
        // written, unforgeable via backdated data sequence numbers) has the strictest
        // default check. Keep proposed additions distinct from prior files.
        let mut writers = BTreeMap::new();
        for data in self.files.values() {
            let live = |id: &i64| data.allocations.by_snapshot.contains_key(id);
            if data.newly_added
                || heads.iter().any(live)
                    && (data.writer.is_some() || !unchanged_heads.iter().any(live))
            {
                let latest = writers.entry((data.writer, data.newly_added)).or_insert(0);
                *latest = (*latest).max(data.origin.file_sequence);
            }
        }
        for ((writer, newly_added), sequence) in writers {
            let earlier_schema = self
                .max_schema_by_sequence
                .range(..sequence)
                .next_back()
                .map(|(_, &id)| id);
            next.validate_data_writer(prior, writer, newly_added, earlier_schema)?;
        }
        Ok(())
    }
}

/// Fully check a snapshot, including counters, file uniqueness and ranges across manifests.
pub fn decode(
    table: &Table,
    snap: &Snapshot,
    list: &[u8],
    objects: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<Entry>> {
    Ok(decode_with_writers(table, snap, list, objects)?.entries)
}

/// Only ADDED data entries attest to a file's writer. A manifest rewrite
/// may carry EXISTING files written with an entirely different schema.
pub struct DecodedSnapshot {
    pub entries: Vec<Entry>,
    /// Canonical data file key to the validated manifest header's schema ID.
    added_data: BTreeMap<String, i32>,
}

/// Decoded entries and validation metadata for a single Iceberg manifest file.
pub struct DecodedManifest {
    pub entries: Vec<Entry>,
    pub writer_schema_id: i32,
    added_data: BTreeMap<String, i32>,
    formats: BTreeMap<String, (bool, u64)>,
    dv_targets: BTreeSet<String>,
    paths: BTreeSet<(String, Option<u64>)>,
    ranges: Vec<(u64, u64)>,
    first_assigned_in_range: Option<u64>,
    last_assigned_end: Option<u64>,
}

/// Decode and validate a single manifest file against its manifest-list descriptor.
///
/// Callers that prune manifests from [`decode_list`] can fetch only surviving
/// manifest objects and pass each one here independently.
pub fn decode_manifest_one(
    table: &Table,
    snap: &Snapshot,
    m: &ManifestFile,
    bytes: &[u8],
) -> Result<DecodedManifest> {
    let body = ManifestBody::parse(table, m, bytes)?;
    validate_body(table, snap, m, body)
}

// The immutable records are independent of the list that supplies sequence
// numbers and row allocations. Retention can reuse them across branches.
#[derive(Clone)]
struct ManifestBody {
    spec_id: i32,
    kind: u64,
    manifest_v3: bool,
    writer_id: i32,
    records: Vec<FileRecord>,
}

#[derive(Clone)]
struct FileRecord {
    status: usize,
    snapshot: Option<i64>,
    sequence: Option<u64>,
    file_sequence: Option<u64>,
    file: Entry,
}

impl ManifestBody {
    fn parse(table: &Table, m: &ManifestFile, bytes: &[u8]) -> Result<Self> {
        ensure!(
            bytes.len() as u64 == m.manifest_length,
            "incorrect manifest length"
        );
        let spec = partition_spec(table, m.partition_spec_id)?;
        let kind = m.content;
        let manifest = Container::open(bytes)?;
        let (manifest_v3, writer_schema) = manifest_header(table, &manifest, kind, spec)?;
        let writer_id = writer_schema["schema-id"].as_i64().unwrap() as i32;
        let partition = PartitionField::resolve(table, writer_schema, spec)?;
        let schema = entry_schema(
            manifest_v3,
            partition.iter().map(|f| f.schema.clone()).collect(),
            false,
        );
        let dropped_partition_ids: BTreeSet<u64> = partition
            .iter()
            .filter(|f| f.dropped_source)
            .map(|f| f.id)
            .collect();
        let mut records = Vec::new();
        let (raw_records, r102) = manifest.records_with_r102(schema, &dropped_partition_ids)?;
        for mut datum in raw_records {
            let values = partition::read(&mut datum, &partition, &r102)?;
            let entry_stats = stats::read_entry_stats(&mut datum)?;
            let mut e = Record::new(datum)?;
            let status: usize = e.number("status")?;
            ensure!(status <= 2, "invalid entry status");
            let mut d = Record::new(e.take("data_file"))?;
            let count = d.number("record_count")?;
            let content: u64 = d.number("content")?;
            let mut file = Entry {
                count,
                content,
                spec_id: m.partition_spec_id,
                partition: values,
                stats: entry_stats,
                ..Entry::default()
            };
            if status != 2 {
                let path = d.string("file_path")?;
                ensure!(!path.is_empty(), "missing file path");
                let offset: Option<u64> = d.optional("content_offset")?;
                let length: Option<u64> = d.optional("content_size_in_bytes")?;
                let reference: Option<String> = match d.take("referenced_data_file") {
                    Datum::Null => None,
                    Datum::String(path) => Some(path),
                    _ => bail!("invalid delete reference"),
                };
                ensure!(
                    reference
                        .as_ref()
                        .is_none_or(|r| content == 1 && !r.is_empty()),
                    "unexpected delete reference"
                );
                let mut raw_format = d.string("file_format")?;
                raw_format.make_ascii_uppercase();
                let size: u64 = d.number("file_size_in_bytes")?;
                let first_row: Option<u64> = d.optional("first_row_id")?;
                ensure!(
                    first_row.is_none() || content == 0,
                    "row ID on a delete file"
                );
                let equality_ids = match (content, d.take("equality_ids")) {
                    (2, Datum::Array(items)) => {
                        let ids = items
                            .into_iter()
                            .map(|v| match v {
                                Datum::Int(id) => Ok(id),
                                _ => bail!("invalid equality ID"),
                            })
                            .collect::<Result<Vec<_>>>()?;
                        crate::deletes::equality_fields(table, &ids)?;
                        ids
                    }
                    (0 | 1, Datum::Null) => Vec::new(),
                    _ => bail!("unexpected equality IDs"),
                };

                file.path = path;
                file.size = size;
                file.offset = offset;
                file.length = length;
                file.reference = reference;
                file.file_format = Some(raw_format);
                file.first_row = first_row;
                file.equality_ids = equality_ids;
            }
            records.push(FileRecord {
                status,
                file,
                snapshot: e.optional("snapshot_id")?,
                sequence: e.optional("sequence_number")?,
                file_sequence: e.optional("file_sequence_number")?,
            });
        }
        Ok(Self {
            spec_id: m.partition_spec_id,
            kind,
            manifest_v3,
            writer_id,
            records,
        })
    }
}

fn validate_body(
    table: &Table,
    snap: &Snapshot,
    m: &ManifestFile,
    body: ManifestBody,
) -> Result<DecodedManifest> {
    let ManifestBody {
        spec_id,
        kind,
        manifest_v3,
        writer_id,
        records,
    } = body;
    ensure!(
        spec_id == m.partition_spec_id && kind == m.content,
        "manifest header mismatch"
    );
    let allocation = snap.allocation()?;
    let v3 = allocation.is_some();
    ensure!(!v3 || table.format() == 3, "unexpected row IDs");
    validate_manifest_descriptor(snap, m, v3)?;
    let spec = partition_spec(table, m.partition_spec_id)?;
    ensure!(
        m.partitions
            .as_ref()
            .is_none_or(|p| p.len() == spec["fields"].as_array().unwrap().len()),
        "partition summary count mismatch"
    );
    let seq = m.sequence_number;
    let min_seq = m.min_sequence_number;
    let added = m.added_snapshot_id;
    ensure!(
        table
            .snapshots
            .get(&added)
            .is_none_or(|s| s.sequence_number == seq),
        "invalid manifest snapshot"
    );
    // A rewrite uses its creating snapshot's schema even when every
    // file is EXISTING and retains its original writer.
    if kind == 0 && added == snap.snapshot_id {
        ensure!(
            snap.schema_id.is_none_or(|declared| declared == writer_id),
            "snapshot {} disagrees with data writer schema {writer_id}",
            snap.snapshot_id
        );
    }
    ensure!(!manifest_v3 || v3, "v3 manifest in old snapshot");
    let mut live_min = seq;
    let mut alloc = m.first_row_id;
    let mut local_cursor = allocation.as_ref().map_or(0, |range| range.start);
    if let Some(first) = alloc {
        let range = allocation.as_ref().context("unexpected row ID")?;
        ensure!(
            first <= range.end && (added != snap.snapshot_id || first >= range.start),
            "manifest outside snapshot allocation"
        );
        if added == snap.snapshot_id {
            local_cursor = first;
        }
    }
    let mut entries = Vec::new();
    let mut added_data = BTreeMap::new();
    let mut paths = BTreeSet::new();
    let mut formats = BTreeMap::new();
    let mut dv_targets = BTreeSet::new();
    let mut ranges = Vec::new();
    let mut first_assigned_in_range = None;
    let mut last_assigned_end = None;
    let mut files = [0u64; 3];
    let mut rows = [0u64; 3];
    for record in records {
        let FileRecord {
            status,
            snapshot,
            sequence,
            file_sequence,
            mut file,
        } = record;
        let Entry {
            count,
            content,
            size,
            offset,
            length,
            mut first_row,
            ..
        } = file;
        files[status] += 1;
        rows[status] = rows[status]
            .checked_add(count)
            .context("row count overflow")?;
        ensure!(
            content <= 2 && kind == content.min(1),
            "invalid entry content"
        );
        let inherit = (status == 1).then_some(seq);
        let sequence = sequence.or(inherit).context("invalid sequence")?;
        let file_sequence = file_sequence.or(inherit).context("invalid sequence")?;
        ensure!(
            sequence <= file_sequence && file_sequence <= seq,
            "invalid sequence"
        );
        // Snapshot inheritance is independent of the sequence rules.
        let snapshot = snapshot.unwrap_or(added);
        ensure!(
            snapshot > 0
                && (status == 0 || snapshot == added)
                && (status != 1 || file_sequence == seq)
                && (content != 0 || status != 0 || file_sequence < seq),
            "invalid entry snapshot or file sequence"
        );
        if status == 2 {
            continue;
        }
        live_min = live_min.min(sequence);
        let path = &file.path;
        let reference = &file.reference;
        let raw_format = file.file_format.take().context("missing file format")?;
        let entry_file_format = match raw_format.as_str() {
            "PARQUET" => {
                ensure!(
                    offset.is_none() && length.is_none(),
                    "invalid Parquet descriptor"
                );
                if content == 1 {
                    // The file sequence identifies the original v2 snapshot.
                    // A v3 rewrite can only list that file as EXISTING.
                    ensure!(
                        table.snapshots.get(&snapshot).is_none_or(
                            |s| s.first_row_id.is_none() && s.sequence_number == file_sequence
                        ) && (status == 1 || (snapshot != added && file_sequence < seq))
                            && if manifest_v3 {
                                status == 0
                            } else {
                                (!v3 || added != snap.snapshot_id)
                                    && table
                                        .snapshots
                                        .get(&added)
                                        .is_none_or(|s| s.first_row_id.is_none())
                            },
                        "invalid Parquet descriptor for legacy position delete"
                    );
                }
                None
            }
            "GOOSE" | "ORC" | "AVRO" => {
                ensure!(
                    content == 0 && offset.is_none() && length.is_none(),
                    "invalid {raw_format} data file descriptor"
                );
                Some(raw_format)
            }
            "PUFFIN" => {
                ensure!(
                    table.format() == 3
                        && content == 1
                        && offset.is_some_and(|n| n >= 4)
                        && length.is_some_and(|n| n >= 20)
                        && offset
                            .unwrap()
                            .checked_add(length.unwrap())
                            .is_some_and(|end| { end <= size })
                        && reference.as_ref().is_some_and(|p| !p.is_empty()),
                    "invalid DV descriptor"
                );
                None
            }
            _ => bail!("unsupported file format"),
        };
        if let (Some(_), Some(target)) = (offset, reference) {
            ensure!(
                dv_targets.insert(object_key(target)?),
                "duplicate deletion vector; merge positions into one replacement"
            );
        }
        let key = object_key(path)?;
        ensure!(
            size > 0
                && formats
                    .insert(key.clone(), (offset.is_some(), size))
                    .is_none_or(|v| v == (true, size) && offset.is_some()),
            "inconsistent live file"
        );
        if content == 0 && status == 1 {
            added_data.insert(key.clone(), writer_id);
        }
        ensure!(paths.insert((key, offset)), "duplicate live file");
        let needs_inheritance = content == 0 && first_row.is_none();
        if needs_inheritance && let Some(next) = alloc {
            first_row = Some(next);
            alloc = Some(next.checked_add(count).context("row ID overflow")?);
        }
        if let Some(first) = first_row {
            let end = first.checked_add(count).context("row ID overflow")?;
            let range = allocation.as_ref().context("unexpected row IDs")?;
            // Retained files can predate this reservation. New files and
            // files first assigned IDs on upgrade must fit inside it.
            let assigned_here = added == snap.snapshot_id && (status == 1 || needs_inheritance);
            ensure!(
                end <= range.end
                    && (first >= range.start || (!assigned_here && end <= range.start)),
                "data file outside snapshot row ID range"
            );
            if first >= range.start && count > 0 {
                ensure!(first >= local_cursor, "file allocations out of list order");
                first_assigned_in_range.get_or_insert(first);
                local_cursor = end;
                last_assigned_end = Some(end);
            }
            if count > 0 {
                ranges.push((first, end));
            }
        }
        file.snapshot = snapshot;
        file.sequence = sequence;
        file.file_sequence = file_sequence;
        file.first_row = first_row;
        file.pre_upgrade = table.format() == 3 && !v3;
        file.file_format = entry_file_format;
        entries.push(file);
    }
    ensure!(min_seq == live_min, "incorrect minimum manifest sequence");
    ensure!(
        files
            == [
                u64::from(m.existing_files_count),
                u64::from(m.added_files_count),
                u64::from(m.deleted_files_count)
            ]
            && rows
                == [
                    m.existing_rows_count,
                    m.added_rows_count,
                    m.deleted_rows_count
                ],
        "manifest counters disagree"
    );
    ranges.sort_unstable();
    ensure!(
        ranges.windows(2).all(|pair| pair[0].1 <= pair[1].0),
        "overlapping data file row ID ranges"
    );
    Ok(DecodedManifest {
        entries,
        writer_schema_id: writer_id,
        added_data,
        formats,
        dv_targets,
        paths,
        ranges,
        first_assigned_in_range,
        last_assigned_end,
    })
}

pub fn decode_with_writers(
    table: &Table,
    snap: &Snapshot,
    list: &[u8],
    objects: &BTreeMap<String, Vec<u8>>,
) -> Result<DecodedSnapshot> {
    decode_predecoded(table, snap, &decode_list(snap, list)?, |path| {
        Ok::<_, SpecError>(objects.get(path).context("missing manifest")?.as_slice())
    })
}

/// Validate descriptors already read by [`decode_list`] and their manifest bodies.
pub fn decode_predecoded<'a, E: fmt::Display>(
    table: &Table,
    snap: &Snapshot,
    list: &[ManifestFile],
    mut get: impl FnMut(&str) -> std::result::Result<&'a [u8], E>,
) -> Result<DecodedSnapshot> {
    assemble(table, snap, list, |m| {
        let bytes = get(&m.manifest_path).map_err(|e| SpecError::manifest(e.to_string()))?;
        Ok((bytes, decode_manifest_one(table, snap, m, bytes)?))
    })
}

/// Reuse parsed Avro objects during one read-only traversal of a table.
/// Reapply descriptor, inheritance and cross-manifest checks in each snapshot.
pub struct ManifestCache<'a> {
    table: &'a Table,
    bodies: BTreeMap<&'a str, (&'a [u8], ManifestBody)>,
}

impl<'a> ManifestCache<'a> {
    pub fn new(table: &'a Table) -> Self {
        Self {
            table,
            bodies: BTreeMap::new(),
        }
    }

    pub fn decode<E: fmt::Display>(
        &mut self,
        snap: &Snapshot,
        list: &[ManifestFile],
        mut get: impl FnMut(&str) -> std::result::Result<(&'a str, &'a [u8]), E>,
    ) -> Result<DecodedSnapshot> {
        assemble(self.table, snap, list, |m| {
            let (key, bytes) =
                get(&m.manifest_path).map_err(|e| SpecError::manifest(e.to_string()))?;
            let (bytes, body) = match self.bodies.entry(key) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert((bytes, ManifestBody::parse(self.table, m, bytes)?))
                }
            };
            ensure!(
                bytes.len() as u64 == m.manifest_length,
                "incorrect manifest length"
            );
            Ok((*bytes, validate_body(self.table, snap, m, body.clone())?))
        })
    }
}

fn assemble<'a>(
    table: &Table,
    snap: &Snapshot,
    list: &[ManifestFile],
    mut read: impl FnMut(&ManifestFile) -> Result<(&'a [u8], DecodedManifest)>,
) -> Result<DecodedSnapshot> {
    let mut entries = Vec::new();
    let mut added_data = BTreeMap::new();
    let mut paths = BTreeSet::new();
    let mut formats = BTreeMap::new();
    let mut dv_targets = BTreeSet::new();
    let mut ranges = Vec::new();
    let mut digest = crc32fast::Hasher::new();
    let allocation = snap.allocation()?;
    let v3 = allocation.is_some();
    let mut cursor = allocation.as_ref().map_or(0, |range| range.start);
    ensure!(!v3 || table.format() == 3, "unexpected row IDs");
    for m in list {
        let (manifest, decoded) = read(m)?;
        if snap.summary.contains_key("gooseflow.manifests-crc32") {
            digest.update(manifest);
        }
        // Only the creating snapshot orders a new manifest here.
        // For retained v2 manifests, order the actual inherited ranges
        // below. Explicit existing IDs need no reservation, even when
        // the retained manifest happens to start at this cursor.
        if m.added_snapshot_id == snap.snapshot_id
            && let Some(first) = m.first_row_id
        {
            ensure!(first >= cursor, "manifest allocations out of list order");
            cursor = first;
        }
        if let Some(first_file) = decoded.first_assigned_in_range {
            ensure!(first_file >= cursor, "file allocations out of list order");
            cursor = decoded.last_assigned_end.unwrap();
        }
        for target in decoded.dv_targets {
            ensure!(
                dv_targets.insert(target),
                "duplicate deletion vector; merge positions into one replacement"
            );
        }
        for (key, fmt) in decoded.formats {
            ensure!(
                formats
                    .insert(key, fmt)
                    .is_none_or(|prev| prev == fmt && fmt.0),
                "inconsistent live file"
            );
        }
        for path_key in decoded.paths {
            ensure!(paths.insert(path_key), "duplicate live file");
        }
        added_data.extend(decoded.added_data);
        ranges.extend(decoded.ranges);
        entries.extend(decoded.entries);
    }
    ranges.sort_unstable();
    ensure!(
        ranges.windows(2).all(|pair| pair[0].1 <= pair[1].0),
        "overlapping data file row ID ranges"
    );
    if let Some(check) = snap.summary.get("gooseflow.manifests-crc32") {
        ensure!(
            *check == digest.finalize().to_string(),
            "manifest checksum mismatch"
        );
    }
    Ok(DecodedSnapshot {
        entries,
        added_data,
    })
}

/// Encode one data or delete manifest. The caller supplies a unique sync marker.
/// The first row ID is assigned in list order by allocate_list.
pub fn encode_manifest(
    table: &Table,
    snapshot: &Snapshot,
    path: String,
    live: &[Entry],
    removed: &[Entry],
    marker: [u8; 16],
) -> Result<(ManifestFile, Vec<u8>)> {
    let first = live
        .first()
        .or_else(|| removed.first())
        .context("empty manifest")?;
    let delete = first.content != 0;
    let spec = partition_spec(table, first.spec_id)?;
    let partition = PartitionField::resolve(table, table.schema(), spec)?;
    let kind = if delete { "deletes" } else { "data" };
    let v3 = table.format() == 3;
    let version = table.format().to_string();
    let with_stats = live.iter().chain(removed).any(|e| !e.stats.is_empty());
    let mut blocks = Avro::default();
    let mut block_count = 0;
    let mut body = Avro::default();
    let mut files = [0; 3];
    let mut rows = [0u64; 3];
    let mut min = snapshot.sequence_number;
    for (entry, gone) in live
        .iter()
        .map(|e| (e, false))
        .chain(removed.iter().map(|e| (e, true)))
    {
        ensure!(
            (entry.content != 0) == delete
                && entry.spec_id == first.spec_id
                && entry.content <= 2
                && entry.size <= i64::MAX as u64
                && entry.count <= i64::MAX as u64
                && !entry.path.is_empty()
                && entry.sequence <= entry.file_sequence
                && entry.file_sequence <= snapshot.sequence_number
                && (entry.content == 2) == !entry.equality_ids.is_empty(),
            "invalid manifest entry"
        );
        ensure!(
            entry.size > 0
                && entry.snapshot > 0
                && (entry.snapshot != snapshot.snapshot_id
                    || entry.file_sequence == snapshot.sequence_number)
                && entry
                    .reference
                    .as_ref()
                    .is_none_or(|r| entry.content == 1 && !r.is_empty())
                && entry.first_row.is_none_or(|r| entry.content == 0
                    && r.checked_add(entry.count)
                        .is_some_and(|n| n <= i64::MAX as u64)),
            "invalid file descriptor"
        );
        match (entry.offset, entry.length) {
            (None, None) => {}
            (Some(offset), Some(len)) => ensure!(
                entry.content == 1
                    && entry.reference.is_some()
                    && offset >= 4
                    && len >= 20
                    && offset.checked_add(len).is_some_and(|end| end <= entry.size),
                "invalid DV range"
            ),
            _ => bail!("incomplete DV descriptor"),
        }
        if entry.content == 2 {
            crate::deletes::equality_fields(table, &entry.equality_ids)?;
        }
        ensure!(
            v3 || (entry.first_row.is_none() && entry.offset.is_none() && entry.length.is_none()),
            "v3 descriptor in v2"
        );
        let status = if gone {
            2
        } else {
            usize::from(entry.snapshot == snapshot.snapshot_id)
        };
        ensure!(
            !(v3 && status == 1 && entry.content == 1 && entry.offset.is_none()),
            "merge new positions into a replacement Puffin deletion vector in v3"
        );
        files[status] += 1;
        rows[status] = rows[status]
            .checked_add(entry.count)
            .context("manifest row overflow")?;
        if !gone {
            min = min.min(entry.sequence);
        }
        body.long(status as u64);
        body.optional(Some(if gone {
            snapshot.snapshot_id
        } else {
            entry.snapshot
        } as u64));
        body.optional(Some(entry.sequence));
        body.optional(Some(entry.file_sequence));
        body.long(entry.content);
        body.string(&entry.path);
        body.string(
            entry
                .file_format
                .as_deref()
                .unwrap_or(if entry.offset.is_some() {
                    "PUFFIN"
                } else {
                    "PARQUET"
                }),
        );
        partition::write(&mut body, &partition, &entry.partition)?;
        body.long(entry.count);
        body.long(entry.size);
        body.long(u64::from(entry.content == 2));
        if entry.content == 2 {
            body.long(entry.equality_ids.len() as u64);
            for id in &entry.equality_ids {
                body.long(*id as u64);
            }
            body.long(0);
        }
        if v3 {
            body.optional(if status == 1 { None } else { entry.first_row });
        }
        body.long(entry.reference.is_some() as u64);
        if let Some(path) = &entry.reference {
            body.string(path)
        }
        if v3 {
            body.optional(entry.offset);
            body.optional(entry.length);
        }
        if with_stats {
            stats::write_entry_stats(&mut body, &entry.stats)?;
        }
        block_count += 1;
        if block_count == 4096 || body.0.len() >= 8 << 20 {
            blocks.append_deflate(&mut body, block_count, marker)?;
            block_count = 0;
        }
    }
    blocks.append_deflate(&mut body, block_count, marker)?;
    let mut data = Avro::default().file(
        entry_schema(v3, partition::writer_schema(partition), with_stats),
        &[
            ("avro.codec", "deflate".into()),
            ("schema", table.schema().to_string()),
            ("schema-id", table.schema_id().to_string()),
            ("partition-spec", spec["fields"].to_string()),
            ("partition-spec-id", first.spec_id.to_string()),
            ("format-version", version.clone()),
            ("content", kind.into()),
        ],
        0,
        marker,
    );

    data.extend(blocks.0);

    Ok((
        ManifestFile {
            manifest_path: path,
            manifest_length: data.len() as u64,
            partition_spec_id: first.spec_id,
            content: delete as u64,
            sequence_number: snapshot.sequence_number,
            min_sequence_number: min,
            added_snapshot_id: snapshot.snapshot_id,
            added_files_count: files[1].try_into()?,
            existing_files_count: files[0].try_into()?,
            deleted_files_count: files[2].try_into()?,
            added_rows_count: rows[1],
            existing_rows_count: rows[0],
            deleted_rows_count: rows[2],
            first_row_id: None,
            partitions: None,
            key_metadata: None,
        },
        data,
    ))
}

/// Retained manifests keep their IDs. Reserve conservatively for both added
/// and existing rows when a new or upgraded data manifest first receives IDs.
pub fn allocate_list(
    table: &Table,
    snapshot: &mut Snapshot,
    list: &mut [ManifestFile],
) -> Result<()> {
    if table.format() == 2 {
        return Ok(());
    }
    let mut counts = Vec::new();
    for m in list
        .iter()
        .filter(|m| m.content == 0 && m.first_row_id.is_none())
    {
        counts.push(
            m.added_rows_count
                .checked_add(m.existing_rows_count)
                .context("manifest allocation overflow")?,
        );
    }
    let starts = table.reserve(snapshot, counts)?;
    for (m, start) in list
        .iter_mut()
        .filter(|m| m.content == 0 && m.first_row_id.is_none())
        .zip(starts)
    {
        m.first_row_id = Some(start);
    }
    Ok(())
}

pub fn encode_list(
    snapshot: &Snapshot,
    manifests: &[ManifestFile],
    marker: [u8; 16],
) -> Result<Vec<u8>> {
    let mut blocks = Avro::default();
    let mut block_count = 0u64;
    let mut list = Avro::default();
    let mut rec = Avro::default();
    let v3 = snapshot.allocation()?.is_some();
    let with_partitions = manifests.iter().any(|m| m.partitions.is_some());
    let version = if v3 { "3" } else { "2" }.to_owned();
    let with_key = manifests.iter().any(|m| m.key_metadata.is_some());
    let mut paths = BTreeSet::new();
    for m in manifests {
        validate_manifest_descriptor(snapshot, m, v3)?;
        ensure!(
            paths.insert(object_key(&m.manifest_path)?),
            "duplicate manifest"
        );
        ensure!(
            [
                m.added_files_count,
                m.existing_files_count,
                m.deleted_files_count
            ]
            .into_iter()
            .all(|n| i32::try_from(n).is_ok())
                && m.first_row_id.is_none_or(|id| i64::try_from(id).is_ok()),
            "manifest counter overflow"
        );
        rec.0.clear();
        rec.string(&m.manifest_path);
        for x in [
            m.manifest_length,
            m.partition_spec_id as u64,
            m.content,
            m.sequence_number,
            m.min_sequence_number,
            m.added_snapshot_id as u64,
            u64::from(m.added_files_count),
            u64::from(m.existing_files_count),
            u64::from(m.deleted_files_count),
            m.added_rows_count,
            m.existing_rows_count,
            m.deleted_rows_count,
        ] {
            i64::try_from(x)?;
            rec.long(x)
        }
        if v3 {
            rec.optional(m.first_row_id)
        }
        if with_partitions {
            stats::write_partition_summaries(&mut rec, m.partitions.as_deref());
        }
        if with_key {
            rec.long(m.key_metadata.is_some() as u64);
            if let Some(key) = &m.key_metadata {
                rec.bytes(key);
            }
        }
        if block_count > 0 && list.0.len().saturating_add(rec.0.len()) >= 8 << 20 {
            blocks.append_deflate(&mut list, block_count, marker)?;
            block_count = 0;
        }
        list.0.extend_from_slice(&rec.0);
        block_count += 1;
        if block_count == 4096 || list.0.len() >= 8 << 20 {
            blocks.append_deflate(&mut list, block_count, marker)?;
            block_count = 0;
        }
    }
    blocks.append_deflate(&mut list, block_count, marker)?;
    let mut bytes = Avro::default().file(
        list_schema(v3, with_partitions, with_key),
        &[
            ("avro.codec", "deflate".into()),
            ("snapshot-id", snapshot.snapshot_id.to_string()),
            (
                "parent-snapshot-id",
                json!(snapshot.parent_snapshot_id).to_string(),
            ),
            ("sequence-number", snapshot.sequence_number.to_string()),
            ("format-version", version),
        ],
        0,
        marker,
    );
    bytes.extend(blocks.0);
    if let Some(check) = snapshot.summary.get("gooseflow.manifest-crc32") {
        ensure!(
            check == &crc32fast::hash(&bytes).to_string(),
            "list checksum mismatch"
        );
    }
    Ok(bytes)
}

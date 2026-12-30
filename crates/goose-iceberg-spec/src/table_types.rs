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

//! Typed Iceberg partition specs, sort orders, snapshot selectors, v1 metadata normalization,
//! name-mapping resolution, and canonical metadata JSON serialization.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use crate::Field;
use crate::Snapshot;
use crate::TableMetadata;
use crate::decimal_type;
use crate::error::Context;
use crate::error::Result;
use crate::error::SpecError;
use crate::error::SpecErrorKind;
use crate::error::bail;
use crate::error::ensure;
use crate::fixed_width;
use crate::manifest::decimal_fixed_width;
use crate::transform::Transform;

/// Single field in an Apache Iceberg [`PartitionSpec`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PartitionField {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_id: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_ids: Option<Vec<i32>>,
    pub field_id: i32,
    pub name: String,
    pub transform: String,
}

impl PartitionField {
    /// Construct a single-source partition field.
    pub fn new(
        source_id: i32,
        field_id: i32,
        name: impl Into<String>,
        transform: impl Into<String>,
    ) -> Self {
        Self {
            source_id: Some(source_id),
            source_ids: None,
            field_id,
            name: name.into(),
            transform: transform.into(),
        }
    }

    /// Return `Some(source_id)` when this field uses a single source column (not multi-arg).
    pub fn single_source_id(&self) -> Option<i32> {
        self.source_id.filter(|_| self.source_ids.is_none())
    }

    /// Find the top-level source [`Field`] in `sources`.
    pub fn source<'a>(&self, sources: &'a [Field]) -> Option<&'a Field> {
        let id = self.single_source_id()?;
        sources.iter().find(|f| f.id == id)
    }

    /// Resolve `(source_field, parsed_transform, result_primitive_type)` against `sources`.
    pub fn resolve<'a>(&self, sources: &'a [Field]) -> Option<(&'a Field, Transform, &'a str)> {
        let source = self.source(sources)?;
        let transform = self.transform.parse::<Transform>().ok()?;
        let result_ty = transform.result_type(&source.ty).ok()?;
        Some((source, transform, result_ty))
    }

    /// Compute the physical Avro schema JSON value for this partition field inside `r102`.
    pub fn avro_type(&self, sources: &[Field]) -> Value {
        let tr = self.transform.trim().to_ascii_lowercase();
        if tr == "day" {
            return json!({"type": "int", "logicalType": "date"});
        }
        if matches!(tr.as_str(), "year" | "month" | "hour") || tr.starts_with("bucket[") {
            return json!("int");
        }
        if let Some(source) = self.source(sources)
            && let Some(pt) = source.ty.as_primitive()
        {
            let lower = pt.trim().to_ascii_lowercase();
            if let Some((p, s)) = decimal_type(&lower) {
                return json!({
                    "type": "fixed",
                    "name": format!("decimal_{}", self.field_id),
                    "size": decimal_fixed_width(p),
                    "logicalType": "decimal",
                    "precision": p,
                    "scale": s,
                });
            }
            if let Some(width) = fixed_width(&lower) {
                return json!({
                    "type": "fixed",
                    "name": format!("fixed_{}", self.field_id),
                    "size": width,
                });
            }
            return match lower.as_str() {
                "boolean" => json!("boolean"),
                "int" => json!("int"),
                "date" => json!({"type": "int", "logicalType": "date"}),
                "long" => json!("long"),
                "time" => json!({"type": "long", "logicalType": "time-micros"}),
                "timestamp" => {
                    json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": false})
                }
                "timestamptz" => {
                    json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": true})
                }
                "timestamp_ns" => {
                    json!({"type": "long", "logicalType": "timestamp-nanos", "adjust-to-utc": false})
                }
                "timestamptz_ns" => {
                    json!({"type": "long", "logicalType": "timestamp-nanos", "adjust-to-utc": true})
                }
                "float" => json!("float"),
                "double" => json!("double"),
                "binary" => json!("bytes"),
                "uuid" => json!({
                    "type": "fixed",
                    "name": format!("uuid_{}", self.field_id),
                    "size": 16,
                    "logicalType": "uuid",
                }),
                _ => json!("string"),
            };
        }
        json!("string")
    }
}

/// Apache Iceberg partition specification (`spec-id` + ordered [`PartitionField`]s).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PartitionSpec {
    pub spec_id: i32,
    pub fields: Vec<PartitionField>,
}

impl PartitionSpec {
    /// Construct an unpartitioned spec (`spec-id = 0`, empty fields).
    pub fn unpartitioned() -> Self {
        Self {
            spec_id: 0,
            fields: Vec::new(),
        }
    }
}

/// Assign positional Iceberg v1 partition field IDs (`1000 + index`) wherever `field-id` is
/// omitted in a JSON array of partition fields.
pub fn fill_legacy_partition_field_ids(fields: &mut Value) {
    if let Some(items) = fields.as_array_mut() {
        for (index, item) in items.iter_mut().enumerate() {
            if let Some(field) = item.as_object_mut() {
                field
                    .entry("field-id")
                    .or_insert_with(|| json!(1000 + index as i32));
            }
        }
    }
}

/// Deserialize a JSON array of Iceberg v1/v2/v3 partition fields, backfilling omitted v1
/// `field-id`s starting at `1000`.
pub fn legacy_partition_fields(mut fields: Value) -> Result<Vec<PartitionField>> {
    fill_legacy_partition_field_ids(&mut fields);
    Ok(serde_json::from_value(fields)?)
}

/// Sort direction in an Iceberg [`SortField`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SortDirection {
    Asc,
    Desc,
}

/// Null ordering in an Iceberg [`SortField`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NullOrder {
    NullsFirst,
    NullsLast,
}

/// Single sort key inside an Apache Iceberg [`SortOrder`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SortField {
    pub transform: String,
    pub source_id: i32,
    pub direction: SortDirection,
    pub null_order: NullOrder,
}

/// Apache Iceberg sort order (`order-id` + ordered [`SortField`]s).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SortOrder {
    pub order_id: i32,
    pub fields: Vec<SortField>,
}

impl SortOrder {
    /// Construct the canonical unsorted order (`order-id = 0`, empty fields).
    pub fn unsorted() -> Self {
        Self {
            order_id: 0,
            fields: Vec::new(),
        }
    }
}

/// Kind of named Apache Iceberg snapshot reference (`branch` or `tag`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotRefKind {
    Branch,
    Tag,
}

impl SnapshotRefKind {
    /// Canonical lowercase wire representation (`"branch"` or `"tag"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Branch => "branch",
            Self::Tag => "tag",
        }
    }
}

/// Entry inside `metadata.refs`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotRef {
    pub snapshot_id: i64,
    #[serde(rename = "type")]
    pub kind: SnapshotRefKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_snapshots_to_keep: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_snapshot_age_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ref_age_ms: Option<i64>,
}

/// Selects which Iceberg snapshot to open for reading, time travel, or cloning.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum SnapshotSelector {
    #[default]
    Current,
    SnapshotId(i64),
    TimestampMs(i64),
    Branch(String),
    Tag(String),
}

/// Scopes a nested Parquet/Avro name-mapping child name under `parent_field_id`.
pub fn child_mapping_key(parent_field_id: i32, name: &str) -> String {
    format!("\0{parent_field_id}/{name}")
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct MappedFieldEntry {
    #[serde(default)]
    fields: Vec<MappedFieldEntry>,
    field_id: Option<i32>,
    #[serde(default)]
    names: Vec<String>,
}

/// Parses an Iceberg `schema.name-mapping.default` JSON document into `key -> field_id`,
/// using [`child_mapping_key`] for nested struct/list/map children.
pub fn parse_name_mapping(raw_json: &str) -> Result<BTreeMap<String, i32>> {
    let entries: Vec<MappedFieldEntry> = serde_json::from_str(raw_json).map_err(|e| {
        SpecError::metadata(format!("Invalid schema.name-mapping.default JSON: {e}"))
    })?;
    let mut map = BTreeMap::new();
    let mut pending: Vec<(Option<i32>, MappedFieldEntry)> =
        entries.into_iter().map(|entry| (None, entry)).collect();
    while let Some((parent, entry)) = pending.pop() {
        if let Some(fid) = entry.field_id {
            for name in entry.names {
                let key = parent.map_or_else(|| name.clone(), |id| child_mapping_key(id, &name));
                if map.insert(key, fid).is_some_and(|existing| existing != fid) {
                    bail!(
                        SpecErrorKind::InvalidMetadata,
                        "Conflicting Iceberg name mapping for {name}"
                    );
                }
            }
            pending.extend(entry.fields.into_iter().map(|field| (Some(fid), field)));
        }
    }
    Ok(map)
}

/// Normalize an Apache Iceberg v1 `TableMetadata` JSON document into v2-compatible structural
/// shape so read-only consumers can inspect v1/v2/v3 metadata through [`TableMetadata`].
///
/// Format v2/v3 documents are returned unchanged without relaxing v2/v3 validation rules.
pub fn normalize_v1_metadata_json(mut raw: Value) -> Result<Value> {
    let Some(obj) = raw.as_object_mut() else {
        bail!(
            SpecErrorKind::InvalidMetadata,
            "TableMetadata must be a JSON object"
        );
    };
    if obj.get("format-version").and_then(Value::as_i64) != Some(1) {
        return Ok(raw);
    }

    obj.insert("format-version".into(), json!(2));
    if obj
        .get("table-uuid")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        obj.insert(
            "table-uuid".into(),
            json!("00000000-0000-0000-0000-000000000000"),
        );
    }
    if !obj.contains_key("schemas")
        && let Some(mut schema) = obj.remove("schema")
        && let Some(fields) = schema.as_object_mut()
    {
        fields.entry("type").or_insert_with(|| json!("struct"));
        let id = fields
            .entry("schema-id")
            .or_insert_with(|| json!(0))
            .clone();
        obj.entry("current-schema-id").or_insert(id);
        obj.insert("schemas".into(), Value::Array(vec![schema]));
    }
    let default_spec = obj
        .get("default-spec-id")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    obj.entry("default-spec-id")
        .or_insert_with(|| json!(default_spec));
    if let Some(specs) = obj.get_mut("partition-specs").and_then(Value::as_array_mut) {
        for spec in specs {
            if let Some(fields) = spec.as_object_mut().and_then(|s| s.get_mut("fields")) {
                fill_legacy_partition_field_ids(fields);
            }
        }
    } else if let Some(mut legacy_fields) = obj.remove("partition-spec") {
        fill_legacy_partition_field_ids(&mut legacy_fields);
        obj.insert(
            "partition-specs".into(),
            json!([{"spec-id": default_spec, "fields": legacy_fields}]),
        );
    } else {
        obj.insert(
            "partition-specs".into(),
            json!([{"spec-id": default_spec, "fields": []}]),
        );
    }

    let max_part_id = obj
        .get("partition-specs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .flat_map(|s| s.get("fields").and_then(Value::as_array))
        .flatten()
        .filter_map(|f| f.get("field-id").and_then(Value::as_i64))
        .fold(999i64, i64::max);
    let recorded_part = obj
        .get("last-partition-id")
        .and_then(Value::as_i64)
        .unwrap_or(999);
    obj.insert(
        "last-partition-id".into(),
        json!(recorded_part.max(max_part_id)),
    );

    obj.entry("sort-orders")
        .or_insert_with(|| json!([{"order-id": 0, "fields": []}]));
    obj.entry("default-sort-order-id")
        .or_insert_with(|| json!(0));

    let mut max_seq = obj
        .get("last-sequence-number")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if let Some(snaps) = obj.get_mut("snapshots").and_then(Value::as_array_mut) {
        for (idx, snap) in snaps.iter_mut().enumerate() {
            if let Some(s) = snap.as_object_mut() {
                let seq = s
                    .get("sequence-number")
                    .and_then(Value::as_u64)
                    .filter(|&n| n > 0)
                    .unwrap_or((idx + 1) as u64);
                s.insert("sequence-number".into(), json!(seq));
                max_seq = max_seq.max(seq);
                let summary = s.entry("summary").or_insert_with(|| json!({}));
                if let Some(sum_obj) = summary.as_object_mut() {
                    sum_obj
                        .entry("operation")
                        .or_insert_with(|| json!("append"));
                }
            }
        }
    }
    obj.insert("last-sequence-number".into(), json!(max_seq));
    if let Some(cur) = obj
        .get("current-snapshot-id")
        .and_then(Value::as_i64)
        .filter(|&id| id > 0)
    {
        let refs = obj.entry("refs").or_insert_with(|| json!({}));
        if let Some(refs_obj) = refs.as_object_mut() {
            refs_obj
                .entry("main")
                .or_insert_with(|| json!({"type": "branch", "snapshot-id": cur}));
        }
    }
    Ok(raw)
}

/// Finalizes and pretty-prints an Iceberg `TableMetadata` JSON object for atomic publication:
/// populates default `sort-orders`, `default-sort-order-id`, `statistics`, `partition-statistics`,
/// recomputes `last-partition-id`, synchronizes `refs.main` and `snapshot-log` with
/// `current-snapshot-id`, and appends/truncates `metadata-log` according to
/// `write.metadata.previous-versions-max` (default `100`).
pub fn finalize_table_metadata_json(
    mut json: Value,
    prior_meta_log: Option<(i64, String)>,
) -> Result<Vec<u8>> {
    let fields = json
        .as_object_mut()
        .context("Iceberg metadata must serialize as a JSON object")?;
    fields
        .entry("sort-orders")
        .or_insert_with(|| json!([{"order-id": 0, "fields": []}]));
    fields
        .entry("default-sort-order-id")
        .or_insert_with(|| json!(0));
    fields.entry("statistics").or_insert_with(|| json!([]));
    fields
        .entry("partition-statistics")
        .or_insert_with(|| json!([]));

    let recorded_last_part = fields
        .get("last-partition-id")
        .map(|v| {
            v.as_i64()
                .and_then(|id| i32::try_from(id).ok())
                .context("Invalid Iceberg last-partition-id")
        })
        .transpose()?
        .unwrap_or(999);
    let max_part = fields
        .get("partition-specs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .flat_map(|s| s.get("fields").and_then(Value::as_array))
        .flatten()
        .filter_map(|f| {
            f.get("field-id")
                .and_then(Value::as_i64)
                .and_then(|id| i32::try_from(id).ok())
        })
        .fold(recorded_last_part.max(999), i32::max);
    fields.insert("last-partition-id".into(), json!(max_part));

    let current_snapshot_id = fields
        .get("current-snapshot-id")
        .and_then(Value::as_i64)
        .filter(|&id| id >= 0);
    let last_updated_ms = fields
        .get("last-updated-ms")
        .and_then(Value::as_i64)
        .unwrap_or(0);

    let refs_obj = fields.entry("refs").or_insert_with(|| json!({}));
    if let Some(id) = current_snapshot_id {
        if let Some(refs_map) = refs_obj.as_object_mut() {
            let main_entry = refs_map
                .entry("main")
                .or_insert_with(|| json!({"snapshot-id": id, "type": "branch"}));
            if let Some(main_map) = main_entry.as_object_mut() {
                main_map.insert("snapshot-id".into(), json!(id));
                main_map.entry("type").or_insert_with(|| json!("branch"));
            }
        }
        let snap_log = fields.entry("snapshot-log").or_insert_with(|| json!([]));
        if let Some(arr) = snap_log.as_array_mut() {
            let already_tail = arr
                .last()
                .and_then(|v| v.get("snapshot-id"))
                .and_then(Value::as_i64)
                == Some(id);
            if !already_tail {
                arr.push(json!({
                    "timestamp-ms": last_updated_ms,
                    "snapshot-id": id,
                }));
            }
        }
    } else {
        if let Some(refs) = refs_obj.as_object_mut() {
            refs.remove("main");
        }
        fields.entry("snapshot-log").or_insert_with(|| json!([]));
    }

    const DEFAULT_PREVIOUS_VERSIONS_MAX: usize = 100;
    let max_entries = fields
        .get("properties")
        .and_then(Value::as_object)
        .and_then(|p| p.get("write.metadata.previous-versions-max"))
        .and_then(Value::as_str)
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_PREVIOUS_VERSIONS_MAX);

    let meta_log = fields.entry("metadata-log").or_insert_with(|| json!([]));
    if let Some(arr) = meta_log.as_array_mut() {
        if let Some((prev_ts, prev_uri)) = prior_meta_log {
            arr.push(json!({
                "timestamp-ms": prev_ts,
                "metadata-file": prev_uri,
            }));
        }
        if arr.len() > max_entries {
            let excess = arr.len() - max_entries;
            arr.drain(..excess);
        }
    }

    Ok(serde_json::to_vec_pretty(&json)?)
}

impl TableMetadata {
    /// Parse an Iceberg v1, v2, or v3 metadata JSON document, normalizing v1 fields for read-only
    /// inspection while enforcing strict validation for v2 and v3 documents.
    pub fn parse_v1_or_later(bytes: &[u8]) -> Result<Self> {
        let raw: Value = serde_json::from_slice(bytes)?;
        Self::validate(normalize_v1_metadata_json(raw)?)
    }

    /// Table UUID recorded in metadata.
    pub fn table_uuid(&self) -> &str {
        self.json()["table-uuid"].as_str().unwrap_or_default()
    }

    /// Root table storage location recorded in metadata.
    pub fn location(&self) -> &str {
        self.json()["location"].as_str().unwrap_or_default()
    }

    /// Highest assigned sequence number.
    pub fn last_sequence_number(&self) -> u64 {
        self.json()["last-sequence-number"].as_u64().unwrap_or(0)
    }

    /// Last metadata update timestamp in epoch milliseconds.
    pub fn last_updated_ms(&self) -> i64 {
        self.json()["last-updated-ms"].as_i64().unwrap_or(0)
    }

    /// Highest assigned column field ID.
    pub fn last_column_id(&self) -> i32 {
        self.json()["last-column-id"].as_i64().unwrap_or(0) as i32
    }

    /// Default partition spec ID.
    pub fn default_spec_id(&self) -> i32 {
        self.json()["default-spec-id"].as_i64().unwrap_or(0) as i32
    }

    /// Highest assigned partition field ID (`>= 999`).
    pub fn last_partition_id(&self) -> Result<i32> {
        let recorded = self
            .json()
            .get("last-partition-id")
            .and_then(Value::as_i64)
            .and_then(|id| i32::try_from(id).ok())
            .unwrap_or(999);
        let max_field = self
            .partition_specs()?
            .iter()
            .flat_map(|s| &s.fields)
            .map(|f| f.field_id)
            .fold(recorded.max(999), i32::max);
        Ok(max_field)
    }

    /// Deserialize all partition specs recorded in table metadata.
    pub fn partition_specs(&self) -> Result<Vec<PartitionSpec>> {
        let Some(arr) = self.json().get("partition-specs") else {
            return Ok(Vec::new());
        };
        Ok(serde_json::from_value(arr.clone())?)
    }

    /// Return the active [`PartitionSpec`] matching `default-spec-id`.
    pub fn active_partition_spec(&self) -> Result<Option<PartitionSpec>> {
        let specs = self.partition_specs()?;
        if specs.is_empty() {
            return Ok(None);
        }
        let target = self.default_spec_id();
        specs
            .into_iter()
            .find(|s| s.spec_id == target)
            .map(Some)
            .with_context(|| format!("Iceberg TableMetadata is missing default-spec-id {target}"))
    }

    /// Default sort order ID.
    pub fn default_sort_order_id(&self) -> i32 {
        self.json()["default-sort-order-id"].as_i64().unwrap_or(0) as i32
    }

    /// Deserialize all sort orders recorded in table metadata.
    pub fn sort_orders(&self) -> Result<Vec<SortOrder>> {
        let Some(arr) = self.json().get("sort-orders") else {
            return Ok(Vec::new());
        };
        Ok(serde_json::from_value(arr.clone())?)
    }

    /// Extract string table properties map.
    pub fn properties(&self) -> BTreeMap<String, String> {
        self.json()
            .get("properties")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_owned())))
            .collect()
    }

    /// Resolve an explicit `snapshot_id` (or `current-snapshot-id` when `None`).
    pub fn resolve_snapshot(&self, snapshot_id: Option<i64>) -> Result<Option<&Snapshot>> {
        if let Some(id) = snapshot_id {
            ensure!(
                id >= 0,
                SpecErrorKind::InvalidMetadata,
                "Invalid Iceberg snapshot ID {id}: must be non-negative"
            );
        }
        let target_id = match snapshot_id.or_else(|| self.current().map(|s| s.snapshot_id)) {
            Some(id) if id >= 0 => id,
            _ => return Ok(None),
        };
        self.snapshots()
            .get(&target_id)
            .map(Some)
            .with_context(|| format!("Snapshot id {target_id} not found in Iceberg metadata"))
    }

    /// Resolve the active snapshot at or before `timestamp_ms` (UTC epoch milliseconds).
    ///
    /// Follows Apache Iceberg history semantics:
    /// 1. When `snapshot-log` is non-empty, picks the latest log entry with `entry.timestamp-ms <=
    ///    timestamp_ms` and requires that snapshot to still be retained in `snapshots` (failing
    ///    closed if expired).
    /// 2. Otherwise walks the `current-snapshot-id` parent lineage (or all retained snapshots when
    ///    `current-snapshot-id` is unset) and picks the latest snapshot with `snapshot.timestamp_ms
    ///    <= timestamp_ms`.
    pub fn resolve_snapshot_as_of_timestamp_ms(&self, timestamp_ms: i64) -> Result<&Snapshot> {
        if let Some(log) = self.json().get("snapshot-log").and_then(Value::as_array)
            && !log.is_empty()
        {
            let mut last_match: Option<(i64, i64)> = None;
            let mut earliest_ts: Option<i64> = None;
            for entry in log {
                let Some(entry_ts) = entry.get("timestamp-ms").and_then(Value::as_i64) else {
                    continue;
                };
                let Some(sid) = entry.get("snapshot-id").and_then(Value::as_i64) else {
                    continue;
                };
                earliest_ts = Some(earliest_ts.map_or(entry_ts, |prev| prev.min(entry_ts)));
                if entry_ts <= timestamp_ms {
                    last_match = Some((entry_ts, sid));
                }
            }
            if let Some((matched_ts, sid)) = last_match {
                return self.snapshots().get(&sid).ok_or_else(|| {
                    SpecError::metadata(format!(
                        "Iceberg snapshot {sid} (at {matched_ts} ms) for timestamp {timestamp_ms} ms has expired or is unavailable"
                    ))
                });
            }
            if let Some(min_ts) = earliest_ts {
                bail!(
                    SpecErrorKind::InvalidMetadata,
                    "No Iceberg snapshot exists at or before timestamp {timestamp_ms} ms (earliest retained snapshot is at {min_ts} ms)"
                );
            }
        }

        let snapshots = self.snapshots();
        if snapshots.is_empty() {
            bail!(
                SpecErrorKind::InvalidMetadata,
                "No Iceberg snapshot exists at or before timestamp {timestamp_ms} ms: table has no snapshots"
            );
        }

        let candidates: Vec<&Snapshot> = if let Some(cur) = self.current() {
            let mut chain = Vec::new();
            let mut visited = BTreeSet::new();
            let mut next = Some(cur.snapshot_id);
            while let Some(id) = next {
                if !visited.insert(id) {
                    break;
                }
                let Some(snap) = snapshots.get(&id) else {
                    break;
                };
                chain.push(snap);
                next = snap.parent_snapshot_id.filter(|&p| p >= 0);
            }
            if chain.is_empty() {
                snapshots.values().collect()
            } else {
                chain
            }
        } else {
            snapshots.values().collect()
        };

        let mut earliest_ts = i64::MAX;
        let mut best: Option<&Snapshot> = None;
        for snap in candidates {
            earliest_ts = earliest_ts.min(snap.timestamp_ms);
            if snap.timestamp_ms <= timestamp_ms {
                let replace = match best {
                    None => true,
                    Some(best_snap) => {
                        (snap.timestamp_ms, snap.sequence_number)
                            > (best_snap.timestamp_ms, best_snap.sequence_number)
                    }
                };
                if replace {
                    best = Some(snap);
                }
            }
        }
        best.ok_or_else(|| {
            SpecError::metadata(format!(
                "No Iceberg snapshot exists at or before timestamp {timestamp_ms} ms (earliest retained snapshot is at {earliest_ts} ms)"
            ))
        })
    }

    /// Resolve a named branch or tag reference from `metadata.refs`, falling back to
    /// `current-snapshot-id` when `ref_name == "main"` and `expected_kind != Some(Tag)`.
    pub fn resolve_snapshot_ref(
        &self,
        ref_name: &str,
        expected_kind: Option<SnapshotRefKind>,
    ) -> Result<Option<&Snapshot>> {
        let trimmed = ref_name.trim();
        ensure!(
            !trimmed.is_empty() && trimmed == ref_name,
            SpecErrorKind::InvalidMetadata,
            "Invalid Iceberg ref name '{ref_name}'"
        );
        let kind_label = expected_kind.map_or("ref", SnapshotRefKind::as_str);
        if let Some(entry) = self
            .json()
            .get("refs")
            .and_then(Value::as_object)
            .and_then(|refs| refs.get(ref_name))
        {
            let obj = entry
                .as_object()
                .with_context(|| format!("Invalid Iceberg ref entry for '{ref_name}'"))?;
            let actual_kind = match obj.get("type").and_then(Value::as_str) {
                Some("branch") => SnapshotRefKind::Branch,
                Some("tag") => SnapshotRefKind::Tag,
                other => bail!(
                    SpecErrorKind::InvalidMetadata,
                    "Invalid Iceberg ref type {other:?} for '{ref_name}'"
                ),
            };
            if let Some(expected) = expected_kind
                && actual_kind != expected
            {
                bail!(
                    SpecErrorKind::InvalidMetadata,
                    "Iceberg ref '{ref_name}' is a {}, not a {}",
                    actual_kind.as_str(),
                    expected.as_str()
                );
            }
            let snap_id = obj
                .get("snapshot-id")
                .and_then(Value::as_i64)
                .filter(|&id| id >= 0)
                .with_context(|| {
                    format!("Iceberg ref '{ref_name}' is missing a valid snapshot-id")
                })?;
            return self.resolve_snapshot(Some(snap_id));
        }
        if ref_name == "main" && expected_kind != Some(SnapshotRefKind::Tag) {
            return self.resolve_snapshot(None);
        }
        bail!(
            SpecErrorKind::InvalidMetadata,
            "Iceberg {kind_label} '{ref_name}' not found"
        )
    }

    /// Resolve a [`SnapshotSelector`] against this metadata.
    pub fn resolve_selector(&self, selector: &SnapshotSelector) -> Result<Option<&Snapshot>> {
        match selector {
            SnapshotSelector::Current => self.resolve_snapshot(None),
            SnapshotSelector::SnapshotId(id) => self.resolve_snapshot(Some(*id)),
            SnapshotSelector::TimestampMs(ts_ms) => {
                self.resolve_snapshot_as_of_timestamp_ms(*ts_ms).map(Some)
            }
            SnapshotSelector::Branch(name) => {
                self.resolve_snapshot_ref(name, Some(SnapshotRefKind::Branch))
            }
            SnapshotSelector::Tag(name) => {
                self.resolve_snapshot_ref(name, Some(SnapshotRefKind::Tag))
            }
        }
    }

    /// Parse `properties["schema.name-mapping.default"]` when present.
    pub fn name_mapping(&self) -> Result<Option<BTreeMap<String, i32>>> {
        let Some(raw) = self
            .json()
            .get("properties")
            .and_then(Value::as_object)
            .and_then(|p| p.get("schema.name-mapping.default"))
            .and_then(Value::as_str)
        else {
            return Ok(None);
        };
        parse_name_mapping(raw).map(Some)
    }
}
